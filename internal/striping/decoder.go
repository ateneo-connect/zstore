package striping

import (
	"errors"
	"fmt"
	"io"

	"github.com/klauspost/reedsolomon"
	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// Decoder reconstructs an object's bytes from its shard streams, stripe by
// stripe. Like Encoder, a Decoder holds no mutable per-call state, so it may
// be reused and called concurrently.
type Decoder struct {
	rs                       reedsolomon.Encoder
	dataShards, parityShards int
	blockSize                int
}

// NewDecoder builds a Decoder for the given shard counts and block size,
// using the Reed-Solomon library's default options (must match the Encoder
// that produced the shards).
func NewDecoder(dataShards, parityShards, blockSize int) (*Decoder, error) {
	if blockSize <= 0 {
		return nil, fmt.Errorf("striping: block size must be positive, got %d", blockSize)
	}
	rs, err := reedsolomon.New(dataShards, parityShards)
	if err != nil {
		return nil, fmt.Errorf("striping: new decoder: %w", err)
	}
	return &Decoder{rs: rs, dataShards: dataShards, parityShards: parityShards, blockSize: blockSize}, nil
}

// Decode reconstructs length bytes into dst from srcs, one block per
// shard per stripe. srcs must have data_shards+parity_shards entries in
// shard-index order.
//
// For each stripe, Decode reads from the data_shards sources
// currently assigned to that stripe's data slots (initially sources
// 0..data_shards-1). A source error is treated one of two ways:
//
//   - zerrors.ErrBlockChecksum (a shard that is readable but whose block at
//     this stripe is corrupt) is an erasure in this stripe only: Decode
//     tries spares from the unused pool, in order, until one succeeds or
//     the pool is exhausted, and the next stripe tries the original source
//     again at its own slot - a shard with one bad block elsewhere is
//     otherwise still fully used. A spare that itself fails with a
//     non-checksum error during this is retired (see below); one that
//     fails with its own checksum error is simply skipped in favor of the
//     next spare, and may be tried again on a later stripe.
//   - Any other error (the shard itself is unreachable, or its header or
//     size is wrong) retires that source for the rest of the object and
//     permanently hands its slot the next source from the unused pool (the
//     parity shards and any further spares), trying each in turn until one
//     succeeds or the pool is exhausted. A source retired this way, in
//     either branch, is never tried again by any later stripe.
//
// If the unused pool is exhausted and a slot still has no data, the stripe -
// and therefore the object - is unrecoverable: Decode returns an
// error wrapping zerrors.ErrStripeUnrecoverable naming the stripe index.
func (d *Decoder) Decode(srcs []BlockSource, dst io.Writer, length int64) error {
	total := d.dataShards + d.parityShards
	if len(srcs) != total {
		return fmt.Errorf("striping: expected %d block sources, got %d", total, len(srcs))
	}
	if length < 0 {
		return fmt.Errorf("striping: negative length %d", length)
	}
	if length == 0 {
		return nil
	}

	backing := make([][]byte, total)
	for i := range backing {
		backing[i] = make([]byte, d.blockSize)
	}
	shards := make([][]byte, total)
	used := make([]bool, total)
	// retired marks a spare (pool entry) that has already failed with a
	// non-checksum error, whether while borrowed transiently for a
	// checksum miss or while permanently replacing a dead data source.
	// Neither loop below tries a retired spare again.
	retired := make([]bool, total)

	// assigned[k] is the source index currently backing data slot k.
	// Initially slot k reads from source k. A permanent failure (see
	// above) hands the slot the next source from the unused pool (the
	// sources beyond data_shards), never retrying a source that has
	// already failed that way.
	assigned := make([]int, d.dataShards)
	for k := range assigned {
		assigned[k] = k
	}
	pool := make([]int, d.parityShards)
	for i := range pool {
		pool[i] = d.dataShards + i
	}
	poolNext := 0

	stripeDataBytes := int64(d.blockSize) * int64(d.dataShards)
	remaining := length
	var idx uint64
	for remaining > 0 {
		thisStripe := stripeDataBytes
		if thisStripe > remaining {
			thisStripe = remaining
		}

		for i := range shards {
			shards[i] = nil
		}
		for i := range used {
			used[i] = false
		}
		present := 0
		// transientNext is a stripe-local cursor into pool, for one-off
		// checksum-only misses: unlike poolNext, it never advances the
		// persistent pool state, so a spare borrowed for one stripe is
		// available again on the next.
		transientNext := poolNext

		for k := 0; k < d.dataShards; k++ {
			srcIdx := assigned[k]
			used[srcIdx] = true
			buf := backing[srcIdx]
			err := srcs[srcIdx].ReadBlock(idx, buf)
			if err == nil {
				shards[srcIdx] = buf
				present++
				continue
			}

			if errors.Is(err, zerrors.ErrBlockChecksum) {
				for transientNext < len(pool) {
					spareIdx := pool[transientNext]
					transientNext++
					if used[spareIdx] || retired[spareIdx] {
						continue
					}
					used[spareIdx] = true
					spareBuf := backing[spareIdx]
					err2 := srcs[spareIdx].ReadBlock(idx, spareBuf)
					if err2 == nil {
						shards[spareIdx] = spareBuf
						present++
						break
					}
					if !errors.Is(err2, zerrors.ErrBlockChecksum) {
						retired[spareIdx] = true
					}
				}
				continue
			}

			for poolNext < len(pool) {
				spareIdx := pool[poolNext]
				poolNext++
				if transientNext < poolNext {
					transientNext = poolNext
				}
				if used[spareIdx] || retired[spareIdx] {
					continue
				}
				assigned[k] = spareIdx
				used[spareIdx] = true
				spareBuf := backing[spareIdx]
				err2 := srcs[spareIdx].ReadBlock(idx, spareBuf)
				if err2 == nil {
					shards[spareIdx] = spareBuf
					present++
					break
				}
				if !errors.Is(err2, zerrors.ErrBlockChecksum) {
					retired[spareIdx] = true
				}
			}
		}

		if present < d.dataShards {
			return fmt.Errorf("stripe %d: only %d of %d data blocks available: %w", idx, present, d.dataShards, zerrors.ErrStripeUnrecoverable)
		}

		if err := d.rs.ReconstructData(shards); err != nil {
			return fmt.Errorf("striping: reconstruct stripe %d: %w", idx, err)
		}

		if err := writeStripe(dst, shards[:d.dataShards], thisStripe); err != nil {
			return fmt.Errorf("striping: write stripe %d: %w", idx, err)
		}

		remaining -= thisStripe
		idx++
	}
	return nil
}

// writeStripe writes at most limit bytes from the concatenation of a
// stripe's data blocks.
func writeStripe(w io.Writer, blocks [][]byte, limit int64) error {
	for _, block := range blocks {
		if limit <= 0 {
			break
		}
		n := int64(len(block))
		if n > limit {
			n = limit
		}
		if n > 0 {
			if _, err := w.Write(block[:n]); err != nil {
				return err
			}
		}
		limit -= n
	}
	return nil
}
