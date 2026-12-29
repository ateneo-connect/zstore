package striping

import (
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/klauspost/reedsolomon"
	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// BlockKind identifies which role a traced ReadBlock call played in
// Decode's stripe reconstruction (see Decoder.Trace).
type BlockKind string

const (
	// BlockKindData is a stripe's normal per-slot read (data slot k's
	// currently assigned source).
	BlockKindData BlockKind = "data"
	// BlockKindSpare is a pool entry borrowed either transiently (a
	// checksum-miss fallback) or to permanently replace a failed slot.
	BlockKindSpare BlockKind = "spare"
	// BlockKindRepair is the one-more-try read of a retired source in
	// the end-of-stripe recovery pass.
	BlockKindRepair BlockKind = "repair"
)

// BlockWait describes one ReadBlock call Decode made while reconstructing
// a stripe, for a caller that wants to observe how long the decoder
// waited on each shard source (see Decoder.Trace).
type BlockWait struct {
	Stripe uint64
	Source int // index into the srcs slice passed to Decode (the shard index)
	Kind   BlockKind
	Bytes  int
	Wait   time.Duration
	Err    bool
}

// Decoder reconstructs an object's bytes from its shard streams, stripe by
// stripe. Like Encoder, a Decoder holds no mutable per-call state, so it may
// be reused and called concurrently.
type Decoder struct {
	rs                       reedsolomon.Encoder
	dataShards, parityShards int
	blockSize                int

	// Trace, if non-nil, is called once per ReadBlock call Decode makes,
	// reporting how long that call took and its outcome. nil (the
	// default) costs nothing beyond the nil check itself.
	Trace func(BlockWait)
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
//     either branch, is not deliberately retried by a later stripe's normal
//     slot/pool search - but see the next paragraph.
//
// If the unused pool is exhausted and a slot still has no data, Decode
// gives every retired source one more try at this stripe, with a fresh
// ranged read, before giving up: a source that failed only once, long
// enough ago to be forgotten by the normal search, may well be readable
// now. One that succeeds is un-retired for the rest of the object (and,
// if it was an original data source, becomes an ordinary spare too), so
// a single transient failure early on cannot by itself make an otherwise
// recoverable object fail. If a slot still has no data after that,
// the stripe - and therefore the object - is unrecoverable: Decode
// returns an error wrapping zerrors.ErrStripeUnrecoverable naming the
// stripe index.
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
	// retired marks a source that has failed with a non-checksum error,
	// whether while borrowed transiently for a checksum miss or while
	// permanently replacing a dead data source. It is skipped by the
	// normal per-slot and pool searches, but gets one more try, on a
	// fresh ranged read, if a later stripe comes up short despite them -
	// see the present < d.dataShards recovery pass below. A retired
	// source that succeeds there is un-retired for good.
	retired := make([]bool, total)
	// permAssigned marks a pool entry that has permanently replaced some
	// data slot (assigned below). It is no longer a spare: it is read as
	// that slot's primary source on every later stripe, and is never
	// offered to another slot or borrowed transiently.
	permAssigned := make([]bool, total)

	// assigned[k] is the source index currently backing data slot k.
	// Initially slot k reads from source k. A permanent failure (see
	// above) hands the slot the first pool entry that is neither retired
	// nor already permanently assigned.
	assigned := make([]int, d.dataShards)
	for k := range assigned {
		assigned[k] = k
	}
	pool := make([]int, d.parityShards)
	for i := range pool {
		pool[i] = d.dataShards + i
	}
	// pooled marks every source index already in pool, so a data source
	// recovered by the present < d.dataShards pass below is added at
	// most once, however many times it is later recovered again after a
	// fresh retirement.
	pooled := make([]bool, total)
	for _, i := range pool {
		pooled[i] = true
	}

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

		for k := 0; k < d.dataShards; k++ {
			srcIdx := assigned[k]
			used[srcIdx] = true
			buf := backing[srcIdx]
			err := d.readTraced(srcs, srcIdx, idx, buf, BlockKindData)
			if err == nil {
				shards[srcIdx] = buf
				present++
				continue
			}

			if errors.Is(err, zerrors.ErrBlockChecksum) {
				for _, spareIdx := range pool {
					if retired[spareIdx] || permAssigned[spareIdx] || used[spareIdx] {
						continue
					}
					used[spareIdx] = true
					spareBuf := backing[spareIdx]
					err2 := d.readTraced(srcs, spareIdx, idx, spareBuf, BlockKindSpare)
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

			retired[srcIdx] = true
			for _, spareIdx := range pool {
				// A spare already touched this stripe - whether borrowed
				// transiently for another slot's checksum miss or already
				// tried and found checksum-bad here - cannot be read again
				// without desyncing its stream; skip to the next one.
				if retired[spareIdx] || permAssigned[spareIdx] || used[spareIdx] {
					continue
				}
				used[spareIdx] = true
				spareBuf := backing[spareIdx]
				err2 := d.readTraced(srcs, spareIdx, idx, spareBuf, BlockKindSpare)
				if err2 == nil {
					shards[spareIdx] = spareBuf
					present++
					permAssigned[spareIdx] = true
					assigned[k] = spareIdx
					break
				}
				if !errors.Is(err2, zerrors.ErrBlockChecksum) {
					retired[spareIdx] = true
				}
			}
		}

		if present < d.dataShards {
			// The stripe is still short after the normal pool search: give
			// every retired source one more try, with a fresh ranged read
			// (Reader supports this even for a source that was mid-
			// sequential-read when it failed). A retired source that was
			// only ever transiently bad - a connection blip, not lasting
			// damage - can be perfectly readable at this stripe even
			// though it failed at some earlier one; un-retire it and, if
			// it was an original data source rather than an already-
			// pooled parity source, add it to pool so later stripes can
			// use it as an ordinary spare too, without going through this
			// recovery path again.
			for ri := 0; ri < total && present < d.dataShards; ri++ {
				if !retired[ri] || used[ri] {
					continue
				}
				buf := backing[ri]
				if err := d.readTraced(srcs, ri, idx, buf, BlockKindRepair); err != nil {
					continue
				}
				shards[ri] = buf
				used[ri] = true
				present++
				retired[ri] = false
				if ri < d.dataShards && !pooled[ri] {
					pool = append(pool, ri)
					pooled[ri] = true
				}
			}
		}

		if present < d.dataShards {
			return fmt.Errorf("stripe %d: only %d of %d data blocks available: %w", idx, present, d.dataShards, zerrors.ErrStripeUnrecoverable)
		}

		// A data slot whose primary source failed was filled from some
		// other index (a spare), so its own backing buffer is still
		// unused this stripe: hand ReconstructData a zero-length slice
		// with full capacity rather than nil, so it reuses that buffer
		// instead of allocating a fresh one every time this slot needs
		// reconstructing (ReconstructData only ever looks at capacity for
		// the data shard indices, never the parity ones).
		for i := 0; i < d.dataShards; i++ {
			if shards[i] == nil {
				shards[i] = backing[i][:0]
			}
		}

		if err := d.rs.ReconstructData(shards); err != nil {
			return fmt.Errorf("striping: reconstruct stripe %d: %w", idx, err)
		}

		if err := writeStripe(dst, shards[:d.dataShards], thisStripe); err != nil {
			return fmt.Errorf("striping: write stripe %d: %w", idx, err)
		}

		// A spare not borrowed this stripe may still be sitting on a
		// sequential stream opened the last time it was borrowed - close
		// it so an idle spare does not hold a connection open for the
		// rest of the download. It reopens with a ranged read, exactly
		// as it already would for any other non-sequential access, the
		// next time it actually is borrowed.
		for _, spareIdx := range pool {
			if used[spareIdx] || retired[spareIdx] {
				continue
			}
			if c, ok := srcs[spareIdx].(io.Closer); ok {
				c.Close()
			}
		}

		remaining -= thisStripe
		idx++
	}
	return nil
}

// readTraced reads block idx of srcs[srcIdx] into buf, reporting the call
// to d.Trace (if set) with how long it took and its outcome; kind records
// which role this read played in the stripe (see BlockKind). With no
// Trace hook installed, this is exactly srcs[srcIdx].ReadBlock(idx, buf).
func (d *Decoder) readTraced(srcs []BlockSource, srcIdx int, idx uint64, buf []byte, kind BlockKind) error {
	if d.Trace == nil {
		return srcs[srcIdx].ReadBlock(idx, buf)
	}
	start := time.Now()
	err := srcs[srcIdx].ReadBlock(idx, buf)
	d.Trace(BlockWait{
		Stripe: idx,
		Source: srcIdx,
		Kind:   kind,
		Bytes:  len(buf),
		Wait:   time.Since(start),
		Err:    err != nil,
	})
	return err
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
