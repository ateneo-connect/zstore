package striping

import (
	"fmt"
	"io"

	"github.com/klauspost/reedsolomon"
	"github.com/zzenonn/zstore/internal/errors"
)

// Decoder reconstructs a segment's bytes from its shard streams, stripe by
// stripe. Like Encoder, a Decoder holds no mutable per-call state, so it may
// be reused and called concurrently for different segments.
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

// DecodeSegment reconstructs length bytes into dst from srcs, one block per
// shard per stripe. srcs must have data_shards+parity_shards entries in
// shard-index order.
//
// For each stripe, DecodeSegment reads from the data_shards sources
// currently assigned to that stripe's data slots (initially sources
// 0..data_shards-1). A source error retires that source for the rest of the
// segment and pulls in the next unused source (random access, by block
// index) to fill its slot. If the unused sources are exhausted and a slot
// still has no data, the stripe - and therefore the segment - is
// unrecoverable: DecodeSegment returns an error wrapping
// errors.ErrStripeUnrecoverable naming the stripe index (the caller, which
// knows the segment index, should wrap this further).
func (d *Decoder) DecodeSegment(srcs []BlockSource, dst io.Writer, length int64) error {
	total := d.dataShards + d.parityShards
	if len(srcs) != total {
		return fmt.Errorf("striping: expected %d block sources, got %d", total, len(srcs))
	}
	if length < 0 {
		return fmt.Errorf("striping: negative segment length %d", length)
	}
	if length == 0 {
		return nil
	}

	backing := make([][]byte, total)
	for i := range backing {
		backing[i] = make([]byte, d.blockSize)
	}
	shards := make([][]byte, total)

	// assigned[k] is the source index currently backing data slot k.
	// Initially slot k reads from source k. On failure the slot is handed
	// the next source from the unused pool (the sources beyond
	// data_shards, i.e. the parity shards and any further spares), never
	// retrying a source that has already failed.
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

		present := 0
		for k := 0; k < d.dataShards; k++ {
			for {
				srcIdx := assigned[k]
				buf := backing[srcIdx]
				if err := srcs[srcIdx].ReadBlock(idx, buf); err == nil {
					shards[srcIdx] = buf
					present++
					break
				}
				if poolNext >= len(pool) {
					break
				}
				assigned[k] = pool[poolNext]
				poolNext++
			}
		}

		if present < d.dataShards {
			return fmt.Errorf("stripe %d: only %d of %d data blocks available: %w", idx, present, d.dataShards, errors.ErrStripeUnrecoverable)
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
