package striping

import (
	"fmt"
	"io"

	"github.com/klauspost/reedsolomon"
)

// Encoder reads one segment's bytes stripe by stripe and writes one block
// per shard per stripe. A single Encoder may be reused across segments and
// called concurrently from multiple goroutines: EncodeSegment allocates its
// own stripe buffers per call and holds no mutable state on the Encoder
// itself, so steady-state memory is one buffer set per in-flight segment,
// not per stripe.
type Encoder struct {
	rs                       reedsolomon.Encoder
	dataShards, parityShards int
	blockSize                int
}

// NewEncoder builds an Encoder for the given shard counts and block (stripe
// piece) size, using the Reed-Solomon library's default options.
func NewEncoder(dataShards, parityShards, blockSize int) (*Encoder, error) {
	if blockSize <= 0 {
		return nil, fmt.Errorf("striping: block size must be positive, got %d", blockSize)
	}
	rs, err := reedsolomon.New(dataShards, parityShards)
	if err != nil {
		return nil, fmt.Errorf("striping: new encoder: %w", err)
	}
	return &Encoder{rs: rs, dataShards: dataShards, parityShards: parityShards, blockSize: blockSize}, nil
}

// EncodeSegment reads exactly length bytes from src, encoding them stripe by
// stripe (data_shards blocks of block_size bytes per stripe) and writing one
// block per stripe to each of dst, in shard order. Only the final stripe is
// zero-padded, when length is not a multiple of data_shards*block_size.
//
// dst must have data_shards+parity_shards entries, one per shard stream, in
// shard-index order. All writers are closed before EncodeSegment returns
// successfully.
func (e *Encoder) EncodeSegment(src io.Reader, length int64, dst []BlockWriter) error {
	total := e.dataShards + e.parityShards
	if len(dst) != total {
		return fmt.Errorf("striping: expected %d block writers, got %d", total, len(dst))
	}
	if length < 0 {
		return fmt.Errorf("striping: negative segment length %d", length)
	}

	buffers := make([][]byte, total)
	for i := range buffers {
		buffers[i] = make([]byte, e.blockSize)
	}

	stripeDataBytes := int64(e.blockSize) * int64(e.dataShards)
	remaining := length
	var idx uint64
	for remaining > 0 {
		thisStripe := stripeDataBytes
		if thisStripe > remaining {
			thisStripe = remaining
		}

		toRead := thisStripe
		for i := 0; i < e.dataShards; i++ {
			n := int64(e.blockSize)
			if n > toRead {
				n = toRead
			}
			if n > 0 {
				if _, err := io.ReadFull(src, buffers[i][:n]); err != nil {
					return fmt.Errorf("striping: read stripe %d shard %d: %w", idx, i, err)
				}
			}
			for j := n; j < int64(e.blockSize); j++ {
				buffers[i][j] = 0
			}
			toRead -= n
		}

		if err := e.rs.Encode(buffers); err != nil {
			return fmt.Errorf("striping: encode stripe %d: %w", idx, err)
		}

		for i, w := range dst {
			if err := w.WriteBlock(idx, buffers[i]); err != nil {
				return fmt.Errorf("striping: write stripe %d shard %d: %w", idx, i, err)
			}
		}

		remaining -= thisStripe
		idx++
	}

	for i, w := range dst {
		if err := w.Close(); err != nil {
			return fmt.Errorf("striping: close shard %d: %w", i, err)
		}
	}
	return nil
}
