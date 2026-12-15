package shardobjectformat

import (
	"encoding/binary"
	"fmt"
	"io"
)

// Writer frames one shard's blocks: it writes the 36-byte header on
// creation, then for each WriteBlock call, the block's CRC-32C followed
// by the block bytes. It implements the striping.BlockWriter contract
// (WriteBlock, Close) structurally, without importing striping.
type Writer struct {
	w           io.Writer
	header      Header
	next        uint64
	frameHeader [4]byte
}

// NewWriter creates a Writer over w and immediately writes the header.
// Returns ErrBadShardHeader without writing anything if h's coding
// shape is invalid (see Header's checkShape) - validated here too, not
// just inside MarshalBinary, so the error names the write-side entry
// point a direct caller actually called.
func NewWriter(w io.Writer, h Header) (*Writer, error) {
	if err := h.checkShape(); err != nil {
		return nil, err
	}
	buf, err := h.MarshalBinary()
	if err != nil {
		return nil, err
	}
	if _, err := w.Write(buf); err != nil {
		return nil, fmt.Errorf("shardobjectformat: shard %d: write header: %w", h.ShardIndex, err)
	}
	return &Writer{w: w, header: h}, nil
}

// WriteBlock writes block as the next frame. idx must equal the index
// passed to the previous WriteBlock call plus one (0 for the first
// call), and len(block) must equal the header's block size. The caller
// may reuse block after WriteBlock returns.
func (wr *Writer) WriteBlock(idx uint64, block []byte) error {
	if idx != wr.next {
		return fmt.Errorf("shardobjectformat: shard %d: out-of-order block %d, want %d", wr.header.ShardIndex, idx, wr.next)
	}
	if uint32(len(block)) != wr.header.BlockSize {
		return fmt.Errorf("shardobjectformat: shard %d: block %d is %d bytes, want %d", wr.header.ShardIndex, idx, len(block), wr.header.BlockSize)
	}

	binary.BigEndian.PutUint32(wr.frameHeader[:], BlockChecksum(idx, block))
	if _, err := wr.w.Write(wr.frameHeader[:]); err != nil {
		return fmt.Errorf("shardobjectformat: shard %d: write checksum for block %d: %w", wr.header.ShardIndex, idx, err)
	}
	if _, err := wr.w.Write(block); err != nil {
		return fmt.Errorf("shardobjectformat: shard %d: write block %d: %w", wr.header.ShardIndex, idx, err)
	}
	wr.next++
	return nil
}

// Close is a no-op: the caller owns the underlying writer (upload closes
// its shard pipes itself via closePipes) and is responsible for closing
// it.
func (wr *Writer) Close() error {
	return nil
}
