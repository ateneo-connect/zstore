// Package service provides the core business logic for the erasure coding
// object storage system. This file is the single seam between the
// striping codec's BlockWriter/BlockSource contract and the shard byte
// format on the wire.
//
// Issue #16 (shardobjectformat, built in parallel on another branch) adds a
// framed shard format: a header plus a CRC32C in front of every block.
// Until that package merges, version-2 shards are written and read as a
// plain, unframed concatenation of blocks - newShardWriter and
// newShardSource are the only two places that know this. Switching to the
// framed format later means replacing the bodies of these two functions
// with shardobjectformat.Writer / shardobjectformat.Reader; nothing else in
// the upload/download paths needs to change.
package service

import (
	"context"
	"io"

	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/striping"
)

// newShardWriter adapts a plain io.WriteCloser (the write side of a shard
// stream) into a striping.BlockWriter. It writes each block as-is, with no
// header and no per-block checksum, relying on the contract that blocks
// arrive in index order.
func newShardWriter(w io.WriteCloser) striping.BlockWriter {
	return &plainShardWriter{w: w}
}

type plainShardWriter struct {
	w io.WriteCloser
}

func (p *plainShardWriter) WriteBlock(_ uint64, block []byte) error {
	_, err := p.w.Write(block)
	return err
}

func (p *plainShardWriter) Close() error {
	return p.w.Close()
}

// newShardSource adapts a ranged-read object repository into a
// striping.BlockSource for a plain, unframed shard stream: block idx lives
// at byte offset idx*blockSize in the object, with no header to skip, and
// the object is exactly totalBlocks*blockSize bytes long (the last block is
// zero-padded, never partial - see Encoder.EncodeSegment).
//
// The healthy case - the decoder reading blocks 0, 1, 2, ... in order - is
// the common one, so ReadBlock keeps one ranged read open across
// sequential calls instead of opening a new one per block; a single shard
// then costs one GET, not one per block. Only a call for an index other
// than the one the open read is positioned at (random access, which only
// happens when the decoder is substituting a spare after a failure) closes
// it and opens a fresh ranged read at the new position.
func newShardSource(ctx context.Context, repo objectstore.ObjectRepository, key string, blockSize int, totalBlocks uint64) striping.BlockSource {
	return &plainShardSource{ctx: ctx, repo: repo, key: key, blockSize: int64(blockSize), totalBlocks: totalBlocks}
}

type plainShardSource struct {
	ctx         context.Context
	repo        objectstore.ObjectRepository
	key         string
	blockSize   int64
	totalBlocks uint64

	stream  io.ReadCloser
	nextIdx uint64
}

func (p *plainShardSource) ReadBlock(idx uint64, buf []byte) error {
	if p.stream != nil && idx != p.nextIdx {
		p.stream.Close()
		p.stream = nil
	}

	if p.stream == nil {
		if idx >= p.totalBlocks {
			return io.EOF
		}
		off := int64(idx) * p.blockSize
		length := int64(p.totalBlocks-idx) * p.blockSize
		rc, err := p.repo.OpenReader(p.ctx, p.key, off, length)
		if err != nil {
			return err
		}
		p.stream = rc
		p.nextIdx = idx
	}

	if _, err := io.ReadFull(p.stream, buf); err != nil {
		p.stream.Close()
		p.stream = nil
		return err
	}
	p.nextIdx++
	return nil
}

// Close releases the open ranged read, if any. The striping.BlockSource
// contract has no Close method (a source may be a cheap, stateless value),
// so callers that construct a source holding a real resource - like this
// one - must close it this way once they are done with it; see
// closeShardSources in segment_download.go.
func (p *plainShardSource) Close() error {
	if p.stream == nil {
		return nil
	}
	err := p.stream.Close()
	p.stream = nil
	return err
}
