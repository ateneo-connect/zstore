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
// at byte offset idx*blockSize in the object, with no header to skip. Each
// ReadBlock opens and closes its own ranged read, since the decoder may
// call it out of order (random access) when substituting a spare source.
func newShardSource(ctx context.Context, repo objectstore.ObjectRepository, key string, blockSize int) striping.BlockSource {
	return &plainShardSource{ctx: ctx, repo: repo, key: key, blockSize: int64(blockSize)}
}

type plainShardSource struct {
	ctx       context.Context
	repo      objectstore.ObjectRepository
	key       string
	blockSize int64
}

func (p *plainShardSource) ReadBlock(idx uint64, buf []byte) error {
	off := int64(idx) * p.blockSize
	rc, err := p.repo.OpenReader(p.ctx, p.key, off, int64(len(buf)))
	if err != nil {
		return err
	}
	defer rc.Close()
	_, err = io.ReadFull(rc, buf)
	return err
}
