// Package service provides the core business logic for the erasure coding
// object storage system. This file is the single seam between the
// striping codec's BlockWriter/BlockSource contract and the shard byte
// format on the wire: every version-2 shard object is framed with
// internal/shardobjectformat - a 40-byte header plus a CRC32C in front of
// every block - so every block is checksummed on write and verified on
// read.
package service

import (
	"context"
	"fmt"
	"io"

	log "github.com/sirupsen/logrus"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/shardobjectformat"
	"github.com/zzenonn/zstore/internal/striping"
)

// shardHeader builds the header a shard object at this position is
// expected to carry, for both the write side (so the header actually
// written matches) and the read side (so Reader.Validate catches a shard
// stored under the wrong key, segment, shard index or upload).
func shardHeader(dataShards, parityShards, shardIndex int, blockSize uint32, segIdx int, uploadID string, segmentLength int64) shardobjectformat.Header {
	return shardobjectformat.Header{
		Version:       shardobjectformat.FormatVersion,
		DataShards:    uint8(dataShards),
		ParityShards:  uint8(parityShards),
		ShardIndex:    uint8(shardIndex),
		BlockSize:     blockSize,
		SegmentIndex:  uint32(segIdx),
		UploadHash:    shardobjectformat.UploadHash(uploadID),
		SegmentLength: uint64(segmentLength),
	}
}

// newShardWriter frames w, the write side of a shard stream, with the
// shard object format: shardobjectformat.Writer already implements
// striping.BlockWriter structurally (WriteBlock, Close), so this only
// writes h's header immediately. The caller must already have a reader
// draining the other end of w before calling this - see
// uploadSegmentV2's and retryShardUpload's goroutine order, which starts
// the shard's upload (reading) goroutine before constructing its writer.
func newShardWriter(w io.Writer, h shardobjectformat.Header) (striping.BlockWriter, error) {
	return shardobjectformat.NewWriter(w, h)
}

// newShardSource adapts a ranged-read object repository into a
// striping.BlockSource for one shard object in the shard object format,
// verifying every block's checksum on read. want is the header this shard
// is expected to carry. A bad or mismatching header, or an object whose
// size disagrees with what want's segment length implies, makes every
// read of this shard fail - the decoder then treats the whole shard as
// missing for the segment, not just one block of it. A single block whose
// checksum doesn't match fails only that one read; the decoder retries
// the same shard at the next stripe (see Decoder.DecodeSegment).
//
// Every rejected block or shard is logged at warn level, naming the
// bucket, key, segment and stripe.
func newShardSource(ctx context.Context, repo objectstore.ObjectRepository, bucketName, key string, segIdx int, want shardobjectformat.Header) striping.BlockSource {
	s := &formattedShardSource{
		ctx: ctx, repo: repo, bucketName: bucketName, key: key, segIdx: segIdx,
		wantSize: shardobjectformat.ObjectSize(want),
	}
	s.reader = shardobjectformat.NewReader(s.open, want)
	return s
}

type formattedShardSource struct {
	ctx        context.Context
	repo       objectstore.ObjectRepository
	bucketName string
	key        string
	segIdx     int
	wantSize   int64

	reader *shardobjectformat.Reader

	sizeErr error
}

// open implements shardobjectformat.Opener over repo.OpenReader, latching
// a permanent error the first time the backend reports a total object
// size that disagrees with what the header implies: an object stored with
// the wrong number of stripes (truncated, or with extra trailing bytes)
// is invalid regardless of which individual blocks within it still check
// out.
func (s *formattedShardSource) open(off, n int64) (io.ReadCloser, error) {
	if s.sizeErr != nil {
		return nil, s.sizeErr
	}
	rc, total, err := s.repo.OpenReader(s.ctx, s.key, off, n)
	if err != nil {
		return nil, err
	}
	if total >= 0 && total != s.wantSize {
		rc.Close()
		s.sizeErr = fmt.Errorf("shard object size %d, want %d", total, s.wantSize)
		return nil, s.sizeErr
	}
	return rc, nil
}

// ReadBlock implements striping.BlockSource, logging a warning naming the
// bucket, key, segment and stripe whenever a block or the whole shard is
// rejected.
func (s *formattedShardSource) ReadBlock(idx uint64, buf []byte) error {
	err := s.reader.ReadBlock(idx, buf)
	if err != nil {
		log.Warnf("segment %d stripe %d: shard rejected: bucket=%q key=%q: %v", s.segIdx, idx, s.bucketName, s.key, err)
	}
	return err
}

// Close releases any ranged read this shard's Reader currently has open -
// see closeShardSources in segment_download.go.
func (s *formattedShardSource) Close() error {
	return s.reader.Close()
}
