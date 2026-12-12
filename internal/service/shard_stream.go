// Package service provides the core business logic for the erasure coding
// object storage system. This file is the single seam between the
// striping codec's BlockWriter/BlockSource contract and the shard byte
// format on the wire: every shard object is framed with
// internal/shardobjectformat - a 36-byte header plus a CRC32C in front of
// every block - so every block is checksummed on write and verified on
// read.
package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	log "github.com/sirupsen/logrus"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/shardobjectformat"
	"github.com/zzenonn/zstore/internal/striping"
)

// readStallTimeout is how long one ranged read may go without producing
// any bytes before it is cancelled and treated as a read failure on that
// shard. Fixed default, no flag.
const readStallTimeout = 60 * time.Second

// shardHeader builds the header a shard object at this position is
// expected to carry, for both the write side (so the header actually
// written matches) and the read side (so Reader.Validate catches a shard
// stored under the wrong key, shard index or upload).
func shardHeader(dataShards, parityShards, shardIndex int, blockSize uint32, uploadID string, objectLength int64) shardobjectformat.Header {
	return shardobjectformat.Header{
		Version:      shardobjectformat.FormatVersion,
		DataShards:   uint8(dataShards),
		ParityShards: uint8(parityShards),
		ShardIndex:   uint8(shardIndex),
		BlockSize:    blockSize,
		UploadHash:   shardobjectformat.UploadHash(uploadID),
		ObjectLength: uint64(objectLength),
	}
}

// newShardWriter frames w, the write side of a shard stream, with the
// shard object format: shardobjectformat.Writer already implements
// striping.BlockWriter structurally (WriteBlock, Close), so this only
// writes h's header immediately. The caller must already have a reader
// draining the other end of w before calling this - see uploadV2's and
// retryShardUpload's goroutine order, which starts the shard's upload
// (reading) goroutine before constructing its writer.
func newShardWriter(w io.Writer, h shardobjectformat.Header) (striping.BlockWriter, error) {
	return shardobjectformat.NewWriter(w, h)
}

// newShardSource adapts a ranged-read object repository into a
// striping.BlockSource for one shard object in the shard object format,
// verifying every block's checksum on read. want is the header this shard
// is expected to carry. A bad or mismatching header, or an object whose
// size disagrees with what want's object length implies, makes every read
// of this shard fail after one retry (see ReadBlock) - the decoder then
// treats the whole shard as missing, not just one block of it. A single
// block whose checksum doesn't match fails only that one read; the decoder
// retries the same shard at the next stripe (see Decoder.Decode).
//
// Every rejected block or shard is logged at warn level, naming the
// bucket, key and stripe.
func newShardSource(ctx context.Context, repo objectstore.ObjectRepository, bucketName, key string, want shardobjectformat.Header) striping.BlockSource {
	s := &formattedShardSource{
		ctx: ctx, repo: repo, bucketName: bucketName, key: key, want: want,
		wantSize: shardobjectformat.ObjectSize(want),
	}
	s.newReader()
	return s
}

type formattedShardSource struct {
	ctx        context.Context
	repo       objectstore.ObjectRepository
	bucketName string
	key        string
	want       shardobjectformat.Header
	wantSize   int64

	reader *shardobjectformat.Reader

	// sizeErr latches once this shard's object has been seen to report a
	// size that disagrees with wantSize - every later open fails the same
	// way without a further OpenReader call.
	sizeErr error
}

// newReader (re)creates the Reader this source serves ReadBlock from,
// forgetting any cached header-validation state. Used both to construct
// the source and to retry after a non-checksum read error (see ReadBlock).
func (s *formattedShardSource) newReader() {
	s.reader = shardobjectformat.NewReader(s.open, s.want)
}

// open implements shardobjectformat.Opener over repo.OpenReader, wrapping
// the returned stream with a per-read stall guard (readStallTimeout) and
// latching a permanent error the first time the backend reports a total
// object size that disagrees with what the header implies: an object
// stored with the wrong number of stripes (truncated, or with extra
// trailing bytes) is invalid regardless of which individual blocks within
// it still check out.
func (s *formattedShardSource) open(off, n int64) (io.ReadCloser, error) {
	if s.sizeErr != nil {
		return nil, s.sizeErr
	}
	readCtx, cancel := context.WithCancel(s.ctx)
	rc, total, err := s.repo.OpenReader(readCtx, s.key, off, n)
	if err != nil {
		cancel()
		return nil, err
	}
	if total >= 0 && total != s.wantSize {
		rc.Close()
		cancel()
		s.sizeErr = fmt.Errorf("shard object size %d, want %d", total, s.wantSize)
		return nil, s.sizeErr
	}
	return &stallGuardReader{rc: rc, cancel: cancel, timeout: readStallTimeout}, nil
}

// ReadBlock implements striping.BlockSource. A non-checksum read error
// (a stalled or reset stream, a transient backend error) gets one retry
// against a freshly reopened reader before the shard is treated as
// missing for this read - a single transient failure shouldn't retire an
// otherwise healthy shard for the rest of the download. A block checksum
// mismatch is data damage, not a stream problem, so it is not retried
// here.
func (s *formattedShardSource) ReadBlock(idx uint64, buf []byte) error {
	err := s.reader.ReadBlock(idx, buf)
	if err != nil && !errors.Is(err, zerrors.ErrBlockChecksum) {
		log.Warnf("stripe %d: shard read failed, retrying once: bucket=%q key=%q: %v", idx, s.bucketName, s.key, err)
		s.reader.Close()
		s.newReader()
		err = s.reader.ReadBlock(idx, buf)
	}
	if err != nil {
		log.Warnf("stripe %d: shard rejected: bucket=%q key=%q: %v", idx, s.bucketName, s.key, err)
	}
	return err
}

// Close releases any ranged read this shard's Reader currently has open -
// see closeShardSources in download.go.
func (s *formattedShardSource) Close() error {
	return s.reader.Close()
}

// stallGuardReader wraps one ranged read's ReadCloser so that a Read call
// producing no bytes within timeout is cancelled and reported as a read
// failure, instead of hanging the whole download. cancel aborts the
// underlying request (the context passed to OpenReader), so a stalled
// Read actually returns rather than leaking a goroutine forever. The
// underlying Read runs against a private scratch buffer, not the caller's
// p, so a timed-out Read's eventual, discarded result can never race with
// whatever the caller does with p next.
type stallGuardReader struct {
	rc      io.ReadCloser
	cancel  context.CancelFunc
	timeout time.Duration
}

type stallReadResult struct {
	n   int
	buf []byte
	err error
}

func (g *stallGuardReader) Read(p []byte) (int, error) {
	resultCh := make(chan stallReadResult, 1)
	go func() {
		scratch := make([]byte, len(p))
		n, err := g.rc.Read(scratch)
		resultCh <- stallReadResult{n: n, buf: scratch, err: err}
	}()
	select {
	case res := <-resultCh:
		copy(p, res.buf[:res.n])
		return res.n, res.err
	case <-time.After(g.timeout):
		g.cancel()
		return 0, fmt.Errorf("read stalled for %s", g.timeout)
	}
}

func (g *stallGuardReader) Close() error {
	g.cancel()
	return g.rc.Close()
}
