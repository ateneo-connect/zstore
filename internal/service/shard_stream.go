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

// readStallTimeout is how long opening a ranged read, or one Read against
// an already-open one, may go without returning before it is cancelled
// and treated as a read failure on that shard. Fixed default, no flag.
// Upload has no equivalent write-side guard: the S3 and GCS HTTP clients'
// own response-header timeout (see objectstore.NewTimeoutTransport) bounds
// a backend that stops responding, without limiting how long a slow but
// progressing upload may take to send its body.
const readStallTimeout = 60 * time.Second

// maxChecksumMisses is how many block checksum mismatches one shard
// tolerates in a single download before it is retired for the rest of the
// object (the same way a stream-level failure already retires a shard):
// a shard readable but corrupt in many blocks would otherwise degrade to
// one checksum-miss note per bad block for the rest of the object instead
// of giving up and handing its slot to a spare. Fixed default, no flag.
const maxChecksumMisses = 8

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
// draining the other end of w before calling this - see upload's
// goroutine order, which starts the shard's upload (reading) goroutine
// before constructing its writer.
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
		wantSize:     shardobjectformat.ObjectSize(want),
		stallTimeout: readStallTimeout,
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

	// stallTimeout bounds both opening a ranged read (open) and each
	// Read against the stream it returns (stallGuardReader). A field,
	// not the readStallTimeout constant used directly, so tests can
	// inject a short timeout instead of waiting out the real one.
	stallTimeout time.Duration

	reader *shardobjectformat.Reader

	// sizeErr latches once this shard's object has been seen to report a
	// size that disagrees with wantSize - every later open fails the same
	// way without a further OpenReader call.
	sizeErr error

	// checksumMisses counts this shard's block checksum failures across
	// the whole download. retiredErr latches once that count reaches
	// maxChecksumMisses, so every later read fails the same way, without
	// even attempting the read - the caller (Decoder) sees a non-checksum
	// error and retires this source for good.
	checksumMisses int
	retiredErr     error
}

// newReader (re)creates the Reader this source serves ReadBlock from,
// forgetting any cached header-validation state. Used both to construct
// the source and to retry after a non-checksum read error (see ReadBlock).
func (s *formattedShardSource) newReader() {
	s.reader = shardobjectformat.NewReader(s.open, s.want)
}

// openResult carries OpenReader's return values across the goroutine
// open starts to bound the call by stallTimeout.
type openResult struct {
	rc    io.ReadCloser
	total int64
	err   error
}

// open implements shardobjectformat.Opener over repo.OpenReader, bounding
// the call itself by stallTimeout (a hung GET that never returns headers
// must not hang the whole download any more than a stall partway through
// the body would) and wrapping the returned stream with a per-read stall
// guard, and latching a permanent error the first time the backend
// reports a total object size that disagrees with what the header
// implies: an object stored with the wrong number of stripes (truncated,
// or with extra trailing bytes) is invalid regardless of which individual
// blocks within it still check out.
//
// OpenReader runs in its own goroutine so open can return the timeout
// error itself the moment stallTimeout passes, without depending on the
// backend ever noticing readCtx's cancellation - cancelling it still
// makes a well-behaved backend's call return promptly, but open does not
// wait around for that: a late result is handled by drainLateOpen in the
// background, closing whatever reader it got so it isn't leaked.
func (s *formattedShardSource) open(off, n int64) (io.ReadCloser, error) {
	if s.sizeErr != nil {
		return nil, s.sizeErr
	}
	readCtx, cancel := context.WithCancel(s.ctx)

	done := make(chan openResult, 1)
	go func() {
		rc, total, err := s.repo.OpenReader(readCtx, s.key, off, n)
		done <- openResult{rc, total, err}
	}()

	select {
	case res := <-done:
		return s.finishOpen(res, cancel)
	case <-time.After(s.stallTimeout):
		// Cancel now, so a well-behaved backend's call returns promptly -
		// but don't wait around for it: drainLateOpen does that in the
		// background, closing whatever reader eventually arrives even if
		// the backend ignores the cancellation entirely.
		cancel()
		go drainLateOpen(done)
		return nil, fmt.Errorf("shard %d: open: stalled for %s", s.want.ShardIndex, s.stallTimeout)
	}
}

// drainLateOpen waits for an OpenReader call open has already given up
// on (and reported a timeout for) to actually finish, and closes
// whatever reader it got, so it isn't leaked - including from a backend
// that ignores readCtx's cancellation entirely and only returns once its
// own request finishes on its own.
func drainLateOpen(done <-chan openResult) {
	res := <-done
	if res.err == nil && res.rc != nil {
		res.rc.Close()
	}
}

// finishOpen validates an OpenReader result that arrived before
// stallTimeout: an error is returned as-is, a size disagreement latches
// s.sizeErr, and otherwise the stream is wrapped with a per-read stall
// guard. cancel is not called on success: it is handed to the returned
// stallGuardReader, which calls it itself on a stalled Read or on Close.
func (s *formattedShardSource) finishOpen(res openResult, cancel context.CancelFunc) (io.ReadCloser, error) {
	if res.err != nil {
		cancel()
		return nil, res.err
	}
	if res.total >= 0 && res.total != s.wantSize {
		res.rc.Close()
		cancel()
		s.sizeErr = fmt.Errorf("shard object size %d, want %d", res.total, s.wantSize)
		return nil, s.sizeErr
	}
	return newStallGuardReader(res.rc, cancel, s.stallTimeout), nil
}

// ReadBlock implements striping.BlockSource. A non-checksum read error
// (a stalled or reset stream, a transient backend error) gets one retry
// against a freshly reopened reader before the shard is treated as
// missing for this read - a single transient failure shouldn't retire an
// otherwise healthy shard for the rest of the download. A block checksum
// mismatch is data damage, not a stream problem, so it is not retried
// here; after maxChecksumMisses of them, though, this shard is retired
// for the rest of the download the same way a stream failure would be,
// rather than reporting one checksum-miss note per bad block forever.
// Once s.ctx is cancelled, the retry is skipped too - every source would
// fail the same way, so retrying is just a slower way to report the same
// cancellation (see DownloadFile, which reports ctx.Err() directly in
// that case rather than an opaque stripe failure).
func (s *formattedShardSource) ReadBlock(idx uint64, buf []byte) error {
	if s.retiredErr != nil {
		return s.retiredErr
	}
	err := s.reader.ReadBlock(idx, buf)
	if err != nil && !errors.Is(err, zerrors.ErrBlockChecksum) && s.ctx.Err() == nil {
		log.Warnf("stripe %d: shard read failed, retrying once: bucket=%q key=%q: %v", idx, s.bucketName, s.key, err)
		s.reader.Close()
		s.newReader()
		err = s.reader.ReadBlock(idx, buf)
	}
	if err == nil {
		return nil
	}
	if errors.Is(err, zerrors.ErrBlockChecksum) {
		s.checksumMisses++
		if s.checksumMisses >= maxChecksumMisses {
			s.retiredErr = fmt.Errorf("stripe %d: bucket=%q key=%q: retired after %d checksum misses (last: %v)", idx, s.bucketName, s.key, s.checksumMisses, err)
			log.Warnf("%v", s.retiredErr)
			return s.retiredErr
		}
	}
	log.Warnf("stripe %d: shard rejected: bucket=%q key=%q: %v", idx, s.bucketName, s.key, err)
	return err
}

// Close releases any ranged read this shard's Reader currently has open -
// see closeShardSources in download.go.
func (s *formattedShardSource) Close() error {
	return s.reader.Close()
}

// stallGuardReader wraps one ranged read's ReadCloser with a single timer
// that cancels the underlying request's context if timeout passes with a
// Read actually in progress and producing nothing, instead of hanging the
// whole download. The timer runs only across a Read call - reset just
// before it starts, stopped the moment it returns - so time the consumer
// spends doing anything else (decoding another shard's stripe, waiting
// on a slower sibling read) is never counted as a stall on this one.
// cancel aborts the context passed to OpenReader, so a stalled Read
// actually returns - as a read error on that shard - rather than leaking
// the goroutine the backend's SDK is blocked in forever. Read runs
// directly against the caller's buffer: no per-read goroutine or scratch
// allocation.
type stallGuardReader struct {
	rc      io.ReadCloser
	cancel  context.CancelFunc
	timeout time.Duration
	timer   *time.Timer
}

func newStallGuardReader(rc io.ReadCloser, cancel context.CancelFunc, timeout time.Duration) *stallGuardReader {
	timer := time.AfterFunc(timeout, cancel)
	timer.Stop()
	return &stallGuardReader{
		rc:      rc,
		cancel:  cancel,
		timeout: timeout,
		timer:   timer,
	}
}

func (g *stallGuardReader) Read(p []byte) (int, error) {
	g.timer.Reset(g.timeout)
	n, err := g.rc.Read(p)
	g.timer.Stop()
	return n, err
}

func (g *stallGuardReader) Close() error {
	g.timer.Stop()
	g.cancel()
	return g.rc.Close()
}
