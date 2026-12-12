// Package service provides the core business logic for the erasure coding
// object storage system. This file implements the version-2 streaming
// download path: per segment, open the data shards (spares on error),
// stripe-decode straight into the destination, then verify the whole
// object's SHA-256.
package service

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/striping"
)

// DownloadV2Params carries the knobs for the version-2 streaming download
// path.
type DownloadV2Params struct {
	ParallelSegments int

	// BucketFailureLimit is how many read failures from one bucket a
	// single download tolerates before treating that bucket as down for
	// the rest of the download (see bucketFailureTracker). <= 0 means
	// defaultBucketFailureLimit.
	BucketFailureLimit int
}

// defaultBucketFailureLimit is used when DownloadV2Params.BucketFailureLimit
// is left at its zero value.
const defaultBucketFailureLimit = 3

// downloadFileV2 downloads a version-2 object. When dest also implements
// io.ReaderAt (true for a real output file), segments decode directly into
// dest at their own offset via io.WriterAt, run up to ParallelSegments at
// once, and the whole object's SHA-256 is verified by re-reading the
// completed output once. Otherwise (for example stdout), segments still
// decode up to ParallelSegments at once, but are written out to dest in
// order through a bounded reorder buffer, hashing as they are written.
func (s *FileService) downloadFileV2(ctx context.Context, dest io.Writer, meta domain.ObjectMetadata, p DownloadV2Params) error {
	if _, err := s.resolveStrategy(meta.PlacementStrategy); err != nil {
		return err
	}

	total := meta.DataShards + meta.ParityShards
	segCount := domain.SegmentCount(meta.OriginalSize, meta.SegmentSize)
	seed := placement.SeedFromUploadID(meta.UploadID)

	dec, err := striping.NewDecoder(meta.DataShards, meta.ParityShards, int(meta.BlockSize))
	if err != nil {
		return err
	}

	parallel := p.ParallelSegments
	if parallel < 1 {
		parallel = 1
	}
	if parallel > segCount {
		parallel = segCount
	}
	failureLimit := p.BucketFailureLimit
	if failureLimit < 1 {
		failureLimit = defaultBucketFailureLimit
	}
	tracker := newBucketFailureTracker(failureLimit)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	wa, hasWriterAt := dest.(io.WriterAt)
	ra, hasReaderAt := dest.(io.ReaderAt)

	var fileSHA string
	if hasWriterAt && hasReaderAt {
		if err := s.downloadSegmentsToWriterAt(ctx, wa, meta, dec, seed, total, segCount, parallel, tracker); err != nil {
			return err
		}
		h := sha256.New()
		if _, err := io.Copy(h, io.NewSectionReader(ra, 0, meta.OriginalSize)); err != nil {
			return fmt.Errorf("re-read output for hash verification: %w", err)
		}
		fileSHA = hex.EncodeToString(h.Sum(nil))
	} else {
		sha, err := s.downloadSegmentsOrdered(ctx, dest, meta, dec, seed, total, segCount, parallel, tracker)
		if err != nil {
			return err
		}
		fileSHA = sha
	}

	if fileSHA != meta.FileSHA256 {
		return fmt.Errorf("%w: got %s, want %s", zerrors.ErrObjectHashMismatch, fileSHA, meta.FileSHA256)
	}
	return nil
}

// bucketFailureTracker counts read failures per bucket within one download,
// shared (and safe for concurrent use) across that download's parallel
// segments. Once a bucket's failure count reaches the configured limit, it
// is treated as down: buildSegmentSources skips it immediately for every
// later segment instead of attempting another read.
type bucketFailureTracker struct {
	mu     sync.Mutex
	counts map[string]int
	limit  int
}

func newBucketFailureTracker(limit int) *bucketFailureTracker {
	return &bucketFailureTracker{counts: make(map[string]int), limit: limit}
}

func (t *bucketFailureTracker) isDown(bucketName string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.counts[bucketName] >= t.limit
}

func (t *bucketFailureTracker) recordFailure(bucketName string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.counts[bucketName]++
}

// failureNotes collects human-readable notes about a segment's shard
// resolution or read failures, so a segment that ultimately can't be
// rebuilt can name every bucket involved - not just the ones missing from
// the Placer registry, but also ones that failed to read despite being
// registered (see trackedShardSource). Safe for concurrent use, though in
// practice at most one goroutine (the segment's own DecodeSegment call)
// appends during normal operation.
type failureNotes struct {
	mu    sync.Mutex
	notes []string
}

func (n *failureNotes) add(note string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.notes = append(n.notes, note)
}

func (n *failureNotes) list() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]string(nil), n.notes...)
}

// trackedShardSource wraps a real BlockSource so a read failure counts
// toward its bucket's failure limit in tracker (see bucketFailureTracker)
// and is noted in notes, so the bucket can be named if the segment
// ultimately can't be rebuilt.
type trackedShardSource struct {
	inner      striping.BlockSource
	bucketName string
	tracker    *bucketFailureTracker
	notes      *failureNotes
}

func (t *trackedShardSource) ReadBlock(idx uint64, buf []byte) error {
	err := t.inner.ReadBlock(idx, buf)
	if err != nil {
		// A block checksum mismatch is data damage, not a bucket
		// failure - the read itself succeeded, the bytes it returned
		// didn't check out. Only count failures that mean the bucket
		// or shard was actually unreachable toward the limit.
		if !errors.Is(err, zerrors.ErrBlockChecksum) {
			t.tracker.recordFailure(t.bucketName)
		}
		t.notes.add(fmt.Sprintf("bucket %q: read failed: %v", t.bucketName, err))
	}
	return err
}

// Close forwards to inner's Close, if it has one - see closeShardSources.
func (t *trackedShardSource) Close() error {
	if c, ok := t.inner.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// missingShardSource always fails: it stands in for a shard whose bucket
// is not currently registered with the Placer, or whose bucket has already
// hit this download's failure limit (see bucketFailureTracker). The
// decoder treats it exactly like any other failed source (missing, spare
// substituted if one is available), rather than aborting the segment
// outright just because one bucket is gone.
type missingShardSource struct{ err error }

func (m missingShardSource) ReadBlock(_ uint64, _ []byte) error { return m.err }

// buildSegmentSources opens (lazily - no I/O happens here) the
// data_shards+parity_shards block sources for one segment, resolving each
// shard's bucket from meta alone (see resolveShardRepo - never the live
// Placer registry's current bucket list or configured strategy). A shard
// whose bucket is no longer registered, or that tracker has already
// marked down for this download, gets a missingShardSource instead of
// failing the whole segment; its bucket name and reason are noted in the
// returned unavailable list. A real source is wrapped so a later read
// failure both counts toward its bucket's failure limit in tracker and is
// noted in the returned *failureNotes - the caller should combine both
// lists if the segment ultimately can't be rebuilt (see wrapSegmentError).
func (s *FileService) buildSegmentSources(ctx context.Context, meta domain.ObjectMetadata, seed uint64, segIdx, total int, tracker *bucketFailureTracker) ([]striping.BlockSource, []string, *failureNotes) {
	length := domain.SegmentLength(meta.OriginalSize, meta.SegmentSize, segIdx)

	srcs := make([]striping.BlockSource, total)
	notes := &failureNotes{}
	var unavailable []string
	for shard := 0; shard < total; shard++ {
		bucketName, err := s.shardBucket(meta, seed, segIdx, shard)
		if err != nil {
			note := fmt.Sprintf("shard %d: %v", shard, err)
			unavailable = append(unavailable, note)
			srcs[shard] = missingShardSource{err: fmt.Errorf("%s", note)}
			continue
		}
		if tracker.isDown(bucketName) {
			note := fmt.Sprintf("shard %d: bucket %q: too many failures this download, treated as down", shard, bucketName)
			unavailable = append(unavailable, note)
			srcs[shard] = missingShardSource{err: fmt.Errorf("%s", note)}
			continue
		}
		repo, err := s.placer.GetRepositoryForBucket(bucketName)
		if err != nil {
			note := fmt.Sprintf("shard %d: bucket %q: %v", shard, bucketName, err)
			unavailable = append(unavailable, note)
			srcs[shard] = missingShardSource{err: fmt.Errorf("%s", note)}
			continue
		}
		key := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, segIdx, shard)
		want := shardHeader(meta.DataShards, meta.ParityShards, shard, uint32(meta.BlockSize), segIdx, meta.UploadID, length)
		inner := newShardSource(ctx, repo, bucketName, key, segIdx, want)
		srcs[shard] = &trackedShardSource{inner: inner, bucketName: bucketName, tracker: tracker, notes: notes}
	}
	return srcs, unavailable, notes
}

// wrapSegmentError adds the segment index and, if any shard's bucket was
// unavailable, names it - so "the segment couldn't be rebuilt" and "bucket
// X isn't configured any more" are never reported as an opaque stripe
// failure alone.
func wrapSegmentError(segIdx int, err error, unavailable []string) error {
	if len(unavailable) > 0 {
		return fmt.Errorf("segment %d: %w (unavailable: %s)", segIdx, err, strings.Join(unavailable, "; "))
	}
	return fmt.Errorf("segment %d: %w", segIdx, err)
}

// downloadSegmentsToWriterAt runs up to parallel segments at once, each
// decoding straight into dest at its own byte offset.
func (s *FileService) downloadSegmentsToWriterAt(ctx context.Context, dest io.WriterAt, meta domain.ObjectMetadata, dec *striping.Decoder, seed uint64, total, segCount, parallel int, tracker *bucketFailureTracker) error {
	sem := make(chan struct{}, parallel)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	for segIdx := 0; segIdx < segCount; segIdx++ {
		segIdx := segIdx
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			select {
			case <-cancelCtx.Done():
				mu.Lock()
				if firstErr == nil {
					firstErr = cancelCtx.Err()
				}
				mu.Unlock()
				return
			default:
			}

			length := domain.SegmentLength(meta.OriginalSize, meta.SegmentSize, segIdx)
			srcs, unavailable, notes := s.buildSegmentSources(cancelCtx, meta, seed, segIdx, total, tracker)

			offset := int64(segIdx) * meta.SegmentSize
			w := &offsetWriter{w: dest, off: offset}
			err := dec.DecodeSegment(srcs, w, length)
			closeShardSources(srcs)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = wrapSegmentError(segIdx, err, append(unavailable, notes.list()...))
					cancel()
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return firstErr
}

// downloadSegmentsOrdered runs up to parallel segments at once, decoding
// each into its own buffer, but writes completed segments out to dest in
// strict order, hashing as it writes. The reorder buffer holds at most
// `parallel` segments' decoded bytes at a time.
func (s *FileService) downloadSegmentsOrdered(ctx context.Context, dest io.Writer, meta domain.ObjectMetadata, dec *striping.Decoder, seed uint64, total, segCount, parallel int, tracker *bucketFailureTracker) (string, error) {
	type segmentResult struct {
		idx int
		buf *bytes.Buffer
		err error
	}

	sem := make(chan struct{}, parallel)
	resultsCh := make(chan segmentResult, segCount)
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	for segIdx := 0; segIdx < segCount; segIdx++ {
		segIdx := segIdx
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			select {
			case <-cancelCtx.Done():
				resultsCh <- segmentResult{idx: segIdx, err: cancelCtx.Err()}
				return
			default:
			}

			length := domain.SegmentLength(meta.OriginalSize, meta.SegmentSize, segIdx)
			srcs, unavailable, notes := s.buildSegmentSources(cancelCtx, meta, seed, segIdx, total, tracker)

			var buf bytes.Buffer
			err := dec.DecodeSegment(srcs, &buf, length)
			closeShardSources(srcs)
			if err != nil {
				resultsCh <- segmentResult{idx: segIdx, err: wrapSegmentError(segIdx, err, append(unavailable, notes.list()...))}
				return
			}
			resultsCh <- segmentResult{idx: segIdx, buf: &buf}
		}()
	}
	go func() {
		wg.Wait()
		close(resultsCh)
	}()

	h := sha256.New()
	pending := make(map[int]*bytes.Buffer, parallel)
	next := 0
	var firstErr error

	for r := range resultsCh {
		if r.err != nil {
			if firstErr == nil {
				firstErr = r.err
				cancel()
			}
			continue
		}
		pending[r.idx] = r.buf
		for firstErr == nil {
			buf, ok := pending[next]
			if !ok {
				break
			}
			if _, err := io.Copy(io.MultiWriter(dest, h), buf); err != nil {
				firstErr = fmt.Errorf("write segment %d: %w", next, err)
				cancel()
				break
			}
			delete(pending, next)
			next++
		}
	}

	if firstErr != nil {
		return "", firstErr
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// closeShardSources releases any resources held by sources built by
// buildSegmentSources. striping.BlockSource has no Close method (not every
// implementation needs one), so this closes whichever ones opt in via
// io.Closer - currently plainShardSource, which keeps a ranged read open
// across sequential ReadBlock calls (see shard_stream.go).
func closeShardSources(srcs []striping.BlockSource) {
	for _, src := range srcs {
		if c, ok := src.(io.Closer); ok {
			c.Close()
		}
	}
}

// offsetWriter is an io.Writer that writes sequentially into an
// io.WriterAt starting at a fixed offset, so DecodeSegment (which only
// knows io.Writer) can write a segment directly at its place in a larger
// destination.
type offsetWriter struct {
	w   io.WriterAt
	off int64
}

func (w *offsetWriter) Write(p []byte) (int, error) {
	n, err := w.w.WriteAt(p, w.off)
	w.off += int64(n)
	return n, err
}
