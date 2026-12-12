// Package service provides the core business logic for the erasure coding
// object storage system. This file implements the streaming download
// path: open the data shards (spares on error), stripe-decode straight
// into the destination while hashing, then verify the whole object's
// SHA-256.
package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"sync"

	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/striping"
)

// defaultBucketFailureLimit is how many read failures from one bucket a
// single download tolerates before treating that bucket as down for the
// rest of that download (see bucketFailureTracker). Fixed default, no
// flag.
const defaultBucketFailureLimit = 3

// DownloadFile downloads key, reconstructing it from its shards and
// writing the result to dest in order, exactly once, while hashing it;
// the whole object's SHA-256 is verified against the stored value before
// DownloadFile returns successfully.
func (s *FileService) DownloadFile(ctx context.Context, key string, dest io.Writer) error {
	prefix := filepath.Dir(key)
	fileName := filepath.Base(key)

	meta, err := s.metadataRepo.GetMetadata(ctx, prefix, fileName)
	if err != nil {
		return err
	}
	if meta.FormatVersion != domain.FormatVersion {
		return fmt.Errorf("%w: %d", zerrors.ErrUnsupportedFormatVersion, meta.FormatVersion)
	}
	if _, err := s.resolveStrategy(meta.PlacementStrategy); err != nil {
		return err
	}

	total := meta.DataShards + meta.ParityShards
	seed := placement.SeedFromUploadID(meta.UploadID)

	dec, err := striping.NewDecoder(meta.DataShards, meta.ParityShards, int(meta.BlockSize))
	if err != nil {
		return err
	}

	tracker := newBucketFailureTracker(defaultBucketFailureLimit)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	srcs, unavailable, notes := s.buildShardSources(ctx, meta, seed, total, tracker)
	defer closeShardSources(srcs)

	h := sha256.New()
	if err := dec.Decode(srcs, io.MultiWriter(dest, h), meta.OriginalSize); err != nil {
		return wrapObjectError(err, append(unavailable, notes.list()...))
	}

	fileSHA := hex.EncodeToString(h.Sum(nil))
	if fileSHA != meta.FileSHA256 {
		return fmt.Errorf("%w: got %s, want %s", zerrors.ErrObjectHashMismatch, fileSHA, meta.FileSHA256)
	}
	return nil
}

// bucketFailureTracker counts read failures per bucket within one
// download. Once a bucket's failure count reaches the configured limit,
// it is treated as down: buildShardSources skips it immediately for every
// shard still to be opened.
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

// failureNotes collects human-readable notes about this download's shard
// resolution or read failures, so a download that ultimately can't be
// rebuilt can name every bucket involved - not just the ones missing from
// the Placer registry, but also ones that failed to read despite being
// registered (see trackedShardSource). Safe for concurrent use.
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
// and is noted in notes, so the bucket can be named if the download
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
		// didn't check out. A cancellation caused by the download's own
		// shutdown (another bucket failing, or the caller's deadline)
		// isn't a failure of this bucket either. Only count failures
		// that mean the bucket or shard was actually unreachable.
		if !errors.Is(err, zerrors.ErrBlockChecksum) && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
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
// substituted if one is available), rather than aborting the download
// outright just because one bucket is gone.
type missingShardSource struct{ err error }

func (m missingShardSource) ReadBlock(_ uint64, _ []byte) error { return m.err }

// buildShardSources opens (lazily - no I/O happens here) the
// data_shards+parity_shards block sources for meta's object, resolving
// each shard's bucket from meta alone (see resolveShardRepo - never the
// live Placer registry's current bucket list or configured strategy). A
// shard whose bucket is no longer registered, or that tracker has already
// marked down for this download, gets a missingShardSource instead of
// failing the whole download; its bucket name and reason are noted in the
// returned unavailable list. A real source is wrapped so a later read
// failure both counts toward its bucket's failure limit in tracker and is
// noted in the returned *failureNotes - the caller should combine both
// lists if the download ultimately can't be rebuilt (see
// wrapObjectError).
func (s *FileService) buildShardSources(ctx context.Context, meta domain.ObjectMetadata, seed uint64, total int, tracker *bucketFailureTracker) ([]striping.BlockSource, []string, *failureNotes) {
	srcs := make([]striping.BlockSource, total)
	notes := &failureNotes{}
	var unavailable []string
	for shard := 0; shard < total; shard++ {
		bucketName, err := s.shardBucket(meta, seed, shard)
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
		key := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, shard)
		want := shardHeader(meta.DataShards, meta.ParityShards, shard, uint32(meta.BlockSize), meta.UploadID, meta.OriginalSize)
		inner := newShardSource(ctx, repo, bucketName, key, want)
		srcs[shard] = &trackedShardSource{inner: inner, bucketName: bucketName, tracker: tracker, notes: notes}
	}
	return srcs, unavailable, notes
}

// wrapObjectError names every bucket that was unavailable, if any, so
// "the object couldn't be rebuilt" and "bucket X isn't configured any
// more" are never reported as an opaque stripe failure alone.
func wrapObjectError(err error, unavailable []string) error {
	if len(unavailable) > 0 {
		return fmt.Errorf("%w (unavailable: %s)", err, strings.Join(unavailable, "; "))
	}
	return err
}

// closeShardSources releases any resources held by sources built by
// buildShardSources. striping.BlockSource has no Close method (not every
// implementation needs one), so this closes whichever ones opt in via
// io.Closer - currently trackedShardSource, which forwards to a shard
// source that keeps a ranged read open across sequential ReadBlock calls
// (see shard_stream.go).
func closeShardSources(srcs []striping.BlockSource) {
	for _, src := range srcs {
		if c, ok := src.(io.Closer); ok {
			c.Close()
		}
	}
}
