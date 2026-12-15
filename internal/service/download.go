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
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"

	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/striping"
)

// downloadBlockBufferBudget is the inclusive aggregate size limit, in
// bytes, for every shard-block buffer a download holds at once: (data
// shards + parity shards) * block size. Reconstruction reuses those
// same buffers (see striping.Decoder.Decode's backing slice) rather
// than allocating additional block-sized copies, so this is the whole
// budget, not a per-shard or per-stripe one. Fixed at 256 MiB,
// independent of the original file length or --memory-limit: it
// bounds the fixed per-download block-buffer footprint, not overall
// process memory, and does not apply to delete, which never
// allocates a download buffer.
const downloadBlockBufferBudget = 268435456

// validateDownloadBufferBudget rejects coding metadata whose aggregate
// shard-block buffer requirement - (dataShards + parityShards) *
// blockSize - would exceed downloadBlockBufferBudget. dataShards,
// parityShards and blockSize must already have passed
// validateShardBounds, bounding their product well within int64
// range; the comparison is still done by division rather than
// multiplication (a > b/c implies a*c > b for positive integers) so
// this never needs to compute, let alone allocate, the oversized
// total itself.
func validateDownloadBufferBudget(dataShards, parityShards int, blockSize int64) error {
	total := int64(dataShards) + int64(parityShards)
	if blockSize > downloadBlockBufferBudget/total {
		return fmt.Errorf("download block buffers would need %d shards x %d-byte blocks, exceeding the %d-byte (256 MiB) budget", total, blockSize, int64(downloadBlockBufferBudget))
	}
	return nil
}

// maxNotesPerBucket caps how many failure notes one bucket contributes to
// a download's final error, so a badly damaged shard or a bucket behind a
// lot of failing shards cannot blow up the error message; any notes
// beyond the cap are rolled up into one "N more" summary per bucket (see
// failureNotes.list).
const maxNotesPerBucket = 5

// ProgressTotal is optionally implemented by a DownloadFile progress
// sink to learn the total byte count once it's known, from the stored
// metadata's original size - letting a caller build its progress bar
// before the size is known (as cmd does, to avoid a separate metadata
// lookup) and still show a percentage rather than a bare byte count.
// *progressbar.ProgressBar satisfies this via ChangeMax64.
type ProgressTotal interface {
	ChangeMax64(total int64)
}

// DownloadFile downloads key, reconstructing it from its shards and
// writing the result to dest in order, exactly once, while hashing it;
// the whole object's SHA-256 is verified against the stored value before
// DownloadFile returns successfully. progress, if non-nil, receives every
// byte written to dest - one Write call per stripe, in order - so a
// caller can drive a single whole-file progress bar without this package
// depending on any particular progress-bar library; if progress also
// implements ProgressTotal, its total is set from the metadata this
// call just read (see ProgressTotal).
func (s *FileService) DownloadFile(ctx context.Context, key string, dest io.Writer, progress io.Writer) error {
	prefix, fileName := domain.SplitKey(key)

	meta, err := s.metadataRepo.GetMetadata(ctx, prefix, fileName)
	if err != nil {
		return err
	}
	if meta.FormatVersion != domain.FormatVersion {
		return fmt.Errorf("%w: %d", zerrors.ErrUnsupportedFormatVersion, meta.FormatVersion)
	}
	if err := validateShardBounds(meta.DataShards, meta.ParityShards, meta.BlockSize); err != nil {
		return fmt.Errorf("stored metadata: %w", err)
	}
	if meta.OriginalSize <= 0 {
		return fmt.Errorf("stored metadata: original size %d must be positive", meta.OriginalSize)
	}
	if err := validateDownloadBufferBudget(meta.DataShards, meta.ParityShards, meta.BlockSize); err != nil {
		return fmt.Errorf("stored metadata: %w", err)
	}
	if _, err := s.resolveStrategy(meta.PlacementStrategy); err != nil {
		return err
	}
	if pt, ok := progress.(ProgressTotal); ok {
		pt.ChangeMax64(meta.OriginalSize)
	}

	total := meta.DataShards + meta.ParityShards
	seed := placement.SeedFromUploadID(meta.UploadID)

	dec, err := striping.NewDecoder(meta.DataShards, meta.ParityShards, int(meta.BlockSize))
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	srcs, unavailable, notes := s.buildShardSources(ctx, meta, seed, total)
	defer closeShardSources(srcs)

	h := sha256.New()
	out := io.MultiWriter(dest, h)
	if progress != nil {
		out = io.MultiWriter(out, progress)
	}
	if err := dec.Decode(srcs, out, meta.OriginalSize); err != nil {
		// A cancelled caller looks exactly like every shard failing at
		// once (see formattedShardSource.ReadBlock, which stops retrying
		// once cancelled) - report the cancellation itself, not an
		// opaque "unrecoverable" wrapping a list of buckets that were
		// never really at fault.
		if cerr := ctx.Err(); cerr != nil {
			return cerr
		}
		return wrapObjectError(err, append(unavailable, notes.list()...))
	}

	fileSHA := hex.EncodeToString(h.Sum(nil))
	if fileSHA != meta.FileSHA256 {
		return fmt.Errorf("%w: got %s, want %s", zerrors.ErrObjectHashMismatch, fileSHA, meta.FileSHA256)
	}
	return nil
}

// failureNotes collects human-readable notes about this download's shard
// resolution or read failures, so a download that ultimately can't be
// rebuilt can name every bucket involved - not just the ones missing from
// the BucketRegistry, but also ones that failed to read despite being
// registered (see notingShardSource). Safe for concurrent use. Each
// bucket contributes at most maxNotesPerBucket notes; list appends a
// summary line for any bucket that exceeded that.
type failureNotes struct {
	mu     sync.Mutex
	notes  []string
	counts map[string]int
}

func (n *failureNotes) add(bucketName, note string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.counts == nil {
		n.counts = make(map[string]int)
	}
	n.counts[bucketName]++
	if n.counts[bucketName] <= maxNotesPerBucket {
		n.notes = append(n.notes, note)
	}
}

func (n *failureNotes) list() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := append([]string(nil), n.notes...)

	var suppressed []string
	for name, count := range n.counts {
		if count > maxNotesPerBucket {
			suppressed = append(suppressed, name)
		}
	}
	sort.Strings(suppressed)
	for _, name := range suppressed {
		out = append(out, fmt.Sprintf("bucket %q: %d more failures suppressed", name, n.counts[name]-maxNotesPerBucket))
	}
	return out
}

// notingShardSource wraps a real BlockSource so a read failure is noted in
// notes, so the bucket can be named if the download ultimately can't be
// rebuilt.
type notingShardSource struct {
	inner      striping.BlockSource
	bucketName string
	notes      *failureNotes
}

func (t *notingShardSource) ReadBlock(idx uint64, buf []byte) error {
	err := t.inner.ReadBlock(idx, buf)
	if err != nil {
		t.notes.add(t.bucketName, fmt.Sprintf("bucket %q: read failed: %v", t.bucketName, err))
	}
	return err
}

// Close forwards to inner's Close, if it has one - see closeShardSources.
func (t *notingShardSource) Close() error {
	if c, ok := t.inner.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// missingShardSource always fails: it stands in for a shard whose bucket
// is not currently registered with the Placer. The decoder treats it
// exactly like any other failed source (missing, spare substituted if one
// is available), rather than aborting the download outright just because
// one bucket is gone.
type missingShardSource struct{ err error }

func (m missingShardSource) ReadBlock(_ uint64, _ []byte) error { return m.err }

// buildShardSources opens (lazily - no I/O happens here) the
// data_shards+parity_shards block sources for meta's object, resolving
// each shard's bucket from meta alone (see resolveShardRepo - never the
// BucketRegistry's current bucket list or the currently configured
// strategy). A shard whose bucket is no longer registered gets a
// missingShardSource instead of failing the whole download; its bucket
// name and reason are noted in the returned unavailable list. A real
// source is wrapped so a later read failure is noted in the returned
// *failureNotes - the caller should combine both lists if the download
// ultimately can't be rebuilt (see wrapObjectError).
func (s *FileService) buildShardSources(ctx context.Context, meta domain.ObjectMetadata, seed uint64, total int) ([]striping.BlockSource, []string, *failureNotes) {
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
		repo, err := s.registry.GetRepositoryForBucket(bucketName)
		if err != nil {
			note := fmt.Sprintf("shard %d: bucket %q: %v", shard, bucketName, err)
			unavailable = append(unavailable, note)
			srcs[shard] = missingShardSource{err: fmt.Errorf("%s", note)}
			continue
		}
		key := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, shard)
		want := shardHeader(meta.DataShards, meta.ParityShards, shard, uint32(meta.BlockSize), meta.UploadID, meta.OriginalSize)
		inner, err := newShardSource(ctx, repo, bucketName, key, want)
		if err != nil {
			// want is built from meta's own fields, already validated by
			// DownloadFile's validateShardBounds call before this is ever
			// reached - this is unreachable in practice, not a
			// previously-untrusted input, but is still reported the same
			// way any other per-shard construction failure would be.
			note := fmt.Sprintf("shard %d: %v", shard, err)
			unavailable = append(unavailable, note)
			srcs[shard] = missingShardSource{err: fmt.Errorf("%s", note)}
			continue
		}
		srcs[shard] = &notingShardSource{inner: inner, bucketName: bucketName, notes: notes}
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
// io.Closer - currently notingShardSource, which forwards to a shard
// source that keeps a ranged read open across sequential ReadBlock calls
// (see shard_stream.go).
func closeShardSources(srcs []striping.BlockSource) {
	for _, src := range srcs {
		if c, ok := src.(io.Closer); ok {
			c.Close()
		}
	}
}
