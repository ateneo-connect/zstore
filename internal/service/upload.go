// Package service provides the core business logic for the erasure coding
// object storage system. This file implements the streaming upload path:
// placement, encoding straight into upload streams, whole-object hashing,
// and metadata.
//
// The encoder reads directly from the source file and writes directly into
// io.Pipes feeding Upload(ctx, key, reader): this package never buffers
// more than one stripe per shard itself, though the S3 uploader behind
// Upload holds up to (concurrency+1) x part size (5 MiB) more per shard.
package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/shardobjectformat"
	"github.com/zzenonn/zstore/internal/striping"
)

// uploadRetryLimit is the maximum number of attempts (the first try plus
// retries) for the whole upload before it fails. Fixed default, no flag.
const uploadRetryLimit = 3

// cleanupTimeout bounds the asynchronous best-effort cleanup goroutine
// started when an upload attempt fails. Fixed default, no flag.
const cleanupTimeout = 60 * time.Second

// uploadRetryBackoff is the delay before retry attempt n (n=2 is the first
// retry, after the initial attempt 1): 1s before the second attempt, 2s
// before the third - fixed, not a flag. Exponential rather than a fixed
// short delay so a short bucket outage has a real chance to clear between
// attempts instead of exhausting all of them almost at once. A package
// variable, not a constant, so tests in this package can replace it and
// avoid actually sleeping for seconds.
var uploadRetryBackoff = func(attempt int) time.Duration {
	switch attempt {
	case 2:
		return 1 * time.Second
	default:
		return 2 * time.Second
	}
}

// maxShardCount is the largest data_shards or parity_shards value (and
// the largest data_shards+parity_shards total) the shard object header
// can represent: DataShards, ParityShards and ShardIndex are each one
// byte (see shardobjectformat.Header), so a shard index runs 0..255 and
// a total above 256 shards would alias two different shards onto the
// same stored index. maxBlockSize mirrors the header's 4-byte BlockSize
// field.
const (
	maxShardCount = 255
	maxBlockSize  = int64(math.MaxUint32)
)

// validateShardBounds rejects a shard configuration (upload parameters,
// or stored metadata about to be read) that the shard object header
// cannot represent without silently truncating, wrapping, or aliasing
// two shards onto the same stored index: see maxShardCount and
// maxBlockSize. Each count is checked individually - including its
// lower bound - before dataShards and parityShards are ever summed or
// narrowed to the header's one-byte fields, so a corrupt or malicious
// zero, negative, or overflow-prone count cannot silently produce a
// different, validly-shaped value by chance. Called on the upload,
// download, and delete paths. It does not bound the memory NewDecoder
// or reedsolomon.New then allocate - at the limits here (256 shards, 4
// GiB blocks) that is still on the order of 1 TiB; download imposes no
// fixed cap on that block-buffer memory, so an operator who needs one
// sets the optional --memory-limit soft runtime target instead.
func validateShardBounds(dataShards, parityShards int, blockSize int64) error {
	if dataShards < 1 || dataShards > maxShardCount {
		return fmt.Errorf("data shards %d must be between 1 and %d", dataShards, maxShardCount)
	}
	if parityShards < 1 || parityShards > maxShardCount {
		return fmt.Errorf("parity shards %d must be between 1 and %d", parityShards, maxShardCount)
	}
	if dataShards+parityShards > maxShardCount+1 {
		return fmt.Errorf("data shards + parity shards (%d) exceeds the maximum of %d", dataShards+parityShards, maxShardCount+1)
	}
	if blockSize < 1 || blockSize > maxBlockSize {
		return fmt.Errorf("block size %d must be between 1 and %d", blockSize, maxBlockSize)
	}
	return nil
}

// validateObjectKey rejects a key domain.SplitKey would turn into a
// nonsensical prefix/fileName pair: one that is empty once cleaned, or
// whose cleaned final path element is ".", ".." or "/" - a root-only or
// directory-only key with nothing left to name. It cleans with the same
// path.Clean domain.SplitKey itself uses, so this validates exactly the
// key that will be decomposed and stored. A key whose cleaned form
// simply collapses a doubled slash (e.g. "a//b" -> "a/b") is left alone:
// that is an alias for the clean key, not an invalid one. A key ending
// in "." or ".." that still resolves to a nonempty basename (e.g.
// "a/." -> prefix ".", fileName "a") is also left alone: see
// domain.SplitKey and the "Dot-ending aliases" scenario.
func validateObjectKey(key string) error {
	cleaned := path.Clean(key)
	if cleaned == "" {
		return fmt.Errorf("%w: %q", zerrors.ErrInvalidObjectKey, key)
	}
	switch path.Base(cleaned) {
	case ".", "..", "/":
		return fmt.Errorf("%w: %q", zerrors.ErrInvalidObjectKey, key)
	}
	return nil
}

// framedShardSize returns the exact number of bytes upload emits for one
// shard object of this coding shape and original length, derived with
// shardobjectformat.ObjectSize on a representative header: header index
// and upload hash do not affect that size, so every data and parity
// shard of the same attempt shares this result. The caller propagates
// any error unwrapped (see shardobjectformat.ObjectSize), preserving its
// original ErrBadShardHeader classification.
func framedShardSize(dataShards, parityShards int, blockSize, length int64) (int64, error) {
	h := shardHeader(dataShards, parityShards, 0, uint32(blockSize), "", length)
	return shardobjectformat.ObjectSize(h)
}

// UploadParams carries the knobs for the streaming upload path.
type UploadParams struct {
	DataShards   int
	ParityShards int
	BlockSize    int64

	// Progress, if non-nil, receives every byte the encoder reads from
	// the source file - one Write call per chunk, in order - so a caller
	// can drive a single whole-file progress bar without this package
	// depending on any particular progress-bar library. The source file
	// is re-read from the start on each retry attempt (see
	// uploadRetryLimit); if Progress also implements Reset() (as
	// *progressbar.ProgressBar does), it is reset at the start of every
	// attempt so a retry's bytes are never counted on top of a previous
	// attempt's.
	Progress io.Writer
}

// UploadFile uploads f: f is Reed-Solomon striped straight into per-shard
// upload streams, and the whole object's SHA-256 is computed concurrently
// while reading. Metadata is written only after every shard is stored. On
// overwrite (an existing item at key), a new upload_id is used throughout;
// the old upload's shards are deleted only after the new metadata item has
// replaced the old one, so a failed overwrite always leaves a fully
// readable object behind.
//
// If any shard's write or upload fails, the rest of that attempt is
// cancelled at once (see upload) and its shards are deleted in a
// best-effort, detached background goroutine (see WaitForCleanup). The
// whole attempt - a fresh upload_id, so it never collides with the failed
// attempt's shard keys - is retried up to uploadRetryLimit times in total,
// with a backoff between attempts (uploadRetryBackoff). Only after every
// attempt has failed, or the caller's context is cancelled, does
// UploadFile give up and return the error; no metadata is written.
func (s *FileService) UploadFile(ctx context.Context, key string, f *os.File, p UploadParams) error {
	if p.DataShards <= 0 || p.ParityShards <= 0 {
		return fmt.Errorf("invalid shard configuration: %d data, %d parity", p.DataShards, p.ParityShards)
	}
	if p.BlockSize <= 0 {
		return fmt.Errorf("block size must be positive")
	}
	if err := validateShardBounds(p.DataShards, p.ParityShards, p.BlockSize); err != nil {
		return fmt.Errorf("invalid shard configuration: %w", err)
	}
	if len(s.unavailableBuckets) > 0 {
		return fmt.Errorf("%w: %s", zerrors.ErrBucketUnavailable, strings.Join(s.unavailableBuckets, ", "))
	}
	if err := validateObjectKey(key); err != nil {
		return err
	}

	prefix, fileName := domain.SplitKey(key)

	stat, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat source file: %w", err)
	}
	if !stat.Mode().IsRegular() {
		return zerrors.ErrNotRegularFile
	}
	size := stat.Size()
	if size == 0 {
		return zerrors.ErrEmptyFile
	}

	// Checked before any hash worker, encoder construction, metadata
	// read, or the attempt loop starts: a framed size that cannot be
	// represented must fail here, not partway into a retry or transfer.
	shardSize, err := framedShardSize(p.DataShards, p.ParityShards, p.BlockSize, size)
	if err != nil {
		return err
	}

	// Read the existing metadata, if any, so a successful upload can clean
	// up the previous upload's shards afterward. Any error other than "no
	// such item" fails the upload outright - a transient read error here
	// must not silently skip the overwrite-cleanup step.
	var prevMeta *domain.ObjectMetadata
	existing, err := s.metadataRepo.GetMetadata(ctx, prefix, fileName)
	switch {
	case err == nil:
		m := existing
		prevMeta = &m
	case errors.Is(err, zerrors.ErrMetadataNotFound):
		// No previous object at this key.
	default:
		return fmt.Errorf("check existing metadata: %w", err)
	}

	buckets, err := s.bucketSnapshot()
	if err != nil {
		return err
	}
	bucketNames := bucketNamesFromRefs(buckets)
	if len(bucketNames) == 0 {
		return zerrors.ErrNoBucketsConfigured
	}

	enc, err := striping.NewEncoder(p.DataShards, p.ParityShards, int(p.BlockSize))
	if err != nil {
		return err
	}
	total := p.DataShards + p.ParityShards

	// The file's content never changes between attempts, so its hash is
	// computed exactly once, concurrently with the first (and any later)
	// attempt, rather than redone per attempt - though the file itself is
	// still read in full by this goroutine and separately by the encoder
	// on every attempt (a TeeReader on the first attempt could halve
	// local I/O; not done here). hashCtx bounds
	// how long this goroutine keeps reading: cancelling it stops the copy
	// within one chunk (see ctxReader) instead of letting it read the
	// rest of the file in the background after the upload has already
	// failed. The deferred wait guarantees the goroutine has actually
	// stopped before UploadFile returns, on every return path.
	hashCtx, cancelHash := context.WithCancel(ctx)
	hashDone := make(chan struct{})
	var fileSHA string
	var hashErr error
	go func() {
		defer close(hashDone)
		h := sha256.New()
		src := &ctxReader{ctx: hashCtx, r: io.NewSectionReader(f, 0, size)}
		if _, err := io.Copy(h, src); err != nil {
			hashErr = err
			return
		}
		fileSHA = hex.EncodeToString(h.Sum(nil))
	}()
	defer func() {
		cancelHash()
		<-hashDone
	}()

	var uploadID string
	var seed uint64
	var attemptErr error
	attemptsMade := 0
	for attempt := 1; attempt <= uploadRetryLimit; attempt++ {
		if attempt > 1 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(uploadRetryBackoff(attempt)):
			}
		}

		uploadID, err = generateUploadID()
		if err != nil {
			return fmt.Errorf("generate upload id: %w", err)
		}
		seed = placement.SeedFromUploadID(uploadID)

		if resetter, ok := p.Progress.(interface{ Reset() }); ok {
			resetter.Reset()
		}

		m := uploadMeta{
			prefix: prefix, fileName: fileName, uploadID: uploadID,
			seed: seed, bucketNames: bucketNames, file: f,
			length:       size,
			dataShards:   p.DataShards,
			parityShards: p.ParityShards,
			blockSize:    p.BlockSize,
			shardSize:    shardSize,
			encoder:      enc,
			progress:     p.Progress,
		}
		attemptErr = s.upload(ctx, m)
		attemptsMade = attempt
		if attemptErr == nil {
			break
		}
		log.Debugf("upload attempt %d/%d failed: %v", attempt, uploadRetryLimit, attemptErr)

		// A non-transient error (access denied, no such bucket, an
		// invalid request, too many parts, or the caller's own
		// cancellation) can never succeed on retry, so this is the
		// final attempt regardless of how many are left.
		final := attempt == uploadRetryLimit || !isRetryableUploadError(ctx, attemptErr)
		if !final {
			// This attempt will be retried: clean up its shards
			// synchronously, within the backoff wait, so a success on a
			// later attempt never leaves them behind under an upload_id
			// nothing references.
			s.cleanupFailedUploadNow(ctx, prefix, fileName, uploadID, seed, bucketNames, total)
			continue
		}
		// The final attempt: report the error now and clean up in the
		// background, as before - the caller waits for it via
		// WaitForCleanup.
		s.cleanupFailedUpload(prefix, fileName, uploadID, seed, bucketNames, total)
		break
	}
	if attemptErr != nil {
		if !isRetryableUploadError(ctx, attemptErr) {
			return fmt.Errorf("upload failed (non-transient error, not retried): %w", attemptErr)
		}
		return fmt.Errorf("upload failed after %d attempt(s): %w", attemptsMade, attemptErr)
	}

	<-hashDone
	if hashErr != nil {
		s.cleanupFailedUpload(prefix, fileName, uploadID, seed, bucketNames, total)
		return fmt.Errorf("compute file hash: %w", hashErr)
	}

	meta := domain.ObjectMetadata{
		Prefix:            prefix,
		FileName:          fileName,
		FormatVersion:     domain.FormatVersion,
		UploadID:          uploadID,
		OriginalSize:      size,
		FileSHA256:        fileSHA,
		ParityShards:      p.ParityShards,
		DataShards:        p.DataShards,
		BlockSize:         p.BlockSize,
		Buckets:           buckets,
		PlacementStrategy: s.strategyName,
	}
	if _, err := s.metadataRepo.CreateMetadata(ctx, meta); err != nil {
		s.cleanupFailedUpload(prefix, fileName, uploadID, seed, bucketNames, total)
		return fmt.Errorf("store metadata: %w", err)
	}

	if prevMeta != nil && prevMeta.UploadID != "" && prevMeta.UploadID != uploadID {
		s.deletePreviousShards(ctx, *prevMeta)
	}
	return nil
}

// generateUploadID mints a unique id for one upload attempt. Shard keys and
// placement are derived from it (see domain.ShardKey and
// placement.SeedFromUploadID).
func generateUploadID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// bucketSnapshot returns the currently registered buckets, in the same
// stable (sorted-by-name) order placement.Placer.ComputePlacement is given
// them, as a recorded snapshot in the metadata item.
func (s *FileService) bucketSnapshot() ([]domain.BucketRef, error) {
	names := s.sortedBucketNames()
	refs := make([]domain.BucketRef, 0, len(names))
	for _, name := range names {
		repo, err := s.registry.GetRepositoryForBucket(name)
		if err != nil {
			return nil, err
		}
		refs = append(refs, domain.BucketRef{StorageType: repo.GetStorageType(), BucketName: name})
	}
	return refs, nil
}

func (s *FileService) sortedBucketNames() []string {
	names := append([]string(nil), s.registry.ListBuckets()...)
	sort.Strings(names)
	return names
}

// bucketNamesFromRefs extracts the bucket names from refs, in order,
// discarding the storage-type information ComputePlacement doesn't need.
func bucketNamesFromRefs(refs []domain.BucketRef) []string {
	names := make([]string, len(refs))
	for i, r := range refs {
		names[i] = r.BucketName
	}
	return names
}

// resolveStrategy returns the placement.Placer that computes placement the
// way the named strategy would, caching one instance per name:
// ComputePlacement is pure (see the Placer.ComputePlacement contract), so a
// single instance can answer placement questions for any object that named
// this strategy, regardless of which Placer is actually configured or
// which buckets are registered on it. An empty or unknown name is a clear
// error (errors.ErrUnknownPlacementStrategy, via placement.New).
func (s *FileService) resolveStrategy(name string) (placement.Placer, error) {
	if v, ok := s.strategyCache.Load(name); ok {
		return v.(placement.Placer), nil
	}
	p, err := placement.New(name)
	if err != nil {
		return nil, err
	}
	s.strategyCache.Store(name, p)
	return p, nil
}

// shardBucket resolves the bucket name for one shard of meta, using meta's
// own recorded strategy and bucket list - never the BucketRegistry's
// currently registered buckets or the currently configured strategy. meta
// is a snapshot taken at upload time: downloads and deletes must resolve
// the same bucket for the same shard today, yesterday, or next year,
// regardless of configuration changes since upload.
func (s *FileService) shardBucket(meta domain.ObjectMetadata, seed uint64, shard int) (string, error) {
	strat, err := s.resolveStrategy(meta.PlacementStrategy)
	if err != nil {
		return "", err
	}
	if len(meta.Buckets) == 0 {
		return "", fmt.Errorf("object metadata has no recorded buckets")
	}
	return strat.ComputePlacement(bucketNamesFromRefs(meta.Buckets), seed, shard), nil
}

// ctxReader wraps r so a Read call fails once ctx is done, bounding how
// much more a caller like io.Copy reads from r after cancellation to at
// most one in-flight chunk.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c *ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// uploadMeta carries the parameters one upload attempt's encode/upload
// pass needs, gathered in one place so upload doesn't take a long,
// error-prone positional argument list. UploadFile builds a fresh one
// for each attempt.
type uploadMeta struct {
	prefix, fileName, uploadID string
	seed                       uint64
	bucketNames                []string
	file                       *os.File
	length                     int64
	dataShards, parityShards   int
	blockSize                  int64
	// shardSize is the exact framed byte count every shard of this
	// attempt emits (see framedShardSize), carried unchanged across
	// retries since the source file's content never changes between
	// attempts.
	shardSize int64
	encoder   *striping.Encoder
	progress  io.Writer
}

// upload encodes and uploads every shard of one attempt: data_shards+
// parity_shards pipes feed Encode's output straight into Upload calls. If
// any shard's header write or Upload call fails, a derived context is
// cancelled so every other shard's in-flight Upload call aborts too; the
// next write to any shard's pipe then fails, which stops Encode at once
// instead of letting it read and encode the rest of the file for shards
// that are still healthy. Nothing here discards a block to paper over a
// different shard's failure - UploadFile retries the whole attempt instead
// (see uploadRetryLimit).
//
// The attempt's outcome is always firstErr, set the moment any goroutine
// or the encode pass itself first fails. A write error (the pipe side)
// always reaches firstErr via Encode's return (WriteBlock or Close
// failing) regardless of what the backend's Upload call does with it.
// But this depends on Upload itself faithfully reporting a failure
// whenever the object was not actually written - a backend that reports
// success after silently discarding a late error (as the GCS repository
// once did; see its Upload) defeats this the same way a corrupted write
// never could.
//
// On every return path, every pipe opened so far is closed and every
// already-started shard upload goroutine is waited for, so an early
// return (for example a bucket lookup failing partway through opening
// shards) never leaks a goroutine blocked on an unclosed pipe.
// warnIfBucketLossUnrecoverable logs one warning if this attempt's
// actual placement - computed the same way upload is about to place
// every shard, so this holds for any placement strategy, not just
// round robin - would put more than parityShards of the object's
// shards in any single bucket: losing that one bucket would then lose
// the object outright, which is exactly the failure striping is meant
// to survive. Upload proceeds regardless; this only informs.
func warnIfBucketLossUnrecoverable(strat placement.Placer, bucketNames []string, seed uint64, dataShards, parityShards int) {
	total := dataShards + parityShards
	counts := make(map[string]int, len(bucketNames))
	maxCount := 0
	for i := 0; i < total; i++ {
		bucketName := strat.ComputePlacement(bucketNames, seed, i)
		counts[bucketName]++
		if counts[bucketName] > maxCount {
			maxCount = counts[bucketName]
		}
	}
	if maxCount > parityShards {
		log.Warnf("%d+%d shards over %d bucket(s): losing one bucket loses the object", dataShards, parityShards, len(bucketNames))
	}
}

func (s *FileService) upload(ctx context.Context, m uploadMeta) error {
	total := m.dataShards + m.parityShards

	uploadCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	pws := make([]*io.PipeWriter, total)
	bucketNames := make([]string, total)
	dst := make([]striping.BlockWriter, total)
	var wg sync.WaitGroup

	var mu sync.Mutex
	var firstErr error
	fail := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if firstErr == nil {
			firstErr = err
			cancel()
			return
		}
		// A closed-pipe error only ever means some other shard's failure
		// already unblocked a Write on this one - never let it displace a
		// real cause that is still in flight from another goroutine.
		if errors.Is(firstErr, io.ErrClosedPipe) && !errors.Is(err, io.ErrClosedPipe) {
			firstErr = err
		}
	}
	getErr := func() error {
		mu.Lock()
		defer mu.Unlock()
		return firstErr
	}

	opened := 0
	closePipes := func() {
		werr := getErr()
		for i := 0; i < opened; i++ {
			if werr != nil {
				pws[i].CloseWithError(werr)
			} else {
				pws[i].Close()
			}
		}
		wg.Wait()
	}

	strat, err := s.resolveStrategy(s.strategyName)
	if err != nil {
		return fmt.Errorf("resolve placement strategy %q: %w", s.strategyName, err)
	}
	warnIfBucketLossUnrecoverable(strat, m.bucketNames, m.seed, m.dataShards, m.parityShards)

	for i := 0; i < total; i++ {
		bucketName := strat.ComputePlacement(m.bucketNames, m.seed, i)
		repo, err := s.registry.GetRepositoryForBucket(bucketName)
		if err != nil {
			fail(fmt.Errorf("shard %d: bucket %q: %w", i, bucketName, err))
			break
		}
		bucketNames[i] = bucketName

		key := domain.ShardKey(m.prefix, m.fileName, m.uploadID, i)
		pr, pw := io.Pipe()
		pws[i] = pw
		opened++

		// Start the shard's upload (reading from pr) before constructing
		// its Writer below: shardobjectformat.NewWriter writes the
		// header to pw immediately, and io.Pipe's Write blocks until
		// something reads - with no reader running yet, that write would
		// deadlock this loop.
		wg.Add(1)
		go func(i int, key string, repo objectstore.ObjectRepository, pr *io.PipeReader) {
			defer wg.Done()
			size := m.shardSize
			_, err := repo.Upload(uploadCtx, key, pr, objectstore.UploadOptions{Size: &size})
			if err != nil {
				// Record the cause before closing the pipe: closing first
				// would let the encoder's blocked Write see io.ErrClosedPipe
				// and report that instead of the real failure (see fail's
				// own io.ErrClosedPipe guard for the reverse race).
				werr := fmt.Errorf("shard %d: bucket %q: %w", i, bucketNames[i], err)
				fail(werr)
				pr.CloseWithError(werr)
				return
			}
			pr.Close()
		}(i, key, repo, pr)

		header := shardHeader(m.dataShards, m.parityShards, i, uint32(m.blockSize), m.uploadID, m.length)
		sw, err := newShardWriter(pw, header)
		if err != nil {
			fail(fmt.Errorf("shard %d: write header: %w", i, err))
			break
		}
		dst[i] = sw
	}

	if getErr() == nil {
		var src io.Reader = io.NewSectionReader(m.file, 0, m.length)
		if m.progress != nil {
			src = io.TeeReader(src, m.progress)
		}
		if err := m.encoder.Encode(src, m.length, dst); err != nil {
			fail(fmt.Errorf("encode: %w", err))
		}
	}
	closePipes()

	return getErr()
}

// cleanupFailedUpload best-effort deletes every shard key a failed upload
// may have written, in a detached goroutine with its own time-limited
// context: UploadFile has already returned the upload's error by the
// time this runs. It is tracked on s.cleanupWG so WaitForCleanup can wait
// for it. Shard keys are deterministic from prefix, fileName, uploadID and
// shard, so every shard the upload could have started is deleted; a shard
// that was never written is simply a not-found delete, which is not
// treated as a failure.
func (s *FileService) cleanupFailedUpload(prefix, fileName, uploadID string, seed uint64, bucketNames []string, total int) {
	s.cleanupWG.Add(1)
	go func() {
		defer s.cleanupWG.Done()

		ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
		defer cancel()
		s.deleteUploadAttemptShards(ctx, prefix, fileName, uploadID, seed, bucketNames, total)
	}()
}

// cleanupFailedUploadNow deletes a failed attempt's shards synchronously,
// bounded by cleanupTimeout, before UploadFile's retry loop starts the
// next attempt. Unlike cleanupFailedUpload, this blocks the caller: it is
// only for an attempt that is about to be retried, not the final failure.
// It runs on context.WithoutCancel(ctx): if the caller cancels while this
// is in flight, the cleanup still runs to completion (bounded by
// cleanupTimeout) rather than aborting and leaving the failed attempt's
// shards behind with nothing left to clean them up, since the retry loop
// gives up (returning ctx.Err()) without scheduling the usual background
// cleanup in that case.
func (s *FileService) cleanupFailedUploadNow(ctx context.Context, prefix, fileName, uploadID string, seed uint64, bucketNames []string, total int) {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	s.deleteUploadAttemptShards(cctx, prefix, fileName, uploadID, seed, bucketNames, total)
}

// deleteUploadAttemptShards best-effort deletes every shard key a failed
// upload attempt may have written. Shard keys are deterministic from
// prefix, fileName, uploadID and shard, so every shard the attempt could
// have started is deleted; a shard that was never written is simply a
// not-found delete, which is not treated as a failure.
func (s *FileService) deleteUploadAttemptShards(ctx context.Context, prefix, fileName, uploadID string, seed uint64, bucketNames []string, total int) {
	strat, err := s.resolveStrategy(s.strategyName)
	if err != nil {
		log.Warnf("cleanup of failed upload %s: resolve placement strategy %q: %v", uploadID, s.strategyName, err)
		return
	}

	for shard := 0; shard < total; shard++ {
		bucketName := strat.ComputePlacement(bucketNames, seed, shard)
		repo, err := s.registry.GetRepositoryForBucket(bucketName)
		if err != nil {
			log.Warnf("cleanup of failed upload %s shard %d: bucket %q unavailable: %v", uploadID, shard, bucketName, err)
			continue
		}
		key := domain.ShardKey(prefix, fileName, uploadID, shard)
		if err := repo.Delete(ctx, key); err != nil && !objectstore.IsNotFound(err) {
			log.Warnf("cleanup of failed upload %s: failed to delete %s (bucket %s): %v", uploadID, key, bucketName, err)
			continue
		}
		log.Debugf("cleanup of failed upload %s: deleted %s (bucket %s)", uploadID, key, bucketName)
	}
}

// deleteShards deletes every shard of an object (or, for
// deletePreviousShards's overwrite-cleanup use, of one superseded
// upload's full shard set), computing placement the same way upload and
// download do. A bucket that fails to delete from is recorded and named
// in the returned error, but every other shard - including other shards
// destined for the same failing bucket - is still attempted; a not-found
// delete is not treated as a failure. An unknown stored placement
// strategy fails before anything is deleted.
func (s *FileService) deleteShards(ctx context.Context, meta domain.ObjectMetadata) error {
	if _, err := s.resolveStrategy(meta.PlacementStrategy); err != nil {
		return err
	}

	total := meta.DataShards + meta.ParityShards
	seed := placement.SeedFromUploadID(meta.UploadID)

	failedBuckets := make(map[string]bool)
	for shard := 0; shard < total; shard++ {
		repo, bucketName, err := s.resolveShardRepo(meta, seed, shard)
		if err != nil || repo == nil {
			log.Warnf("delete %s shard %d: bucket %q unavailable: %v", meta.UploadID, shard, bucketName, err)
			failedBuckets[bucketName] = true
			continue
		}
		key := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, shard)
		if err := repo.Delete(ctx, key); err != nil && !objectstore.IsNotFound(err) {
			log.Warnf("delete %s shard %d failed: %v", meta.UploadID, shard, err)
			failedBuckets[bucketName] = true
		}
	}

	if len(failedBuckets) == 0 {
		return nil
	}
	names := make([]string, 0, len(failedBuckets))
	for name := range failedBuckets {
		names = append(names, name)
	}
	sort.Strings(names)
	return fmt.Errorf("failed to delete all shards from bucket(s): %s", strings.Join(names, ", "))
}

// deletePreviousShards best-effort deletes every shard of a previous
// upload after a successful overwrite - the overwrite itself has already
// succeeded by the time this runs, so any failure here is logged, not
// surfaced to the caller.
func (s *FileService) deletePreviousShards(ctx context.Context, meta domain.ObjectMetadata) {
	if err := s.deleteShards(ctx, meta); err != nil {
		log.Warnf("cleanup of previous upload %s: %v", meta.UploadID, err)
	}
}

// resolveShardRepo resolves the repository for one shard purely from meta
// (shardBucket: meta's own recorded strategy and bucket list), then looks
// that bucket name up in the live BucketRegistry. It never asks the live
// Placer to compute placement itself: that would derive placement from
// whatever strategy and buckets happen to be configured right now, which
// silently changes if the configuration has changed since upload (see
// shardBucket's doc comment). The returned bucket name is always set when
// shardBucket succeeds, even if the registry lookup then fails, so
// callers can name the missing bucket in their own error/log output.
func (s *FileService) resolveShardRepo(meta domain.ObjectMetadata, seed uint64, shard int) (objectstore.ObjectRepository, string, error) {
	bucketName, err := s.shardBucket(meta, seed, shard)
	if err != nil {
		return nil, "", err
	}
	repo, err := s.registry.GetRepositoryForBucket(bucketName)
	return repo, bucketName, err
}
