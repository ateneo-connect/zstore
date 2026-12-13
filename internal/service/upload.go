// Package service provides the core business logic for the erasure coding
// object storage system. This file implements the streaming upload path:
// placement, encoding straight into upload streams, whole-object hashing,
// and metadata.
//
// This path never buffers more than one stripe per shard: the encoder reads
// directly from the source file and writes directly into io.Pipes feeding
// Upload(ctx, key, reader, quiet).
package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/striping"
)

// shardRetryLimit is the maximum number of attempts (the first try plus
// retries) for one shard's upload before the whole upload fails. Fixed
// default, no flag.
const shardRetryLimit = 3

// cleanupTimeout bounds the asynchronous best-effort cleanup goroutine
// started when an upload fails. Fixed default, no flag.
const cleanupTimeout = 60 * time.Second

// shardRetryBackoff is the delay before retry attempt n (n=2 is the first
// retry, after the initial attempt 1): 1s before the second attempt, 2s
// before the third - fixed, not a flag. Exponential rather than the
// previous 50ms/100ms so a short bucket outage has a real chance to clear
// between attempts instead of exhausting all of them almost at once. A
// package variable, not a constant, so tests in this package can replace
// it and avoid actually sleeping for seconds.
var shardRetryBackoff = func(attempt int) time.Duration {
	switch attempt {
	case 2:
		return 1 * time.Second
	default:
		return 2 * time.Second
	}
}

// UploadParams carries the knobs for the streaming upload path.
type UploadParams struct {
	DataShards   int
	ParityShards int
	BlockSize    int64
}

// UploadFile uploads f: f is Reed-Solomon striped straight into per-shard
// upload streams, and the whole object's SHA-256 is computed concurrently
// while reading. Metadata is written only after
// every shard is stored. On overwrite (an existing item at key), a new
// upload_id is used throughout; the old upload's shards are deleted only
// after the new metadata item has replaced the old one, so a failed
// overwrite always leaves a fully readable object behind.
//
// If any shard cannot be written (after shardRetryLimit attempts), the
// rest of the upload is cancelled, no metadata is written, and shards
// already written for this upload are deleted in a best-effort, detached
// background goroutine - UploadFile returns the error without waiting
// for that cleanup to finish; see WaitForCleanup.
func (s *FileService) UploadFile(ctx context.Context, key string, f *os.File, p UploadParams) error {
	if p.DataShards <= 0 || p.ParityShards <= 0 {
		return fmt.Errorf("invalid shard configuration: %d data, %d parity", p.DataShards, p.ParityShards)
	}
	if p.BlockSize <= 0 {
		return fmt.Errorf("block size must be positive")
	}

	prefix := filepath.Dir(key)
	fileName := filepath.Base(key)

	stat, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat source file: %w", err)
	}
	size := stat.Size()
	if size == 0 {
		return zerrors.ErrEmptyFile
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

	uploadID, err := generateUploadID()
	if err != nil {
		return fmt.Errorf("generate upload id: %w", err)
	}
	seed := placement.SeedFromUploadID(uploadID)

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

	uploadCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	hashCh := make(chan string, 1)
	hashErrCh := make(chan error, 1)
	go func() {
		h := sha256.New()
		if _, err := io.Copy(h, io.NewSectionReader(f, 0, size)); err != nil {
			hashErrCh <- err
			return
		}
		hashCh <- hex.EncodeToString(h.Sum(nil))
	}()

	m := uploadMeta{
		prefix: prefix, fileName: fileName, uploadID: uploadID,
		seed: seed, bucketNames: bucketNames, file: f,
		length:       size,
		dataShards:   p.DataShards,
		parityShards: p.ParityShards,
		blockSize:    p.BlockSize,
		encoder:      enc,
	}
	if err := s.upload(uploadCtx, m); err != nil {
		s.cleanupFailedUpload(prefix, fileName, uploadID, seed, bucketNames, total)
		return err
	}

	var fileSHA string
	select {
	case fileSHA = <-hashCh:
	case err := <-hashErrCh:
		s.cleanupFailedUpload(prefix, fileName, uploadID, seed, bucketNames, total)
		return fmt.Errorf("compute file hash: %w", err)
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

	if prevMeta != nil && prevMeta.FormatVersion == domain.FormatVersion && prevMeta.UploadID != "" && prevMeta.UploadID != uploadID {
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
		repo, err := s.placer.GetRepositoryForBucket(name)
		if err != nil {
			return nil, err
		}
		refs = append(refs, domain.BucketRef{StorageType: repo.GetStorageType(), BucketName: name})
	}
	return refs, nil
}

func (s *FileService) sortedBucketNames() []string {
	names := append([]string(nil), s.placer.ListBuckets()...)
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
// own recorded strategy and bucket list - never the live Placer's
// currently registered buckets or configured strategy. meta is a snapshot
// taken at upload time: downloads and deletes must resolve the same
// bucket for the same shard today, yesterday, or next year, regardless of
// configuration changes since upload.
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

// uploadMeta carries the parameters one upload's encode/upload pass needs,
// gathered in one place so upload and its retry path don't take a long,
// error-prone positional argument list.
type uploadMeta struct {
	prefix, fileName, uploadID string
	seed                       uint64
	bucketNames                []string
	file                       *os.File
	length                     int64
	dataShards, parityShards   int
	blockSize                  int64
	encoder                    *striping.Encoder
}

// shardUploadResult is the outcome of one shard's upload attempt.
type shardUploadResult struct {
	bucketName string
	err        error
}

// upload encodes and uploads every shard of one object:
// data_shards+parity_shards pipes feed Encode's output straight into
// Upload calls. A shard whose Upload fails does not abort the other
// shards' encoding - its BlockWriter silently discards the rest of that
// shard's blocks instead of returning an error up through Encode, since
// one shard write failing is not the same as the object being
// unrecoverable. After the encode completes, each failed shard is retried
// (see retryShardUpload) up to shardRetryLimit attempts in total; if it
// still fails, the whole upload fails.
//
// On every return path, every pipe opened so far is closed and every
// already-started shard upload goroutine is waited for, so an early
// return (for example a bucket lookup failing partway through opening
// shards) never leaks a goroutine blocked on an unclosed pipe.
func (s *FileService) upload(ctx context.Context, m uploadMeta) error {
	total := m.dataShards + m.parityShards

	pws := make([]*io.PipeWriter, total)
	wrapped := make([]*discardingShardWriter, total)
	bucketNames := make([]string, total)
	repos := make([]objectstore.ObjectRepository, total)
	results := make([]shardUploadResult, total)
	var wg sync.WaitGroup

	opened := 0
	closePipes := func(werr error) {
		for i := 0; i < opened; i++ {
			if werr != nil {
				pws[i].CloseWithError(werr)
			} else {
				pws[i].Close()
			}
		}
		wg.Wait()
	}

	for i := 0; i < total; i++ {
		bucketName := s.placer.ComputePlacement(m.bucketNames, m.seed, i)
		repo, err := s.placer.GetRepositoryForBucket(bucketName)
		if err != nil {
			closePipes(err)
			return fmt.Errorf("shard %d: bucket %q: %w", i, bucketName, err)
		}
		bucketNames[i] = bucketName
		repos[i] = repo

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
			_, err := repo.Upload(ctx, key, pr, true)
			pr.Close()
			results[i] = shardUploadResult{bucketName: bucketNames[i], err: err}
		}(i, key, repo, pr)

		header := shardHeader(m.dataShards, m.parityShards, i, uint32(m.blockSize), m.uploadID, m.length)
		sw, err := newShardWriter(pw, header)
		if err != nil {
			pw.CloseWithError(err)
			wrapped[i] = &discardingShardWriter{err: err}
			continue
		}
		wrapped[i] = &discardingShardWriter{inner: sw}
	}

	dst := make([]striping.BlockWriter, total)
	for i := range dst {
		dst[i] = wrapped[i]
	}
	src := io.NewSectionReader(m.file, 0, m.length)
	if err := m.encoder.Encode(src, m.length, dst); err != nil {
		// Every writer swallows its own errors, so this should only
		// happen for a genuine encoder failure (not a shard upload
		// failure). Make sure every pipe unblocks its reader before
		// returning.
		closePipes(err)
		return fmt.Errorf("encode: %w", err)
	}
	// Encode already closed every writer whose underlying pipe never
	// broke; this covers the ones a discardingShardWriter swallowed a
	// failure for (those were never forwarded a Close call). Closing an
	// already-closed *io.PipeWriter is a no-op.
	closePipes(nil)

	for i, r := range results {
		if r.err == nil {
			continue
		}
		log.Debugf("shard %d: upload to bucket %s failed: %v; retrying", i, r.bucketName, r.err)
		if err := s.retryShardUpload(ctx, m, i, r.bucketName, repos[i]); err != nil {
			return err
		}
	}
	return nil
}

// discardingShardWriter wraps a shard's real BlockWriter so that once a
// write to it fails (because its Upload goroutine already gave up and
// closed its side of the pipe), the rest of that shard's blocks are
// silently discarded instead of returning an error. This keeps one shard's
// failure from aborting Encode's single interleaved stripe loop, which
// would otherwise truncate every other (healthy) shard too.
type discardingShardWriter struct {
	inner striping.BlockWriter
	err   error
}

func (w *discardingShardWriter) WriteBlock(idx uint64, block []byte) error {
	if w.err != nil {
		return nil
	}
	if err := w.inner.WriteBlock(idx, block); err != nil {
		w.err = err
	}
	return nil
}

func (w *discardingShardWriter) Close() error {
	if w.err != nil {
		return nil
	}
	return w.inner.Close()
}

// discardBlockWriter discards every block it is given; used to fill the
// shard slots retryShardUpload is not retrying.
type discardBlockWriter struct{}

func (discardBlockWriter) WriteBlock(_ uint64, _ []byte) error { return nil }
func (discardBlockWriter) Close() error                        { return nil }

// retryShardUpload retries one shard's upload to the same bucket, up to
// shardRetryLimit attempts in total (the first attempt already made by
// upload counts as attempt 1), with a short backoff between attempts.
// Each attempt re-encodes m's object from scratch, uploading only
// shardIdx's output (every other shard's blocks are discarded): a framed
// shard stream (see shard_stream.go) cannot be replayed from a
// partially-consumed pipe without buffering it, and re-encoding from the
// source file is simpler. If every attempt fails, the returned error
// names the shard and bucket.
func (s *FileService) retryShardUpload(ctx context.Context, m uploadMeta, shardIdx int, bucketName string, repo objectstore.ObjectRepository) error {
	total := m.dataShards + m.parityShards
	var lastErr error

	for attempt := 2; attempt <= shardRetryLimit; attempt++ {
		select {
		case <-ctx.Done():
			return fmt.Errorf("shard %d: bucket %q: %w", shardIdx, bucketName, ctx.Err())
		case <-time.After(shardRetryBackoff(attempt)):
		}

		key := domain.ShardKey(m.prefix, m.fileName, m.uploadID, shardIdx)
		pr, pw := io.Pipe()

		// Start the reading goroutine before constructing the shard's
		// Writer below - see the matching comment in upload.
		uploadErrCh := make(chan error, 1)
		go func() {
			_, err := repo.Upload(ctx, key, pr, true)
			pr.Close()
			uploadErrCh <- err
		}()

		dst := make([]striping.BlockWriter, total)
		for i := range dst {
			dst[i] = discardBlockWriter{}
		}
		header := shardHeader(m.dataShards, m.parityShards, shardIdx, uint32(m.blockSize), m.uploadID, m.length)
		sw, headerErr := newShardWriter(pw, header)
		if headerErr == nil {
			dst[shardIdx] = sw
		}

		src := io.NewSectionReader(m.file, 0, m.length)
		encErr := m.encoder.Encode(src, m.length, dst)
		if encErr == nil {
			encErr = headerErr
		}
		if encErr != nil {
			pw.CloseWithError(encErr)
		} else {
			pw.Close()
		}
		uploadErr := <-uploadErrCh

		if encErr == nil && uploadErr == nil {
			return nil
		}
		lastErr = uploadErr
		if lastErr == nil {
			lastErr = encErr
		}
		log.Debugf("shard %d: retry attempt %d to bucket %s failed: encode=%v upload=%v", shardIdx, attempt, bucketName, encErr, uploadErr)
	}

	return fmt.Errorf("shard %d: bucket %q: all %d attempts failed: %w", shardIdx, bucketName, shardRetryLimit, lastErr)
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

		for shard := 0; shard < total; shard++ {
			bucketName := s.placer.ComputePlacement(bucketNames, seed, shard)
			repo, err := s.placer.GetRepositoryForBucket(bucketName)
			if err != nil {
				log.Debugf("cleanup of failed upload %s shard %d: bucket %q unavailable: %v", uploadID, shard, bucketName, err)
				continue
			}
			key := domain.ShardKey(prefix, fileName, uploadID, shard)
			if err := repo.Delete(ctx, key); err != nil && !objectstore.IsNotFound(err) {
				log.Warnf("cleanup of failed upload %s: failed to delete %s (bucket %s): %v", uploadID, key, bucketName, err)
				continue
			}
			log.Debugf("cleanup of failed upload %s: deleted %s (bucket %s)", uploadID, key, bucketName)
		}
	}()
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
			log.Debugf("delete %s shard %d: bucket %q unavailable: %v", meta.UploadID, shard, bucketName, err)
			failedBuckets[bucketName] = true
			continue
		}
		key := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, shard)
		if err := repo.Delete(ctx, key); err != nil && !objectstore.IsNotFound(err) {
			log.Debugf("delete %s shard %d failed: %v", meta.UploadID, shard, err)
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
		log.Debugf("cleanup of previous upload %s: %v", meta.UploadID, err)
	}
}

// resolveShardRepo resolves the repository for one shard purely from meta
// (shardBucket: meta's own recorded strategy and bucket list), then looks
// that bucket name up in the live Placer registry. It never asks the live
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
	repo, err := s.placer.GetRepositoryForBucket(bucketName)
	return repo, bucketName, err
}
