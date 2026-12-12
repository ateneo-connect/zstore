// Package service provides the core business logic for the erasure coding
// object storage system. This file implements the version-2 streaming
// upload path: segment planning, placement, per-segment stripe encoding
// straight into upload streams, whole-object hashing, and metadata.
//
// Unlike the legacy and chunked paths (file_service.go), which hold a
// whole file or a whole chunk in memory, this path never buffers more than
// one stripe per shard per in-flight segment: EncodeSegment reads directly
// from the source file and writes directly into io.Pipes feeding
// Upload(ctx, key, reader, quiet).
package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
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
	"github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/striping"
)

// defaultShardRetryLimit and defaultCleanupTimeout are used when
// UploadV2Params leaves the corresponding field at its zero value.
const (
	defaultShardRetryLimit = 3
	defaultCleanupTimeout  = 60 * time.Second
)

// shardRetryBackoff is the delay before retry attempt n (n=2 is the first
// retry, after the initial attempt 1). Short and linear: shard upload
// failures are expected to be rare and transient, not worth an elaborate
// backoff curve.
func shardRetryBackoff(attempt int) time.Duration {
	return time.Duration(attempt-1) * 50 * time.Millisecond
}

// UploadV2Params carries the knobs for the version-2 streaming upload path.
type UploadV2Params struct {
	DataShards       int
	ParityShards     int
	SegmentSize      int64
	BlockSize        int64
	ParallelSegments int

	// ShardRetryLimit is the maximum number of attempts (the first try
	// plus retries) for one shard's upload before the whole upload fails.
	// <= 0 means defaultShardRetryLimit.
	ShardRetryLimit int

	// CleanupTimeout bounds the asynchronous best-effort cleanup
	// goroutine started when the upload fails (see cleanupFailedUpload).
	// <= 0 means defaultCleanupTimeout.
	CleanupTimeout time.Duration
}

// UploadFileV2 uploads f as a version-2 object: segments are planned from
// f's size, each segment is Reed-Solomon striped straight into per-shard
// upload streams, and the whole object's SHA-256 is computed concurrently
// while reading. Metadata is written only after every segment's shards are
// stored. On overwrite (an existing item at key), a new upload_id is used
// throughout; the old upload's shards are deleted only after the new
// metadata item has replaced the old one, so a failed overwrite always
// leaves a fully readable object behind.
//
// If any shard cannot be written (after ShardRetryLimit attempts), the
// rest of the upload is cancelled, no metadata is written, and shards
// already written for this upload are deleted in a best-effort, detached
// background goroutine - UploadFileV2 returns the error without waiting
// for that cleanup to finish; see WaitForCleanup.
func (s *FileService) UploadFileV2(ctx context.Context, key string, f *os.File, p UploadV2Params) error {
	if p.DataShards <= 0 || p.ParityShards <= 0 {
		return fmt.Errorf("invalid shard configuration: %d data, %d parity", p.DataShards, p.ParityShards)
	}
	if p.SegmentSize <= 0 || p.BlockSize <= 0 {
		return fmt.Errorf("segment size and block size must be positive")
	}
	shardRetryLimit := p.ShardRetryLimit
	if shardRetryLimit < 1 {
		shardRetryLimit = defaultShardRetryLimit
	}
	cleanupTimeout := p.CleanupTimeout
	if cleanupTimeout <= 0 {
		cleanupTimeout = defaultCleanupTimeout
	}

	prefix := filepath.Dir(key)
	fileName := filepath.Base(key)

	stat, err := f.Stat()
	if err != nil {
		return fmt.Errorf("stat source file: %w", err)
	}
	size := stat.Size()
	if size == 0 {
		return errors.ErrEmptyFile
	}

	var prevMeta *domain.ObjectMetadata
	if existing, err := s.metadataRepo.GetMetadata(ctx, prefix, fileName); err == nil {
		m := existing
		prevMeta = &m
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

	enc, err := striping.NewEncoder(p.DataShards, p.ParityShards, int(p.BlockSize))
	if err != nil {
		return err
	}

	segCount := domain.SegmentCount(size, p.SegmentSize)
	parallel := p.ParallelSegments
	if parallel < 1 {
		parallel = s.parallelSegments
	}
	if parallel < 1 {
		parallel = 1
	}
	if parallel > segCount {
		parallel = segCount
	}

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

	sem := make(chan struct{}, parallel)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error

	for segIdx := 0; segIdx < segCount; segIdx++ {
		segIdx := segIdx
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()

			select {
			case <-uploadCtx.Done():
				mu.Lock()
				if firstErr == nil {
					firstErr = uploadCtx.Err()
				}
				mu.Unlock()
				return
			default:
			}

			m := segmentUploadMeta{
				prefix: prefix, fileName: fileName, uploadID: uploadID,
				seed: seed, bucketNames: bucketNames, segIdx: segIdx, file: f,
				offset:       int64(segIdx) * p.SegmentSize,
				length:       domain.SegmentLength(size, p.SegmentSize, segIdx),
				dataShards:   p.DataShards,
				parityShards: p.ParityShards,
				blockSize:    p.BlockSize,
				encoder:      enc,
			}
			if err := s.uploadSegmentV2(uploadCtx, m, shardRetryLimit); err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		s.cleanupFailedUpload(prefix, fileName, uploadID, seed, bucketNames, segCount, p.DataShards+p.ParityShards, cleanupTimeout)
		return firstErr
	}

	var fileSHA string
	select {
	case fileSHA = <-hashCh:
	case err := <-hashErrCh:
		return fmt.Errorf("compute file hash: %w", err)
	}

	meta := domain.ObjectMetadata{
		Prefix:            prefix,
		FileName:          fileName,
		FormatVersion:     2,
		UploadID:          uploadID,
		OriginalSize:      size,
		FileSHA256:        fileSHA,
		ParityShards:      p.ParityShards,
		DataShards:        p.DataShards,
		SegmentSize:       p.SegmentSize,
		BlockSize:         p.BlockSize,
		Buckets:           buckets,
		PlacementStrategy: s.strategyName,
		ChunkMethod:       ChunkMethodNone,
	}
	if _, err := s.metadataRepo.CreateMetadata(ctx, meta); err != nil {
		return fmt.Errorf("store metadata: %w", err)
	}

	if prevMeta != nil && prevMeta.FormatVersion == 2 && prevMeta.UploadID != "" && prevMeta.UploadID != uploadID {
		s.deleteSegmentsV2(ctx, *prevMeta)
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

// shardBucket resolves the bucket name for one shard of one segment of
// meta, using meta's own recorded strategy and bucket list - never the
// live Placer's currently registered buckets or configured strategy. meta
// is a snapshot taken at upload time: downloads and deletes must resolve
// the same bucket for the same shard today, yesterday, or next year,
// regardless of configuration changes since upload.
func (s *FileService) shardBucket(meta domain.ObjectMetadata, seed uint64, segment, shard int) (string, error) {
	strat, err := s.resolveStrategy(meta.PlacementStrategy)
	if err != nil {
		return "", err
	}
	if len(meta.Buckets) == 0 {
		return "", fmt.Errorf("object metadata has no recorded buckets")
	}
	return strat.ComputePlacement(bucketNamesFromRefs(meta.Buckets), seed, segment, shard), nil
}

// segmentUploadMeta carries the parameters one segment's upload needs,
// gathered in one place so uploadSegmentV2 and its retry path don't take a
// long, error-prone positional argument list.
type segmentUploadMeta struct {
	prefix, fileName, uploadID string
	seed                       uint64
	bucketNames                []string
	segIdx                     int
	file                       *os.File
	offset, length             int64
	dataShards, parityShards   int
	blockSize                  int64
	encoder                    *striping.Encoder
}

// shardUploadResult is the outcome of one shard's upload attempt.
type shardUploadResult struct {
	bucketName string
	err        error
}

// uploadSegmentV2 encodes and uploads one segment: data_shards+parity_shards
// pipes feed EncodeSegment's output straight into Upload calls. A shard
// whose Upload fails does not abort the other shards' encoding - its
// BlockWriter silently discards the rest of that shard's blocks instead of
// returning an error up through EncodeSegment, since one shard write
// failing is not the same as the segment being unrecoverable. After the
// encode completes, each failed shard is retried (see retryShardUpload) up
// to shardRetryLimit attempts in total; if it still fails, the whole
// segment - and therefore the whole upload - fails.
func (s *FileService) uploadSegmentV2(ctx context.Context, meta segmentUploadMeta, shardRetryLimit int) error {
	total := meta.dataShards + meta.parityShards

	pws := make([]*io.PipeWriter, total)
	wrapped := make([]*discardingShardWriter, total)
	bucketNames := make([]string, total)
	repos := make([]objectstore.ObjectRepository, total)
	results := make([]shardUploadResult, total)
	var wg sync.WaitGroup

	for i := 0; i < total; i++ {
		bucketName := s.placer.ComputePlacement(meta.bucketNames, meta.seed, meta.segIdx, i)
		repo, err := s.placer.GetRepositoryForBucket(bucketName)
		if err != nil {
			return fmt.Errorf("segment %d shard %d: bucket %q: %w", meta.segIdx, i, bucketName, err)
		}
		bucketNames[i] = bucketName
		repos[i] = repo

		key := domain.ShardKey(meta.prefix, meta.fileName, meta.uploadID, meta.segIdx, i)
		pr, pw := io.Pipe()
		pws[i] = pw

		// Start the shard's upload (reading from pr) before constructing
		// its Writer below: shardobjectformat.NewWriter writes the
		// header to pw immediately, and io.Pipe's Write blocks until
		// something reads - with no reader running yet, that write
		// would deadlock this loop.
		wg.Add(1)
		go func(i int, key string, repo objectstore.ObjectRepository, pr *io.PipeReader) {
			defer wg.Done()
			_, err := repo.Upload(ctx, key, pr, true)
			pr.Close()
			results[i] = shardUploadResult{bucketName: bucketNames[i], err: err}
		}(i, key, repo, pr)

		header := shardHeader(meta.dataShards, meta.parityShards, i, uint32(meta.blockSize), meta.segIdx, meta.uploadID, meta.length)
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
	segReader := io.NewSectionReader(meta.file, meta.offset, meta.length)
	if err := meta.encoder.EncodeSegment(segReader, meta.length, dst); err != nil {
		// Every writer swallows its own errors, so this should only happen
		// for a genuine encoder failure (not a shard upload failure). Make
		// sure every pipe unblocks its reader before returning.
		for _, pw := range pws {
			pw.CloseWithError(err)
		}
		wg.Wait()
		return fmt.Errorf("segment %d: encode: %w", meta.segIdx, err)
	}
	// EncodeSegment already closed every writer whose underlying pipe
	// never broke; this covers the ones a discardingShardWriter swallowed
	// a failure for (those were never forwarded a Close call).
	for _, pw := range pws {
		pw.Close()
	}
	wg.Wait()

	for i, r := range results {
		if r.err == nil {
			continue
		}
		log.Debugf("segment %d shard %d: upload to bucket %s failed: %v; retrying", meta.segIdx, i, r.bucketName, r.err)
		if err := s.retryShardUpload(ctx, meta, i, r.bucketName, repos[i], shardRetryLimit); err != nil {
			return err
		}
	}
	return nil
}

// discardingShardWriter wraps a shard's real BlockWriter so that once a
// write to it fails (because its Upload goroutine already gave up and
// closed its side of the pipe), the rest of that shard's blocks are
// silently discarded instead of returning an error. This keeps one shard's
// failure from aborting EncodeSegment's single interleaved stripe loop,
// which would otherwise truncate every other (healthy) shard in the
// segment too.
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
// maxAttempts attempts in total (the first attempt already made by
// uploadSegmentV2 counts as attempt 1), with a short backoff between
// attempts. Each attempt re-encodes meta's segment from scratch, uploading
// only shardIdx's output (every other shard's blocks are discarded): a
// framed shard stream (see shard_stream.go) cannot be replayed from a
// partially-consumed pipe without buffering it, and re-encoding from the
// source file is simpler and still bounded to one segment's data. If every
// attempt fails, the returned error names the segment, shard and bucket.
func (s *FileService) retryShardUpload(ctx context.Context, meta segmentUploadMeta, shardIdx int, bucketName string, repo objectstore.ObjectRepository, maxAttempts int) error {
	total := meta.dataShards + meta.parityShards
	var lastErr error

	for attempt := 2; attempt <= maxAttempts; attempt++ {
		select {
		case <-ctx.Done():
			return fmt.Errorf("segment %d shard %d: bucket %q: %w", meta.segIdx, shardIdx, bucketName, ctx.Err())
		case <-time.After(shardRetryBackoff(attempt)):
		}

		key := domain.ShardKey(meta.prefix, meta.fileName, meta.uploadID, meta.segIdx, shardIdx)
		pr, pw := io.Pipe()

		// Start the reading goroutine before constructing the shard's
		// Writer below - see the matching comment in uploadSegmentV2.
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
		header := shardHeader(meta.dataShards, meta.parityShards, shardIdx, uint32(meta.blockSize), meta.segIdx, meta.uploadID, meta.length)
		sw, headerErr := newShardWriter(pw, header)
		if headerErr == nil {
			dst[shardIdx] = sw
		}

		segReader := io.NewSectionReader(meta.file, meta.offset, meta.length)
		encErr := meta.encoder.EncodeSegment(segReader, meta.length, dst)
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
		log.Debugf("segment %d shard %d: retry attempt %d to bucket %s failed: encode=%v upload=%v", meta.segIdx, shardIdx, attempt, bucketName, encErr, uploadErr)
	}

	return fmt.Errorf("segment %d shard %d: bucket %q: all %d attempts failed: %w", meta.segIdx, shardIdx, bucketName, maxAttempts, lastErr)
}

// cleanupFailedUpload best-effort deletes every shard key a failed upload
// may have written, in a detached goroutine with its own time-limited
// context: UploadFileV2 has already returned the upload's error by the
// time this runs. It is tracked on s.cleanupWG so WaitForCleanup can wait
// for it. Shard keys are deterministic from prefix, fileName, uploadID,
// segment and shard, so every segment/shard combination the upload could
// have started is deleted; a shard that was never written is simply a
// not-found delete, which is not treated as a failure.
func (s *FileService) cleanupFailedUpload(prefix, fileName, uploadID string, seed uint64, bucketNames []string, segCount, total int, timeout time.Duration) {
	s.cleanupWG.Add(1)
	go func() {
		defer s.cleanupWG.Done()

		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()

		for segIdx := 0; segIdx < segCount; segIdx++ {
			for shard := 0; shard < total; shard++ {
				bucketName := s.placer.ComputePlacement(bucketNames, seed, segIdx, shard)
				repo, err := s.placer.GetRepositoryForBucket(bucketName)
				if err != nil {
					log.Debugf("cleanup of failed upload %s segment %d shard %d: bucket %q unavailable: %v", uploadID, segIdx, shard, bucketName, err)
					continue
				}
				key := domain.ShardKey(prefix, fileName, uploadID, segIdx, shard)
				if err := repo.Delete(ctx, key); err != nil && !objectstore.IsNotFound(err) {
					log.Warnf("cleanup of failed upload %s: failed to delete %s (bucket %s): %v", uploadID, key, bucketName, err)
					continue
				}
				log.Debugf("cleanup of failed upload %s: deleted %s (bucket %s)", uploadID, key, bucketName)
			}
		}
	}()
}

// deleteShardsV2 deletes every shard of a version-2 object (or, for
// deleteSegmentsV2's overwrite-cleanup use, of one superseded upload's full
// segment set), computing placement the same way upload and download do. A
// bucket that fails to delete from is recorded and named in the returned
// error, but every other shard - including other shards destined for the
// same failing bucket - is still attempted; a not-found delete is not
// treated as a failure.
func (s *FileService) deleteShardsV2(ctx context.Context, meta domain.ObjectMetadata) error {
	if _, err := s.resolveStrategy(meta.PlacementStrategy); err != nil {
		return err
	}

	total := meta.DataShards + meta.ParityShards
	seed := placement.SeedFromUploadID(meta.UploadID)
	segCount := domain.SegmentCount(meta.OriginalSize, meta.SegmentSize)

	failedBuckets := make(map[string]bool)
	for segIdx := 0; segIdx < segCount; segIdx++ {
		for shard := 0; shard < total; shard++ {
			repo, bucketName, err := s.resolveShardRepo(meta, seed, segIdx, shard)
			if err != nil || repo == nil {
				log.Debugf("delete %s segment %d shard %d: bucket %q unavailable: %v", meta.UploadID, segIdx, shard, bucketName, err)
				failedBuckets[bucketName] = true
				continue
			}
			key := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, segIdx, shard)
			if err := repo.Delete(ctx, key); err != nil && !objectstore.IsNotFound(err) {
				log.Debugf("delete %s segment %d shard %d failed: %v", meta.UploadID, segIdx, shard, err)
				failedBuckets[bucketName] = true
			}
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

// deleteSegmentsV2 best-effort deletes every shard of a previous version-2
// upload after a successful overwrite - the overwrite itself has already
// succeeded by the time this runs, so any failure here is logged, not
// surfaced to the caller.
func (s *FileService) deleteSegmentsV2(ctx context.Context, meta domain.ObjectMetadata) {
	if err := s.deleteShardsV2(ctx, meta); err != nil {
		log.Debugf("cleanup of previous upload %s: %v", meta.UploadID, err)
	}
}

// resolveShardRepo resolves the repository for one shard of one segment
// purely from meta (shardBucket: meta's own recorded strategy and bucket
// list), then looks that bucket name up in the live Placer registry. It
// never asks the live Placer to compute placement itself: that would
// derive placement from whatever strategy and buckets happen to be
// configured right now, which silently changes if the configuration has
// changed since upload (see shardBucket's doc comment). The returned
// bucket name is always set when shardBucket succeeds, even if the
// registry lookup then fails, so callers can name the missing bucket in
// their own error/log output.
func (s *FileService) resolveShardRepo(meta domain.ObjectMetadata, seed uint64, segIdx, shard int) (objectstore.ObjectRepository, string, error) {
	bucketName, err := s.shardBucket(meta, seed, segIdx, shard)
	if err != nil {
		return nil, "", err
	}
	repo, err := s.placer.GetRepositoryForBucket(bucketName)
	return repo, bucketName, err
}
