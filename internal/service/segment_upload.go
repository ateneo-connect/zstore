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
	"sync"

	log "github.com/sirupsen/logrus"
	"github.com/zzenonn/zstore/internal/domain"
	"github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/striping"
)

// UploadV2Params carries the knobs for the version-2 streaming upload path.
type UploadV2Params struct {
	DataShards       int
	ParityShards     int
	SegmentSize      int64
	BlockSize        int64
	ParallelSegments int
}

// UploadFileV2 uploads f as a version-2 object: segments are planned from
// f's size, each segment is Reed-Solomon striped straight into per-shard
// upload streams, and the whole object's SHA-256 is computed concurrently
// while reading. Metadata is written only after every segment's shards are
// stored. On overwrite (an existing item at key), a new upload_id is used
// throughout; the old upload's shards are deleted only after the new
// metadata item has replaced the old one, so a failed overwrite always
// leaves a fully readable object behind.
func (s *FileService) UploadFileV2(ctx context.Context, key string, f *os.File, p UploadV2Params) error {
	if p.DataShards <= 0 || p.ParityShards <= 0 {
		return fmt.Errorf("invalid shard configuration: %d data, %d parity", p.DataShards, p.ParityShards)
	}
	if p.SegmentSize <= 0 || p.BlockSize <= 0 {
		return fmt.Errorf("segment size and block size must be positive")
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
	s.applyUploadTuning()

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

	var overridesMu sync.Mutex
	var overrides []domain.PlacementOverride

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
				seed: seed, segIdx: segIdx, file: f,
				offset:       int64(segIdx) * p.SegmentSize,
				length:       domain.SegmentLength(size, p.SegmentSize, segIdx),
				dataShards:   p.DataShards,
				parityShards: p.ParityShards,
				encoder:      enc,
			}
			if err := s.uploadSegmentV2(uploadCtx, m, &overridesMu, &overrides); err != nil {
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
		return firstErr
	}

	var fileSHA string
	select {
	case fileSHA = <-hashCh:
	case err := <-hashErrCh:
		return fmt.Errorf("compute file hash: %w", err)
	}

	meta := domain.ObjectMetadata{
		Prefix:             prefix,
		FileName:           fileName,
		FormatVersion:      2,
		UploadID:           uploadID,
		OriginalSize:       size,
		FileSHA256:         fileSHA,
		ParityShards:       p.ParityShards,
		DataShards:         p.DataShards,
		SegmentSize:        p.SegmentSize,
		BlockSize:          p.BlockSize,
		Buckets:            buckets,
		PlacementOverrides: overrides,
		ChunkMethod:        ChunkMethodNone,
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
// stable (sorted-by-name) order PlaceShard uses, as a recorded snapshot in
// the metadata item.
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

// applyUploadTuning tunes every registered S3 bucket's multipart upload
// part size and concurrency down to objectstore.DefaultUploadPartSize/
// DefaultUploadConcurrency before a version-2 upload starts.
//
// Repositories are shared, long-lived objects (see NewS3ObjectRepository),
// so mutating their tuning is only safe because the CLI runs one command
// per process and this happens once, before any segment work begins - a
// hypothetical caller running multiple concurrent UploadFileV2/DownloadFile
// calls against the same FileService would need its own synchronization.
//
// Without this, the AWS SDK's own defaults (5 MiB parts, concurrency 5)
// mean each of the data_shards+parity_shards uploaders can buffer up to
// 25 MiB; measured on a 1 GiB/4+2 upload, that alone accounted for most of
// a ~270 MB peak RSS. With concurrency 1 (5 MiB floor, S3's multipart
// minimum, can't go lower), the same shards cost 5 MiB each.
func (s *FileService) applyUploadTuning() {
	for _, name := range s.sortedBucketNames() {
		repo, err := s.placer.GetRepositoryForBucket(name)
		if err != nil {
			continue
		}
		if s3repo, ok := repo.(*objectstore.S3ObjectRepository); ok {
			s3repo.SetUploadTuning(objectstore.DefaultUploadPartSize, objectstore.DefaultUploadConcurrency)
		}
	}
}

func (s *FileService) sortedBucketNames() []string {
	names := append([]string(nil), s.placer.ListBuckets()...)
	sort.Strings(names)
	return names
}

// segmentUploadMeta carries the parameters one segment's upload needs,
// gathered in one place so uploadSegmentV2 and its fallback path don't take
// a long, error-prone positional argument list.
type segmentUploadMeta struct {
	prefix, fileName, uploadID string
	seed                       uint64
	segIdx                     int
	file                       *os.File
	offset, length             int64
	dataShards, parityShards   int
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
// encode completes, failed shards are retried once each on a different
// bucket (see retryShardWithFallback); only if more than parityShards
// shards still fail does the segment fail.
func (s *FileService) uploadSegmentV2(ctx context.Context, meta segmentUploadMeta, overridesMu *sync.Mutex, overrides *[]domain.PlacementOverride) error {
	total := meta.dataShards + meta.parityShards

	pws := make([]*io.PipeWriter, total)
	wrapped := make([]*discardingShardWriter, total)
	bucketNames := make([]string, total)
	results := make([]shardUploadResult, total)
	var wg sync.WaitGroup

	for i := 0; i < total; i++ {
		bucketName, repo, err := s.placer.PlaceShard(meta.seed, meta.segIdx, i)
		if err != nil {
			return fmt.Errorf("segment %d shard %d: place shard: %w", meta.segIdx, i, err)
		}
		bucketNames[i] = bucketName

		key := domain.ShardKey(meta.prefix, meta.fileName, meta.uploadID, meta.segIdx, i)
		pr, pw := io.Pipe()
		pws[i] = pw
		wrapped[i] = &discardingShardWriter{inner: newShardWriter(pw)}

		wg.Add(1)
		go func(i int, key string, repo objectstore.ObjectRepository, pr *io.PipeReader) {
			defer wg.Done()
			_, err := repo.Upload(ctx, key, pr, true)
			pr.Close()
			results[i] = shardUploadResult{bucketName: bucketNames[i], err: err}
		}(i, key, repo, pr)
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
		log.Debugf("segment %d shard %d: upload to bucket %s failed: %v; trying a fallback bucket", meta.segIdx, i, r.bucketName, r.err)
		finalBucket, err := s.retryShardWithFallback(ctx, meta, i, r.bucketName)
		if err != nil {
			results[i].err = err
			continue
		}
		results[i].err = nil
		overridesMu.Lock()
		*overrides = append(*overrides, domain.PlacementOverride{Segment: meta.segIdx, Shard: i, BucketName: finalBucket})
		overridesMu.Unlock()
	}

	failures := 0
	var lastErr error
	for _, r := range results {
		if r.err != nil {
			failures++
			lastErr = r.err
		}
	}
	if failures > meta.parityShards {
		return fmt.Errorf("segment %d: %d of %d shard uploads failed (tolerance %d): %w", meta.segIdx, failures, total, meta.parityShards, lastErr)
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
// shard slots retryShardWithFallback is not retrying.
type discardBlockWriter struct{}

func (discardBlockWriter) WriteBlock(_ uint64, _ []byte) error { return nil }
func (discardBlockWriter) Close() error                        { return nil }

// retryShardWithFallback re-encodes meta's segment from scratch, uploading
// only shardIdx's output (every other shard's blocks are discarded), trying
// each bucket other than alreadyTried in stable order until one succeeds.
// This re-reads and re-encodes the whole segment once per bucket tried,
// which is wasteful, but shard upload failures are expected to be rare, and
// a plain unframed shard stream (see shard_stream.go) cannot be replayed
// from a partially-consumed pipe without buffering it - re-encoding from
// the source file is simpler and still bounded to one segment's data.
func (s *FileService) retryShardWithFallback(ctx context.Context, meta segmentUploadMeta, shardIdx int, alreadyTried string) (string, error) {
	total := meta.dataShards + meta.parityShards
	tried := map[string]bool{alreadyTried: true}

	for _, bucketName := range s.sortedBucketNames() {
		if tried[bucketName] {
			continue
		}
		tried[bucketName] = true

		repo, err := s.placer.GetRepositoryForBucket(bucketName)
		if err != nil {
			continue
		}
		key := domain.ShardKey(meta.prefix, meta.fileName, meta.uploadID, meta.segIdx, shardIdx)

		pr, pw := io.Pipe()
		dst := make([]striping.BlockWriter, total)
		for i := range dst {
			if i == shardIdx {
				dst[i] = newShardWriter(pw)
			} else {
				dst[i] = discardBlockWriter{}
			}
		}

		uploadErrCh := make(chan error, 1)
		go func() {
			_, err := repo.Upload(ctx, key, pr, true)
			pr.Close()
			uploadErrCh <- err
		}()

		segReader := io.NewSectionReader(meta.file, meta.offset, meta.length)
		encErr := meta.encoder.EncodeSegment(segReader, meta.length, dst)
		if encErr != nil {
			pw.CloseWithError(encErr)
		} else {
			pw.Close()
		}
		uploadErr := <-uploadErrCh

		if encErr == nil && uploadErr == nil {
			return bucketName, nil
		}
		log.Debugf("segment %d shard %d: fallback to bucket %s failed: encode=%v upload=%v", meta.segIdx, shardIdx, bucketName, encErr, uploadErr)
	}

	return "", fmt.Errorf("segment %d shard %d: no fallback bucket succeeded", meta.segIdx, shardIdx)
}

// deleteSegmentsV2 best-effort deletes every shard of a previous version-2
// upload, deriving keys and placement exactly as the download path would:
// an explicit override first, the derived placement otherwise. Errors on
// individual shards are skipped, matching DeleteFile's best-effort
// philosophy for the legacy path.
func (s *FileService) deleteSegmentsV2(ctx context.Context, meta domain.ObjectMetadata) {
	total := meta.DataShards + meta.ParityShards
	seed := placement.SeedFromUploadID(meta.UploadID)
	segCount := domain.SegmentCount(meta.OriginalSize, meta.SegmentSize)
	overrides := overrideBucketMap(meta.PlacementOverrides)

	for segIdx := 0; segIdx < segCount; segIdx++ {
		for shard := 0; shard < total; shard++ {
			repo, err := s.resolveShardRepo(seed, overrides, segIdx, shard)
			if err != nil || repo == nil {
				continue
			}
			key := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, segIdx, shard)
			if err := repo.Delete(ctx, key); err != nil {
				log.Debugf("cleanup of previous upload %s segment %d shard %d failed: %v", meta.UploadID, segIdx, shard, err)
			}
		}
	}
}

// segShard identifies one shard of one segment, for looking up placement
// overrides.
type segShard struct{ segment, shard int }

// overrideBucketMap indexes an object's PlacementOverrides by (segment,
// shard), for quick lookup against the derived placement.
func overrideBucketMap(overrides []domain.PlacementOverride) map[segShard]string {
	m := make(map[segShard]string, len(overrides))
	for _, o := range overrides {
		m[segShard{o.Segment, o.Shard}] = o.BucketName
	}
	return m
}

// resolveShardRepo resolves the repository for one shard of one segment:
// an explicit placement override first, the deterministic derived
// placement otherwise. Used by both delete and download so a shard is
// always looked up the same way it was placed at upload time.
func (s *FileService) resolveShardRepo(seed uint64, overrides map[segShard]string, segIdx, shard int) (objectstore.ObjectRepository, error) {
	if bucketName, ok := overrides[segShard{segIdx, shard}]; ok {
		return s.placer.GetRepositoryForBucket(bucketName)
	}
	_, repo, err := s.placer.PlaceShard(seed, segIdx, shard)
	return repo, err
}
