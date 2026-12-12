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
	"fmt"
	"io"
	"sync"

	"github.com/zzenonn/zstore/internal/domain"
	"github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/striping"
)

// DownloadV2Params carries the knobs for the version-2 streaming download
// path.
type DownloadV2Params struct {
	ParallelSegments int
}

// downloadFileV2 downloads a version-2 object. When dest also implements
// io.ReaderAt (true for a real output file), segments decode directly into
// dest at their own offset via io.WriterAt, run up to ParallelSegments at
// once, and the whole object's SHA-256 is verified by re-reading the
// completed output once. Otherwise (for example stdout), segments still
// decode up to ParallelSegments at once, but are written out to dest in
// order through a bounded reorder buffer, hashing as they are written.
func (s *FileService) downloadFileV2(ctx context.Context, dest io.Writer, meta domain.ObjectMetadata, p DownloadV2Params) error {
	total := meta.DataShards + meta.ParityShards
	segCount := domain.SegmentCount(meta.OriginalSize, meta.SegmentSize)
	seed := placement.SeedFromUploadID(meta.UploadID)
	overrides := overrideBucketMap(meta.PlacementOverrides)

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

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	wa, hasWriterAt := dest.(io.WriterAt)
	ra, hasReaderAt := dest.(io.ReaderAt)

	var fileSHA string
	if hasWriterAt && hasReaderAt {
		if err := s.downloadSegmentsToWriterAt(ctx, wa, meta, dec, seed, overrides, total, segCount, parallel); err != nil {
			return err
		}
		h := sha256.New()
		if _, err := io.Copy(h, io.NewSectionReader(ra, 0, meta.OriginalSize)); err != nil {
			return fmt.Errorf("re-read output for hash verification: %w", err)
		}
		fileSHA = hex.EncodeToString(h.Sum(nil))
	} else {
		sha, err := s.downloadSegmentsOrdered(ctx, dest, meta, dec, seed, overrides, total, segCount, parallel)
		if err != nil {
			return err
		}
		fileSHA = sha
	}

	if fileSHA != meta.FileSHA256 {
		return fmt.Errorf("%w: got %s, want %s", errors.ErrObjectHashMismatch, fileSHA, meta.FileSHA256)
	}
	return nil
}

// buildSegmentSources opens (lazily - no I/O happens here) the
// data_shards+parity_shards block sources for one segment: an explicit
// placement override first, the derived placement otherwise.
func (s *FileService) buildSegmentSources(ctx context.Context, meta domain.ObjectMetadata, seed uint64, overrides map[segShard]string, segIdx, total int) ([]striping.BlockSource, error) {
	length := domain.SegmentLength(meta.OriginalSize, meta.SegmentSize, segIdx)
	totalBlocks := uint64(domain.StripesIn(length, int(meta.BlockSize), meta.DataShards))

	srcs := make([]striping.BlockSource, total)
	for shard := 0; shard < total; shard++ {
		repo, err := s.resolveShardRepo(seed, overrides, segIdx, shard)
		if err != nil {
			return nil, fmt.Errorf("segment %d shard %d: resolve placement: %w", segIdx, shard, err)
		}
		key := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, segIdx, shard)
		srcs[shard] = newShardSource(ctx, repo, key, int(meta.BlockSize), totalBlocks)
	}
	return srcs, nil
}

// downloadSegmentsToWriterAt runs up to parallel segments at once, each
// decoding straight into dest at its own byte offset.
func (s *FileService) downloadSegmentsToWriterAt(ctx context.Context, dest io.WriterAt, meta domain.ObjectMetadata, dec *striping.Decoder, seed uint64, overrides map[segShard]string, total, segCount, parallel int) error {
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
			srcs, err := s.buildSegmentSources(cancelCtx, meta, seed, overrides, segIdx, total)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				mu.Unlock()
				return
			}

			offset := int64(segIdx) * meta.SegmentSize
			w := &offsetWriter{w: dest, off: offset}
			err = dec.DecodeSegment(srcs, w, length)
			closeShardSources(srcs)
			if err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("segment %d: %w", segIdx, err)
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
func (s *FileService) downloadSegmentsOrdered(ctx context.Context, dest io.Writer, meta domain.ObjectMetadata, dec *striping.Decoder, seed uint64, overrides map[segShard]string, total, segCount, parallel int) (string, error) {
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
			srcs, err := s.buildSegmentSources(cancelCtx, meta, seed, overrides, segIdx, total)
			if err != nil {
				resultsCh <- segmentResult{idx: segIdx, err: err}
				return
			}

			var buf bytes.Buffer
			err = dec.DecodeSegment(srcs, &buf, length)
			closeShardSources(srcs)
			if err != nil {
				resultsCh <- segmentResult{idx: segIdx, err: fmt.Errorf("segment %d: %w", segIdx, err)}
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
