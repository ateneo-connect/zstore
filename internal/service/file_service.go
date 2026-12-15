// Package service provides the core business logic for the erasure coding object storage system.
// This file implements the main FileService for erasure-coded file operations.
//
// FileService provides erasure-coded file operations with the following features:
// - Reed-Solomon erasure coding for fault tolerance
// - Multi-bucket shard distribution via placement strategies
// - Shard integrity verification via internal/shardobjectformat
// - Retry-then-fail upload logic, with best-effort cleanup on failure
// - Fixed-size metadata storage for reconstruction information
//
// Key Operations:
//   - UploadFile: Shards a file, streams shards straight into per-bucket
//     uploads, stores metadata
//   - DownloadFile: Retrieves shards, verifies integrity, reconstructs the file
//   - DeleteFile: Removes shards from every bucket and the metadata
//
// Architecture:
//   - Uses Placer for multi-bucket/multi-provider support
//   - Integrates with MetadataRepository for shard location tracking
//   - Every object is version 2 (see domain.FormatVersion); a stored item with
//     any other value is rejected on read.
package service

import (
	"context"
	"fmt"
	"sync"

	"github.com/zzenonn/zstore/internal/domain"
	"github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
)

type MetadataRepository interface {
	CreateMetadata(ctx context.Context, metadata domain.ObjectMetadata) (domain.ObjectMetadata, error)
	GetMetadata(ctx context.Context, prefix, fileName string) (domain.ObjectMetadata, error)
	ListMetadataByPrefix(ctx context.Context, prefix string) ([]domain.ObjectMetadata, error)
	DeleteMetadata(ctx context.Context, prefix, fileName string) error
}

type FileService struct {
	// registry resolves a bucket name (from upload, or from an object's
	// own stored bucket list) to its repository, and lists every
	// registered bucket - see bucketSnapshot. It holds no placement
	// logic of its own; see strategyName.
	registry     *placement.BucketRegistry
	metadataRepo MetadataRepository

	// strategyName is the configured placement strategy used for new
	// uploads; see UploadFile. The placer that actually computes a new
	// upload's placement is always resolveStrategy(strategyName) - built
	// fresh from the strategy registry - so the strategy name stored with
	// every object always matches the placer that computed its layout.
	// Download and delete use the strategy recorded on the object itself
	// instead - see resolveStrategy.
	strategyName string

	// strategyCache caches one placement.Placer instance per strategy
	// name (string -> placement.Placer), since placement.New constructs a
	// fresh instance every call but ComputePlacement is pure, so a single
	// instance can safely answer placement questions for any object that
	// named this strategy.
	strategyCache sync.Map

	// cleanupWG tracks outstanding asynchronous cleanup goroutines
	// started by a failed UploadFile call (see cleanupFailedUpload), so
	// WaitForCleanup can wait for them to finish.
	cleanupWG sync.WaitGroup

	// unavailableBuckets names every configured bucket that failed to
	// build a repository (see cmd's initRepositories), set once via
	// SetUnavailableBuckets. UploadFile refuses outright when this is
	// non-empty: spreading an upload's shards over fewer buckets than
	// configured silently reduces durability. Download and delete are
	// unaffected - they only need the buckets a given object's shards
	// actually live on.
	unavailableBuckets []string
}

// SetUnavailableBuckets records the names of configured buckets that
// failed to build a repository, so UploadFile can refuse rather than
// silently uploading over fewer buckets than configured.
func (s *FileService) SetUnavailableBuckets(names []string) {
	s.unavailableBuckets = append([]string(nil), names...)
}

// NewFileService creates a new FileService instance. registry is the
// bucket registry built once by cmd from the configured buckets.
// strategyName is the placement strategy (see internal/placement.Strategies)
// used for new uploads; it is stored with every object UploadFile writes,
// so later downloads and deletes can keep using it even if the configured
// strategy changes.
func NewFileService(registry *placement.BucketRegistry, metadataRepo MetadataRepository, strategyName string) *FileService {
	return &FileService{
		registry:     registry,
		metadataRepo: metadataRepo,
		strategyName: strategyName,
	}
}

// WaitForCleanup blocks until every outstanding asynchronous cleanup
// goroutine started by a failed UploadFile call has finished, or until
// ctx is done, whichever comes first. Callers (the CLI) typically pass a
// context with a time budget so a cleanup that is taking unusually long
// doesn't block the process indefinitely.
func (s *FileService) WaitForCleanup(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.cleanupWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ListFiles lists all files stored under a given prefix.
func (s *FileService) ListFiles(ctx context.Context, prefix string) ([]domain.ObjectMetadata, error) {
	return s.metadataRepo.ListMetadataByPrefix(ctx, prefix)
}

// DeleteFile deletes a file from cloud storage. Shard placement is
// computed the same way upload and download do (see deleteShards).
// Shards are deleted before the metadata item: if every shard deletion
// succeeded or returned not-found, the metadata is removed too; otherwise
// the metadata is left in place (so a re-run can finish) and the returned
// error names the buckets that failed. An unknown stored placement
// strategy fails before anything is deleted.
func (s *FileService) DeleteFile(ctx context.Context, key string) error {
	prefix, fileName := domain.SplitKey(key)

	meta, err := s.metadataRepo.GetMetadata(ctx, prefix, fileName)
	if err != nil {
		return err
	}
	if meta.FormatVersion != domain.FormatVersion {
		return fmt.Errorf("%w: %d", errors.ErrUnsupportedFormatVersion, meta.FormatVersion)
	}
	if err := validateShardBounds(meta.DataShards, meta.ParityShards, meta.BlockSize); err != nil {
		return fmt.Errorf("stored metadata: %w", err)
	}

	if err := s.deleteShards(ctx, meta); err != nil {
		return err
	}
	return s.metadataRepo.DeleteMetadata(ctx, prefix, fileName)
}
