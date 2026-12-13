package placement

import (
	"fmt"
	"sync"

	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

// BucketRegistry holds the configured buckets and their repositories -
// the part of shard placement that has nothing to do with which
// algorithm chooses among them. cmd builds one instance once, from the
// configured buckets, and FileService uses it to resolve a bucket name
// (from upload, or from an object's own stored bucket list) to the
// repository that actually talks to that backend. Safe for concurrent
// use.
type BucketRegistry struct {
	mu           sync.RWMutex
	repositories map[string]objectstore.ObjectRepository
	bucketNames  []string
}

// NewBucketRegistry creates an empty BucketRegistry.
func NewBucketRegistry() *BucketRegistry {
	return &BucketRegistry{
		repositories: make(map[string]objectstore.ObjectRepository),
	}
}

// RegisterBucket adds a bucket and its repository. Called during
// initialization to configure available storage backends.
func (r *BucketRegistry) RegisterBucket(bucketName string, repo objectstore.ObjectRepository) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.repositories[bucketName]; exists {
		return fmt.Errorf("bucket %s already registered", bucketName)
	}

	r.repositories[bucketName] = repo
	r.bucketNames = append(r.bucketNames, bucketName)
	return nil
}

// GetRepositoryForBucket returns the repository for a specific bucket.
// Used during upload, download and delete once bucket is known (from
// upload, or from an object's own stored bucket list).
func (r *BucketRegistry) GetRepositoryForBucket(bucketName string) (objectstore.ObjectRepository, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	repo, exists := r.repositories[bucketName]
	if !exists {
		return nil, fmt.Errorf("no repository found for bucket: %s", bucketName)
	}
	return repo, nil
}

// ListBuckets returns every registered bucket name, in registration
// order. Callers that need a stable order for ComputePlacement (see
// FileService.bucketSnapshot) sort it themselves.
func (r *BucketRegistry) ListBuckets() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return append([]string(nil), r.bucketNames...)
}
