package placement

import (
	"fmt"
	"hash/fnv"
	"sync"

	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

// SeedFromUploadID derives the deterministic placement seed for an upload
// from its upload ID, for use with ComputePlacement. Hashing the upload ID
// (rather than, say, using a counter) means the seed needs nothing stored
// beyond the upload ID that is already part of the metadata.
func SeedFromUploadID(uploadID string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(uploadID))
	return h.Sum64()
}

// RoundRobinStrategy is the name RoundRobinPlacer is registered under (see
// registry.go) and the name stored with every object it places.
const RoundRobinStrategy = "round_robin"

// RoundRobinPlacer implements round-robin shard placement
type RoundRobinPlacer struct {
	mu           sync.RWMutex
	repositories map[string]objectstore.ObjectRepository
	bucketNames  []string
}

// NewRoundRobinPlacer creates a new round-robin placer
func NewRoundRobinPlacer() *RoundRobinPlacer {
	return &RoundRobinPlacer{
		repositories: make(map[string]objectstore.ObjectRepository),
		bucketNames:  make([]string, 0),
	}
}

// RegisterBucket adds a bucket and its repository
func (p *RoundRobinPlacer) RegisterBucket(bucketName string, repo objectstore.ObjectRepository) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if _, exists := p.repositories[bucketName]; exists {
		return fmt.Errorf("bucket %s already registered", bucketName)
	}

	p.repositories[bucketName] = repo
	p.bucketNames = append(p.bucketNames, bucketName)
	return nil
}

// GetRepositoryForBucket returns the repository for a specific bucket
func (p *RoundRobinPlacer) GetRepositoryForBucket(bucketName string) (objectstore.ObjectRepository, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()

	repo, exists := p.repositories[bucketName]
	if !exists {
		return nil, fmt.Errorf("no repository found for bucket: %s", bucketName)
	}
	return repo, nil
}

// ComputePlacement selects a bucket from buckets deterministically:
// (seed%n + shard%n) % n, over buckets in exactly the order given. Each
// term is reduced mod n before adding, so the sum never wraps past
// uint64's range the way seed+shard could for a seed near math.MaxUint64
// - a wrap there would shift the whole mapping and could put two shards
// of one object in the same bucket. It depends only on its arguments,
// never on this instance's registered buckets - see the
// Placer.ComputePlacement doc comment. buckets must be non-empty; see
// that comment's precondition.
func (p *RoundRobinPlacer) ComputePlacement(buckets []string, seed uint64, shard int) string {
	n := uint64(len(buckets))
	idx := (seed%n + uint64(shard)%n) % n
	return buckets[idx]
}

// ListBuckets returns all registered bucket names
func (p *RoundRobinPlacer) ListBuckets() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()

	buckets := make([]string, len(p.bucketNames))
	copy(buckets, p.bucketNames)
	return buckets
}
