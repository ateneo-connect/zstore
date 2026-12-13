// Package placement provides intelligent shard placement functionality for erasure coding systems.
//
// This package manages the distribution of erasure-coded shards across multiple storage backends
// (S3, GCS, etc.) to achieve fault tolerance, load distribution, and optimal performance.
//
// Key Concepts:
// - Shard Placement: Determines which storage bucket/backend each shard is stored in
// - Round-Robin Distribution: Evenly distributes shards across available buckets
// - Multi-Provider Support: Can mix different storage providers (S3 + GCS)
// - Fault Tolerance: If one bucket fails, shards in other buckets remain accessible
//
// Architecture Role:
// The placement package sits between the service layer (business logic) and repository layer
// (storage implementations). It separates two independent concerns that used to be mixed into
// one Placer type: the BucketRegistry (which buckets exist and how to reach them) and Placer
// (which bucket a given shard goes to). FileService holds one BucketRegistry, built once by cmd,
// plus whichever Placer the configured or stored strategy name resolves to.
//
// Usage Flow:
//  1. cmd builds one BucketRegistry and registers every configured bucket's repository with it
//  2. FileService uses a Placer's ComputePlacement to place shards across buckets during upload,
//     then BucketRegistry.GetRepositoryForBucket to reach the chosen bucket
//  3. During download and delete, FileService resolves the object's own stored
//     strategy and bucket list, then calls BucketRegistry.GetRepositoryForBucket with the
//     result
//  4. Round-robin ensures even distribution: shard 0 → bucket A, shard 1 → bucket B, etc.
//
// Example:
//
//	registry := NewBucketRegistry()
//	registry.RegisterBucket("s3-bucket-1", s3Repo1)
//	registry.RegisterBucket("gcs-bucket-2", gcsRepo2)
//
//	// Upload: FileService calls ComputePlacement(buckets, seed, shard)
//	placer := NewRoundRobinPlacer()
//	bucketName := placer.ComputePlacement([]string{"s3-bucket-1", "gcs-bucket-2"}, seed, 0)
//
//	// Download: FileService calls GetRepositoryForBucket(bucketName)
//	repo, _ := registry.GetRepositoryForBucket("s3-bucket-1")
//
// Benefits:
// - Load Distribution: Spreads I/O load across multiple storage backends
// - Fault Tolerance: Reed-Solomon can reconstruct data even if some buckets are unavailable
// - Cost Optimization: Can use different storage tiers/providers based on requirements
// - Scalability: Easy to add more buckets as storage needs grow
package placement

// Placer chooses which bucket one shard of an object goes to. The only
// strategy today is round-robin (RoundRobinPlacer); see the strategy
// registry (New, Strategies) for how a name resolves to one.
//
// Implementations must be stateless, thread-safe and deterministic (the
// same arguments always return the same bucket, for consistent
// reconstruction) - see ComputePlacement's own doc comment.
type Placer interface {
	// ComputePlacement returns the bucket for one shard of an object,
	// chosen from buckets - the bucket list recorded with that
	// object, in the exact order it was stored - using seed (derived from
	// the object's upload ID, see SeedFromUploadID) and shard. Pure: it
	// depends only on these arguments, never on any state of its own, so
	// any registered strategy can compute placement for any object
	// regardless of which buckets it was itself constructed with (see the
	// strategy registry, New).
	//
	// Precondition: buckets must be non-empty. Callers must check this
	// themselves (returning a clear "no buckets configured" error) before
	// calling; ComputePlacement does not return an error and will panic on
	// an empty list.
	ComputePlacement(buckets []string, seed uint64, shard int) string
}
