package domain

import "errors"

// ShardStorage - storage information for a single shard
// Contains the index, hash, and storage location details for a shard.
type ShardStorage struct {
	// Index is the zero-based position of this shard in the erasure-coded set
	Index int `json:"index" dynamodbav:"index"`

	// Hash is the CRC64 checksum of the shard data, used for integrity verification
	Hash string `json:"hash" dynamodbav:"hash"`

	// StorageType indicates the storage backend (e.g., "s3", "gcs")
	StorageType string `json:"storage_type" dynamodbav:"storage_type"`

	// BucketName is the logical bucket name (not the physical cloud bucket name)
	BucketName string `json:"bucket_name" dynamodbav:"bucket_name"`

	// Key is the storage key within the bucket where the shard is stored
	Key string `json:"key" dynamodbav:"key"`
}

// ObjectMetadata - representation of an erasure coded object's metadata
// Contains all information needed to reconstruct a file from its stored shards.
type ObjectMetadata struct {
	// Legacy fields (for backward compatibility with non-chunked files)
	// Prefix is the directory path, used as the DynamoDB partition key
	Prefix string `json:"prefix" dynamodbav:"prefix"`

	// FileName is the filename, used as the DynamoDB sort key
	FileName string `json:"file_name" dynamodbav:"file_name"`

	// OriginalSize is the size of the original file in bytes (before chunking)
	OriginalSize int64 `json:"original_size" dynamodbav:"original_size"`

	// ShardSize is the size of each shard in bytes
	ShardSize int64 `json:"shard_size" dynamodbav:"shard_size"`

	// ParityShards is the number of parity shards in the erasure coding
	ParityShards int `json:"parity_shards" dynamodbav:"parity_shards"`

	// ShardHashes is the ordered array of shard storage info for legacy non-chunked files
	ShardHashes []ShardStorage `json:"shard_hashes" dynamodbav:"shard_hashes"`

	// New chunked fields (added in Phase 1 of chunking implementation)

	// ChunkSize is the target size for each chunk in bytes
	ChunkSize int64 `json:"chunk_size" dynamodbav:"chunk_size"`

	// TotalChunks is the total number of chunks the file was split into
	TotalChunks int `json:"total_chunks" dynamodbav:"total_chunks"`

	// Chunks contains metadata for each chunk's shards
	Chunks []ChunkMetadata `json:"chunks" dynamodbav:"chunks"`

	// ChunkMethod indicates the chunking strategy used ("none", "fixed", "equal-split")
	ChunkMethod string `json:"chunk_method" dynamodbav:"chunk_method"`

	// Version-2 fields (streaming stripe-based erasure coding, #17).
	// Fixed-size in normal operation: nothing here grows with object size.
	// Items without FormatVersion keep using the pre-existing read path, so
	// objects written before this field existed stay readable (#17 - "Objects
	// written before version 2 still download correctly").

	// FormatVersion identifies the on-disk format. 2 is the first version
	// written by the streaming stripe pipeline. Absent (zero) means a
	// legacy item: the empty value is never written for new items.
	FormatVersion int `json:"format_version,omitempty" dynamodbav:"format_version,omitempty"`

	// UploadID is a unique identifier minted per upload attempt. Shard keys
	// and placement are derived from it, and it is what makes overwrite
	// safe: a new upload writes under a new UploadID, then the metadata
	// item is switched, then the previous UploadID's shards are deleted.
	UploadID string `json:"upload_id,omitempty" dynamodbav:"upload_id,omitempty"`

	// FileSHA256 is the SHA-256 of the whole object, computed while
	// uploading and re-verified while downloading (ErrObjectHashMismatch on
	// mismatch).
	FileSHA256 string `json:"file_sha256,omitempty" dynamodbav:"file_sha256,omitempty"`

	// DataShards is the number of data shards. ParityShards (above) is
	// shared with the legacy fields.
	DataShards int `json:"data_shards,omitempty" dynamodbav:"data_shards,omitempty"`

	// SegmentSize is the target size in bytes of a segment, the unit of
	// parallelism, retry and placement.
	SegmentSize int64 `json:"segment_size,omitempty" dynamodbav:"segment_size,omitempty"`

	// BlockSize is the size in bytes of one stripe block (one shard's
	// share of one stripe), the unit of encoding and memory.
	BlockSize int64 `json:"block_size,omitempty" dynamodbav:"block_size,omitempty"`

	// Buckets is the stable, ordered list of buckets shards are placed
	// across. Placement is derived from this list plus UploadID, segment
	// and shard index - see PlacementOverrides for the only case stored
	// explicitly.
	Buckets []BucketRef `json:"buckets,omitempty" dynamodbav:"buckets,omitempty"`

	// PlacementOverrides records the exceptions where a shard's derived
	// placement bucket was unavailable at upload time and it was stored in
	// a different bucket instead. Most uploads have none.
	PlacementOverrides []PlacementOverride `json:"placement_overrides,omitempty" dynamodbav:"placement_overrides,omitempty"`
}

// BucketRef identifies one storage bucket a version-2 object's shards are
// placed across.
type BucketRef struct {
	// StorageType is the storage provider: "s3" or "gcs".
	StorageType string `json:"storage_type" dynamodbav:"storage_type"`

	// BucketName is the logical bucket name (not necessarily the physical
	// cloud bucket name), matching the keys in the Placer's registry.
	BucketName string `json:"bucket_name" dynamodbav:"bucket_name"`
}

// PlacementOverride records that one shard was stored in a bucket other
// than the one its derived placement would select, because the derived
// bucket was unavailable when it was uploaded.
type PlacementOverride struct {
	// Segment is the segment index of the overridden shard.
	Segment int `json:"segment" dynamodbav:"segment"`

	// Shard is the shard index (0..data_shards+parity_shards-1) of the
	// overridden shard.
	Shard int `json:"shard" dynamodbav:"shard"`

	// BucketName is the logical bucket the shard was actually stored in.
	BucketName string `json:"bucket_name" dynamodbav:"bucket_name"`
}

// ChunkMetadata stores shard locations for a single chunk
type ChunkMetadata struct {
	// ChunkIndex is the zero-based position of this chunk in the file
	ChunkIndex int `json:"chunk_index" dynamodbav:"chunk_index"`

	// ChunkSize is the size of this chunk in bytes
	ChunkSize int64 `json:"chunk_size" dynamodbav:"chunk_size"`

	// Shards contains the storage info for each shard in this chunk
	Shards []ShardStorage `json:"shards" dynamodbav:"shards"`
}

// ErrNoShardsAvailable is returned when no shards are available in metadata
var ErrNoShardsAvailable = errors.New("no shards available in metadata")
