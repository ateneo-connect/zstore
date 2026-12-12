package domain

// FormatVersion is the only object metadata format this binary writes or
// accepts. Any stored item with a different value is rejected on read with
// a clear error, rather than dispatched to some other, no-longer-supported
// read path.
const FormatVersion = 2

// ObjectMetadata is the stored record of one erasure-coded object: the
// DynamoDB item that holds everything needed to reconstruct the file from
// its shards. Fixed-size: nothing here grows with object size, since shard
// keys and placement are both derived, not stored (see ShardKey and
// placement.ComputePlacement).
type ObjectMetadata struct {
	// Prefix is the directory path, used as the DynamoDB partition key.
	Prefix string `json:"prefix" dynamodbav:"prefix"`

	// FileName is the filename, used as the DynamoDB sort key.
	FileName string `json:"file_name" dynamodbav:"file_name"`

	// FormatVersion identifies the on-disk format. 2 is the only value
	// this binary writes or accepts; any other value is rejected on read.
	FormatVersion int `json:"format_version" dynamodbav:"format_version"`

	// UploadID is a unique identifier minted per upload attempt. Shard keys
	// and placement are derived from it, and it is what makes overwrite
	// safe: a new upload writes under a new UploadID, then the metadata
	// item is switched, then the previous UploadID's shards are deleted.
	UploadID string `json:"upload_id" dynamodbav:"upload_id"`

	// OriginalSize is the size of the original file in bytes.
	OriginalSize int64 `json:"original_size" dynamodbav:"original_size"`

	// FileSHA256 is the SHA-256 of the whole object, computed while
	// uploading and re-verified while downloading (ErrObjectHashMismatch on
	// mismatch).
	FileSHA256 string `json:"file_sha256" dynamodbav:"file_sha256"`

	// DataShards is the number of data shards.
	DataShards int `json:"data_shards" dynamodbav:"data_shards"`

	// ParityShards is the number of parity shards.
	ParityShards int `json:"parity_shards" dynamodbav:"parity_shards"`

	// BlockSize is the size in bytes of one stripe block (one shard's
	// share of one stripe), the unit of encoding and memory.
	BlockSize int64 `json:"block_size" dynamodbav:"block_size"`

	// Buckets is the stable, ordered list of buckets shards are placed
	// across. Placement is derived from this list plus UploadID and shard
	// index, using the algorithm named in PlacementStrategy.
	Buckets []BucketRef `json:"buckets,omitempty" dynamodbav:"buckets,omitempty"`

	// PlacementStrategy is the name of the placement algorithm (see
	// internal/placement.Strategies) that placed this object's shards
	// across Buckets. Download and delete look it up in the strategy
	// registry and use it, rather than whatever strategy is currently
	// configured, so an object stays readable after the configuration
	// switches strategies.
	PlacementStrategy string `json:"placement_strategy" dynamodbav:"placement_strategy"`
}

// BucketRef identifies one storage bucket an object's shards are placed
// across.
type BucketRef struct {
	// StorageType is the storage provider: "s3" or "gcs".
	StorageType string `json:"storage_type" dynamodbav:"storage_type"`

	// BucketName is the logical bucket name (not necessarily the physical
	// cloud bucket name), matching the keys in the Placer's registry.
	BucketName string `json:"bucket_name" dynamodbav:"bucket_name"`
}
