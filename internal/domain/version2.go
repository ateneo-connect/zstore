package domain

import "fmt"

// ShardKey derives the storage key for one shard of a version-2 object.
// Shard keys are never stored; every caller (upload, download, delete)
// derives them the same way from the metadata fields that are stored.
//
// Format: "<prefix>/<fileName>/<uploadID>/shard_<shard>".
func ShardKey(prefix, fileName, uploadID string, shard int) string {
	return fmt.Sprintf("%s/%s/%s/shard_%d", prefix, fileName, uploadID, shard)
}
