package domain

import (
	"fmt"
	"path"
)

// ShardKey derives the storage key for one shard of an object.
// Shard keys are never stored; every caller (upload, download, delete)
// derives them the same way from the metadata fields that are stored.
//
// Format: "<prefix>/<fileName>/<uploadID>/shard_<shard>".
func ShardKey(prefix, fileName, uploadID string, shard int) string {
	return fmt.Sprintf("%s/%s/%s/shard_%d", prefix, fileName, uploadID, shard)
}

// RootPrefix is the prefix stored for a key with no directory component
// (e.g. "c.bin" has prefix RootPrefix, not ""). prefix is DynamoDB's
// hash key for the metadata table, and DynamoDB rejects an empty string
// for a key attribute, so it can never be "" - unlike path.Dir's usual
// "no directory" answer of ".", this is also not the empty string a
// listing of the bucket root would naturally compute; see cmd's listCmd,
// which maps that case to RootPrefix before querying.
const RootPrefix = "."

// SplitKey splits an object key such as "a/b/c.bin" into its prefix
// ("a/b") and file name ("c.bin"), using path (not filepath) semantics:
// an object key always uses "/", regardless of the host OS running the
// CLI. A key with no directory component gets prefix RootPrefix.
func SplitKey(key string) (prefix, fileName string) {
	return path.Dir(key), path.Base(key)
}
