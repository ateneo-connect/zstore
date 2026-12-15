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
//
// The key is normalized with path.Clean before splitting, independent
// of the host filesystem. path.Base alone does not resolve "." or ".."
// path elements - without this normalization, "a/." would decompose to
// fileName "." instead of resolving to the entry named "a" that the
// caller means, and "a/./b/../c" would decompose using an uncleaned
// directory. Repeated slashes (e.g. "a//b") are also collapsed, making
// that an alias for "a/b" rather than a distinct key.
func SplitKey(key string) (prefix, fileName string) {
	cleaned := path.Clean(key)
	return path.Dir(cleaned), path.Base(cleaned)
}
