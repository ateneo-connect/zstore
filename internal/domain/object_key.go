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

// SplitKey splits an object key such as "a/b/c.bin" into its prefix
// ("a/b") and file name ("c.bin"), using path (not filepath) semantics:
// an object key always uses "/", regardless of the host OS running the
// CLI. A key with no directory component (e.g. "c.bin") gets prefix "",
// not path.Dir's ".", so it is found by ListMetadataByPrefix(ctx, "").
func SplitKey(key string) (prefix, fileName string) {
	prefix = path.Dir(key)
	if prefix == "." {
		prefix = ""
	}
	return prefix, path.Base(key)
}
