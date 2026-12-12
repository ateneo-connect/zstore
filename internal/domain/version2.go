package domain

import "fmt"

// ShardKey derives the storage key for one shard of a version-2 object.
// Shard keys are never stored; every caller (upload, download, delete)
// derives them the same way from the metadata fields that are stored.
//
// Format: "<prefix>/<fileName>/<uploadID>/seg_<segment>/shard_<shard>".
func ShardKey(prefix, fileName, uploadID string, segment, shard int) string {
	return fmt.Sprintf("%s/%s/%s/seg_%d/shard_%d", prefix, fileName, uploadID, segment, shard)
}

// SegmentCount returns the number of segments an object of originalSize
// bytes is split into at segmentSize bytes per segment. originalSize <= 0
// yields 0.
func SegmentCount(originalSize, segmentSize int64) int {
	if originalSize <= 0 || segmentSize <= 0 {
		return 0
	}
	return int((originalSize + segmentSize - 1) / segmentSize)
}

// SegmentLength returns the length in bytes of the segment at the given
// index (0-based) of an object of originalSize bytes, split into
// segmentSize-byte segments. The final segment is shorter when
// originalSize is not a multiple of segmentSize. An out-of-range segment
// index yields 0.
func SegmentLength(originalSize, segmentSize int64, segment int) int64 {
	if originalSize <= 0 || segmentSize <= 0 || segment < 0 {
		return 0
	}
	off := int64(segment) * segmentSize
	remaining := originalSize - off
	if remaining <= 0 {
		return 0
	}
	if remaining > segmentSize {
		return segmentSize
	}
	return remaining
}

// ShardBucket resolves the bucket name for one shard of one segment of
// this object: an explicit PlacementOverride first, otherwise
// buckets[(seed+segment+shard) % len(buckets)] over m.Buckets in the exact
// order it was stored.
//
// This is deliberately a pure function of the metadata item alone (plus
// seed, which is itself derived only from m.UploadID - see
// placement.SeedFromUploadID) and never touches a live Placer's currently
// registered buckets. m.Buckets is a snapshot taken at upload time: if the
// bucket list configured at upload time changed afterward, downloads and
// deletes must still resolve the same bucket for the same shard today,
// yesterday, or next year, so they always read it from here rather than
// recomputing it against whatever buckets happen to be configured now.
// Resolving the returned bucket name to an actual repository (and handling
// a name that is no longer registered) is the caller's job.
func (m ObjectMetadata) ShardBucket(seed uint64, segment, shard int) (string, error) {
	for _, o := range m.PlacementOverrides {
		if o.Segment == segment && o.Shard == shard {
			return o.BucketName, nil
		}
	}
	if len(m.Buckets) == 0 {
		return "", fmt.Errorf("object metadata has no recorded buckets")
	}
	idx := (seed + uint64(segment) + uint64(shard)) % uint64(len(m.Buckets))
	return m.Buckets[idx].BucketName, nil
}

// StripesIn returns the number of stripes a segment of segmentLength bytes
// is encoded into at the given block size and data shard count. The final
// stripe is zero-padded rather than partial, so this is simply the ceiling
// of segmentLength over one stripe's data bytes.
func StripesIn(segmentLength int64, blockSize, dataShards int) int64 {
	if segmentLength <= 0 || blockSize <= 0 || dataShards <= 0 {
		return 0
	}
	stripeDataBytes := int64(blockSize) * int64(dataShards)
	return (segmentLength + stripeDataBytes - 1) / stripeDataBytes
}
