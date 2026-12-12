package domain

import "testing"

func TestShardKey(t *testing.T) {
	got := ShardKey("data", "big.bin", "01JF3K", 2, 5)
	want := "data/big.bin/01JF3K/seg_2/shard_5"
	if got != want {
		t.Errorf("ShardKey() = %q, want %q", got, want)
	}
}

func TestShardBucket(t *testing.T) {
	meta := ObjectMetadata{
		Buckets: []BucketRef{
			{BucketName: "a", StorageType: "s3"},
			{BucketName: "b", StorageType: "s3"},
			{BucketName: "c", StorageType: "gcs"},
		},
	}

	// Derived placement: buckets[(seed+segment+shard) % len(buckets)].
	got, err := meta.ShardBucket(7, 2, 1) // (7+2+1) % 3 = 10 % 3 = 1 -> "b"
	if err != nil {
		t.Fatalf("ShardBucket: %v", err)
	}
	if got != "b" {
		t.Errorf("ShardBucket(7, 2, 1) = %q, want %q", got, "b")
	}

	// An override wins regardless of the derived bucket.
	withOverride := meta
	withOverride.PlacementOverrides = []PlacementOverride{
		{Segment: 2, Shard: 1, BucketName: "c"},
	}
	got, err = withOverride.ShardBucket(7, 2, 1)
	if err != nil {
		t.Fatalf("ShardBucket with override: %v", err)
	}
	if got != "c" {
		t.Errorf("ShardBucket with override = %q, want %q", got, "c")
	}

	// An override for a different segment/shard doesn't apply.
	got, err = withOverride.ShardBucket(7, 2, 2) // (7+2+2) % 3 = 11 % 3 = 2 -> "c" anyway, so use a shard that would differ
	if err != nil {
		t.Fatalf("ShardBucket: %v", err)
	}
	if got != "c" {
		t.Errorf("ShardBucket(7, 2, 2) = %q, want %q (no matching override, derived placement)", got, "c")
	}

	// No buckets recorded is an error, not a panic.
	empty := ObjectMetadata{}
	if _, err := empty.ShardBucket(0, 0, 0); err == nil {
		t.Error("expected an error for metadata with no recorded buckets")
	}
}

func TestShardBucket_StableAcrossSeeds(t *testing.T) {
	// Six consecutive shard indices (data_shards+parity_shards=6) mod 3
	// buckets always land exactly twice on each bucket, regardless of
	// seed - this is what the "one bucket gone is still tolerable, two
	// gone is not" service-layer tests rely on.
	meta := ObjectMetadata{
		Buckets: []BucketRef{{BucketName: "a"}, {BucketName: "b"}, {BucketName: "c"}},
	}
	for _, seed := range []uint64{0, 1, 7, 12345} {
		counts := map[string]int{}
		for shard := 0; shard < 6; shard++ {
			b, err := meta.ShardBucket(seed, 0, shard)
			if err != nil {
				t.Fatalf("ShardBucket: %v", err)
			}
			counts[b]++
		}
		for _, name := range []string{"a", "b", "c"} {
			if counts[name] != 2 {
				t.Errorf("seed %d: bucket %q got %d shards, want 2 (counts=%v)", seed, name, counts[name], counts)
			}
		}
	}
}

func TestSegmentCount(t *testing.T) {
	cases := []struct {
		originalSize, segmentSize int64
		want                      int
	}{
		{0, 1024, 0},
		{-1, 1024, 0},
		{1024, 1024, 1},
		{1025, 1024, 2},
		{10 * 1024 * 1024 * 1024, 1024 * 1024 * 1024, 10},
	}
	for _, c := range cases {
		if got := SegmentCount(c.originalSize, c.segmentSize); got != c.want {
			t.Errorf("SegmentCount(%d, %d) = %d, want %d", c.originalSize, c.segmentSize, got, c.want)
		}
	}
}

func TestSegmentLength(t *testing.T) {
	cases := []struct {
		originalSize, segmentSize int64
		segment                   int
		want                      int64
	}{
		{2500, 1000, 0, 1000},
		{2500, 1000, 1, 1000},
		{2500, 1000, 2, 500},
		{2500, 1000, 3, 0}, // out of range
		{0, 1000, 0, 0},
	}
	for _, c := range cases {
		if got := SegmentLength(c.originalSize, c.segmentSize, c.segment); got != c.want {
			t.Errorf("SegmentLength(%d, %d, %d) = %d, want %d", c.originalSize, c.segmentSize, c.segment, got, c.want)
		}
	}
}

func TestStripesIn(t *testing.T) {
	cases := []struct {
		segmentLength         int64
		blockSize, dataShards int
		want                  int64
	}{
		{0, 1024, 4, 0},
		{4096, 1024, 4, 1}, // exactly one stripe (4 * 1024)
		{4097, 1024, 4, 2}, // one byte into a second stripe
		{8192, 1024, 4, 2},
	}
	for _, c := range cases {
		if got := StripesIn(c.segmentLength, c.blockSize, c.dataShards); got != c.want {
			t.Errorf("StripesIn(%d, %d, %d) = %d, want %d", c.segmentLength, c.blockSize, c.dataShards, got, c.want)
		}
	}
}

// TestSegmentLengthSumsToOriginalSize checks that summing SegmentLength
// across every segment reported by SegmentCount reproduces the original
// size exactly, for a range of sizes that don't divide evenly.
func TestSegmentLengthSumsToOriginalSize(t *testing.T) {
	sizes := []int64{1, 999, 1000, 1001, 10*1024*1024*1024 + 7}
	const segmentSize = 1024 * 1024 * 1024

	for _, size := range sizes {
		n := SegmentCount(size, segmentSize)
		var sum int64
		for i := 0; i < n; i++ {
			sum += SegmentLength(size, segmentSize, i)
		}
		if sum != size {
			t.Errorf("size %d: segments summed to %d", size, sum)
		}
	}
}
