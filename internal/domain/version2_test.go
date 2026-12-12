package domain

import "testing"

func TestShardKey(t *testing.T) {
	got := ShardKey("data", "big.bin", "01JF3K", 2, 5)
	want := "data/big.bin/01JF3K/seg_2/shard_5"
	if got != want {
		t.Errorf("ShardKey() = %q, want %q", got, want)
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
