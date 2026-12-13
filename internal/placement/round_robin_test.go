package placement

import (
	"math"
	"testing"
)

func TestComputePlacement_Deterministic(t *testing.T) {
	p := NewRoundRobinPlacer()
	buckets := []string{"alpha", "beta", "zeta"}
	seed := SeedFromUploadID("01JF3K")

	b1 := p.ComputePlacement(buckets, seed, 5)
	b2 := p.ComputePlacement(buckets, seed, 5)
	if b1 != b2 {
		t.Errorf("ComputePlacement not deterministic: %q vs %q", b1, b2)
	}
}

func TestComputePlacement_DistinctBucketsPerShard(t *testing.T) {
	p := NewRoundRobinPlacer()
	buckets := []string{"a", "b", "c"}
	seed := SeedFromUploadID("some-upload")

	seen := map[string]bool{}
	for shard := 0; shard < len(buckets); shard++ {
		seen[p.ComputePlacement(buckets, seed, shard)] = true
	}
	if len(seen) != len(buckets) {
		t.Errorf("expected %d distinct buckets across shards 0..%d, got %d: %v", len(buckets), len(buckets)-1, len(seen), seen)
	}
}

// TestComputePlacement_WrapsWhenFewerBucketsThanShards covers n < k+m:
// with more shards than buckets, placement must wrap around rather than
// panic or index out of range.
func TestComputePlacement_WrapsWhenFewerBucketsThanShards(t *testing.T) {
	p := NewRoundRobinPlacer()
	buckets := []string{"a", "b"}
	seed := uint64(0)

	b0 := p.ComputePlacement(buckets, seed, 0)
	b2 := p.ComputePlacement(buckets, seed, 2) // wraps onto the same bucket as shard 0
	if b0 != b2 {
		t.Errorf("expected shard 2 to wrap onto the same bucket as shard 0 (%q), got %q", b0, b2)
	}
}

func TestComputePlacement_StableAcrossSeeds(t *testing.T) {
	p := NewRoundRobinPlacer()
	buckets := []string{"a", "b", "c"}

	// Six consecutive shard indices (data_shards+parity_shards=6) mod 3
	// buckets always land exactly twice on each bucket, regardless of
	// seed - what the service-layer "one bucket gone is still tolerable,
	// two gone is not" tests rely on.
	for _, seed := range []uint64{0, 1, 7, 12345} {
		counts := map[string]int{}
		for shard := 0; shard < 6; shard++ {
			counts[p.ComputePlacement(buckets, seed, shard)]++
		}
		for _, name := range buckets {
			if counts[name] != 2 {
				t.Errorf("seed %d: bucket %q got %d shards, want 2 (counts=%v)", seed, name, counts[name], counts)
			}
		}
	}
}

// TestComputePlacement_NoWrapAtMaxUint64Seed covers §4.13: seed+shard can
// wrap past uint64's range for a seed near math.MaxUint64, which would
// shift the whole mapping and could put two shards of one object in the
// same bucket. Reducing each term mod n before adding must avoid that: with
// seed = math.MaxUint64 and n = 3, (seed + 1) alone would wrap to 0, so the
// old (seed+shard)%n formula put shards 0 and 1 in the same bucket.
func TestComputePlacement_NoWrapAtMaxUint64Seed(t *testing.T) {
	p := NewRoundRobinPlacer()
	buckets := []string{"a", "b", "c"}
	seed := uint64(math.MaxUint64)

	b0 := p.ComputePlacement(buckets, seed, 0)
	b1 := p.ComputePlacement(buckets, seed, 1)
	b2 := p.ComputePlacement(buckets, seed, 2)

	if b0 == b1 {
		t.Errorf("shards 0 and 1 both mapped to %q at seed=MaxUint64, n=3 - the wraparound bug", b0)
	}
	if b0 == b2 || b1 == b2 {
		t.Errorf("expected 3 distinct buckets for shards 0,1,2 at seed=MaxUint64, n=3; got %q, %q, %q", b0, b1, b2)
	}
}

func TestSeedFromUploadID_Distinct(t *testing.T) {
	a := SeedFromUploadID("upload-a")
	b := SeedFromUploadID("upload-b")
	if a == b {
		t.Error("expected different upload IDs to produce different seeds")
	}
}
