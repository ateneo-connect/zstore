package placement

import "testing"

func TestPlaceShard_Deterministic(t *testing.T) {
	p := NewRoundRobinPlacer()
	// Register out of alphabetical order to exercise the stable sort.
	for _, name := range []string{"zeta", "alpha", "beta"} {
		if err := p.RegisterBucket(name, nil); err != nil {
			t.Fatalf("RegisterBucket(%s): %v", name, err)
		}
	}

	seed := SeedFromUploadID("01JF3K")
	bucket1, _, err := p.PlaceShard(seed, 2, 5)
	if err != nil {
		t.Fatalf("PlaceShard: %v", err)
	}
	bucket2, _, err := p.PlaceShard(seed, 2, 5)
	if err != nil {
		t.Fatalf("PlaceShard: %v", err)
	}
	if bucket1 != bucket2 {
		t.Errorf("PlaceShard not deterministic: %q vs %q", bucket1, bucket2)
	}

	// Same seed, different registration order -> same bucket (stable order).
	p2 := NewRoundRobinPlacer()
	for _, name := range []string{"beta", "zeta", "alpha"} {
		if err := p2.RegisterBucket(name, nil); err != nil {
			t.Fatalf("RegisterBucket(%s): %v", name, err)
		}
	}
	bucket3, _, err := p2.PlaceShard(seed, 2, 5)
	if err != nil {
		t.Fatalf("PlaceShard: %v", err)
	}
	if bucket3 != bucket1 {
		t.Errorf("PlaceShard depends on registration order: %q vs %q", bucket3, bucket1)
	}
}

func TestPlaceShard_SpreadsAcrossBuckets(t *testing.T) {
	p := NewRoundRobinPlacer()
	for _, name := range []string{"a", "b", "c"} {
		if err := p.RegisterBucket(name, nil); err != nil {
			t.Fatalf("RegisterBucket(%s): %v", name, err)
		}
	}

	seed := SeedFromUploadID("some-upload")
	seen := map[string]bool{}
	for shard := 0; shard < 3; shard++ {
		bucket, _, err := p.PlaceShard(seed, 0, shard)
		if err != nil {
			t.Fatalf("PlaceShard: %v", err)
		}
		seen[bucket] = true
	}
	if len(seen) != 3 {
		t.Errorf("expected 3 distinct buckets across shards 0..2, got %d: %v", len(seen), seen)
	}
}

func TestSeedFromUploadID_Distinct(t *testing.T) {
	a := SeedFromUploadID("upload-a")
	b := SeedFromUploadID("upload-b")
	if a == b {
		t.Error("expected different upload IDs to produce different seeds")
	}
}

func TestPlaceShard_NoBuckets(t *testing.T) {
	p := NewRoundRobinPlacer()
	if _, _, err := p.PlaceShard(0, 0, 0); err == nil {
		t.Error("expected an error with no buckets registered")
	}
}
