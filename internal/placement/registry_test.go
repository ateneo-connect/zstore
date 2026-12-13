package placement

import (
	"errors"
	"sort"
	"testing"

	zerrors "github.com/zzenonn/zstore/internal/errors"
)

func TestNew_KnownStrategy(t *testing.T) {
	p, err := New(RoundRobinStrategy)
	if err != nil {
		t.Fatalf("New(%q): %v", RoundRobinStrategy, err)
	}
	if p == nil {
		t.Fatal("New returned a nil Placer")
	}
}

func TestNew_UnknownStrategyRejected(t *testing.T) {
	for _, name := range []string{"", "no-such-strategy"} {
		_, err := New(name)
		if !errors.Is(err, zerrors.ErrUnknownPlacementStrategy) {
			t.Errorf("New(%q): expected ErrUnknownPlacementStrategy, got %v", name, err)
		}
	}
}

func TestStrategies_Sorted(t *testing.T) {
	names := Strategies()
	if len(names) == 0 {
		t.Fatal("expected at least one registered strategy")
	}
	sorted := append([]string(nil), names...)
	sort.Strings(sorted)
	for i := range names {
		if names[i] != sorted[i] {
			t.Fatalf("Strategies() not sorted: %v", names)
		}
	}

	found := false
	for _, n := range names {
		if n == RoundRobinStrategy {
			found = true
		}
	}
	if !found {
		t.Errorf("expected %q in Strategies(), got %v", RoundRobinStrategy, names)
	}
}

// TestContract_AllStrategies loops over every registered placement
// strategy and checks the properties ComputePlacement must hold for any
// of them: determinism, results drawn only from the given bucket list,
// and distinct buckets per shard when there are enough buckets. Placer
// implementations are stateless (see BucketRegistry, which holds the
// actual buckets), so there is no registered-bucket state to vary and
// check independence from.
func TestContract_AllStrategies(t *testing.T) {
	for _, name := range Strategies() {
		name := name
		t.Run(name, func(t *testing.T) {
			buckets := []string{"zeta", "alpha", "beta", "gamma", "delta", "epsilon"}

			p1, err := New(name)
			if err != nil {
				t.Fatalf("New(%q): %v", name, err)
			}

			b1 := p1.ComputePlacement(buckets, 7, 1)
			b2 := p1.ComputePlacement(buckets, 7, 1)
			if b1 != b2 {
				t.Errorf("%s: ComputePlacement not deterministic: %q vs %q", name, b1, b2)
			}

			valid := map[string]bool{}
			for _, b := range buckets {
				valid[b] = true
			}
			for shard := 0; shard < len(buckets); shard++ {
				b := p1.ComputePlacement(buckets, 7, shard)
				if !valid[b] {
					t.Errorf("%s: ComputePlacement(shard=%d) = %q, not one of %v", name, shard, b, buckets)
				}
			}

			seen := map[string]bool{}
			for shard := 0; shard < len(buckets); shard++ {
				seen[p1.ComputePlacement(buckets, 7, shard)] = true
			}
			if len(seen) != len(buckets) {
				t.Errorf("%s: expected %d distinct buckets across %d shards (n >= k+m), got %d: %v", name, len(buckets), len(buckets), len(seen), seen)
			}

			// A second, independently constructed instance must compute
			// the exact same placement: ComputePlacement depends only on
			// its arguments, never on any state of the instance.
			p2, err := New(name)
			if err != nil {
				t.Fatalf("New(%q): %v", name, err)
			}
			for shard := 0; shard < len(buckets); shard++ {
				got1 := p1.ComputePlacement(buckets, 7, shard)
				got2 := p2.ComputePlacement(buckets, 7, shard)
				if got1 != got2 {
					t.Errorf("%s: two instances disagree on ComputePlacement: %q vs %q", name, got1, got2)
				}
			}
		})
	}
}
