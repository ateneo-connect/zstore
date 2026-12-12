package service

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
)

// combinations returns all subsets of size k from [0, n), as sorted index slices.
func combinations(n, k int) [][]int {
	var result [][]int
	indices := make([]int, k)
	for i := range indices {
		indices[i] = i
	}

	var next func() bool
	next = func() bool {
		i := k - 1
		for i >= 0 && indices[i] == n-k+i {
			i--
		}
		if i < 0 {
			return false
		}
		indices[i]++
		for j := i + 1; j < k; j++ {
			indices[j] = indices[j-1] + 1
		}
		return true
	}

	for {
		combo := make([]int, k)
		copy(combo, indices)
		result = append(result, combo)
		if !next() {
			break
		}
	}
	return result
}

// TestReconstructFileFromPaths_IndexedSubsets regresses the shard-reassembly bug where
// downloadShards compacted the successful shard list by dropping gaps, and
// ReconstructFileFromPaths assigned shards by list position instead of original shard
// index. Any subset of shards missing a low-index data shard but containing a
// higher-index parity shard would then silently reconstruct corrupted data (exit 0).
func TestReconstructFileFromPaths_IndexedSubsets(t *testing.T) {
	const dataShards = 4
	const parityShards = 2
	const totalShards = dataShards + parityShards

	r := rand.New(rand.NewSource(42))
	original := make([]byte, 1<<20+37) // not an even multiple of shard size
	if _, err := r.Read(original); err != nil {
		t.Fatalf("failed to generate random data: %v", err)
	}

	meta, shards, err := ShardFile(original, dataShards, parityShards)
	if err != nil {
		t.Fatalf("ShardFile failed: %v", err)
	}
	if len(shards) != totalShards {
		t.Fatalf("expected %d shards, got %d", totalShards, len(shards))
	}

	tmpDir := t.TempDir()
	paths := make([]string, totalShards)
	for i, shard := range shards {
		path := filepath.Join(tmpDir, fmt.Sprintf("shard_%d.bin", i))
		if err := os.WriteFile(path, shard, 0o600); err != nil {
			t.Fatalf("failed to write shard %d: %v", i, err)
		}
		paths[i] = path
	}

	// Every subset of exactly dataShards shards (minimum needed to reconstruct) and
	// every subset of dataShards+1 shards (one extra, as a successful download race
	// might produce) must reconstruct the original bytes exactly, regardless of
	// which shards are missing or what order they appear in the input slice.
	for _, k := range []int{dataShards, dataShards + 1} {
		for _, combo := range combinations(totalShards, k) {
			combo := combo
			t.Run(fmt.Sprintf("k=%d/subset=%v", k, combo), func(t *testing.T) {
				indexedShards := make([]IndexedShard, len(combo))
				for i, idx := range combo {
					indexedShards[i] = IndexedShard{Index: idx, Path: paths[idx]}
				}

				reconstructed, err := ReconstructFileFromPaths(indexedShards, meta)
				if err != nil {
					t.Fatalf("ReconstructFileFromPaths failed for subset %v: %v", combo, err)
				}
				if !bytes.Equal(reconstructed, original) {
					t.Fatalf("reconstructed data does not match original for subset %v", combo)
				}
			})
		}
	}
}
