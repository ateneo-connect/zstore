package domain

import "testing"

func TestShardKey(t *testing.T) {
	got := ShardKey("data", "big.bin", "01JF3K", 5)
	want := "data/big.bin/01JF3K/shard_5"
	if got != want {
		t.Errorf("ShardKey() = %q, want %q", got, want)
	}
}

func TestSplitKey(t *testing.T) {
	cases := []struct {
		key, wantPrefix, wantFileName string
	}{
		{"data/sub/big.bin", "data/sub", "big.bin"},
		{"data/big.bin", "data", "big.bin"},
		// No directory component: prefix is RootPrefix ("."), never "" -
		// DynamoDB's hash key can't be an empty string.
		{"big.bin", RootPrefix, "big.bin"},
	}
	for _, c := range cases {
		prefix, fileName := SplitKey(c.key)
		if prefix != c.wantPrefix || fileName != c.wantFileName {
			t.Errorf("SplitKey(%q) = (%q, %q), want (%q, %q)", c.key, prefix, fileName, c.wantPrefix, c.wantFileName)
		}
	}
}

// TestSplitKeyNormalizesBeforeDecomposition covers the "Nested and root
// keys" scenario: SplitKey must normalize with path.Clean before
// splitting, so "a/./b/../c" decomposes using the cleaned path "a/c"
// rather than literal path.Dir/path.Base on the raw string.
func TestSplitKeyNormalizesBeforeDecomposition(t *testing.T) {
	cases := []struct {
		key, wantPrefix, wantFileName string
	}{
		{"data/sub/big.bin", "data/sub", "big.bin"},
		{"big.bin", RootPrefix, "big.bin"},
		{"a/./b/../c", "a", "c"},
	}
	for _, c := range cases {
		prefix, fileName := SplitKey(c.key)
		if prefix != c.wantPrefix || fileName != c.wantFileName {
			t.Errorf("SplitKey(%q) = (%q, %q), want (%q, %q)", c.key, prefix, fileName, c.wantPrefix, c.wantFileName)
		}
	}
}
