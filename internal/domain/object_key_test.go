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
		// No directory component: prefix must be "", not path.Dir's
		// "." - otherwise ListMetadataByPrefix(ctx, "") never finds it.
		{"big.bin", "", "big.bin"},
	}
	for _, c := range cases {
		prefix, fileName := SplitKey(c.key)
		if prefix != c.wantPrefix || fileName != c.wantFileName {
			t.Errorf("SplitKey(%q) = (%q, %q), want (%q, %q)", c.key, prefix, fileName, c.wantPrefix, c.wantFileName)
		}
	}
}
