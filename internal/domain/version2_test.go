package domain

import "testing"

func TestShardKey(t *testing.T) {
	got := ShardKey("data", "big.bin", "01JF3K", 5)
	want := "data/big.bin/01JF3K/shard_5"
	if got != want {
		t.Errorf("ShardKey() = %q, want %q", got, want)
	}
}
