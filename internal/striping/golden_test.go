package striping

import (
	"bytes"
	"encoding/hex"
	"testing"
)

// TestGoldenParityVector locks in the exact parity bytes produced by
// klauspost/reedsolomon's default options for a known input. If a future
// dependency upgrade changes the parity math, this test catches it before
// the golden vector passes and the upgrade merges (see COMMON.md).
//
// Input: "The quick brown fox jumps over the lazy dog!!!!" (47 bytes),
// data_shards=4, parity_shards=2, block_size=12 (one stripe, zero-padded by
// one byte in the last data shard). Computed once with
// reedsolomon.New(4, 2).Split + Encode.
func TestGoldenParityVector(t *testing.T) {
	input := []byte("The quick brown fox jumps over the lazy dog!!!!")
	if len(input) != 47 {
		t.Fatalf("golden input length changed: got %d, want 47", len(input))
	}

	want := [][]byte{
		mustHex(t, "54686520717569636b206272"),
		mustHex(t, "6f776e20666f78206a756d70"),
		mustHex(t, "73206f76657220746865206c"),
		mustHex(t, "617a7920646f672121212100"),
		mustHex(t, "4d10b88594db0616a078532d"),
		mustHex(t, "808cfd6cf7d3fe210c4b7856"),
	}

	enc, err := NewEncoder(4, 2, 12)
	if err != nil {
		t.Fatalf("NewEncoder: %v", err)
	}
	writers, blocks := newCaptureWriters(6)
	if err := enc.EncodeSegment(bytes.NewReader(input), int64(len(input)), writers); err != nil {
		t.Fatalf("EncodeSegment: %v", err)
	}

	for i, w := range want {
		got := blocks[i][0]
		if !bytes.Equal(got, w) {
			t.Errorf("shard %d: got %x, want %x", i, got, w)
		}
	}
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("hex decode: %v", err)
	}
	return b
}
