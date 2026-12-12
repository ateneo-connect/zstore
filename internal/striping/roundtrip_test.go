package striping

import (
	"bytes"
	"errors"
	"math/rand"
	"testing"

	zerrors "github.com/zzenonn/zstore/internal/errors"
)

const (
	testData   = 4
	testParity = 2
	testTotal  = testData + testParity
	testBlock  = 16
)

func encodeToMemory(t *testing.T, data []byte, blockSize int) [][][]byte {
	t.Helper()
	enc, err := NewEncoder(testData, testParity, blockSize)
	if err != nil {
		t.Fatalf("NewEncoder: %v", err)
	}
	writers, blocks := newCaptureWriters(testTotal)
	if err := enc.EncodeSegment(bytes.NewReader(data), int64(len(data)), writers); err != nil {
		t.Fatalf("EncodeSegment: %v", err)
	}
	return blocks
}

func decodeFromMemory(t *testing.T, blocks [][][]byte, blockSize int, length int64, drop []int) []byte {
	t.Helper()
	dec, err := NewDecoder(testData, testParity, blockSize)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}
	srcs := newMemSources(blocks)
	for _, d := range drop {
		srcs[d].(*memSource).fail = true
	}
	var out bytes.Buffer
	if err := dec.DecodeSegment(srcs, &out, length); err != nil {
		t.Fatalf("DecodeSegment drop=%v: %v", drop, err)
	}
	return out.Bytes()
}

// allDropCombinations returns nil (no drop), every single-shard drop, and
// every two-shard drop.
func allDropCombinations(total int) [][]int {
	var out [][]int
	out = append(out, nil)
	for i := 0; i < total; i++ {
		out = append(out, []int{i})
	}
	for i := 0; i < total; i++ {
		for j := i + 1; j < total; j++ {
			out = append(out, []int{i, j})
		}
	}
	return out
}

func TestRoundTripSizesAndDrops(t *testing.T) {
	stripeBytes := testBlock * testData // 64
	sizes := []int{
		0, 1,
		stripeBytes - 1, stripeBytes, stripeBytes + 1, // around one stripe
		stripeBytes*3 - 1, stripeBytes * 3, stripeBytes*3 + 7, // around multiple stripes
	}

	for _, size := range sizes {
		data := make([]byte, size)
		rand.New(rand.NewSource(int64(size) + 1)).Read(data)

		blocks := encodeToMemory(t, data, testBlock)

		for _, drop := range allDropCombinations(testTotal) {
			got := decodeFromMemory(t, blocks, testBlock, int64(size), drop)
			if !bytes.Equal(got, data) {
				t.Fatalf("size=%d drop=%v: round trip mismatch (got %d bytes, want %d)", size, drop, len(got), len(data))
			}
		}
	}
}

// TestRoundTripOneSegment exercises a size spanning multiple stripes well
// beyond a single block, standing in for "at/above one segment" at a scale
// that stays within local test limits (COMMON.md: keep local test data
// under 256 MiB). Segment-sized round trips through real storage are
// covered by the service-layer tests.
func TestRoundTripOneSegment(t *testing.T) {
	const blockSize = 4096
	size := blockSize*testData*8 + 123 // several full stripes plus a partial one
	data := make([]byte, size)
	rand.New(rand.NewSource(99)).Read(data)

	blocks := encodeToMemory(t, data, blockSize)
	for _, drop := range allDropCombinations(testTotal) {
		got := decodeFromMemory(t, blocks, blockSize, int64(size), drop)
		if !bytes.Equal(got, data) {
			t.Fatalf("drop=%v: round trip mismatch", drop)
		}
	}
}

func TestDecodeThreeDropsFails(t *testing.T) {
	data := make([]byte, testBlock*testData*3+5)
	rand.New(rand.NewSource(7)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}
	srcs := newMemSources(blocks)
	for _, d := range []int{0, 1, 2} {
		srcs[d].(*memSource).fail = true
	}
	var out bytes.Buffer
	err = dec.DecodeSegment(srcs, &out, int64(len(data)))
	if err == nil {
		t.Fatal("expected an error with 3 dropped shards (parity=2), got nil")
	}
	if !errors.Is(err, zerrors.ErrStripeUnrecoverable) {
		t.Fatalf("expected ErrStripeUnrecoverable, got: %v", err)
	}
}

func TestEncodeWrongWriterCount(t *testing.T) {
	enc, err := NewEncoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewEncoder: %v", err)
	}
	writers, _ := newCaptureWriters(testTotal - 1)
	if err := enc.EncodeSegment(bytes.NewReader([]byte("x")), 1, writers); err == nil {
		t.Fatal("expected an error for mismatched writer count")
	}
}

func TestDecodeWrongSourceCount(t *testing.T) {
	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}
	srcs := newMemSources(make([][][]byte, testTotal-1))
	var out bytes.Buffer
	if err := dec.DecodeSegment(srcs, &out, 1); err == nil {
		t.Fatal("expected an error for mismatched source count")
	}
}
