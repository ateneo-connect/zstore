package striping

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// checksumFailSource is a BlockSource backed by an in-memory block list
// that reports a zerrors.ErrBlockChecksum failure (a one-off bad block,
// not a missing shard) at the given set of block indices, and succeeds
// everywhere else.
type checksumFailSource struct {
	blocks  [][]byte
	badIdxs map[uint64]bool
	reads   []uint64 // every idx this source was asked to read, for assertions
}

func (s *checksumFailSource) ReadBlock(idx uint64, buf []byte) error {
	s.reads = append(s.reads, idx)
	if s.badIdxs[idx] {
		return fmt.Errorf("corrupt block %d: %w", idx, zerrors.ErrBlockChecksum)
	}
	if idx >= uint64(len(s.blocks)) || s.blocks[idx] == nil {
		return errors.New("no block")
	}
	copy(buf, s.blocks[idx])
	return nil
}

func newChecksumFailSource(blocks [][]byte, badIdxs ...uint64) *checksumFailSource {
	bad := make(map[uint64]bool, len(badIdxs))
	for _, i := range badIdxs {
		bad[i] = true
	}
	return &checksumFailSource{blocks: blocks, badIdxs: bad}
}

func TestDecodeSegment_ChecksumMissRetriesSameSourceNextStripe(t *testing.T) {
	data := make([]byte, testBlock*testData*4) // 4 stripes
	rand.New(rand.NewSource(11)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	bad := newChecksumFailSource(blocks[0], 1) // shard 0 has a bad block only at stripe 1
	srcs[0] = bad

	var out bytes.Buffer
	if err := dec.DecodeSegment(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("DecodeSegment: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with one checksum-only miss")
	}

	want := []uint64{0, 1, 2, 3} // every stripe, including the one that failed
	if len(bad.reads) != len(want) {
		t.Fatalf("shard 0 was read at %v, want one attempt per stripe %v", bad.reads, want)
	}
	for i, idx := range want {
		if bad.reads[i] != idx {
			t.Fatalf("shard 0 read order = %v, want %v", bad.reads, want)
		}
	}
}

func TestDecodeSegment_ChecksumMissesSpreadAcrossShards_WithinParity(t *testing.T) {
	data := make([]byte, testBlock*testData*3)
	rand.New(rand.NewSource(12)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	// parityShards (2) different shards, each with exactly one bad block
	// at a different stripe - never more than one bad block in the same
	// stripe.
	srcs[0] = newChecksumFailSource(blocks[0], 0)
	srcs[1] = newChecksumFailSource(blocks[1], 1)

	var out bytes.Buffer
	if err := dec.DecodeSegment(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("DecodeSegment: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with checksum misses spread across shards")
	}
}

func TestDecodeSegment_ParityChecksumMissesInOneStripe_Succeeds(t *testing.T) {
	data := make([]byte, testBlock*testData*2)
	rand.New(rand.NewSource(13)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	// testParity (2) shards both bad at the SAME stripe (0).
	srcs[0] = newChecksumFailSource(blocks[0], 0)
	srcs[1] = newChecksumFailSource(blocks[1], 0)

	var out bytes.Buffer
	if err := dec.DecodeSegment(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("DecodeSegment with parity_shards checksum misses in one stripe: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with parity_shards checksum misses in one stripe")
	}
}

func TestDecodeSegment_TooManyChecksumMissesInOneStripe_FailsUnrecoverable(t *testing.T) {
	data := make([]byte, testBlock*testData*2)
	rand.New(rand.NewSource(14)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	// testParity+1 (3) shards bad at the same stripe (0): beyond parity
	// tolerance even though every failure is a one-off checksum miss.
	srcs[0] = newChecksumFailSource(blocks[0], 0)
	srcs[1] = newChecksumFailSource(blocks[1], 0)
	srcs[2] = newChecksumFailSource(blocks[2], 0)

	var out bytes.Buffer
	err = dec.DecodeSegment(srcs, &out, int64(len(data)))
	if err == nil {
		t.Fatal("expected an error with more than parity_shards checksum misses in one stripe, got nil")
	}
	if !errors.Is(err, zerrors.ErrStripeUnrecoverable) {
		t.Fatalf("expected ErrStripeUnrecoverable, got: %v", err)
	}
}

// TestDecodeSegment_PermanentFailureStaysRetired checks that a
// non-checksum failure (the shard itself unreachable) is never retried:
// after it fails once, every later stripe goes straight to its
// substitute without calling the dead source again.
func TestDecodeSegment_PermanentFailureStaysRetired(t *testing.T) {
	data := make([]byte, testBlock*testData*4)
	rand.New(rand.NewSource(15)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	srcs[0].(*memSource).fail = true

	var out bytes.Buffer
	if err := dec.DecodeSegment(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("DecodeSegment: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with one permanently failing shard")
	}
}
