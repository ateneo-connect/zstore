package shardobjectformat

import (
	"bytes"
	"io"
	"math/rand"
	"testing"

	"github.com/klauspost/reedsolomon"
)

// Worked example from issue #16: 4+2, block size 4, input "The quick
// brown fox jumps over" (30 bytes, 2 stripes), upload id "demo-upload".
const (
	workedInput        = "The quick brown fox jumps over"
	workedUploadID     = "demo-upload"
	workedDataShards   = 4
	workedParityShards = 2
	workedBlockSize    = 4
	workedBlocks       = 2
)

// workedExampleShards builds the 6 shards (4 data, 2 parity) of the
// worked example using klauspost/reedsolomon with default options. It is
// a test-only helper: the production package never imports reedsolomon.
func workedExampleShards(t *testing.T) [][]byte {
	t.Helper()

	stripe := workedDataShards * workedBlockSize
	padded := make([]byte, workedBlocks*stripe)
	copy(padded, workedInput)

	shards := make([][]byte, workedDataShards+workedParityShards)
	for s := 0; s < workedDataShards+workedParityShards; s++ {
		shards[s] = make([]byte, workedBlocks*workedBlockSize)
	}
	for stripeIdx := 0; stripeIdx < workedBlocks; stripeIdx++ {
		off := stripeIdx * stripe
		for s := 0; s < workedDataShards; s++ {
			copy(
				shards[s][stripeIdx*workedBlockSize:(stripeIdx+1)*workedBlockSize],
				padded[off+s*workedBlockSize:off+(s+1)*workedBlockSize],
			)
		}
	}

	enc, err := reedsolomon.New(workedDataShards, workedParityShards)
	if err != nil {
		t.Fatalf("reedsolomon.New: %v", err)
	}
	if err := enc.Encode(shards); err != nil {
		t.Fatalf("Encode: %v", err)
	}
	return shards
}

func workedExampleHeader(shardIndex int) Header {
	return Header{
		Version:      FormatVersion,
		DataShards:   workedDataShards,
		ParityShards: workedParityShards,
		ShardIndex:   uint8(shardIndex),
		BlockSize:    workedBlockSize,
		UploadHash:   UploadHash(workedUploadID),
		ObjectLength: uint64(len(workedInput)),
	}
}

// workedExampleObject serializes shard shardIndex of shards (as returned
// by workedExampleShards) through Writer, returning the exact bytes of
// the shard object.
func workedExampleObject(t *testing.T, shardIndex int, shards [][]byte) []byte {
	t.Helper()

	var buf bytes.Buffer
	w, err := NewWriter(&buf, workedExampleHeader(shardIndex))
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	shard := shards[shardIndex]
	for j := 0; j < workedBlocks; j++ {
		block := shard[j*workedBlockSize : (j+1)*workedBlockSize]
		if err := w.WriteBlock(uint64(j), block); err != nil {
			t.Fatalf("WriteBlock(%d): %v", j, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	return buf.Bytes()
}

// openCall records one Opener invocation, for asserting how many ranged
// reads a Reader issued and at what offsets.
type openCall struct {
	off, n int64
}

// countingOpener is an Opener backed by an in-memory byte slice that
// records every call it serves, and clamps ranges to the available data
// (mimicking a ranged GET against a shorter-than-expected object).
type countingOpener struct {
	data  []byte
	calls []openCall
}

func (c *countingOpener) Open(off, n int64) (io.ReadCloser, error) {
	c.calls = append(c.calls, openCall{off, n})
	start := off
	if start > int64(len(c.data)) {
		start = int64(len(c.data))
	}
	end := start + n
	if end > int64(len(c.data)) {
		end = int64(len(c.data))
	}
	return io.NopCloser(bytes.NewReader(c.data[start:end])), nil
}

// bytesOpener returns a plain Opener over data with no call tracking.
func bytesOpener(data []byte) Opener {
	c := &countingOpener{data: data}
	return c.Open
}

// writeBlocks writes blocks sequentially (0, 1, 2, ...) to w, returning
// an error from the first failing WriteBlock call, if any.
func writeBlocks(w *Writer, blocks [][]byte) error {
	for i, b := range blocks {
		if err := w.WriteBlock(uint64(i), b); err != nil {
			return err
		}
	}
	return nil
}

// assembleObject writes header h and blocks through Writer and returns
// the resulting shard object bytes.
func assembleObject(h Header, blocks [][]byte) ([]byte, error) {
	var buf bytes.Buffer
	w, err := NewWriter(&buf, h)
	if err != nil {
		return nil, err
	}
	if err := writeBlocks(w, blocks); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// buildObject is assembleObject with t.Fatal on error, for tests that
// don't expect the write itself to fail.
func buildObject(t *testing.T, h Header, blocks [][]byte) []byte {
	t.Helper()
	data, err := assembleObject(h, blocks)
	if err != nil {
		t.Fatalf("assembleObject: %v", err)
	}
	return data
}

// randomBlocks returns n deterministically-random blocks of blockSize
// bytes each.
func randomBlocks(n, blockSize int, seed int64) [][]byte {
	r := rand.New(rand.NewSource(seed))
	blocks := make([][]byte, n)
	for i := range blocks {
		b := make([]byte, blockSize)
		r.Read(b)
		blocks[i] = b
	}
	return blocks
}

// mustNewReader is NewReader with t.Fatal on error, for tests whose
// header is already known-valid and that don't themselves exercise
// NewReader's own error return.
func mustNewReader(t *testing.T, open Opener, want Header) *Reader {
	t.Helper()
	r, err := NewReader(open, want)
	if err != nil {
		t.Fatalf("NewReader: %v", err)
	}
	return r
}

// mustObjectSize is ObjectSize with t.Fatal on error, for tests whose
// header is already known-valid.
func mustObjectSize(t *testing.T, h Header) int64 {
	t.Helper()
	size, err := ObjectSize(h)
	if err != nil {
		t.Fatalf("ObjectSize: %v", err)
	}
	return size
}

// mustBlockOffset is BlockOffset with t.Fatal on error, for tests
// whose header is already known-valid.
func mustBlockOffset(t *testing.T, h Header, j uint64) int64 {
	t.Helper()
	off, err := BlockOffset(h, j)
	if err != nil {
		t.Fatalf("BlockOffset: %v", err)
	}
	return off
}
