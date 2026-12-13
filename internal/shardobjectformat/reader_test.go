package shardobjectformat

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"

	zerrors "github.com/zzenonn/zstore/internal/errors"
)

func TestReaderRoundTrip(t *testing.T) {
	sizes := []int{1, 4, 4096, 1 << 20}
	counts := []int{1, 5}

	for _, bs := range sizes {
		for _, n := range counts {
			t.Run(fmt.Sprintf("blockSize=%d/blocks=%d", bs, n), func(t *testing.T) {
				h := testHeader(uint32(bs), 3, uint64(n)*4*uint64(bs))
				blocks := randomBlocks(n, bs, 42)
				data := buildObject(t, h, blocks)

				if got := ObjectSize(h); got != int64(len(data)) {
					t.Fatalf("ObjectSize = %d, want %d", got, len(data))
				}

				r := NewReader(bytesOpener(data), h)
				buf := make([]byte, bs)
				for i, want := range blocks {
					if err := r.ReadBlock(uint64(i), buf); err != nil {
						t.Fatalf("ReadBlock(%d): %v", i, err)
					}
					if !bytes.Equal(buf, want) {
						t.Fatalf("block %d mismatch", i)
					}
				}
				if err := r.CheckSize(int64(len(data))); err != nil {
					t.Fatalf("CheckSize: %v", err)
				}
			})
		}
	}
}

func TestReaderOutOfOrderAccess(t *testing.T) {
	bs, n := 4, 5
	h := testHeader(uint32(bs), 1, uint64(n)*4*uint64(bs))
	blocks := randomBlocks(n, bs, 321)
	data := buildObject(t, h, blocks)

	r := NewReader(bytesOpener(data), h)
	buf := make([]byte, bs)
	for _, idx := range []int{3, 0, 4, 1, 2} {
		if err := r.ReadBlock(uint64(idx), buf); err != nil {
			t.Fatalf("ReadBlock(%d): %v", idx, err)
		}
		if !bytes.Equal(buf, blocks[idx]) {
			t.Fatalf("block %d = %x, want %x", idx, buf, blocks[idx])
		}
	}
}

// TestReaderSpareShardAccess reads a single block out of order, as a
// decoder would when pulling one missing block from a spare shard. It
// must cost exactly one ranged read of 4+blockSize bytes at the right
// offset, after the header check.
func TestReaderSpareShardAccess(t *testing.T) {
	bs, n := 4, 10
	h := testHeader(uint32(bs), 4, uint64(n)*4*uint64(bs))
	blocks := randomBlocks(n, bs, 7)
	data := buildObject(t, h, blocks)

	co := &countingOpener{data: data}
	r := NewReader(co.Open, h)
	buf := make([]byte, bs)

	if err := r.ReadBlock(7, buf); err != nil {
		t.Fatalf("ReadBlock(7): %v", err)
	}
	if !bytes.Equal(buf, blocks[7]) {
		t.Fatalf("block 7 = %x, want %x", buf, blocks[7])
	}

	wantFrameSize := int64(4 + bs)
	frameReads := 0
	for _, c := range co.calls {
		if c.n == wantFrameSize {
			frameReads++
			if wantOff := BlockOffset(h, 7); c.off != wantOff {
				t.Fatalf("frame read at offset %d, want %d", c.off, wantOff)
			}
		}
	}
	if frameReads != 1 {
		t.Fatalf("frame-sized (%d byte) reads = %d, want 1; calls: %+v", wantFrameSize, frameReads, co.calls)
	}
	if len(co.calls) != 2 {
		t.Fatalf("total Opener calls = %d, want 2 (header check + frame); calls: %+v", len(co.calls), co.calls)
	}
}

// TestReaderChecksumMiss_KeepsSequentialStreamOpen checks that a block
// checksum failure mid-sequential-read does not force the next block to
// reopen a fresh ranged read: the frame's bytes are fully consumed
// regardless of whether the checksum matched, so the stream stays
// correctly positioned for the following block.
func TestReaderChecksumMiss_KeepsSequentialStreamOpen(t *testing.T) {
	bs, n := 4, 5
	h := testHeader(uint32(bs), 2, uint64(n)*4*uint64(bs))
	blocks := randomBlocks(n, bs, 99)
	data := buildObject(t, h, blocks)

	// Corrupt one byte inside block 1's frame (past its CRC prefix), so
	// only that block's checksum fails.
	block1Off := BlockOffset(h, 1) + 4
	data[block1Off] ^= 0xFF

	co := &countingOpener{data: data}
	r := NewReader(co.Open, h)
	buf := make([]byte, bs)

	for idx := uint64(0); idx < uint64(n); idx++ {
		err := r.ReadBlock(idx, buf)
		if idx == 1 {
			if !errors.Is(err, zerrors.ErrBlockChecksum) {
				t.Fatalf("ReadBlock(1): expected ErrBlockChecksum, got %v", err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("ReadBlock(%d): %v", idx, err)
		}
		if !bytes.Equal(buf, blocks[idx]) {
			t.Fatalf("block %d mismatch", idx)
		}
	}

	if len(co.calls) != 1 {
		t.Fatalf("Opener calls = %d, want 1 (one sequential stream covering the whole object, including past the checksum miss): %+v", len(co.calls), co.calls)
	}
}

// TestReaderDetectsEveryByteFlip flips one bit of every byte position of
// a small shard object in turn (header and both frames) and checks that
// the right error surfaces at the right block, never silent success.
// Flipping a single bit is a deliberate choice: CRC-32 guarantees
// detecting any single-bit error, so this test cannot pass by luck.
func TestReaderDetectsEveryByteFlip(t *testing.T) {
	bs, n := 4, 3
	h := testHeader(uint32(bs), 2, uint64(n)*4*uint64(bs))
	blocks := randomBlocks(n, bs, 99)
	orig := buildObject(t, h, blocks)
	frame := frameSize(h.BlockSize)

	for pos := 0; pos < len(orig); pos++ {
		pos := pos
		t.Run(fmt.Sprintf("byte_%d", pos), func(t *testing.T) {
			corrupted := append([]byte{}, orig...)
			corrupted[pos] ^= 0x01

			r := NewReader(bytesOpener(corrupted), h)
			buf := make([]byte, bs)

			var readErr error
			failedAt := -1
			for i := 0; i < n; i++ {
				if err := r.ReadBlock(uint64(i), buf); err != nil {
					readErr = err
					failedAt = i
					break
				}
			}

			if readErr == nil {
				t.Fatalf("flipped byte %d: want error, got none (silent corruption)", pos)
			}

			if pos < HeaderSize {
				if !errors.Is(readErr, zerrors.ErrBadShardHeader) {
					t.Fatalf("flipped header byte %d: err = %v, want ErrBadShardHeader", pos, readErr)
				}
				return
			}

			wantBlock := int((int64(pos) - HeaderSize) / frame)
			if failedAt != wantBlock {
				t.Fatalf("flipped byte %d: error surfaced at block %d, want block %d", pos, failedAt, wantBlock)
			}
			if !errors.Is(readErr, zerrors.ErrBlockChecksum) {
				t.Fatalf("flipped byte %d (block %d): err = %v, want ErrBlockChecksum", pos, wantBlock, readErr)
			}
		})
	}
}

// TestReaderTruncation truncates a shard object to every length shorter
// than the full object and checks that reading always fails with an
// error wrapping io.ErrUnexpectedEOF, never a silent short result.
func TestReaderTruncation(t *testing.T) {
	bs, n := 4, 4
	h := testHeader(uint32(bs), 5, uint64(n)*4*uint64(bs))
	blocks := randomBlocks(n, bs, 123)
	full := buildObject(t, h, blocks)

	for length := 0; length < len(full); length++ {
		length := length
		t.Run(fmt.Sprintf("len_%d", length), func(t *testing.T) {
			truncated := full[:length]
			r := NewReader(bytesOpener(truncated), h)
			buf := make([]byte, bs)

			var err error
			for i := 0; i < n; i++ {
				if err = r.ReadBlock(uint64(i), buf); err != nil {
					break
				}
			}
			if err == nil {
				t.Fatalf("truncated to %d of %d bytes: want error, got none", length, len(full))
			}
			if !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("truncated to %d of %d bytes: err = %v, want wrapping io.ErrUnexpectedEOF", length, len(full), err)
			}
		})
	}
}

// TestReaderRejectsWrongHeader checks that a shard stored under the
// wrong shard index, shard/parity count, object length or upload is
// rejected, end to end through Reader (not just Header.Validate).
func TestReaderRejectsWrongHeader(t *testing.T) {
	bs, n := 4, 2
	want := testHeader(uint32(bs), 1, uint64(n)*4*uint64(bs))
	blocks := randomBlocks(n, bs, 55)

	cases := []struct {
		name   string
		mutate func(h *Header)
	}{
		{"shard index", func(h *Header) { h.ShardIndex = 9 }},
		{"data shards", func(h *Header) { h.DataShards++ }},
		{"parity shards", func(h *Header) { h.ParityShards++ }},
		{"object length", func(h *Header) { h.ObjectLength++ }},
		{"upload hash", func(h *Header) { h.UploadHash[0] ^= 0xFF }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stored := want
			tc.mutate(&stored)
			data := buildObject(t, stored, blocks)

			r := NewReader(bytesOpener(data), want)
			buf := make([]byte, bs)
			err := r.ReadBlock(0, buf)
			if !errors.Is(err, zerrors.ErrBadShardHeader) {
				t.Fatalf("ReadBlock with wrong %s: err = %v, want ErrBadShardHeader", tc.name, err)
			}
		})
	}
}

func TestReaderOutOfRange(t *testing.T) {
	bs, n := 4, 2
	h := testHeader(uint32(bs), 1, uint64(n)*4*uint64(bs))
	data := buildObject(t, h, randomBlocks(n, bs, 1))
	r := NewReader(bytesOpener(data), h)
	if err := r.ReadBlock(2, make([]byte, bs)); err == nil {
		t.Fatal("ReadBlock(2) with blocks=2: want error, got nil")
	}
}

func TestReaderBufferSizeMismatch(t *testing.T) {
	bs, n := 4, 1
	h := testHeader(uint32(bs), 1, uint64(n)*4*uint64(bs))
	data := buildObject(t, h, randomBlocks(n, bs, 1))
	r := NewReader(bytesOpener(data), h)
	if err := r.ReadBlock(0, make([]byte, bs+1)); err == nil {
		t.Fatal("ReadBlock with oversized buffer: want error, got nil")
	}
	if err := r.ReadBlock(0, make([]byte, bs-1)); err == nil {
		t.Fatal("ReadBlock with undersized buffer: want error, got nil")
	}
}

func TestReaderCheckSize(t *testing.T) {
	bs, n := 4, 3
	h := testHeader(uint32(bs), 0, uint64(n)*4*uint64(bs))
	data := buildObject(t, h, randomBlocks(n, bs, 3))
	r := NewReader(bytesOpener(data), h)

	if err := r.CheckSize(int64(len(data))); err != nil {
		t.Fatalf("CheckSize(correct): %v", err)
	}
	if err := r.CheckSize(int64(len(data) - 1)); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("CheckSize(short): err = %v, want wrapping io.ErrUnexpectedEOF", err)
	}
	if err := r.CheckSize(int64(len(data) + 1)); err == nil {
		t.Fatal("CheckSize(long): want error, got nil")
	}
}

// TestReaderCheckSizeFromObjectLength checks that the expected object
// size Reader compares against comes entirely from the header's object
// length: a header whose object length implies more stripes than the
// object actually holds looks truncated, and one implying fewer stripes
// looks like it has trailing extra bytes, even though the raw object
// bytes never change.
func TestReaderCheckSizeFromObjectLength(t *testing.T) {
	bs, n := 4, 3
	h := testHeader(uint32(bs), 0, uint64(n)*4*uint64(bs))
	data := buildObject(t, h, randomBlocks(n, bs, 11))

	moreStripes := h
	moreStripes.ObjectLength = uint64(n+1) * 4 * uint64(bs)
	if err := NewReader(bytesOpener(data), moreStripes).CheckSize(int64(len(data))); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("CheckSize with object length implying %d stripes: err = %v, want wrapping io.ErrUnexpectedEOF", n+1, err)
	}

	fewerStripes := h
	fewerStripes.ObjectLength = uint64(n-1) * 4 * uint64(bs)
	if err := NewReader(bytesOpener(data), fewerStripes).CheckSize(int64(len(data))); err == nil {
		t.Fatalf("CheckSize with object length implying %d stripes: want error, got nil", n-1)
	}
}

// closeTrackingReadCloser wraps an io.ReadCloser, recording whether Close
// was called.
type closeTrackingReadCloser struct {
	io.ReadCloser
	closed *bool
}

func (c closeTrackingReadCloser) Close() error {
	*c.closed = true
	return c.ReadCloser.Close()
}

// TestReaderClose checks that Close releases a stream left open by
// sequential access, is a no-op when nothing is open, and is safe to call
// more than once.
func TestReaderClose(t *testing.T) {
	bs, n := 4, 5
	h := testHeader(uint32(bs), 6, uint64(n)*4*uint64(bs))
	blocks := randomBlocks(n, bs, 17)
	data := buildObject(t, h, blocks)

	var closed bool
	open := func(off, n int64) (io.ReadCloser, error) {
		rc, err := bytesOpener(data)(off, n)
		if err != nil {
			return nil, err
		}
		return closeTrackingReadCloser{ReadCloser: rc, closed: &closed}, nil
	}

	r := NewReader(open, h)
	if err := r.Close(); err != nil {
		t.Fatalf("Close on a Reader with nothing open: %v", err)
	}

	buf := make([]byte, bs)
	if err := r.ReadBlock(0, buf); err != nil {
		t.Fatalf("ReadBlock(0): %v", err)
	}
	if closed {
		t.Fatal("the sequential stream was closed before Close was called")
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !closed {
		t.Fatal("Close did not close the open stream")
	}
	if err := r.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// TestReaderNoAllocationsInSteadyState checks that a full sequential
// read's allocation count does not grow with the number of blocks: the
// only allocations are the fixed, one-time setup of the Reader and its
// Opener, not per-block work.
func TestReaderNoAllocationsInSteadyState(t *testing.T) {
	bs := 4096
	measure := func(n int) float64 {
		h := testHeader(uint32(bs), 1, uint64(n)*4*uint64(bs))
		blocks := randomBlocks(n, bs, 9)
		data := buildObject(t, h, blocks)
		buf := make([]byte, bs)
		return testing.AllocsPerRun(5, func() {
			r := NewReader(bytesOpener(data), h)
			for i := 0; i < n; i++ {
				if err := r.ReadBlock(uint64(i), buf); err != nil {
					t.Fatal(err)
				}
			}
		})
	}

	small := measure(10)
	large := measure(2000)
	if large > small+1 {
		t.Fatalf("allocations grew with block count: %v allocs for 10 blocks vs %v allocs for 2000 blocks", small, large)
	}
}
