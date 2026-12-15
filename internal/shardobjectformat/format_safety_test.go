package shardobjectformat

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// TestParseHeaderRetainsStructuralRejections covers "Invalid
// structural fields": a 35-byte header, bad magic, bad CRC, an
// unsupported version with an otherwise-correct CRC, and zero object
// length must all still be rejected by ParseHeader. This exercises
// the same cases TestParseHeaderBadFields already covers, under the
// name the shard-object-format delta names.
func TestParseHeaderRetainsStructuralRejections(t *testing.T) {
	base := workedExampleHeader(1)
	validBuf, err := base.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}

	t.Run("35 bytes", func(t *testing.T) {
		if _, err := ParseHeader(validBuf[:HeaderSize-1]); !errors.Is(err, zerrors.ErrBadShardHeader) {
			t.Fatalf("ParseHeader: err = %v, want ErrBadShardHeader", err)
		}
	})

	t.Run("bad magic", func(t *testing.T) {
		buf := append([]byte{}, validBuf...)
		buf[0] ^= 0xFF
		if _, err := ParseHeader(buf); !errors.Is(err, zerrors.ErrBadShardHeader) {
			t.Fatalf("ParseHeader: err = %v, want ErrBadShardHeader", err)
		}
	})

	t.Run("bad CRC", func(t *testing.T) {
		buf := append([]byte{}, validBuf...)
		buf[HeaderSize-1] ^= 0xFF
		if _, err := ParseHeader(buf); !errors.Is(err, zerrors.ErrBadShardHeader) {
			t.Fatalf("ParseHeader: err = %v, want ErrBadShardHeader", err)
		}
	})

	t.Run("version 3 with correct CRC", func(t *testing.T) {
		buf := append([]byte{}, validBuf...)
		buf[4] = FormatVersion + 1
		crc := crc32.Checksum(buf[0:32], castagnoliTable)
		binary.BigEndian.PutUint32(buf[32:36], crc)
		if _, err := ParseHeader(buf); !errors.Is(err, zerrors.ErrBadShardHeader) {
			t.Fatalf("ParseHeader: err = %v, want ErrBadShardHeader", err)
		}
	})

	t.Run("zero object length", func(t *testing.T) {
		buf := append([]byte{}, validBuf...)
		binary.BigEndian.PutUint64(buf[24:32], 0)
		crc := crc32.Checksum(buf[0:32], castagnoliTable)
		binary.BigEndian.PutUint32(buf[32:36], crc)
		if _, err := ParseHeader(buf); !errors.Is(err, zerrors.ErrBadShardHeader) {
			t.Fatalf("ParseHeader: err = %v, want ErrBadShardHeader", err)
		}
	})
}

// TestHeaderValidationRejectsInvalidExpectedIdentity covers "Valid
// header in the wrong position": a stored header mismatching any one
// of want's coding counts, index, block size, object length, or
// upload hash must be rejected, and so must an invalid want itself -
// Validate must not trust its own "expected" argument any more than
// the header it is checking.
func TestHeaderValidationRejectsInvalidExpectedIdentity(t *testing.T) {
	want := workedExampleHeader(1)

	cases := []struct {
		name   string
		mutate func(h *Header)
	}{
		{"shard index", func(h *Header) { h.ShardIndex = 2 }},
		{"data shards", func(h *Header) { h.DataShards = 5 }},
		{"parity shards", func(h *Header) { h.ParityShards = 3 }},
		{"block size", func(h *Header) { h.BlockSize = 8 }},
		{"object length", func(h *Header) { h.ObjectLength++ }},
		{"upload hash", func(h *Header) { h.UploadHash[0] ^= 0xFF }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := want
			tc.mutate(&got)
			if err := got.Validate(want); !errors.Is(err, zerrors.ErrBadShardHeader) {
				t.Fatalf("Validate: err = %v, want ErrBadShardHeader for mismatched %s", err, tc.name)
			}
		})
	}

	t.Run("invalid expected header itself", func(t *testing.T) {
		badWant := want
		badWant.DataShards = 0
		if err := want.Validate(badWant); !errors.Is(err, zerrors.ErrBadShardHeader) {
			t.Fatalf("Validate: err = %v, want ErrBadShardHeader for an invalid want", err)
		}
	})
}

// TestParseHeaderRejectsUnsafeCodingFields covers "Valid CRC cannot
// authorize unsafe coding fields": a header with a correct checksum
// but zero data shards, zero parity shards, zero block size, a total
// above 256, or a shard index at least equal to its total must still
// be rejected by ParseHeader, before that header could ever drive
// this package's division or allocation.
func TestParseHeaderRejectsUnsafeCodingFields(t *testing.T) {
	base := workedExampleHeader(1)

	rewrite := func(mutate func(h *Header)) []byte {
		h := base
		mutate(&h)
		buf := make([]byte, HeaderSize)
		copy(buf[0:4], Magic)
		buf[4] = h.Version
		buf[5] = h.DataShards
		buf[6] = h.ParityShards
		buf[7] = h.ShardIndex
		binary.BigEndian.PutUint32(buf[8:12], h.BlockSize)
		copy(buf[12:24], h.UploadHash[:])
		binary.BigEndian.PutUint64(buf[24:32], h.ObjectLength)
		binary.BigEndian.PutUint32(buf[32:36], crc32.Checksum(buf[0:32], castagnoliTable))
		return buf
	}

	cases := []struct {
		name   string
		mutate func(h *Header)
	}{
		{"zero data shards", func(h *Header) { h.DataShards = 0 }},
		{"zero parity shards", func(h *Header) { h.ParityShards = 0 }},
		{"zero block size", func(h *Header) { h.BlockSize = 0 }},
		{"total above 256", func(h *Header) { h.DataShards = 255; h.ParityShards = 255 }},
		{"index equal to total", func(h *Header) { h.DataShards = 2; h.ParityShards = 2; h.ShardIndex = 4 }},
		{"index beyond total", func(h *Header) { h.DataShards = 2; h.ParityShards = 2; h.ShardIndex = 9 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			buf := rewrite(tc.mutate)
			if _, err := ParseHeader(buf); !errors.Is(err, zerrors.ErrBadShardHeader) {
				t.Fatalf("ParseHeader: err = %v, want ErrBadShardHeader", err)
			}
		})
	}
}

// TestFormatEntryPointsRejectZeroDimensions covers "Direct callers
// bypass parsing": every exported entry point that accepts a Header
// directly - not just ParseHeader - must reject zero data shards or
// zero block size with ErrBadShardHeader, without panicking and
// without performing any reader/writer I/O.
func TestFormatEntryPointsRejectZeroDimensions(t *testing.T) {
	zeroData := workedExampleHeader(0)
	zeroData.DataShards = 0
	zeroBlockSize := workedExampleHeader(0)
	zeroBlockSize.BlockSize = 0

	for _, bad := range []struct {
		name string
		h    Header
	}{
		{"zero data shards", zeroData},
		{"zero block size", zeroBlockSize},
	} {
		t.Run(bad.name, func(t *testing.T) {
			h := bad.h

			if _, err := h.MarshalBinary(); !errors.Is(err, zerrors.ErrBadShardHeader) {
				t.Errorf("MarshalBinary: err = %v, want ErrBadShardHeader", err)
			}
			if err := h.Validate(h); !errors.Is(err, zerrors.ErrBadShardHeader) {
				t.Errorf("Validate: err = %v, want ErrBadShardHeader", err)
			}
			if _, err := NewReader(func(off, n int64) (io.ReadCloser, error) {
				t.Fatalf("Opener called for NewReader with an invalid header")
				return nil, nil
			}, h); !errors.Is(err, zerrors.ErrBadShardHeader) {
				t.Errorf("NewReader: err = %v, want ErrBadShardHeader", err)
			}
			// failingWriter{} (from writer_test.go) always errors on
			// Write; if NewWriter wrongly tried to write anyway, the
			// returned error would be that "boom" instead of
			// ErrBadShardHeader, so this still proves no write happened.
			if _, err := NewWriter(failingWriter{}, h); !errors.Is(err, zerrors.ErrBadShardHeader) {
				t.Errorf("NewWriter: err = %v, want ErrBadShardHeader", err)
			}
			if _, err := StripeCount(h); !errors.Is(err, zerrors.ErrBadShardHeader) {
				t.Errorf("StripeCount: err = %v, want ErrBadShardHeader", err)
			}
			if _, err := ObjectSize(h); !errors.Is(err, zerrors.ErrBadShardHeader) {
				t.Errorf("ObjectSize: err = %v, want ErrBadShardHeader", err)
			}
			if _, err := BlockOffset(h, 0); !errors.Is(err, zerrors.ErrBadShardHeader) {
				t.Errorf("BlockOffset: err = %v, want ErrBadShardHeader", err)
			}
		})
	}
}

// TestFormatSizeArithmeticRejectsOverflow covers "Extreme lengths and
// offsets": stripe-count arithmetic must not wrap for an object
// length near MaxUint64, an object size or block offset that would
// not fit in a nonnegative int64 must be rejected rather than
// silently truncated, and constructing a Reader over such a header
// must reject it before ever opening a stream.
func TestFormatSizeArithmeticRejectsOverflow(t *testing.T) {
	h := Header{
		Version: FormatVersion, DataShards: 1, ParityShards: 1, ShardIndex: 0,
		BlockSize: 1, UploadHash: UploadHash("overflow-test"),
		ObjectLength: math.MaxUint64 - 10,
	}

	stripes, err := StripeCount(h)
	if err != nil {
		t.Fatalf("StripeCount: unexpected error for a count that fits in uint64: %v", err)
	}
	if stripes != h.ObjectLength {
		t.Errorf("StripeCount = %d, want %d (data_shards=1, block_size=1: one stripe per byte)", stripes, h.ObjectLength)
	}

	if _, err := ObjectSize(h); !errors.Is(err, zerrors.ErrBadShardHeader) {
		t.Fatalf("ObjectSize: err = %v, want ErrBadShardHeader for an unrepresentable size", err)
	}

	if _, err := BlockOffset(h, math.MaxUint64/2); !errors.Is(err, zerrors.ErrBadShardHeader) {
		t.Fatalf("BlockOffset: err = %v, want ErrBadShardHeader for an unrepresentable offset", err)
	}

	// NewReader itself only computes StripeCount, which does not
	// overflow here, so construction succeeds - but the very first
	// ReadBlock must reject the unrepresentable ObjectSize before ever
	// calling the Opener (see openSequentialStream).
	r, err := NewReader(func(off, n int64) (io.ReadCloser, error) {
		t.Fatalf("Opener called despite an unrepresentable object size")
		return nil, nil
	}, h)
	if err != nil {
		t.Fatalf("NewReader: unexpected error: %v", err)
	}
	buf := make([]byte, h.BlockSize)
	if err := r.ReadBlock(0, buf); !errors.Is(err, zerrors.ErrBadShardHeader) {
		t.Fatalf("ReadBlock: err = %v, want ErrBadShardHeader before opening any stream", err)
	}
}

// TestCheckedFormatEntryPointsPreserveGoldenObjects covers "Existing
// format bytes remain readable": the checked entry points must
// reproduce the same bytes, stripe counts, object sizes, offsets, and
// reconstructed payload as the existing golden worked-example
// fixtures - this change must not alter the format itself, only add
// validation around it.
func TestCheckedFormatEntryPointsPreserveGoldenObjects(t *testing.T) {
	shards := workedExampleShards(t)

	for i := 0; i < workedDataShards+workedParityShards; i++ {
		h := workedExampleHeader(i)

		stripes, err := StripeCount(h)
		if err != nil {
			t.Fatalf("shard %d: StripeCount: %v", i, err)
		}
		if stripes != workedBlocks {
			t.Fatalf("shard %d: StripeCount = %d, want %d", i, stripes, workedBlocks)
		}

		got := workedExampleObject(t, i, shards)

		size, err := ObjectSize(h)
		if err != nil {
			t.Fatalf("shard %d: ObjectSize: %v", i, err)
		}
		if size != int64(len(got)) {
			t.Fatalf("shard %d: ObjectSize = %d, want %d (the golden object's own length)", i, size, len(got))
		}

		for j := uint64(0); j < workedBlocks; j++ {
			off, err := BlockOffset(h, j)
			if err != nil {
				t.Fatalf("shard %d block %d: BlockOffset: %v", i, j, err)
			}
			wantOff := int64(HeaderSize) + int64(j)*(4+int64(workedBlockSize))
			if off != wantOff {
				t.Fatalf("shard %d block %d: BlockOffset = %d, want %d", i, j, off, wantOff)
			}
		}

		wantHex, err := os.ReadFile(filepath.Join("testdata", shardFixtureName(i)))
		if err != nil {
			t.Fatalf("read fixture: %v", err)
		}
		want, err := hex.DecodeString(string(bytes.TrimSpace(wantHex)))
		if err != nil {
			t.Fatalf("decode fixture: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("shard_%d object:\n got  %x\n want %x", i, got, want)
		}

		r, err := NewReader(bytesOpener(got), h)
		if err != nil {
			t.Fatalf("shard %d: NewReader: %v", i, err)
		}
		buf := make([]byte, workedBlockSize)
		for j := uint64(0); j < workedBlocks; j++ {
			if err := r.ReadBlock(j, buf); err != nil {
				t.Fatalf("shard %d block %d: ReadBlock: %v", i, j, err)
			}
			wantBlock := shards[i][j*workedBlockSize : (j+1)*workedBlockSize]
			if !bytes.Equal(buf, wantBlock) {
				t.Fatalf("shard %d block %d: payload mismatch", i, j)
			}
		}
	}
}
