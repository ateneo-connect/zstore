package shardobjectformat

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// CRC32C("123456789") must equal the published Castagnoli check value.
func TestCRC32CCheckValue(t *testing.T) {
	got := crc32.Checksum([]byte("123456789"), castagnoliTable)
	const want = 0xE3069283
	if got != want {
		t.Fatalf("crc32c(123456789) = %08x, want %08x", got, want)
	}
}

func TestUploadHash(t *testing.T) {
	got := UploadHash(workedUploadID)
	want, err := hex.DecodeString("d3eb49723c3d3f5ec2e229be")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got[:], want) {
		t.Fatalf("UploadHash(%q) = %x, want %x", workedUploadID, got, want)
	}
}

func TestHeaderMarshalParseRoundTrip(t *testing.T) {
	h := workedExampleHeader(1)
	buf, err := h.MarshalBinary()
	if err != nil {
		t.Fatalf("MarshalBinary: %v", err)
	}
	if len(buf) != HeaderSize {
		t.Fatalf("MarshalBinary len = %d, want %d", len(buf), HeaderSize)
	}

	got, err := ParseHeader(buf)
	if err != nil {
		t.Fatalf("ParseHeader: %v", err)
	}
	if got != h {
		t.Fatalf("ParseHeader roundtrip = %+v, want %+v", got, h)
	}
}

// TestWorkedExample checks the exact 56 bytes of every one of the 6
// shards from the issue's worked example against the hex fixtures in
// testdata/. The parity shards come from klauspost/reedsolomon with
// default options, so this also pins the golden Reed-Solomon vector.
func TestWorkedExample(t *testing.T) {
	shards := workedExampleShards(t)

	for i := 0; i < workedDataShards+workedParityShards; i++ {
		got := workedExampleObject(t, i, shards)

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
	}
}

func shardFixtureName(i int) string {
	return "shard_" + string(rune('0'+i)) + ".hex"
}

func TestHeaderValidateMismatches(t *testing.T) {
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
			err := got.Validate(want)
			if err == nil {
				t.Fatalf("Validate: want error for mismatched %s", tc.name)
			}
			if !errors.Is(err, zerrors.ErrBadShardHeader) {
				t.Fatalf("Validate error = %v, want wrapping ErrBadShardHeader", err)
			}
		})
	}
}

func TestParseHeaderBadFields(t *testing.T) {
	base := workedExampleHeader(1)
	validBuf, err := base.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}

	t.Run("wrong length", func(t *testing.T) {
		if _, err := ParseHeader(validBuf[:HeaderSize-1]); !errors.Is(err, zerrors.ErrBadShardHeader) {
			t.Fatalf("ParseHeader short buffer: err = %v, want ErrBadShardHeader", err)
		}
	})

	t.Run("bad magic", func(t *testing.T) {
		buf := append([]byte{}, validBuf...)
		buf[0] ^= 0xFF
		// Magic is checked before the CRC, so corrupting it alone is
		// enough to trigger the magic error path (and also happens to
		// break the CRC).
		if _, err := ParseHeader(buf); !errors.Is(err, zerrors.ErrBadShardHeader) {
			t.Fatalf("ParseHeader bad magic: err = %v, want ErrBadShardHeader", err)
		}
	})

	t.Run("bad version", func(t *testing.T) {
		buf := append([]byte{}, validBuf...)
		buf[4] = FormatVersion + 1
		// Recompute the header CRC so only the version field is wrong.
		crc := crc32.Checksum(buf[0:32], castagnoliTable)
		binary.BigEndian.PutUint32(buf[32:36], crc)
		if _, err := ParseHeader(buf); !errors.Is(err, zerrors.ErrBadShardHeader) {
			t.Fatalf("ParseHeader bad version: err = %v, want ErrBadShardHeader", err)
		}
	})

	t.Run("bad header crc", func(t *testing.T) {
		buf := append([]byte{}, validBuf...)
		buf[HeaderSize-1] ^= 0xFF
		if _, err := ParseHeader(buf); !errors.Is(err, zerrors.ErrBadShardHeader) {
			t.Fatalf("ParseHeader bad CRC: err = %v, want ErrBadShardHeader", err)
		}
	})

	t.Run("zero object length", func(t *testing.T) {
		// MarshalBinary itself now refuses to encode a zero object
		// length (see checkShape), so this builds the raw bytes a
		// corrupted or malicious stored object could still contain by
		// hand: zero the field directly and recompute the header CRC
		// over the rest, matching the "bad version" subtest's approach.
		buf := append([]byte{}, validBuf...)
		binary.BigEndian.PutUint64(buf[24:32], 0)
		crc := crc32.Checksum(buf[0:32], castagnoliTable)
		binary.BigEndian.PutUint32(buf[32:36], crc)
		if _, err := ParseHeader(buf); !errors.Is(err, zerrors.ErrBadShardHeader) {
			t.Fatalf("ParseHeader zero object length: err = %v, want ErrBadShardHeader", err)
		}
	})
}
