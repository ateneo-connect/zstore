package shardobjectformat

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"

	zerrors "github.com/zzenonn/zstore/internal/errors"
)

const (
	// Magic identifies a shard object.
	Magic = "ZSH1"

	// FormatVersion is the format version written and expected by this
	// package.
	FormatVersion = 2

	// HeaderSize is the fixed size in bytes of a shard object header.
	HeaderSize = 36
)

// castagnoliTable is the CRC-32C (Castagnoli) table used for the header
// CRC and for every block checksum.
var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// Header is the 36-byte header at the start of every shard object.
type Header struct {
	Version      uint8
	DataShards   uint8
	ParityShards uint8
	ShardIndex   uint8
	BlockSize    uint32
	UploadHash   [12]byte
	ObjectLength uint64
}

// UploadHash returns the first 12 bytes of SHA-256(uploadID), the value
// stored in a shard header to bind it to one upload.
func UploadHash(uploadID string) [12]byte {
	sum := sha256.Sum256([]byte(uploadID))
	var out [12]byte
	copy(out[:], sum[:12])
	return out
}

// maxShardTotal is the largest representable data_shards+parity_shards
// total: DataShards, ParityShards and ShardIndex are each one byte, so
// a shard index runs 0..255 and a total above 256 shards would alias
// two different shards onto the same stored index.
const maxShardTotal = 256

// checkShape validates h's coding shape - counts, block size, object
// length, and index - independent of how h was obtained: ParseHeader
// (after checking magic, CRC and version), MarshalBinary, Validate,
// NewReader, NewWriter, and the exported arithmetic helpers (StripeCount,
// ObjectSize, BlockOffset) all route through this, so a hand-built
// Header that never went through ParseHeader cannot drive this
// package's division or allocation with a zero or out-of-range field.
func (h Header) checkShape() error {
	if h.DataShards == 0 {
		return fmt.Errorf("%w: zero data shards", zerrors.ErrBadShardHeader)
	}
	if h.ParityShards == 0 {
		return fmt.Errorf("%w: zero parity shards", zerrors.ErrBadShardHeader)
	}
	total := int(h.DataShards) + int(h.ParityShards)
	if total > maxShardTotal {
		return fmt.Errorf("%w: total shards %d exceeds %d", zerrors.ErrBadShardHeader, total, maxShardTotal)
	}
	if int(h.ShardIndex) >= total {
		return fmt.Errorf("%w: shard index %d out of range for %d total shards", zerrors.ErrBadShardHeader, h.ShardIndex, total)
	}
	if h.BlockSize == 0 {
		return fmt.Errorf("%w: zero block size", zerrors.ErrBadShardHeader)
	}
	if h.ObjectLength == 0 {
		return fmt.Errorf("%w: zero object length", zerrors.ErrBadShardHeader)
	}
	return nil
}

// MarshalBinary encodes h as the 36-byte big-endian header, computing the
// trailing CRC-32C over bytes 0-31.
func (h Header) MarshalBinary() ([]byte, error) {
	if err := h.checkShape(); err != nil {
		return nil, err
	}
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
	return buf, nil
}

// ParseHeader decodes a 36-byte header, checking the magic, format
// version, header CRC, and coding shape (see checkShape - nonzero
// data/parity counts, a total of at most 256, an in-range shard
// index, a nonzero block size, and a nonzero object length). It does
// not check the header against any expected position in an object;
// call Validate for that.
func ParseHeader(data []byte) (Header, error) {
	if len(data) != HeaderSize {
		return Header{}, fmt.Errorf("%w: header is %d bytes, want %d", zerrors.ErrBadShardHeader, len(data), HeaderSize)
	}
	if string(data[0:4]) != Magic {
		return Header{}, fmt.Errorf("%w: magic %x, want %q", zerrors.ErrBadShardHeader, data[0:4], Magic)
	}
	wantCRC := binary.BigEndian.Uint32(data[32:36])
	gotCRC := crc32.Checksum(data[0:32], castagnoliTable)
	if gotCRC != wantCRC {
		return Header{}, fmt.Errorf("%w: header CRC %08x, computed %08x", zerrors.ErrBadShardHeader, wantCRC, gotCRC)
	}

	h := Header{
		Version:      data[4],
		DataShards:   data[5],
		ParityShards: data[6],
		ShardIndex:   data[7],
		BlockSize:    binary.BigEndian.Uint32(data[8:12]),
		ObjectLength: binary.BigEndian.Uint64(data[24:32]),
	}
	copy(h.UploadHash[:], data[12:24])

	if h.Version != FormatVersion {
		return Header{}, fmt.Errorf("%w: version %d, want %d", zerrors.ErrBadShardHeader, h.Version, FormatVersion)
	}
	if err := h.checkShape(); err != nil {
		return Header{}, err
	}
	return h, nil
}

// Validate checks h, the header actually read from a shard object,
// against want, the header expected at this shard's position, after
// confirming both have a valid coding shape (see checkShape) - want
// may come from a caller that never ran it through ParseHeader. Any
// mismatch means the object was stored under the wrong key, shard index
// or upload.
func (h Header) Validate(want Header) error {
	if err := h.checkShape(); err != nil {
		return err
	}
	if err := want.checkShape(); err != nil {
		return err
	}
	switch {
	case h.DataShards != want.DataShards:
		return fmt.Errorf("%w: shard %d: data shards %d, want %d", zerrors.ErrBadShardHeader, want.ShardIndex, h.DataShards, want.DataShards)
	case h.ParityShards != want.ParityShards:
		return fmt.Errorf("%w: shard %d: parity shards %d, want %d", zerrors.ErrBadShardHeader, want.ShardIndex, h.ParityShards, want.ParityShards)
	case h.ShardIndex != want.ShardIndex:
		return fmt.Errorf("%w: shard %d: header shard index %d, want %d", zerrors.ErrBadShardHeader, want.ShardIndex, h.ShardIndex, want.ShardIndex)
	case h.BlockSize != want.BlockSize:
		return fmt.Errorf("%w: shard %d: block size %d, want %d", zerrors.ErrBadShardHeader, want.ShardIndex, h.BlockSize, want.BlockSize)
	case h.ObjectLength != want.ObjectLength:
		return fmt.Errorf("%w: shard %d: object length %d, want %d", zerrors.ErrBadShardHeader, want.ShardIndex, h.ObjectLength, want.ObjectLength)
	case h.UploadHash != want.UploadHash:
		return fmt.Errorf("%w: shard %d: upload hash mismatch", zerrors.ErrBadShardHeader, want.ShardIndex)
	}
	return nil
}
