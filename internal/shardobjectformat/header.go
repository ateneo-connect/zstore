package shardobjectformat

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"

	zerrors "github.com/zzenonn/zstore/internal/errors"
)

const (
	// Magic identifies a version-2 shard object.
	Magic = "ZSH1"

	// FormatVersion is the format version written and expected by this
	// package.
	FormatVersion = 2

	// HeaderSize is the fixed size in bytes of a shard object header.
	HeaderSize = 40
)

// castagnoliTable is the CRC-32C (Castagnoli) table used for the header
// CRC and for every block checksum.
var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// Header is the 40-byte header at the start of every shard object.
type Header struct {
	Version       uint8
	DataShards    uint8
	ParityShards  uint8
	ShardIndex    uint8
	BlockSize     uint32
	SegmentIndex  uint32
	UploadHash    [12]byte
	SegmentLength uint64
}

// UploadHash returns the first 12 bytes of SHA-256(uploadID), the value
// stored in a shard header to bind it to one upload.
func UploadHash(uploadID string) [12]byte {
	sum := sha256.Sum256([]byte(uploadID))
	var out [12]byte
	copy(out[:], sum[:12])
	return out
}

// MarshalBinary encodes h as the 40-byte big-endian header, computing the
// trailing CRC-32C over bytes 0-35.
func (h Header) MarshalBinary() ([]byte, error) {
	buf := make([]byte, HeaderSize)
	copy(buf[0:4], Magic)
	buf[4] = h.Version
	buf[5] = h.DataShards
	buf[6] = h.ParityShards
	buf[7] = h.ShardIndex
	binary.BigEndian.PutUint32(buf[8:12], h.BlockSize)
	binary.BigEndian.PutUint32(buf[12:16], h.SegmentIndex)
	copy(buf[16:28], h.UploadHash[:])
	binary.BigEndian.PutUint64(buf[28:36], h.SegmentLength)
	binary.BigEndian.PutUint32(buf[36:40], crc32.Checksum(buf[0:36], castagnoliTable))
	return buf, nil
}

// ParseHeader decodes a 40-byte header, checking the magic, format
// version, segment length and header CRC. It does not check the header
// against any expected position in an object; call Validate for that.
func ParseHeader(data []byte) (Header, error) {
	if len(data) != HeaderSize {
		return Header{}, fmt.Errorf("%w: header is %d bytes, want %d", zerrors.ErrBadShardHeader, len(data), HeaderSize)
	}
	if string(data[0:4]) != Magic {
		return Header{}, fmt.Errorf("%w: magic %x, want %q", zerrors.ErrBadShardHeader, data[0:4], Magic)
	}
	wantCRC := binary.BigEndian.Uint32(data[36:40])
	gotCRC := crc32.Checksum(data[0:36], castagnoliTable)
	if gotCRC != wantCRC {
		return Header{}, fmt.Errorf("%w: header CRC %08x, computed %08x", zerrors.ErrBadShardHeader, wantCRC, gotCRC)
	}

	h := Header{
		Version:       data[4],
		DataShards:    data[5],
		ParityShards:  data[6],
		ShardIndex:    data[7],
		BlockSize:     binary.BigEndian.Uint32(data[8:12]),
		SegmentIndex:  binary.BigEndian.Uint32(data[12:16]),
		SegmentLength: binary.BigEndian.Uint64(data[28:36]),
	}
	copy(h.UploadHash[:], data[16:28])

	if h.Version != FormatVersion {
		return Header{}, fmt.Errorf("%w: version %d, want %d", zerrors.ErrBadShardHeader, h.Version, FormatVersion)
	}
	if h.SegmentLength == 0 {
		return Header{}, fmt.Errorf("%w: segment length is zero", zerrors.ErrBadShardHeader)
	}
	return h, nil
}

// Validate checks h, the header actually read from a shard object,
// against want, the header expected at this shard's position. Any
// mismatch means the object was stored under the wrong key, segment,
// shard index or upload.
func (h Header) Validate(want Header) error {
	switch {
	case h.DataShards != want.DataShards:
		return fmt.Errorf("%w: shard %d: data shards %d, want %d", zerrors.ErrBadShardHeader, want.ShardIndex, h.DataShards, want.DataShards)
	case h.ParityShards != want.ParityShards:
		return fmt.Errorf("%w: shard %d: parity shards %d, want %d", zerrors.ErrBadShardHeader, want.ShardIndex, h.ParityShards, want.ParityShards)
	case h.ShardIndex != want.ShardIndex:
		return fmt.Errorf("%w: shard %d: header shard index %d, want %d", zerrors.ErrBadShardHeader, want.ShardIndex, h.ShardIndex, want.ShardIndex)
	case h.BlockSize != want.BlockSize:
		return fmt.Errorf("%w: shard %d: block size %d, want %d", zerrors.ErrBadShardHeader, want.ShardIndex, h.BlockSize, want.BlockSize)
	case h.SegmentIndex != want.SegmentIndex:
		return fmt.Errorf("%w: shard %d: segment %d, want %d", zerrors.ErrBadShardHeader, want.ShardIndex, h.SegmentIndex, want.SegmentIndex)
	case h.SegmentLength != want.SegmentLength:
		return fmt.Errorf("%w: shard %d: segment length %d, want %d", zerrors.ErrBadShardHeader, want.ShardIndex, h.SegmentLength, want.SegmentLength)
	case h.UploadHash != want.UploadHash:
		return fmt.Errorf("%w: shard %d: upload hash mismatch", zerrors.ErrBadShardHeader, want.ShardIndex)
	}
	return nil
}
