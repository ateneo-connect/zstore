package shardobjectformat

import (
	"bytes"
	"encoding/binary"
	"testing"
)

// FuzzReader feeds arbitrary bytes to Reader as the backing object and
// checks it never panics and never returns a block whose bytes don't
// match both the raw input at that offset and their own CRC-32C.
func FuzzReader(f *testing.F) {
	const blocks = 3
	h := testHeader(4, 0, blocks*4*4)
	seedBlocks := randomBlocks(blocks, 4, 1)
	seed, err := assembleObject(h, seedBlocks)
	if err != nil {
		f.Fatalf("assembleObject: %v", err)
	}

	f.Add(seed)
	f.Add([]byte{})
	f.Add(seed[:10])
	f.Add(seed[:HeaderSize])

	corruptHeader := append([]byte{}, seed...)
	corruptHeader[1] ^= 0xFF
	f.Add(corruptHeader)

	corruptBlock := append([]byte{}, seed...)
	corruptBlock[HeaderSize+5] ^= 0xFF
	f.Add(corruptBlock)

	f.Fuzz(func(t *testing.T, data []byte) {
		const blocks = 3
		r := mustNewReader(t, bytesOpener(data), h)
		buf := make([]byte, h.BlockSize)

		for i := uint64(0); i < blocks; i++ {
			err := r.ReadBlock(i, buf)
			if err != nil {
				continue
			}

			off := mustBlockOffset(t, h, i)
			frame := frameSize(h.BlockSize)
			if off+frame > int64(len(data)) {
				t.Fatalf("ReadBlock(%d) succeeded but its frame at [%d:%d) is out of bounds of the %d-byte input", i, off, off+frame, len(data))
			}
			storedCRC := binary.BigEndian.Uint32(data[off : off+4])
			storedBlock := data[off+4 : off+frame]
			if !bytes.Equal(buf, storedBlock) {
				t.Fatalf("ReadBlock(%d) returned %x, want the bytes actually stored at that offset, %x", i, buf, storedBlock)
			}
			if BlockChecksum(i, buf) != storedCRC {
				t.Fatalf("ReadBlock(%d) returned a block whose CRC-32C does not match the stored checksum", i)
			}
		}
	})
}
