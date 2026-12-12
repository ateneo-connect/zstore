package shardobjectformat

import (
	"hash/crc32"
)

// BlockChecksum computes the CRC-32C of the big-endian block index
// followed by the block bytes: crc32c(uint64_be(idx) || block). Including
// the index catches two valid blocks swapped within a shard.
//
// The 8 index bytes are folded in by hand, one table lookup at a time,
// instead of materializing them in a []byte and calling crc32.Update:
// that slice would need to escape to the heap (crc32.Update is opaque to
// escape analysis), allocating on every call. The block itself is still
// handed to crc32.Update, so large blocks still get any hardware
// acceleration the standard library provides.
func BlockChecksum(idx uint64, block []byte) uint32 {
	crc := ^uint32(0)
	for shift := 56; shift >= 0; shift -= 8 {
		crc = castagnoliTable[byte(crc)^byte(idx>>uint(shift))] ^ (crc >> 8)
	}
	return crc32.Update(^crc, castagnoliTable, block)
}

// frameSize returns the size in bytes of one [crc32c][block] frame.
func frameSize(blockSize uint32) int64 {
	return 4 + int64(blockSize)
}

// BlockOffset returns the byte offset of block j within a shard object
// whose header is h.
func BlockOffset(h Header, j uint64) int64 {
	return HeaderSize + int64(j)*frameSize(h.BlockSize)
}

// StripeCount returns the number of stripes in the segment described by
// header h: ceil(segment_length / (data_shards * block_size)). Each
// stripe contributes exactly one block to this shard, so this is also
// the shard's block count.
func StripeCount(h Header) uint64 {
	stripeBytes := uint64(h.DataShards) * uint64(h.BlockSize)
	return (h.SegmentLength + stripeBytes - 1) / stripeBytes
}

// ObjectSize returns the total size in bytes of a shard object with
// header h, derived from its segment length via StripeCount.
func ObjectSize(h Header) int64 {
	return HeaderSize + int64(StripeCount(h))*frameSize(h.BlockSize)
}
