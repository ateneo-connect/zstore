package shardobjectformat

import (
	"fmt"
	"hash/crc32"
	"math"

	zerrors "github.com/zzenonn/zstore/internal/errors"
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

// checkedMulUint64 multiplies a and b, reporting ok=false on overflow
// instead of silently wrapping.
func checkedMulUint64(a, b uint64) (product uint64, ok bool) {
	if a == 0 || b == 0 {
		return 0, true
	}
	product = a * b
	return product, product/a == b
}

// checkedAddUint64 adds a and b, reporting ok=false on overflow
// instead of silently wrapping.
func checkedAddUint64(a, b uint64) (sum uint64, ok bool) {
	sum = a + b
	return sum, sum >= a
}

// toInt64 converts v to a nonnegative int64, reporting ok=false if v
// exceeds MaxInt64 - the Opener/io.Reader contract this package builds
// on (byte offsets and lengths as int64) has no way to address a
// larger range.
func toInt64(v uint64) (int64, bool) {
	if v > math.MaxInt64 {
		return 0, false
	}
	return int64(v), true
}

// BlockOffset returns the byte offset of block j within a shard object
// whose header is h, or ErrBadShardHeader if h's coding shape is
// invalid or that offset is not representable as a nonnegative int64.
func BlockOffset(h Header, j uint64) (int64, error) {
	if err := h.checkShape(); err != nil {
		return 0, err
	}
	frameBytes, ok := checkedMulUint64(j, uint64(frameSize(h.BlockSize)))
	if !ok {
		return 0, fmt.Errorf("%w: block %d offset overflows", zerrors.ErrBadShardHeader, j)
	}
	total, ok := checkedAddUint64(frameBytes, HeaderSize)
	if !ok {
		return 0, fmt.Errorf("%w: block %d offset overflows", zerrors.ErrBadShardHeader, j)
	}
	offset, ok := toInt64(total)
	if !ok {
		return 0, fmt.Errorf("%w: block %d offset %d exceeds the representable range", zerrors.ErrBadShardHeader, j, total)
	}
	return offset, nil
}

// StripeCount returns the number of stripes in the object described by
// header h: ceil(object_length / (data_shards * block_size)). Each
// stripe contributes exactly one block to this shard, so this is also
// the shard's block count. The ceiling division is computed from the
// quotient and remainder rather than by adding block_size-1 to
// object_length first, which could overflow uint64 for an object
// length near MaxUint64.
func StripeCount(h Header) (uint64, error) {
	if err := h.checkShape(); err != nil {
		return 0, err
	}
	stripeBytes := uint64(h.DataShards) * uint64(h.BlockSize)
	q := h.ObjectLength / stripeBytes
	if h.ObjectLength%stripeBytes != 0 {
		q++
	}
	return q, nil
}

// ObjectSize returns the total size in bytes of a shard object with
// header h, derived from its object length via StripeCount, or
// ErrBadShardHeader if h's coding shape is invalid or that size is
// not representable as a nonnegative int64.
func ObjectSize(h Header) (int64, error) {
	stripes, err := StripeCount(h)
	if err != nil {
		return 0, err
	}
	frameBytes, ok := checkedMulUint64(stripes, uint64(frameSize(h.BlockSize)))
	if !ok {
		return 0, fmt.Errorf("%w: object size overflows for object length %d", zerrors.ErrBadShardHeader, h.ObjectLength)
	}
	total, ok := checkedAddUint64(frameBytes, HeaderSize)
	if !ok {
		return 0, fmt.Errorf("%w: object size overflows for object length %d", zerrors.ErrBadShardHeader, h.ObjectLength)
	}
	size, ok := toInt64(total)
	if !ok {
		return 0, fmt.Errorf("%w: object size %d exceeds the representable range", zerrors.ErrBadShardHeader, total)
	}
	return size, nil
}
