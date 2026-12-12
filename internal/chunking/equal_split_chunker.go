package chunking

// EqualSplitChunker implements Equal-Split Chunking (ESC), a chunking
// strategy that divides a file into equally-sized segments with a maximum
// byte size.
//
// Unlike FixedChunker, which creates segments of max size with a smaller
// remainder, EqualSplitChunker distributes bytes as evenly as possible
// across all segments, so no two segments differ by more than 1 byte.
//
// The algorithm:
//  1. Determines the minimum number of segments needed so all segments fit
//     under maxChunkSize: ceil(size / maxChunkSize).
//  2. Distributes bytes evenly across segments (max 1 byte difference).
//
// Example:
//
//	chunker, _ := NewEqualSplitChunker(4 * 1024 * 1024) // 4MB max
//	segments, _ := chunker.Segments(fileSize)
type EqualSplitChunker struct {
	maxChunkSize int64
}

// NewEqualSplitChunker creates a new EqualSplitChunker with the given
// maximum segment size in bytes.
//
// Returns ErrInvalidChunkSize if maxChunkSize is less than or equal to 0.
func NewEqualSplitChunker(maxChunkSize int64) (*EqualSplitChunker, error) {
	if maxChunkSize <= 0 {
		return nil, ErrInvalidChunkSize
	}
	return &EqualSplitChunker{maxChunkSize: maxChunkSize}, nil
}

// Segments returns the segment boundaries for a file of the given size: the
// minimum number of segments so each fits under maxChunkSize, with bytes
// distributed as evenly as possible (segments differ by at most 1 byte).
func (c *EqualSplitChunker) Segments(size int64) ([]Segment, error) {
	if size < 0 {
		return nil, ErrInvalidSize
	}
	if size == 0 {
		return nil, nil
	}

	n := int64((size + c.maxChunkSize - 1) / c.maxChunkSize)
	base := size / n
	remainder := size % n

	segments := make([]Segment, n)
	var off int64
	for i := int64(0); i < n; i++ {
		length := base
		if i < remainder {
			length++
		}
		segments[i] = Segment{Index: int(i), Offset: off, Length: length}
		off += length
	}
	return segments, nil
}
