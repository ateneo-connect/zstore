package chunking

// FixedChunker implements a chunking strategy that divides a file into
// equal-sized segments of a specified size. The final segment may be
// smaller if the file size is not evenly divisible.
//
// Example:
//
//	chunker, _ := NewFixedChunker(1024 * 1024) // 1MB segments
//	segments, _ := chunker.Segments(fileSize)
type FixedChunker struct {
	chunkSize int64
}

// NewFixedChunker creates a new FixedChunker with the specified segment
// size in bytes.
//
// Returns ErrInvalidChunkSize if chunkSize is less than or equal to 0.
func NewFixedChunker(chunkSize int) (*FixedChunker, error) {
	if chunkSize <= 0 {
		return nil, ErrInvalidChunkSize
	}
	return &FixedChunker{chunkSize: int64(chunkSize)}, nil
}

// Segments returns the segment boundaries for a file of the given size,
// each at most chunkSize bytes, with the final segment holding the
// remainder.
func (c *FixedChunker) Segments(size int64) ([]Segment, error) {
	if size < 0 {
		return nil, ErrInvalidSize
	}
	if size == 0 {
		return nil, nil
	}

	n := int((size + c.chunkSize - 1) / c.chunkSize)
	segments := make([]Segment, n)
	for i := 0; i < n; i++ {
		off := int64(i) * c.chunkSize
		length := c.chunkSize
		if off+length > size {
			length = size - off
		}
		segments[i] = Segment{Index: i, Offset: off, Length: length}
	}
	return segments, nil
}
