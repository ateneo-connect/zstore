// Package chunking computes segment boundaries for dividing a file of known
// size into chunks.
//
// Architecture Role:
// chunking sits between the upload entry points and erasure coding: it
// turns a known file size into an ordered list of byte-range boundaries
// (Segment), one per chunk/segment. It performs no I/O itself and holds no
// buffers - callers read the actual bytes for each boundary from wherever
// the file lives (a local reader for a legacy chunked upload, or a stream
// positioned at the segment's offset for the version-2 streaming path).
//
// Key Concepts:
//   - Segment: one chunk's position (Index, Offset, Length) within a file.
//   - Chunker: a pure strategy for turning a file size into segments.
//
// Usage:
//
//	chunker, _ := chunking.NewFixedChunker(16 * 1024 * 1024)
//	segments, _ := chunker.Segments(fileSize)
//	for _, seg := range segments {
//	    // read seg.Length bytes starting at seg.Offset, shard, upload, ...
//	}
package chunking

import "errors"

// Segment describes one chunk's boundary within a file of known size.
type Segment struct {
	// Index is the zero-based position of this segment in the file.
	Index int

	// Offset is the byte offset of the first byte of this segment within
	// the file.
	Offset int64

	// Length is the number of bytes in this segment.
	Length int64
}

// Chunker computes segment boundaries for a file of a given size.
// Implementations are pure: Segments performs no I/O, may be called
// repeatedly (including with different sizes) on the same Chunker, and is
// safe for concurrent use.
type Chunker interface {
	// Segments returns the ordered segment boundaries covering a file of
	// size bytes. For size == 0, it returns an empty slice. Returns
	// ErrInvalidSize for a negative size.
	Segments(size int64) ([]Segment, error)
}

// Sentinel errors for chunking operations.
var (
	// ErrInvalidChunkSize is returned when an invalid chunk size is specified.
	ErrInvalidChunkSize = errors.New("invalid chunk size: must be greater than 0")

	// ErrInvalidSize is returned when a negative file size is specified.
	ErrInvalidSize = errors.New("invalid size: must be non-negative")
)
