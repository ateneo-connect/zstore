package chunking

import "testing"

// assertContiguous checks that segments are indexed 0..n-1 in order, cover
// [0, size) with no gaps or overlaps, and that no segment is empty.
func assertContiguous(t *testing.T, segments []Segment, size int64) {
	t.Helper()
	var off int64
	for i, seg := range segments {
		if seg.Index != i {
			t.Fatalf("segment %d: Index = %d", i, seg.Index)
		}
		if seg.Offset != off {
			t.Fatalf("segment %d: Offset = %d, want %d", i, seg.Offset, off)
		}
		if seg.Length <= 0 {
			t.Fatalf("segment %d: Length = %d, want > 0", i, seg.Length)
		}
		off += seg.Length
	}
	if off != size {
		t.Fatalf("segments cover %d bytes, want %d", off, size)
	}
}

// Tests for FixedChunker

func TestFixedChunker_NSegments(t *testing.T) {
	chunker, err := NewFixedChunker(256 * 1024)
	if err != nil {
		t.Fatalf("NewFixedChunker: %v", err)
	}

	segments, err := chunker.Segments(1024 * 1024)
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segments) != 4 {
		t.Fatalf("expected 4 segments, got %d", len(segments))
	}
	assertContiguous(t, segments, 1024*1024)
}

func TestFixedChunker_PartialLastSegment(t *testing.T) {
	chunker, err := NewFixedChunker(10)
	if err != nil {
		t.Fatalf("NewFixedChunker: %v", err)
	}

	segments, err := chunker.Segments(32)
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segments) != 4 {
		t.Fatalf("expected 4 segments for 32 bytes with 10 byte chunks, got %d", len(segments))
	}
	assertContiguous(t, segments, 32)
	if last := segments[len(segments)-1]; last.Length != 2 {
		t.Errorf("expected last segment to be 2 bytes, got %d", last.Length)
	}
}

func TestFixedChunker_EmptyFile(t *testing.T) {
	chunker, err := NewFixedChunker(1024)
	if err != nil {
		t.Fatalf("NewFixedChunker: %v", err)
	}

	segments, err := chunker.Segments(0)
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segments) != 0 {
		t.Errorf("expected 0 segments for an empty file, got %d", len(segments))
	}
}

func TestFixedChunker_NegativeSize(t *testing.T) {
	chunker, err := NewFixedChunker(1024)
	if err != nil {
		t.Fatalf("NewFixedChunker: %v", err)
	}
	if _, err := chunker.Segments(-1); err != ErrInvalidSize {
		t.Errorf("expected ErrInvalidSize, got %v", err)
	}
}

func TestFixedChunker_InvalidChunkSize(t *testing.T) {
	testCases := []struct {
		name      string
		chunkSize int
	}{
		{"zero chunk size", 0},
		{"negative chunk size", -10},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewFixedChunker(tc.chunkSize); err != ErrInvalidChunkSize {
				t.Errorf("expected ErrInvalidChunkSize, got %v", err)
			}
		})
	}
}

func TestFixedChunker_ChunkSizeLargerThanFile(t *testing.T) {
	chunker, err := NewFixedChunker(1000)
	if err != nil {
		t.Fatalf("NewFixedChunker: %v", err)
	}

	segments, err := chunker.Segments(100)
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segments) != 1 || segments[0].Length != 100 {
		t.Fatalf("expected a single 100 byte segment, got %+v", segments)
	}
}

func TestFixedChunker_RepeatedCallsAreIndependent(t *testing.T) {
	chunker, err := NewFixedChunker(10)
	if err != nil {
		t.Fatalf("NewFixedChunker: %v", err)
	}

	a, err := chunker.Segments(25)
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	b, err := chunker.Segments(100)
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(a) != 3 || len(b) != 10 {
		t.Fatalf("expected independent results per call, got len(a)=%d len(b)=%d", len(a), len(b))
	}
}

// Tests for EqualSplitChunker (ESC - Equal Split Chunking with max chunk size)

func TestEqualSplitChunker_UnderMaxChunkSize(t *testing.T) {
	chunker, err := NewEqualSplitChunker(1024)
	if err != nil {
		t.Fatalf("NewEqualSplitChunker: %v", err)
	}

	segments, err := chunker.Segments(1000)
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segments) != 1 || segments[0].Length != 1000 {
		t.Fatalf("expected a single 1000 byte segment, got %+v", segments)
	}
}

func TestEqualSplitChunker_DivideEvenly(t *testing.T) {
	fileSize := int64(10 * 1024 * 1024)
	maxChunkSize := int64(4 * 1024 * 1024)

	chunker, err := NewEqualSplitChunker(maxChunkSize)
	if err != nil {
		t.Fatalf("NewEqualSplitChunker: %v", err)
	}

	segments, err := chunker.Segments(fileSize)
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}

	expectedSizes := []int64{3495254, 3495253, 3495253}
	if len(segments) != len(expectedSizes) {
		t.Fatalf("expected %d segments, got %d", len(expectedSizes), len(segments))
	}
	assertContiguous(t, segments, fileSize)
	for i, want := range expectedSizes {
		if segments[i].Length != want {
			t.Errorf("segment %d: expected length %d, got %d", i, want, segments[i].Length)
		}
	}
}

func TestEqualSplitChunker_NotEvenlyDivisible(t *testing.T) {
	chunker, err := NewEqualSplitChunker(4 * 1024 * 1024)
	if err != nil {
		t.Fatalf("NewEqualSplitChunker: %v", err)
	}

	segments, err := chunker.Segments(10)
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segments) != 1 || segments[0].Length != 10 {
		t.Fatalf("expected a single 10 byte segment, got %+v", segments)
	}
}

func TestEqualSplitChunker_EmptyFile(t *testing.T) {
	chunker, err := NewEqualSplitChunker(100)
	if err != nil {
		t.Fatalf("NewEqualSplitChunker: %v", err)
	}

	segments, err := chunker.Segments(0)
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	if len(segments) != 0 {
		t.Errorf("expected 0 segments for an empty file, got %d", len(segments))
	}
}

func TestEqualSplitChunker_NegativeSize(t *testing.T) {
	chunker, err := NewEqualSplitChunker(100)
	if err != nil {
		t.Fatalf("NewEqualSplitChunker: %v", err)
	}
	if _, err := chunker.Segments(-1); err != ErrInvalidSize {
		t.Errorf("expected ErrInvalidSize, got %v", err)
	}
}

func TestEqualSplitChunker_InvalidMaxChunkSize(t *testing.T) {
	testCases := []struct {
		name         string
		maxChunkSize int64
	}{
		{"zero chunk size", 0},
		{"negative chunk size", -1},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewEqualSplitChunker(tc.maxChunkSize); err != ErrInvalidChunkSize {
				t.Errorf("expected ErrInvalidChunkSize, got %v", err)
			}
		})
	}
}

// Edge cases and cross-strategy checks

func TestChunker_VerySmallFiles(t *testing.T) {
	t.Run("FixedChunker tiny file", func(t *testing.T) {
		chunker, err := NewFixedChunker(1024)
		if err != nil {
			t.Fatalf("NewFixedChunker: %v", err)
		}
		for size := int64(1); size <= 2; size++ {
			segments, err := chunker.Segments(size)
			if err != nil {
				t.Fatalf("Segments: %v", err)
			}
			if len(segments) != 1 || segments[0].Length != size {
				t.Fatalf("size %d: expected single segment of %d bytes, got %+v", size, size, segments)
			}
		}
	})

	t.Run("EqualSplitChunker tiny file", func(t *testing.T) {
		for size := int64(1); size <= 2; size++ {
			chunker, err := NewEqualSplitChunker(size)
			if err != nil {
				t.Fatalf("NewEqualSplitChunker: %v", err)
			}
			segments, err := chunker.Segments(size)
			if err != nil {
				t.Fatalf("Segments: %v", err)
			}
			if len(segments) != 1 || segments[0].Length != size {
				t.Fatalf("size %d: expected single segment of %d bytes, got %+v", size, size, segments)
			}
		}
	})
}

func TestChunker_InterfaceCompliance(t *testing.T) {
	var _ Chunker = (*FixedChunker)(nil)
	var _ Chunker = (*EqualSplitChunker)(nil)
}

func TestChunker_SegmentOrder(t *testing.T) {
	t.Run("FixedChunker order", func(t *testing.T) {
		chunker, err := NewFixedChunker(10)
		if err != nil {
			t.Fatalf("NewFixedChunker: %v", err)
		}
		segments, err := chunker.Segments(50)
		if err != nil {
			t.Fatalf("Segments: %v", err)
		}
		assertContiguous(t, segments, 50)
	})

	t.Run("EqualSplitChunker order", func(t *testing.T) {
		chunker, err := NewEqualSplitChunker(25)
		if err != nil {
			t.Fatalf("NewEqualSplitChunker: %v", err)
		}
		segments, err := chunker.Segments(50)
		if err != nil {
			t.Fatalf("Segments: %v", err)
		}
		assertContiguous(t, segments, 50)
	})
}
