package shardobjectformat

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

// testObjectLength is a plausible nonzero object length for tests that
// exercise the Writer or the header directly and don't need it to agree
// with any particular block count.
const testObjectLength = 16

func testHeader(blockSize uint32, shardIndex uint8, objectLength uint64) Header {
	return Header{
		Version:      FormatVersion,
		DataShards:   4,
		ParityShards: 2,
		ShardIndex:   shardIndex,
		BlockSize:    blockSize,
		UploadHash:   UploadHash("writer-test-upload"),
		ObjectLength: objectLength,
	}
}

func TestNewWriterWritesHeader(t *testing.T) {
	h := testHeader(4, 1, testObjectLength)
	var buf bytes.Buffer
	if _, err := NewWriter(&buf, h); err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if buf.Len() != HeaderSize {
		t.Fatalf("after NewWriter, buf has %d bytes, want %d", buf.Len(), HeaderSize)
	}
	got, err := ParseHeader(buf.Bytes())
	if err != nil {
		t.Fatalf("ParseHeader: %v", err)
	}
	if got != h {
		t.Fatalf("header written = %+v, want %+v", got, h)
	}
}

func TestWriterWriteBlockFrame(t *testing.T) {
	h := testHeader(4, 0, testObjectLength)
	var buf bytes.Buffer
	w, err := NewWriter(&buf, h)
	if err != nil {
		t.Fatal(err)
	}
	block := []byte("quic")
	if err := w.WriteBlock(0, block); err != nil {
		t.Fatalf("WriteBlock: %v", err)
	}

	frame := buf.Bytes()[HeaderSize:]
	if len(frame) != 4+len(block) {
		t.Fatalf("frame len = %d, want %d", len(frame), 4+len(block))
	}
	crc := binary.BigEndian.Uint32(frame[:4])
	if crc != BlockChecksum(0, block) {
		t.Fatalf("stored crc = %08x, want %08x", crc, BlockChecksum(0, block))
	}
	if !bytes.Equal(frame[4:], block) {
		t.Fatalf("stored block = %q, want %q", frame[4:], block)
	}
}

func TestWriterOutOfOrder(t *testing.T) {
	h := testHeader(4, 0, testObjectLength)
	var buf bytes.Buffer
	w, err := NewWriter(&buf, h)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteBlock(1, []byte("jump")); err == nil {
		t.Fatal("WriteBlock with idx=1 as first call: want error, got nil")
	}
	if err := w.WriteBlock(0, []byte("quic")); err != nil {
		t.Fatalf("WriteBlock(0): %v", err)
	}
	if err := w.WriteBlock(0, []byte("quic")); err == nil {
		t.Fatal("WriteBlock repeating idx=0: want error, got nil")
	}
	if err := w.WriteBlock(2, []byte("jump")); err == nil {
		t.Fatal("WriteBlock skipping idx=1: want error, got nil")
	}
}

func TestWriterShortBlock(t *testing.T) {
	h := testHeader(4, 0, testObjectLength)
	var buf bytes.Buffer
	w, err := NewWriter(&buf, h)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteBlock(0, []byte("qui")); err == nil {
		t.Fatal("WriteBlock with short block: want error, got nil")
	}
	if err := w.WriteBlock(0, []byte("quick")); err == nil {
		t.Fatal("WriteBlock with long block: want error, got nil")
	}
}

type closeTrackingWriter struct {
	bytes.Buffer
	closed bool
}

func (c *closeTrackingWriter) Close() error {
	c.closed = true
	return nil
}

// TestWriterCloseDoesNotCloseUnderlyingWriter covers the item 5 cleanup:
// the caller owns the underlying writer (upload closes its shard pipes
// itself via closePipes) and must be the one to close it, even when it
// happens to implement io.Closer.
func TestWriterCloseDoesNotCloseUnderlyingWriter(t *testing.T) {
	cw := &closeTrackingWriter{}
	w, err := NewWriter(cw, testHeader(4, 0, testObjectLength))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if cw.closed {
		t.Fatal("Close closed the underlying io.Closer, want it left to the caller")
	}
}

func TestWriterCloseNonCloser(t *testing.T) {
	var buf bytes.Buffer
	w, err := NewWriter(&buf, testHeader(4, 0, testObjectLength))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close on a plain io.Writer: %v", err)
	}
}

type failingWriter struct{}

func (failingWriter) Write(p []byte) (int, error) {
	return 0, errors.New("boom")
}

func TestNewWriterPropagatesWriteError(t *testing.T) {
	if _, err := NewWriter(failingWriter{}, testHeader(4, 0, testObjectLength)); err == nil {
		t.Fatal("NewWriter: want error when the header write fails, got nil")
	}
}

func TestWriterWriteBlockPropagatesWriteError(t *testing.T) {
	var buf bytes.Buffer
	w, err := NewWriter(&buf, testHeader(4, 0, testObjectLength))
	if err != nil {
		t.Fatal(err)
	}
	w.w = failingWriter{}
	if err := w.WriteBlock(0, []byte("quic")); err == nil {
		t.Fatal("WriteBlock: want error when the underlying write fails, got nil")
	}
}
