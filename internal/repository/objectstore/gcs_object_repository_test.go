package objectstore

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// fakeGCSWriter stands in for *storage.Writer: Write always reports success
// (matching the SDK's documented behavior for data within one ChunkSize of
// the end), and the real result of the upload only shows up on Close.
type fakeGCSWriter struct {
	closeErr error
	closed   bool
	written  []byte
}

func (w *fakeGCSWriter) Write(p []byte) (int, error) {
	w.written = append(w.written, p...)
	return len(p), nil
}

func (w *fakeGCSWriter) Close() error {
	w.closed = true
	return w.closeErr
}

func TestUploadViaWriter_CloseErrorIsReported(t *testing.T) {
	writer := &fakeGCSWriter{closeErr: errors.New("commit failed")}
	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := uploadViaWriter(writer, strings.NewReader("hello"), cancel)
	if err == nil {
		t.Fatal("expected an error when Close fails, got nil")
	}
	if !writer.closed {
		t.Error("expected Close to have been called")
	}
}

func TestUploadViaWriter_SucceedsAndCommits(t *testing.T) {
	writer := &fakeGCSWriter{}
	_, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := uploadViaWriter(writer, strings.NewReader("hello"), cancel); err != nil {
		t.Fatalf("uploadViaWriter: %v", err)
	}
	if string(writer.written) != "hello" {
		t.Errorf("written = %q, want %q", writer.written, "hello")
	}
	if !writer.closed {
		t.Error("expected Close to have been called")
	}
}

func TestUploadViaWriter_CopyErrorCancelsInsteadOfClosing(t *testing.T) {
	writer := &fakeGCSWriter{}
	canceled := false
	cancel := context.CancelFunc(func() { canceled = true })

	err := uploadViaWriter(writer, errorReader{errors.New("read failed")}, cancel)
	if err == nil {
		t.Fatal("expected an error when the copy fails, got nil")
	}
	if writer.closed {
		t.Error("Close must not be called after a copy error: it would commit a partial object")
	}
	if !canceled {
		t.Error("expected the writer's context to be canceled after a copy error")
	}
}

type errorReader struct{ err error }

func (r errorReader) Read(p []byte) (int, error) { return 0, r.err }
