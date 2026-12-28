package objectstore

import (
	"sync"
	"time"
)

// inMemoryWriterAt is a simple io.WriterAt over a fixed-size buffer, for
// checking exact downloaded bytes.
type inMemoryWriterAt struct {
	mu   sync.Mutex
	buf  []byte
	logs []time.Time
}

func newInMemoryWriterAt(size int64) *inMemoryWriterAt {
	return &inMemoryWriterAt{buf: make([]byte, size)}
}

func (w *inMemoryWriterAt) WriteAt(p []byte, off int64) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.logs = append(w.logs, time.Now())
	n := copy(w.buf[off:], p)
	return n, nil
}

func (w *inMemoryWriterAt) Bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]byte(nil), w.buf...)
}
