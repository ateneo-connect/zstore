package striping

import (
	"errors"
	"fmt"

	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// captureWriter is a BlockWriter that copies every block it receives (the
// caller may reuse the slice it was given) into an in-memory list, indexed
// by block index.
type captureWriter struct {
	blocks *[][]byte
	closed bool
}

func newCaptureWriters(n int) ([]BlockWriter, [][][]byte) {
	writers := make([]BlockWriter, n)
	blocks := make([][][]byte, n)
	for i := range writers {
		writers[i] = &captureWriter{blocks: &blocks[i]}
	}
	return writers, blocks
}

func (w *captureWriter) WriteBlock(idx uint64, block []byte) error {
	if w.closed {
		return fmt.Errorf("write after close")
	}
	cp := make([]byte, len(block))
	copy(cp, block)
	for uint64(len(*w.blocks)) <= idx {
		*w.blocks = append(*w.blocks, nil)
	}
	(*w.blocks)[idx] = cp
	return nil
}

func (w *captureWriter) Close() error {
	w.closed = true
	return nil
}

// memSource is a BlockSource backed by an in-memory block list, with
// optional injected failure for testing decoder fallback behaviour.
type memSource struct {
	blocks [][]byte
	fail   bool
}

func newMemSources(blocks [][][]byte) []BlockSource {
	srcs := make([]BlockSource, len(blocks))
	for i := range blocks {
		srcs[i] = &memSource{blocks: blocks[i]}
	}
	return srcs
}

func (s *memSource) ReadBlock(idx uint64, buf []byte) error {
	if s.fail {
		return fmt.Errorf("simulated source failure")
	}
	if idx >= uint64(len(s.blocks)) || s.blocks[idx] == nil {
		return fmt.Errorf("no block %d", idx)
	}
	copy(buf, s.blocks[idx])
	return nil
}

// planSource is a BlockSource for randomized tests: it starts healthy, can
// be told to fail with a non-checksum error from a given stripe onward
// (deadFromStripe), separately to fail specific stripes with
// zerrors.ErrBlockChecksum (checksumBad), and separately still to fail a
// specific stripe with a plain (non-checksum) error but recover on every
// other stripe, including later ones (oneOffBad) - a connection blip,
// not lasting damage. All three are set by the test after construction,
// before Decode runs.
type planSource struct {
	blocks         [][]byte
	deadFromStripe uint64 // ^uint64(0): never permanently dead
	checksumBad    map[uint64]bool
	oneOffBad      map[uint64]bool
}

func newPlanSource(blocks [][]byte) *planSource {
	return &planSource{
		blocks: blocks, deadFromStripe: ^uint64(0),
		checksumBad: make(map[uint64]bool), oneOffBad: make(map[uint64]bool),
	}
}

func (s *planSource) ReadBlock(idx uint64, buf []byte) error {
	if idx >= s.deadFromStripe {
		return errors.New("planSource: permanently dead")
	}
	if s.oneOffBad[idx] {
		return errors.New("planSource: transient blip")
	}
	if s.checksumBad[idx] {
		return fmt.Errorf("corrupt block %d: %w", idx, zerrors.ErrBlockChecksum)
	}
	if idx >= uint64(len(s.blocks)) || s.blocks[idx] == nil {
		return fmt.Errorf("no block %d", idx)
	}
	copy(buf, s.blocks[idx])
	return nil
}
