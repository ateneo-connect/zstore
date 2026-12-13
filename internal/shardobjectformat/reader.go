package shardobjectformat

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// Opener opens a ranged read of up to n bytes starting at byte offset off
// in a shard object. The returned ReadCloser yields the requested bytes
// and then EOF, or fewer bytes followed by EOF if the object is shorter
// than off+n. The caller closes it.
type Opener func(off, n int64) (io.ReadCloser, error)

// Reader serves the blocks of one shard object, implementing the
// striping.BlockSource contract (ReadBlock) over an Opener. The header is
// validated once and the result cached. Sequential access (idx = the
// previous call's idx, plus one) reuses one open stream opened lazily on
// the first read; any other access pattern opens a ranged read of
// exactly the requested frame.
type Reader struct {
	open   Opener
	want   Header
	blocks uint64

	headerChecked bool
	headerBuf     [HeaderSize]byte

	stream     io.ReadCloser
	streamNext uint64

	haveLast bool
	lastIdx  uint64

	crcBuf [4]byte
}

// NewReader creates a Reader over open, serving the blocks of a shard
// object expected to have header want. The block count is derived from
// want's object length and block size via StripeCount, so the reader
// needs nothing beyond the header to know the shard object's shape.
func NewReader(open Opener, want Header) *Reader {
	return &Reader{
		open:   open,
		want:   want,
		blocks: StripeCount(want),
	}
}

// ReadBlock fills buf (len(buf) == want.BlockSize) with block idx,
// validating the shard header first if it has not been validated yet.
func (r *Reader) ReadBlock(idx uint64, buf []byte) error {
	if uint32(len(buf)) != r.want.BlockSize {
		return fmt.Errorf("shardobjectformat: shard %d: block %d: buffer is %d bytes, want %d", r.want.ShardIndex, idx, len(buf), r.want.BlockSize)
	}
	if idx >= r.blocks {
		return fmt.Errorf("shardobjectformat: shard %d: block %d: out of range (blocks=%d)", r.want.ShardIndex, idx, r.blocks)
	}

	sequential := (!r.haveLast && idx == 0) || (r.haveLast && idx == r.lastIdx+1)

	var err error
	if sequential {
		err = r.readSequential(idx, buf)
	} else {
		r.closeStream()
		err = r.readRanged(idx, buf)
	}
	// readFrame always consumes a full frame's bytes before reporting a
	// checksum mismatch, so this source is correctly positioned for
	// idx+1 whether this read succeeded or only failed its checksum -
	// only a genuine stream error (handled by closing the stream, see
	// readSequential) leaves the position unknown, and this source is
	// retired by the caller in that case regardless.
	r.haveLast = true
	r.lastIdx = idx
	return err
}

// CheckSize returns an error if actual does not match the object size
// implied by the reader's header and block count.
func (r *Reader) CheckSize(actual int64) error {
	want := ObjectSize(r.want)
	if actual == want {
		return nil
	}
	if actual < want {
		return fmt.Errorf("shardobjectformat: shard %d: size %d, want %d: %w", r.want.ShardIndex, actual, want, io.ErrUnexpectedEOF)
	}
	return fmt.Errorf("shardobjectformat: shard %d: size %d, want %d", r.want.ShardIndex, actual, want)
}

// checkHeader parses and validates a freshly-read 40-byte header,
// caching success so later reads skip the check.
func (r *Reader) checkHeader(buf []byte) error {
	h, err := ParseHeader(buf)
	if err != nil {
		return fmt.Errorf("shardobjectformat: shard %d: %w", r.want.ShardIndex, err)
	}
	if err := h.Validate(r.want); err != nil {
		return fmt.Errorf("shardobjectformat: %w", err)
	}
	r.headerChecked = true
	return nil
}

// ensureHeaderRanged validates the header via its own small ranged read,
// unless it has already been validated by some other path.
func (r *Reader) ensureHeaderRanged() error {
	if r.headerChecked {
		return nil
	}
	rc, err := r.open(0, HeaderSize)
	if err != nil {
		return fmt.Errorf("shardobjectformat: shard %d: open header: %w", r.want.ShardIndex, err)
	}
	defer rc.Close()
	if _, err := io.ReadFull(rc, r.headerBuf[:]); err != nil {
		return fmt.Errorf("shardobjectformat: shard %d: read header: %w", r.want.ShardIndex, normalizeShortRead(err))
	}
	return r.checkHeader(r.headerBuf[:])
}

func (r *Reader) readSequential(idx uint64, buf []byte) error {
	if r.stream == nil {
		if err := r.openSequentialStream(idx); err != nil {
			return err
		}
	}
	err := r.readFrame(r.stream, idx, buf)
	if err != nil && !errors.Is(err, zerrors.ErrBlockChecksum) {
		// Unlike a checksum mismatch, a genuine stream error may not
		// have consumed a full frame's bytes, so the stream's position
		// is no longer known to be correct for the next block.
		r.closeStream()
		return err
	}
	r.streamNext = idx + 1
	return err
}

// openSequentialStream lazily opens the stream used for sequential
// reads. Starting from block 0 with the header not yet checked, one open
// covers the header and every block, so the header is read exactly once
// from the same stream used for the blocks. Otherwise the header (if
// still unchecked) is validated separately and the stream opens directly
// at the first requested block.
func (r *Reader) openSequentialStream(fromIdx uint64) error {
	if !r.headerChecked && fromIdx == 0 {
		rc, err := r.open(0, ObjectSize(r.want))
		if err != nil {
			return fmt.Errorf("shardobjectformat: shard %d: open: %w", r.want.ShardIndex, err)
		}
		if _, err := io.ReadFull(rc, r.headerBuf[:]); err != nil {
			rc.Close()
			return fmt.Errorf("shardobjectformat: shard %d: read header: %w", r.want.ShardIndex, normalizeShortRead(err))
		}
		if err := r.checkHeader(r.headerBuf[:]); err != nil {
			rc.Close()
			return err
		}
		r.stream = rc
		r.streamNext = fromIdx
		return nil
	}

	if err := r.ensureHeaderRanged(); err != nil {
		return err
	}
	remaining := r.blocks - fromIdx
	rc, err := r.open(BlockOffset(r.want, fromIdx), int64(remaining)*frameSize(r.want.BlockSize))
	if err != nil {
		return fmt.Errorf("shardobjectformat: shard %d: open: %w", r.want.ShardIndex, err)
	}
	r.stream = rc
	r.streamNext = fromIdx
	return nil
}

func (r *Reader) readRanged(idx uint64, buf []byte) error {
	if err := r.ensureHeaderRanged(); err != nil {
		return err
	}
	rc, err := r.open(BlockOffset(r.want, idx), frameSize(r.want.BlockSize))
	if err != nil {
		return fmt.Errorf("shardobjectformat: shard %d: block %d: open: %w", r.want.ShardIndex, idx, err)
	}
	defer rc.Close()
	return r.readFrame(rc, idx, buf)
}

// readFrame reads one [crc32c][block] frame from src directly into buf
// (the CRC prefix into a fixed 4-byte scratch, the block itself straight
// into the caller's buffer - no block_size-sized buffer of our own),
// verifying the checksum.
func (r *Reader) readFrame(src io.Reader, idx uint64, buf []byte) error {
	if _, err := io.ReadFull(src, r.crcBuf[:]); err != nil {
		return fmt.Errorf("shardobjectformat: shard %d: block %d: %w", r.want.ShardIndex, idx, normalizeShortRead(err))
	}
	stored := binary.BigEndian.Uint32(r.crcBuf[:])
	if _, err := io.ReadFull(src, buf); err != nil {
		return fmt.Errorf("shardobjectformat: shard %d: block %d: %w", r.want.ShardIndex, idx, normalizeShortRead(err))
	}
	computed := BlockChecksum(idx, buf)
	if computed != stored {
		return fmt.Errorf("shardobjectformat: shard %d: block %d: %w: stored %08x computed %08x", r.want.ShardIndex, idx, zerrors.ErrBlockChecksum, stored, computed)
	}
	return nil
}

// Close releases any ranged read this Reader currently has open. Safe to
// call on a Reader with no open stream - for example one whose most
// recent read used readRanged, which always closes its own stream before
// returning - or on one already closed.
func (r *Reader) Close() error {
	if r.stream == nil {
		return nil
	}
	err := r.stream.Close()
	r.stream = nil
	return err
}

func (r *Reader) closeStream() {
	if r.stream != nil {
		r.stream.Close()
		r.stream = nil
	}
}

// normalizeShortRead turns a clean io.EOF (no bytes at all before the
// expected frame) into io.ErrUnexpectedEOF, so every truncation, whether
// it lands mid-frame or exactly on a frame boundary, wraps the same
// sentinel.
func normalizeShortRead(err error) error {
	if errors.Is(err, io.EOF) {
		return io.ErrUnexpectedEOF
	}
	return err
}
