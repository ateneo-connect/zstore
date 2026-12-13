package service

import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/shardobjectformat"
)

// blockingOpenRepo is a fake objectstore.ObjectRepository whose
// OpenReader blocks until ctx is done, simulating a ranged GET that
// never returns headers. Every other method panics if called: this
// fake is only ever used to exercise open's stall bound.
type blockingOpenRepo struct {
	objectstore.ObjectRepository
}

func (r *blockingOpenRepo) OpenReader(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
	<-ctx.Done()
	return nil, -1, ctx.Err()
}

// TestFormattedShardSource_OpenIsBoundByStallTimeout covers S2's
// download half: opening a ranged read must not be allowed to hang
// forever just because the backend never returns headers - it is
// bounded by the same stall timeout as a Read against an already-open
// stream.
func TestFormattedShardSource_OpenIsBoundByStallTimeout(t *testing.T) {
	s := &formattedShardSource{
		ctx:          context.Background(),
		repo:         &blockingOpenRepo{},
		bucketName:   "bucket-a",
		key:          "shard_0",
		want:         shardobjectformat.Header{},
		wantSize:     100,
		stallTimeout: 30 * time.Millisecond,
	}

	start := time.Now()
	_, err := s.open(0, 100)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected an error when OpenReader hangs past the stall timeout, got nil")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("open took %s to fail, want close to the 30ms timeout", elapsed)
	}
}

// ignoresCancellationOpenRepo is a fake objectstore.ObjectRepository
// whose OpenReader never returns at all, not even once its ctx is
// cancelled - standing in for a backend that simply doesn't notice
// cancellation. Every other method panics if called.
type ignoresCancellationOpenRepo struct {
	objectstore.ObjectRepository
}

func (r *ignoresCancellationOpenRepo) OpenReader(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
	select {}
}

// TestFormattedShardSource_OpenReturnsOnTimeoutEvenIfBackendIgnoresCancellation
// covers C6: open must not depend on the backend ever noticing readCtx's
// cancellation to bound itself - it must return the timeout error on its
// own, the moment stallTimeout passes, even against a backend whose
// OpenReader call never returns at all.
func TestFormattedShardSource_OpenReturnsOnTimeoutEvenIfBackendIgnoresCancellation(t *testing.T) {
	s := &formattedShardSource{
		ctx:          context.Background(),
		repo:         &ignoresCancellationOpenRepo{},
		bucketName:   "bucket-a",
		key:          "shard_0",
		want:         shardobjectformat.Header{},
		wantSize:     100,
		stallTimeout: 30 * time.Millisecond,
	}

	start := time.Now()
	_, err := s.open(0, 100)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected an error when OpenReader never returns, got nil")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("open took %s to fail, want close to the 30ms timeout even though the backend ignores cancellation", elapsed)
	}
}

// cyclicChunkedReader always fills as much of p as chunk allows (or less,
// at the end of data), never returning EOF, so Read can be called
// repeatedly without resetting any state - useful for measuring per-call
// allocations.
type cyclicChunkedReader struct {
	data  []byte
	chunk int
}

func (c *cyclicChunkedReader) Read(p []byte) (int, error) {
	n := c.chunk
	if n > len(p) {
		n = len(p)
	}
	if n > len(c.data) {
		n = len(c.data)
	}
	copy(p, c.data[:n])
	return n, nil
}

func (c *cyclicChunkedReader) Close() error { return nil }

func TestStallGuardReader_NoPerReadAllocation(t *testing.T) {
	data := make([]byte, 32*1024)
	rc := &cyclicChunkedReader{data: data, chunk: 32 * 1024}
	_, cancel := context.WithCancel(context.Background())
	g := newStallGuardReader(rc, cancel, time.Hour)
	defer g.Close()

	buf := make([]byte, 1024*1024)
	avg := testing.AllocsPerRun(100, func() {
		if _, err := g.Read(buf); err != nil {
			t.Fatalf("Read: %v", err)
		}
	})
	if avg > 0 {
		t.Fatalf("stallGuardReader.Read allocated %.1f allocs/op, want 0", avg)
	}
}

// ctxAwareBlockingReader simulates an HTTP body whose Read blocks until
// the request context is cancelled, the way real SDK bodies behave when
// stallGuardReader's timer fires.
type ctxAwareBlockingReader struct {
	ctx context.Context
}

func (b *ctxAwareBlockingReader) Read(p []byte) (int, error) {
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *ctxAwareBlockingReader) Close() error { return nil }

func TestStallGuardReader_StalledReadFailsAfterTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	rc := &ctxAwareBlockingReader{ctx: ctx}
	g := newStallGuardReader(rc, cancel, 50*time.Millisecond)
	defer g.Close()

	buf := make([]byte, 1024)
	start := time.Now()
	_, err := g.Read(buf)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected a read error after the stall timeout, got nil")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("Read took %s to fail, want close to the 50ms timeout", elapsed)
	}
}

// TestStallGuardReader_IdleBetweenReadsDoesNotCountAsStall covers S1: the
// timer must run only across a Read call, not the gaps between them. A
// consumer busy elsewhere (decoding a sibling shard's stripe, say) for
// longer than the timeout must not get this shard cancelled out from
// under it, as long as no single Read call itself ever stalls.
func TestStallGuardReader_IdleBetweenReadsDoesNotCountAsStall(t *testing.T) {
	data := []byte("abcdefgh")
	rc := io.NopCloser(bytes.NewReader(data))
	ctx, cancel := context.WithCancel(context.Background())
	g := newStallGuardReader(rc, cancel, 30*time.Millisecond)
	defer g.Close()

	buf := make([]byte, 4)
	if _, err := g.Read(buf); err != nil {
		t.Fatalf("first Read: %v", err)
	}

	// Longer than the stall timeout, with no Read call in progress.
	time.Sleep(100 * time.Millisecond)

	if err := ctx.Err(); err != nil {
		t.Fatalf("context was cancelled during idle time between reads: %v", err)
	}
	if _, err := g.Read(buf); err != nil {
		t.Fatalf("second Read after an idle period: %v", err)
	}
}

func TestStallGuardReader_NormalReadsUnaffected(t *testing.T) {
	data := []byte("hello world, this is a normal read with no stalls")
	rc := io.NopCloser(bytes.NewReader(data))
	_, cancel := context.WithCancel(context.Background())
	g := newStallGuardReader(rc, cancel, time.Hour)
	defer g.Close()

	got, err := io.ReadAll(g)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("got %q, want %q", got, data)
	}
}
