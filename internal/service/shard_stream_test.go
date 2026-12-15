package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"runtime"
	"strings"
	"sync/atomic"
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

// fakeOpenRepo is a fake objectstore.ObjectRepository whose OpenReader
// calls openReader. Every other method panics if called: this fake is
// only ever used to exercise open.
type fakeOpenRepo struct {
	objectstore.ObjectRepository
	openReader func(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error)
}

func (r *fakeOpenRepo) OpenReader(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
	return r.openReader(ctx, key, offset, length)
}

// trackedReadCloser counts its own Close calls, for asserting a
// reader abandoned by open is closed - and closed exactly once.
type trackedReadCloser struct {
	io.Reader
	closed int32
}

func (c *trackedReadCloser) Close() error {
	atomic.AddInt32(&c.closed, 1)
	return nil
}

// newOpenTestSource builds a formattedShardSource around repo with a
// fixed, valid-shaped header, for the P12 open() tests below - none of
// them care about the header's exact contents, only open's
// cancellation/timeout handling.
func newOpenTestSource(ctx context.Context, repo objectstore.ObjectRepository, stallTimeout time.Duration) *formattedShardSource {
	want := shardHeader(4, 2, 0, 16, "upid", 100)
	wantSize, err := shardobjectformat.ObjectSize(want)
	if err != nil {
		panic(err) // want is a fixed, valid-shaped header; this cannot fail
	}
	return &formattedShardSource{
		ctx: ctx, repo: repo, bucketName: "bucket-a", key: "shard_0",
		want: want, wantSize: wantSize,
		stallTimeout: stallTimeout,
	}
}

// TestShardOpenTimeoutClosesAbandonedLateReader covers "Open exceeds
// its timeout": when OpenReader ignores cancellation and only returns
// after open has already given up on it, open must not have waited
// for it, and the reader it eventually returns must still be closed -
// exactly once.
func TestShardOpenTimeoutClosesAbandonedLateReader(t *testing.T) {
	release := make(chan struct{})
	reader := &trackedReadCloser{Reader: strings.NewReader("data")}
	repo := &fakeOpenRepo{openReader: func(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
		<-release // ignores ctx cancellation entirely until released
		return reader, 4, nil
	}}
	s := newOpenTestSource(context.Background(), repo, 30*time.Millisecond)

	start := time.Now()
	_, err := s.open(0, 4)
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("expected a timeout error")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("open took %s to fail, want close to the 30ms timeout", elapsed)
	}
	if atomic.LoadInt32(&reader.closed) != 0 {
		t.Fatal("reader closed before the backend ever returned it")
	}

	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for atomic.LoadInt32(&reader.closed) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := atomic.LoadInt32(&reader.closed); got != 1 {
		t.Fatalf("abandoned late reader closed %d times, want exactly 1", got)
	}
}

// TestShardOpenClosesReaderReturnedWithError covers "Open returns
// both a reader and an error", both for a caller that has already
// stopped waiting and for one that is still waiting:
//   - timeout/cancel: the result arrives after open has already given
//     up, so the worker goroutine that received it from OpenReader must
//     close its non-nil reader itself - open's own select only ever
//     forwards the error, never the reader, in that case.
//   - waiting: the result arrives while open is still waiting on it
//     (a live context, no stall), so finishOpen itself must close the
//     reader before returning the error.
func TestShardOpenClosesReaderReturnedWithError(t *testing.T) {
	for _, mode := range []string{"timeout", "cancel", "waiting"} {
		t.Run(mode, func(t *testing.T) {
			release := make(chan struct{})
			reader := &trackedReadCloser{Reader: strings.NewReader("data")}
			repo := &fakeOpenRepo{openReader: func(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
				if mode != "waiting" {
					<-release
				}
				return reader, 4, errors.New("late backend error with a body attached")
			}}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stall := 30 * time.Millisecond
			switch mode {
			case "cancel":
				stall = 10 * time.Second
				go func() { time.Sleep(20 * time.Millisecond); cancel() }()
			case "waiting":
				stall = 10 * time.Second
			}
			s := newOpenTestSource(ctx, repo, stall)
			if _, err := s.open(0, 4); err == nil {
				t.Fatal("expected an error")
			}
			close(release)
			deadline := time.Now().Add(2 * time.Second)
			for atomic.LoadInt32(&reader.closed) == 0 && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if got := atomic.LoadInt32(&reader.closed); got != 1 {
				t.Errorf("reader returned with an error closed %d times, want exactly 1", got)
			}
		})
	}
}

// TestShardOpenReturnsPromptlyOnCallerCancellation covers "Caller
// cancels an outstanding open": a backend that blocks ignoring its
// context must not keep open waiting past the caller's own
// cancellation, even with the stall timer far from expiry.
func TestShardOpenReturnsPromptlyOnCallerCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	s := newOpenTestSource(ctx, &ignoresCancellationOpenRepo{}, 10*time.Second)

	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	_, err := s.open(0, 4)
	elapsed := time.Since(start)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if elapsed > 250*time.Millisecond {
		t.Fatalf("open took %s to return, want well under the 10s stall timeout", elapsed)
	}
}

// TestShardOpenCancellationOwnsRacingResults covers "Cancellation
// already exists or races a result": a pre-canceled call never starts
// backend I/O, and a result that becomes ready only once the context
// is already canceled is closed once rather than handed to the
// caller.
func TestShardOpenCancellationOwnsRacingResults(t *testing.T) {
	t.Run("pre-canceled never starts backend I/O", func(t *testing.T) {
		var called int32
		repo := &fakeOpenRepo{openReader: func(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
			atomic.AddInt32(&called, 1)
			return nil, 0, nil
		}}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		s := newOpenTestSource(ctx, repo, time.Second)

		_, err := s.open(0, 4)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if atomic.LoadInt32(&called) != 0 {
			t.Error("OpenReader called despite a pre-canceled context")
		}
	})

	t.Run("a result racing cancellation is closed once, never handed to the caller", func(t *testing.T) {
		for i := 0; i < 50; i++ {
			reader := &trackedReadCloser{Reader: strings.NewReader("data")}
			ctx, cancel := context.WithCancel(context.Background())
			// cancel happens-before OpenReader returns, so ctx is
			// already done by the time open's select has to choose
			// between the ready result and the ready ctx.Done() - every
			// outcome of that race must still end up closing reader
			// exactly once and never returning it.
			repo := &fakeOpenRepo{openReader: func(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
				cancel()
				return reader, 4, nil
			}}
			s := newOpenTestSource(ctx, repo, time.Second)

			rc, err := s.open(0, 4)
			if err == nil {
				rc.Close()
				t.Fatalf("iteration %d: open() returned a reader despite the context already being canceled", i)
			}
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("iteration %d: err = %v, want context.Canceled", i, err)
			}

			deadline := time.Now().Add(2 * time.Second)
			for atomic.LoadInt32(&reader.closed) == 0 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if got := atomic.LoadInt32(&reader.closed); got != 1 {
				t.Fatalf("iteration %d: reader closed %d times, want exactly 1", i, got)
			}
		}
	})
}

// TestShardOpenCancellationDoesNotSpawnDrainers covers "Backend
// remains blocked indefinitely": canceling several opens whose
// backend workers stay blocked until teardown must add exactly one
// goroutine per open - its own worker - and nothing else; releasing
// those workers must close every late reader and bring goroutine
// usage back to baseline.
func TestShardOpenCancellationDoesNotSpawnDrainers(t *testing.T) {
	const n = 5
	releases := make([]chan struct{}, n)
	readers := make([]*trackedReadCloser, n)

	runtime.GC()
	baseline := runtime.NumGoroutine()

	for i := 0; i < n; i++ {
		release := make(chan struct{})
		releases[i] = release
		reader := &trackedReadCloser{Reader: strings.NewReader("data")}
		readers[i] = reader
		repo := &fakeOpenRepo{openReader: func(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
			<-release
			return reader, 4, nil
		}}
		ctx, cancel := context.WithCancel(context.Background())
		s := newOpenTestSource(ctx, repo, time.Second)

		go func() {
			time.Sleep(5 * time.Millisecond)
			cancel()
		}()

		start := time.Now()
		_, err := s.open(0, 4)
		if err == nil {
			t.Fatalf("iteration %d: expected an error for a canceled open", i)
		}
		if time.Since(start) > time.Second {
			t.Errorf("iteration %d: open took too long to return", i)
		}
	}

	runtime.GC()
	afterCancel := runtime.NumGoroutine()
	if grew := afterCancel - baseline; grew < n || grew > n+2 {
		t.Errorf("goroutine count grew by %d after %d canceled opens, want close to %d (one blocked worker per open, no extra drainer)", grew, n, n)
	}

	for _, release := range releases {
		close(release)
	}

	deadline := time.Now().Add(5 * time.Second)
	var after int
	for {
		runtime.GC()
		after = runtime.NumGoroutine()
		allClosed := true
		for _, r := range readers {
			if atomic.LoadInt32(&r.closed) == 0 {
				allClosed = false
			}
		}
		if (after <= baseline && allClosed) || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for i, r := range readers {
		if got := atomic.LoadInt32(&r.closed); got != 1 {
			t.Errorf("reader %d closed %d times, want exactly 1", i, got)
		}
	}
	if after > baseline {
		t.Errorf("goroutine count after releasing all workers = %d, want back to baseline %d", after, baseline)
	}
}

// TestShardBodyReadRetainsActiveReadTimeout covers "Stalled body
// read": an active Read against an already-open stream must still be
// bounded by the stall timeout and cancel the request, the same
// behavior TestStallGuardReader_StalledReadFailsAfterTimeout already
// covers under its earlier name.
func TestShardBodyReadRetainsActiveReadTimeout(t *testing.T) {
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

// TestShardBodyReadIgnoresConsumerIdleTime covers "Idle stream between
// reads": a consumer pause longer than the stall timeout between two
// ordinary reads must not cancel anything, the same behavior
// TestStallGuardReader_IdleBetweenReadsDoesNotCountAsStall already
// covers under its earlier name.
func TestShardBodyReadIgnoresConsumerIdleTime(t *testing.T) {
	data := []byte("abcdefgh")
	rc := io.NopCloser(bytes.NewReader(data))
	ctx, cancel := context.WithCancel(context.Background())
	g := newStallGuardReader(rc, cancel, 30*time.Millisecond)
	defer g.Close()

	buf := make([]byte, 4)
	if _, err := g.Read(buf); err != nil {
		t.Fatalf("first Read: %v", err)
	}

	time.Sleep(100 * time.Millisecond)

	if err := ctx.Err(); err != nil {
		t.Fatalf("context was cancelled during idle time between reads: %v", err)
	}
	if _, err := g.Read(buf); err != nil {
		t.Fatalf("second Read after an idle period: %v", err)
	}
}
