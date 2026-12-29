package striping

import (
	"bytes"
	"math/rand"
	"sync"
	"testing"
)

// gatedSource wraps a BlockSource whose single ReadBlock call blocks
// until the test closes gate, signalling entered first so the test
// knows the call is actually in progress before it releases it - no
// sleeps needed to make the wait deterministic.
type gatedSource struct {
	inner   BlockSource
	entered chan struct{}
	gate    chan struct{}
}

func (s *gatedSource) ReadBlock(idx uint64, buf []byte) error {
	close(s.entered)
	<-s.gate
	return s.inner.ReadBlock(idx, buf)
}

// TestDecode_TraceHookRecordsOneEntryPerReadBlock covers the Trace hook
// against a source whose ReadBlock the test controls via channels: every
// ReadBlock call Decode makes must produce exactly one BlockWait, with
// the right stripe/source/kind/bytes and a non-negative wait.
func TestDecode_TraceHookRecordsOneEntryPerReadBlock(t *testing.T) {
	data := make([]byte, testBlock*testData) // 1 stripe
	rand.New(rand.NewSource(51)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	entered := make(chan struct{})
	gate := make(chan struct{})
	srcs[0] = &gatedSource{inner: srcs[0], entered: entered, gate: gate}

	var mu sync.Mutex
	var entries []BlockWait
	dec.Trace = func(w BlockWait) {
		mu.Lock()
		defer mu.Unlock()
		entries = append(entries, w)
	}

	errCh := make(chan error, 1)
	var out bytes.Buffer
	go func() { errCh <- dec.Decode(srcs, &out, int64(len(data))) }()

	<-entered
	close(gate)
	if err := <-errCh; err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with a gated source")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(entries) != testData {
		t.Fatalf("got %d trace entries, want %d (one per data shard read)", len(entries), testData)
	}
	seen := make(map[int]bool)
	for _, e := range entries {
		if e.Stripe != 0 {
			t.Errorf("entry for source %d: stripe = %d, want 0", e.Source, e.Stripe)
		}
		if e.Kind != BlockKindData {
			t.Errorf("entry for source %d: kind = %q, want %q", e.Source, e.Kind, BlockKindData)
		}
		if e.Bytes != testBlock {
			t.Errorf("entry for source %d: bytes = %d, want %d", e.Source, e.Bytes, testBlock)
		}
		if e.Err {
			t.Errorf("entry for source %d: err = true, want false", e.Source)
		}
		if e.Wait < 0 {
			t.Errorf("entry for source %d: wait = %v, want non-negative", e.Source, e.Wait)
		}
		seen[e.Source] = true
	}
	for k := 0; k < testData; k++ {
		if !seen[k] {
			t.Errorf("no trace entry for source %d", k)
		}
	}
}

// TestDecode_TraceHookTagsSpareAndRepairReads covers the other two
// BlockKind values: a spare borrowed for a permanent replacement, a
// spare borrowed transiently for a checksum miss, and a retired source
// recovered by the end-of-stripe repair pass, all in one decode.
func TestDecode_TraceHookTagsSpareAndRepairReads(t *testing.T) {
	data := make([]byte, testBlock*testData*2) // 2 stripes
	rand.New(rand.NewSource(52)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	// Stripe 0: shard 1 blips once (non-checksum) - Decode treats it as a
	// permanent failure and reassigns its slot to pool[0] (shard 4), but
	// shard 1 is healthy again from stripe 1 onward.
	srcs[1] = &flakySource{blocks: blocks[1], plainBad: map[uint64]bool{0: true}, csumBad: map[uint64]bool{}}
	// Stripe 1: shards 2 and 3 both have a checksum miss in the same
	// stripe. The first (shard 2) is filled by pool[1] (shard 5); the
	// second (shard 3) finds every spare already permanently assigned or
	// used, so its slot is only filled by the repair pass retrying shard
	// 1 (retired from stripe 0, not touched yet this stripe).
	srcs[2] = &flakySource{blocks: blocks[2], plainBad: map[uint64]bool{}, csumBad: map[uint64]bool{1: true}}
	srcs[3] = &flakySource{blocks: blocks[3], plainBad: map[uint64]bool{}, csumBad: map[uint64]bool{1: true}}

	var mu sync.Mutex
	var entries []BlockWait
	dec.Trace = func(w BlockWait) {
		mu.Lock()
		defer mu.Unlock()
		entries = append(entries, w)
	}

	var out bytes.Buffer
	if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch")
	}

	mu.Lock()
	defer mu.Unlock()

	find := func(stripe uint64, source int) *BlockWait {
		for i := range entries {
			if entries[i].Stripe == stripe && entries[i].Source == source {
				return &entries[i]
			}
		}
		return nil
	}

	permReplacement := find(0, 4)
	if permReplacement == nil {
		t.Fatal("no trace entry for stripe 0's permanent replacement (source 4)")
	}
	if permReplacement.Kind != BlockKindSpare {
		t.Errorf("stripe 0 source 4: kind = %q, want %q", permReplacement.Kind, BlockKindSpare)
	}
	if permReplacement.Err {
		t.Error("stripe 0 source 4: err = true, want false")
	}

	transientSpare := find(1, 5)
	if transientSpare == nil {
		t.Fatal("no trace entry for stripe 1's transient spare (source 5)")
	}
	if transientSpare.Kind != BlockKindSpare {
		t.Errorf("stripe 1 source 5: kind = %q, want %q", transientSpare.Kind, BlockKindSpare)
	}
	if transientSpare.Err {
		t.Error("stripe 1 source 5: err = true, want false")
	}

	repaired := find(1, 1)
	if repaired == nil {
		t.Fatal("no trace entry for stripe 1's repair-pass read (source 1)")
	}
	if repaired.Kind != BlockKindRepair {
		t.Errorf("stripe 1 source 1: kind = %q, want %q", repaired.Kind, BlockKindRepair)
	}
	if repaired.Err {
		t.Error("stripe 1 source 1: err = true, want false")
	}
}

// TestDecode_NilTraceHookBehavesLikeNoHook checks that a Decoder with no
// Trace hook installed behaves exactly as before: a round trip over a
// mix of healthy and failing sources succeeds without the hook ever
// being consulted (there's nothing to call).
func TestDecode_NilTraceHookBehavesLikeNoHook(t *testing.T) {
	data := make([]byte, testBlock*testData*3)
	rand.New(rand.NewSource(53)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}
	if dec.Trace != nil {
		t.Fatal("new Decoder's Trace must default to nil")
	}

	srcs := newMemSources(blocks)
	srcs[0].(*memSource).fail = true

	var out bytes.Buffer
	if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with Trace left nil")
	}
}
