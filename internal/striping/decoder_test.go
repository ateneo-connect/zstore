package striping

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"testing"

	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// checksumFailSource is a BlockSource backed by an in-memory block list
// that reports a zerrors.ErrBlockChecksum failure (a one-off bad block,
// not a missing shard) at the given set of block indices, and succeeds
// everywhere else.
type checksumFailSource struct {
	blocks  [][]byte
	badIdxs map[uint64]bool
	reads   []uint64 // every idx this source was asked to read, for assertions
}

func (s *checksumFailSource) ReadBlock(idx uint64, buf []byte) error {
	s.reads = append(s.reads, idx)
	if s.badIdxs[idx] {
		return fmt.Errorf("corrupt block %d: %w", idx, zerrors.ErrBlockChecksum)
	}
	if idx >= uint64(len(s.blocks)) || s.blocks[idx] == nil {
		return errors.New("no block")
	}
	copy(buf, s.blocks[idx])
	return nil
}

func newChecksumFailSource(blocks [][]byte, badIdxs ...uint64) *checksumFailSource {
	bad := make(map[uint64]bool, len(badIdxs))
	for _, i := range badIdxs {
		bad[i] = true
	}
	return &checksumFailSource{blocks: blocks, badIdxs: bad}
}

func TestDecode_ChecksumMissRetriesSameSourceNextStripe(t *testing.T) {
	data := make([]byte, testBlock*testData*4) // 4 stripes
	rand.New(rand.NewSource(11)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	bad := newChecksumFailSource(blocks[0], 1) // shard 0 has a bad block only at stripe 1
	srcs[0] = bad

	var out bytes.Buffer
	if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with one checksum-only miss")
	}

	want := []uint64{0, 1, 2, 3} // every stripe, including the one that failed
	if len(bad.reads) != len(want) {
		t.Fatalf("shard 0 was read at %v, want one attempt per stripe %v", bad.reads, want)
	}
	for i, idx := range want {
		if bad.reads[i] != idx {
			t.Fatalf("shard 0 read order = %v, want %v", bad.reads, want)
		}
	}
}

func TestDecode_ChecksumMissesSpreadAcrossShards_WithinParity(t *testing.T) {
	data := make([]byte, testBlock*testData*3)
	rand.New(rand.NewSource(12)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	// parityShards (2) different shards, each with exactly one bad block
	// at a different stripe - never more than one bad block in the same
	// stripe.
	srcs[0] = newChecksumFailSource(blocks[0], 0)
	srcs[1] = newChecksumFailSource(blocks[1], 1)

	var out bytes.Buffer
	if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with checksum misses spread across shards")
	}
}

func TestDecode_ParityChecksumMissesInOneStripe_Succeeds(t *testing.T) {
	data := make([]byte, testBlock*testData*2)
	rand.New(rand.NewSource(13)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	// testParity (2) shards both bad at the SAME stripe (0).
	srcs[0] = newChecksumFailSource(blocks[0], 0)
	srcs[1] = newChecksumFailSource(blocks[1], 0)

	var out bytes.Buffer
	if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("Decode with parity_shards checksum misses in one stripe: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with parity_shards checksum misses in one stripe")
	}
}

func TestDecode_TooManyChecksumMissesInOneStripe_FailsUnrecoverable(t *testing.T) {
	data := make([]byte, testBlock*testData*2)
	rand.New(rand.NewSource(14)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	// testParity+1 (3) shards bad at the same stripe (0): beyond parity
	// tolerance even though every failure is a one-off checksum miss.
	srcs[0] = newChecksumFailSource(blocks[0], 0)
	srcs[1] = newChecksumFailSource(blocks[1], 0)
	srcs[2] = newChecksumFailSource(blocks[2], 0)

	var out bytes.Buffer
	err = dec.Decode(srcs, &out, int64(len(data)))
	if err == nil {
		t.Fatal("expected an error with more than parity_shards checksum misses in one stripe, got nil")
	}
	if !errors.Is(err, zerrors.ErrStripeUnrecoverable) {
		t.Fatalf("expected ErrStripeUnrecoverable, got: %v", err)
	}
}

// scriptedSource is a BlockSource whose failure mode is fully controlled:
// either every read fails with a non-checksum error (unavailable), or
// specific block indices fail with zerrors.ErrBlockChecksum and everything
// else succeeds from an in-memory block list.
type scriptedSource struct {
	blocks      [][]byte
	checksumBad map[uint64]bool
	unavailable bool
	reads       []uint64
}

func (s *scriptedSource) ReadBlock(idx uint64, buf []byte) error {
	s.reads = append(s.reads, idx)
	if s.unavailable {
		return errors.New("shard unavailable")
	}
	if s.checksumBad[idx] {
		return fmt.Errorf("corrupt block %d: %w", idx, zerrors.ErrBlockChecksum)
	}
	if idx >= uint64(len(s.blocks)) || s.blocks[idx] == nil {
		return errors.New("no block")
	}
	copy(buf, s.blocks[idx])
	return nil
}

func newScriptedChecksumSource(blocks [][]byte, badIdxs ...uint64) *scriptedSource {
	bad := make(map[uint64]bool, len(badIdxs))
	for _, i := range badIdxs {
		bad[i] = true
	}
	return &scriptedSource{blocks: blocks, checksumBad: bad}
}

// TestDecode_ChecksumMissWithFirstSpareUnavailable_SucceedsWithSecondSpare
// covers the §4.1 fix directly: a checksum miss must keep trying spares
// until one succeeds, not stop at the first spare whether or not it works.
func TestDecode_ChecksumMissWithFirstSpareUnavailable_SucceedsWithSecondSpare(t *testing.T) {
	data := make([]byte, testBlock*testData)
	rand.New(rand.NewSource(21)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	srcs[0] = newScriptedChecksumSource(blocks[0], 0) // checksum miss on the only stripe
	firstSpare := &scriptedSource{unavailable: true}
	srcs[4] = firstSpare // pool[0]: unavailable

	var out bytes.Buffer
	if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch: checksum miss should recover via the second spare")
	}
	if len(firstSpare.reads) != 1 {
		t.Fatalf("first spare was read %d times, want exactly 1", len(firstSpare.reads))
	}
}

// TestDecode_SpareUnavailableThenLaterChecksumMiss_SkipsRetiredSpare checks
// that a spare which fails during a checksum-miss fallback is retired for
// the rest of the decode, not just skipped for the rest of that stripe:
// a later, unrelated checksum miss must go straight to the next spare
// without calling the known-dead one again.
func TestDecode_SpareUnavailableThenLaterChecksumMiss_SkipsRetiredSpare(t *testing.T) {
	data := make([]byte, testBlock*testData*2) // 2 stripes
	rand.New(rand.NewSource(22)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	srcs[0] = newScriptedChecksumSource(blocks[0], 0) // checksum miss at stripe 0
	srcs[1] = newScriptedChecksumSource(blocks[1], 1) // checksum miss at stripe 1
	deadSpare := &scriptedSource{unavailable: true}
	srcs[4] = deadSpare // pool[0]: unavailable throughout

	var out bytes.Buffer
	if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch across two stripes with one retired spare")
	}
	if len(deadSpare.reads) != 1 {
		t.Fatalf("retired spare was read %d times, want exactly 1 (never retried on the later stripe)", len(deadSpare.reads))
	}
}

// TestDecode_DataShardRetiredPlusChecksumMissPlusOneMoreSpareMissing checks
// that once one permanent failure has consumed one spare, a later checksum
// miss that needs the only remaining spare - which is itself unavailable -
// fails that stripe as unrecoverable rather than looping or succeeding
// incorrectly.
func TestDecode_DataShardRetiredPlusChecksumMissPlusOneMoreSpareMissing(t *testing.T) {
	data := make([]byte, testBlock*testData*2) // 2 stripes
	rand.New(rand.NewSource(23)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	srcs[0].(*memSource).fail = true                  // data shard permanently down
	srcs[1] = newScriptedChecksumSource(blocks[1], 1) // checksum miss at stripe 1 only
	srcs[5] = &scriptedSource{unavailable: true}      // the only spare left after shard 0 consumes pool[0]

	var out bytes.Buffer
	err = dec.Decode(srcs, &out, int64(len(data)))
	if err == nil {
		t.Fatal("expected an error when the only remaining spare is also unavailable, got nil")
	}
	if !errors.Is(err, zerrors.ErrStripeUnrecoverable) {
		t.Fatalf("expected ErrStripeUnrecoverable, got: %v", err)
	}
}

// TestDecode_MoreDamageThanParityAllows_StillFailsUnrecoverable mixes a
// checksum miss with an unavailable shard, exceeding parity in one stripe,
// to confirm the retry loop still terminates and fails rather than
// succeeding incorrectly or hanging.
func TestDecode_MoreDamageThanParityAllows_StillFailsUnrecoverable(t *testing.T) {
	data := make([]byte, testBlock*testData)
	rand.New(rand.NewSource(24)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	srcs[0] = newScriptedChecksumSource(blocks[0], 0) // checksum miss
	srcs[1] = &scriptedSource{unavailable: true}      // unavailable
	srcs[2] = newScriptedChecksumSource(blocks[2], 0) // checksum miss - 3 problems, only 2 parity

	var out bytes.Buffer
	err = dec.Decode(srcs, &out, int64(len(data)))
	if err == nil {
		t.Fatal("expected an error with more damage than parity allows, got nil")
	}
	if !errors.Is(err, zerrors.ErrStripeUnrecoverable) {
		t.Fatalf("expected ErrStripeUnrecoverable, got: %v", err)
	}
}

// TestGoldfish_TransientSpareLostWhenPermanentFailureSameStripe reproduces
// review case (a): a checksum miss borrows a spare transiently in the same
// stripe that a different slot's source fails permanently. The permanent
// reassignment claims that very spare (it already succeeded this stripe,
// so it is not read again) rather than skipping past it for good, leaving
// it available - as a spare's final destination - and it must still work
// as a fresh transient borrow on a later stripe.
func TestGoldfish_TransientSpareLostWhenPermanentFailureSameStripe(t *testing.T) {
	data := make([]byte, testBlock*testData*2) // 2 stripes
	rand.New(rand.NewSource(31)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	srcs[0] = newScriptedChecksumSource(blocks[0], 0) // stripe 0: checksum miss, borrows spare 4
	srcs[1] = &scriptedSource{unavailable: true}      // dead throughout: permanent reassignment at stripe 0
	srcs[2] = newScriptedChecksumSource(blocks[2], 1) // stripe 1: checksum miss, needs a spare too

	var out bytes.Buffer
	if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch: a healthy spare was lost to a same-stripe permanent reassignment")
	}
}

// TestGoldfish_SpareWithOneBadBlockLostDuringPermanentReplacement
// reproduces review case (b): the first spare tried for a permanent
// replacement fails its checksum for that one stripe only. It must remain
// available on a later stripe instead of being treated as consumed.
func TestGoldfish_SpareWithOneBadBlockLostDuringPermanentReplacement(t *testing.T) {
	data := make([]byte, testBlock*testData*2) // 2 stripes
	rand.New(rand.NewSource(32)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	srcs[1] = &scriptedSource{unavailable: true}      // dead throughout
	srcs[4] = newScriptedChecksumSource(blocks[4], 0) // pool[0]: bad only at stripe 0, during the permanent search
	srcs[2] = newScriptedChecksumSource(blocks[2], 1) // stripe 1: checksum miss needs pool[0] again

	var out bytes.Buffer
	if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch: a spare that failed its checksum once was treated as consumed")
	}
}

// TestDecode_RandomErasurePatternsWithinParity_Succeed generates, for each
// stripe of several fixed seeds, a random mix of permanent failures and
// one-off checksum misses affecting at most parity_shards slots that are
// not already permanently dead - the invariant the set-based spare
// selection must uphold across the whole decode, not just within one
// stripe.
func TestDecode_RandomErasurePatternsWithinParity_Succeed(t *testing.T) {
	const stripes = 20
	seeds := []int64{101, 102, 103, 104, 105}

	for _, seed := range seeds {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			data := make([]byte, testBlock*testData*stripes)
			rand.New(rand.NewSource(seed)).Read(data)
			blocks := encodeToMemory(t, data, testBlock)

			srcs := make([]BlockSource, testTotal)
			planSrcs := make([]*planSource, testData)
			for k := 0; k < testData; k++ {
				ps := newPlanSource(blocks[k])
				planSrcs[k] = ps
				srcs[k] = ps
			}
			for i := testData; i < testTotal; i++ {
				srcs[i] = &memSource{blocks: blocks[i]}
			}

			rng := rand.New(rand.NewSource(seed * 7919))
			dead := make([]bool, testData)
			remainingBudget := testParity
			for s := uint64(0); s < uint64(stripes); s++ {
				var alive []int
				for k := 0; k < testData; k++ {
					if !dead[k] {
						alive = append(alive, k)
					}
				}
				maxErasures := remainingBudget
				if maxErasures > len(alive) {
					maxErasures = len(alive)
				}
				n := 0
				if maxErasures > 0 {
					n = rng.Intn(maxErasures + 1)
				}
				rng.Shuffle(len(alive), func(i, j int) { alive[i], alive[j] = alive[j], alive[i] })
				for _, k := range alive[:n] {
					if rng.Intn(2) == 0 {
						planSrcs[k].deadFromStripe = s
						dead[k] = true
						remainingBudget--
					} else {
						planSrcs[k].checksumBad[s] = true
					}
				}
			}

			dec, err := NewDecoder(testData, testParity, testBlock)
			if err != nil {
				t.Fatalf("NewDecoder: %v", err)
			}
			var out bytes.Buffer
			if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if !bytes.Equal(out.Bytes(), data) {
				t.Fatal("round trip mismatch under a random erasure pattern within parity")
			}
		})
	}
}

// TestDecode_RandomErasurePatternsBeyondParity_Fail mirrors the generator
// above, but forces one more simultaneous erasure than the remaining spare
// budget allows on the final stripe, and checks Decode fails that stripe
// as unrecoverable rather than succeeding or hanging.
func TestDecode_RandomErasurePatternsBeyondParity_Fail(t *testing.T) {
	seeds := []int64{201, 202, 203, 204, 205}

	for _, seed := range seeds {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			stripes := 1 + rng.Intn(4) // the last stripe is the one that overflows

			data := make([]byte, testBlock*testData*stripes)
			rand.New(rand.NewSource(seed * 7919)).Read(data)
			blocks := encodeToMemory(t, data, testBlock)

			srcs := make([]BlockSource, testTotal)
			planSrcs := make([]*planSource, testData)
			for k := 0; k < testData; k++ {
				ps := newPlanSource(blocks[k])
				planSrcs[k] = ps
				srcs[k] = ps
			}
			for i := testData; i < testTotal; i++ {
				srcs[i] = &memSource{blocks: blocks[i]}
			}

			dead := make([]bool, testData)
			remainingBudget := testParity
			for s := uint64(0); s < uint64(stripes-1); s++ {
				var alive []int
				for k := 0; k < testData; k++ {
					if !dead[k] {
						alive = append(alive, k)
					}
				}
				maxErasures := remainingBudget
				if maxErasures > len(alive) {
					maxErasures = len(alive)
				}
				n := 0
				if maxErasures > 0 {
					n = rng.Intn(maxErasures + 1)
				}
				rng.Shuffle(len(alive), func(i, j int) { alive[i], alive[j] = alive[j], alive[i] })
				for _, k := range alive[:n] {
					if rng.Intn(2) == 0 {
						planSrcs[k].deadFromStripe = s
						dead[k] = true
						remainingBudget--
					} else {
						planSrcs[k].checksumBad[s] = true
					}
				}
			}

			// Overflow the last stripe: one more erasure than the
			// remaining spare budget, among whatever slots are still
			// alive.
			last := uint64(stripes - 1)
			var alive []int
			for k := 0; k < testData; k++ {
				if !dead[k] {
					alive = append(alive, k)
				}
			}
			need := remainingBudget + 1
			if need > len(alive) {
				need = len(alive)
			}
			if need == 0 {
				t.Fatal("test setup left no alive slots to overflow")
			}
			rng.Shuffle(len(alive), func(i, j int) { alive[i], alive[j] = alive[j], alive[i] })
			for _, k := range alive[:need] {
				planSrcs[k].checksumBad[last] = true
			}

			dec, err := NewDecoder(testData, testParity, testBlock)
			if err != nil {
				t.Fatalf("NewDecoder: %v", err)
			}
			var out bytes.Buffer
			err = dec.Decode(srcs, &out, int64(len(data)))
			if err == nil {
				t.Fatal("expected an error when erasures exceed the remaining spare budget, got nil")
			}
			if !errors.Is(err, zerrors.ErrStripeUnrecoverable) {
				t.Fatalf("expected ErrStripeUnrecoverable, got: %v", err)
			}
		})
	}
}

// TestDecode_PermanentFailureStaysRetired checks that a
// non-checksum failure (the shard itself unreachable) is never retried:
// after it fails once, every later stripe goes straight to its
// substitute without calling the dead source again.
func TestDecode_PermanentFailureStaysRetired(t *testing.T) {
	data := make([]byte, testBlock*testData*4)
	rand.New(rand.NewSource(15)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	srcs := newMemSources(blocks)
	srcs[0].(*memSource).fail = true

	var out bytes.Buffer
	if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch with one permanently failing shard")
	}
}

// TestGoldfish_DecodeAllocatesPerStripeWhenDataShardMissing covers C7
// end to end: decoding with one data shard permanently missing (so
// every stripe needs reconstruction) must not allocate meaningfully
// more per stripe than decoding with every shard healthy. Some per-call
// overhead is inherent to reedsolomon.ReconstructData itself regardless
// of buffer reuse (confirmed directly against the library below), so
// this compares against that reconstruction cost rather than an
// absolute count that would be specific to this reedsolomon version and
// CPU's code-generation path.
func TestGoldfish_DecodeAllocatesPerStripeWhenDataShardMissing(t *testing.T) {
	const stripes = 16
	d, p, bs := testData, testParity, 1<<16
	data := make([]byte, d*bs*stripes)
	blocks := encodeToMemory(t, data, bs)
	dec, err := NewDecoder(d, p, bs)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}

	healthy := testing.AllocsPerRun(5, func() {
		srcs := newMemSources(blocks)
		if err := dec.Decode(srcs, bytes.NewBuffer(make([]byte, 0, len(data))), int64(len(data))); err != nil {
			t.Fatal(err)
		}
	})
	degraded := testing.AllocsPerRun(5, func() {
		srcs := newMemSources(blocks)
		srcs[0].(*memSource).fail = true
		if err := dec.Decode(srcs, bytes.NewBuffer(make([]byte, 0, len(data))), int64(len(data))); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("allocs per Decode (%d stripes): healthy = %.0f, 1 missing data shard = %.0f", stripes, healthy, degraded)

	// The library's own per-stripe reconstruction overhead, measured
	// directly against the same reedsolomon.Encoder and block size Decode
	// uses - this is unavoidable regardless of buffer reuse (matrix and
	// code-generation bookkeeping reedsolomon allocates itself), so it is
	// not something Decode's own allocations should be charged for.
	libraryOverhead := reconstructDataAllocsPerCall(t, dec, bs)
	maxExpected := healthy + float64(stripes)*libraryOverhead*1.5
	if degraded > maxExpected {
		t.Errorf("degraded decode allocated %.0f, want no more than roughly healthy (%.0f) plus %d stripes' worth of reedsolomon's own reconstruction overhead (%.1f/call): expected at most ~%.0f",
			degraded, healthy, stripes, libraryOverhead, maxExpected)
	}
}

// reconstructDataAllocsPerCall measures allocations for a single
// ReconstructData call on dec's own reedsolomon.Encoder at blockSize,
// reconstructing one missing data shard from a buffer with full
// capacity already reused - i.e. exactly what Decode now does per
// stripe, isolated from everything else Decode does. This is
// reedsolomon's own baseline cost, not Decode's; it must be measured at
// the same block size, since the library dispatches to very different
// code paths (and allocation profiles) depending on it.
func reconstructDataAllocsPerCall(t *testing.T, dec *Decoder, blockSize int) float64 {
	t.Helper()
	total := testData + testParity
	base := make([][]byte, total)
	for i := 1; i < total; i++ {
		base[i] = make([]byte, blockSize)
		rand.New(rand.NewSource(int64(i))).Read(base[i])
	}
	backing0 := make([]byte, blockSize)

	return testing.AllocsPerRun(20, func() {
		shards := append([][]byte(nil), base...)
		shards[0] = backing0[:0]
		if err := dec.rs.ReconstructData(shards); err != nil {
			t.Fatal(err)
		}
	})
}

// TestGoldfish_ReconstructDataReusesBackingBuffer covers C7 directly:
// handing ReconstructData a zero-length slice with full capacity for a
// missing data shard must allocate fewer times than handing it nil,
// confirming decoder.go's backing[i][:0] actually avoids an allocation
// rather than reedsolomon ignoring the capacity. Measured at the same
// block size as the production default (1 MiB) and as the end-to-end
// allocation test above, since the library's allocation profile depends
// on it.
func TestGoldfish_ReconstructDataReusesBackingBuffer(t *testing.T) {
	const bs = 1 << 16
	dec, err := NewDecoder(testData, testParity, bs)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}
	total := testData + testParity
	base := make([][]byte, total)
	for i := 1; i < total; i++ {
		base[i] = make([]byte, bs)
		rand.New(rand.NewSource(int64(i))).Read(base[i])
	}
	backing0 := make([]byte, bs)

	reused := testing.AllocsPerRun(20, func() {
		shards := append([][]byte(nil), base...)
		shards[0] = backing0[:0]
		if err := dec.rs.ReconstructData(shards); err != nil {
			t.Fatal(err)
		}
	})
	fresh := testing.AllocsPerRun(20, func() {
		shards := append([][]byte(nil), base...)
		shards[0] = nil
		if err := dec.rs.ReconstructData(shards); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("allocs per ReconstructData: reused buffer = %.1f, nil = %.1f", reused, fresh)
	if reused >= fresh {
		t.Errorf("reusing backing[i][:0] did not reduce allocations versus nil: reused=%.1f, nil=%.1f", reused, fresh)
	}
}

// flakySource fails with a plain (non-checksum) error only at the listed
// stripes, and with a checksum error at others; healthy otherwise.
type flakySource struct {
	blocks   [][]byte
	plainBad map[uint64]bool
	csumBad  map[uint64]bool
}

func (s *flakySource) ReadBlock(idx uint64, buf []byte) error {
	if s.plainBad[idx] {
		return errors.New("transient: connection reset")
	}
	if s.csumBad[idx] {
		return fmt.Errorf("block %d: %w", idx, zerrors.ErrBlockChecksum)
	}
	copy(buf, s.blocks[idx])
	return nil
}

// TestGoldfish_TransientFailureRetiresHealthyShardForever covers C5: one
// transient failure (at stripe 0) on shard 0 must not retire it for
// good - at stripe 5, two other shards have checksum misses, and shard
// 0 (healthy again since stripe 0) is the only thing that can fill the
// gap. Each stripe has at most parity_shards (2) unreadable blocks, so
// Decode must succeed.
func TestGoldfish_TransientFailureRetiresHealthyShardForever(t *testing.T) {
	d, p, bs := 4, 2, 16
	data := make([]byte, d*bs*8)
	rand.New(rand.NewSource(1)).Read(data)
	blocks := encodeToMemory(t, data, bs)
	srcs := make([]BlockSource, d+p)
	fl := make([]*flakySource, d+p)
	for i := range srcs {
		fl[i] = &flakySource{blocks: blocks[i], plainBad: map[uint64]bool{}, csumBad: map[uint64]bool{}}
		srcs[i] = fl[i]
	}
	fl[0].plainBad[0] = true // stripe 0: shard 0 blips once
	fl[1].csumBad[5] = true  // stripe 5: two checksum misses
	fl[2].csumBad[5] = true

	dec, err := NewDecoder(d, p, bs)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}
	var out bytes.Buffer
	if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("decode failed with <= parity problems in every stripe: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch: a healthy-again shard was lost to forever-retirement")
	}
}

// TestGoldfish_RandomErasurePatternsWithOneOffFailures_Succeed extends
// TestDecode_RandomErasurePatternsWithinParity_Succeed's generator with a
// third failure mode: a one-off (non-checksum) blip at a single stripe,
// otherwise harmless. A one-off blip consumes one unit of the shared
// erasure budget at the stripe it happens (the decoder always tries an
// immediate permanent reassignment on any non-checksum failure, exactly
// like a true permanent death), but - unlike a true death - that unit is
// credited back starting the very next stripe: from then on, the shard
// is readable at every other stripe, so whenever a later stripe actually
// needs it, C5's retired-source retry recovers it. At every stripe the
// number of new problems chosen never exceeds the currently available
// budget (remaining true-death capacity plus every one-off credit that
// has already matured), so decoding must always succeed.
func TestGoldfish_RandomErasurePatternsWithOneOffFailures_Succeed(t *testing.T) {
	const stripes = 20
	seeds := []int64{301, 302, 303, 304, 305}

	for _, seed := range seeds {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			data := make([]byte, testBlock*testData*stripes)
			rand.New(rand.NewSource(seed)).Read(data)
			blocks := encodeToMemory(t, data, testBlock)

			srcs := make([]BlockSource, testTotal)
			planSrcs := make([]*planSource, testData)
			for k := 0; k < testData; k++ {
				ps := newPlanSource(blocks[k])
				planSrcs[k] = ps
				srcs[k] = ps
			}
			for i := testData; i < testTotal; i++ {
				srcs[i] = &memSource{blocks: blocks[i]}
			}

			rng := rand.New(rand.NewSource(seed * 7919))
			dead := make([]bool, testData)
			capacity := testParity
			pendingRefund := 0
			for s := uint64(0); s < uint64(stripes); s++ {
				capacity += pendingRefund
				pendingRefund = 0

				var alive []int
				for k := 0; k < testData; k++ {
					if !dead[k] {
						alive = append(alive, k)
					}
				}
				maxProblems := capacity
				if maxProblems > len(alive) {
					maxProblems = len(alive)
				}
				n := 0
				if maxProblems > 0 {
					n = rng.Intn(maxProblems + 1)
				}
				rng.Shuffle(len(alive), func(i, j int) { alive[i], alive[j] = alive[j], alive[i] })
				for _, k := range alive[:n] {
					switch rng.Intn(3) {
					case 0: // permanent death
						planSrcs[k].deadFromStripe = s
						dead[k] = true
						capacity--
					case 1: // checksum miss: stripe-local, no capacity change
						planSrcs[k].checksumBad[s] = true
					case 2: // one-off blip: costs capacity now, refunded next stripe
						planSrcs[k].oneOffBad[s] = true
						capacity--
						pendingRefund++
					}
				}
			}

			dec, err := NewDecoder(testData, testParity, testBlock)
			if err != nil {
				t.Fatalf("NewDecoder: %v", err)
			}
			var out bytes.Buffer
			if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if !bytes.Equal(out.Bytes(), data) {
				t.Fatal("round trip mismatch under a random erasure pattern mixing one-off, checksum and permanent failures")
			}
		})
	}
}

// streamCountingSource is a BlockSource that counts how many times a
// "stream" is opened (a read while not already open) and closed, for
// S5: a spare borrowed for one stripe and not read again on the next
// must be closed - it does not hold a sequential stream open past the
// stripe it was actually used for.
type streamCountingSource struct {
	blocks        [][]byte
	open          bool
	opens, closes int
}

func (s *streamCountingSource) ReadBlock(idx uint64, buf []byte) error {
	if !s.open {
		s.opens++
		s.open = true
	}
	copy(buf, s.blocks[idx])
	return nil
}

func (s *streamCountingSource) Close() error {
	if s.open {
		s.closes++
		s.open = false
	}
	return nil
}

// TestGoldfish_IdleSpareClosedAfterStripeItWasBorrowedFor covers S5: a
// spare borrowed for exactly one stripe's checksum miss must be closed
// before the next stripe, not left open indefinitely just because it
// might be borrowed again later.
func TestGoldfish_IdleSpareClosedAfterStripeItWasBorrowedFor(t *testing.T) {
	data := make([]byte, testBlock*testData*3) // 3 stripes
	rand.New(rand.NewSource(41)).Read(data)
	blocks := encodeToMemory(t, data, testBlock)

	srcs := newMemSources(blocks)
	srcs[0] = newChecksumFailSource(blocks[0], 0) // checksum miss at stripe 0 only
	spare := &streamCountingSource{blocks: blocks[4]}
	srcs[4] = spare // pool[0]: borrowed only for stripe 0

	dec, err := NewDecoder(testData, testParity, testBlock)
	if err != nil {
		t.Fatalf("NewDecoder: %v", err)
	}
	var out bytes.Buffer
	if err := dec.Decode(srcs, &out, int64(len(data))); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(out.Bytes(), data) {
		t.Fatal("round trip mismatch")
	}
	if spare.opens != 1 {
		t.Errorf("spare was opened %d times, want exactly 1 (borrowed only at stripe 0)", spare.opens)
	}
	if spare.closes != 1 {
		t.Errorf("spare was closed %d times, want exactly 1 (closed once idle after stripe 0, not held open through stripes 1-2)", spare.closes)
	}
}
