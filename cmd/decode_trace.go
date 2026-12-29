package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/zzenonn/zstore/internal/service"
	"github.com/zzenonn/zstore/internal/striping"
)

// decodeTraceEnv is the environment variable that turns on per-shard
// decode wait tracing for the erasure-coded download path: when set to a
// file path, downloadToFile writes one JSON line per striping.BlockWait
// the decoder reports, plus a final summary line, to that path. Unset
// (the default), downloadToFile installs no hook and writes no file.
const decodeTraceEnv = "ZSTORE_DECODE_TRACE"

// decodeTraceEntry is one ReadBlock call's record, as written to the
// trace file.
type decodeTraceEntry struct {
	Stripe uint64 `json:"stripe"`
	Source int    `json:"source"`
	Kind   string `json:"kind"`
	Bytes  int    `json:"bytes"`
	WaitNS int64  `json:"wait_ns"`
	Err    bool   `json:"err"`
}

// decodeTraceSummary is the final line written to the trace file, after
// every decodeTraceEntry.
type decodeTraceSummary struct {
	Summary        bool             `json:"summary"`
	WallNS         int64            `json:"wall_ns"`
	WaitNSBySource map[string]int64 `json:"wait_ns_by_source"`
	BlocksBySource map[string]int64 `json:"blocks_by_source"`
}

// decodeTraceCollector accumulates striping.BlockWait reports for one
// download and writes them to a file as JSON lines, safe for the
// concurrent calls a striping.Decoder.Trace hook may receive.
type decodeTraceCollector struct {
	mu      sync.Mutex
	entries []decodeTraceEntry
}

func newDecodeTraceCollector() *decodeTraceCollector {
	return &decodeTraceCollector{}
}

func (c *decodeTraceCollector) record(w striping.BlockWait) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = append(c.entries, decodeTraceEntry{
		Stripe: w.Stripe,
		Source: w.Source,
		Kind:   string(w.Kind),
		Bytes:  w.Bytes,
		WaitNS: w.Wait.Nanoseconds(),
		Err:    w.Err,
	})
}

// writeFile writes every entry recorded so far to path as JSON lines,
// one object per ReadBlock call, followed by a summary line totaling
// wait time and block counts per source index over wall (the whole
// download's elapsed time). Called unconditionally once the download
// finishes, whether or not it succeeded.
func (c *decodeTraceCollector) writeFile(path string, wall time.Duration) error {
	c.mu.Lock()
	entries := append([]decodeTraceEntry(nil), c.entries...)
	c.mu.Unlock()

	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	enc := json.NewEncoder(f)
	waitBySource := make(map[string]int64)
	blocksBySource := make(map[string]int64)
	for _, e := range entries {
		if err := enc.Encode(e); err != nil {
			return err
		}
		key := strconv.Itoa(e.Source)
		waitBySource[key] += e.WaitNS
		blocksBySource[key]++
	}
	return enc.Encode(decodeTraceSummary{
		Summary:        true,
		WallNS:         wall.Nanoseconds(),
		WaitNSBySource: waitBySource,
		BlocksBySource: blocksBySource,
	})
}

// withDecodeTrace wraps download, the erasure-coded transfer this
// process is about to run, with decode-wait tracing if decodeTraceEnv is
// set: it installs a collector hook on ctx (see
// service.ContextWithDecodeTrace) and writes the trace file after
// download returns, regardless of its outcome, so a failed download's
// partial trace is still available. With the variable unset, download
// runs with ctx unchanged and nothing is written.
func withDecodeTrace(ctx context.Context, download func(ctx context.Context) error) error {
	path := os.Getenv(decodeTraceEnv)
	if path == "" {
		return download(ctx)
	}

	trace := newDecodeTraceCollector()
	ctx = service.ContextWithDecodeTrace(ctx, trace.record)

	start := time.Now()
	err := download(ctx)
	if writeErr := trace.writeFile(path, time.Since(start)); writeErr != nil {
		fmt.Fprintf(os.Stderr, "Warning: writing decode trace to %s: %v\n", path, writeErr)
	}
	return err
}
