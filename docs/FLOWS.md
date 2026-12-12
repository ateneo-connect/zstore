# Operation Flows

This document walks through what happens during each zstore operation, referencing the source files involved.

## Upload (Version 2, streaming - default)

**Entry:** `cmd/file.go` → `uploadCmd` (no `--legacy`) → `FileService.UploadFileV2()`

```
file.txt ──Stat()──▶ size
                       │
             domain.SegmentCount(size, segmentSize)
                       │
        ┌──────────────┼──────────────┐         (up to --parallel-segments at once)
        ▼              ▼              ▼
   segment 0       segment 1      segment N
        │
        │  per segment (uploadSegmentV2):
        │    1. placer.ComputePlacement(bucketNames, seed, seg, i) for
        │       i in 0..data+parity-1
        │    2. io.Pipe per shard ──▶ Upload(ctx, shardKey, pipeReader)   (goroutine per shard)
        │    3. striping.EncodeSegment(sectionReader, length, pipeWriters)
        │       - reads data_shards*block_size bytes per stripe from the
        │         segment's own io.SectionReader of the source file
        │       - Encode()s one stripe, writes one block per shard
        │    4. a failed shard upload doesn't abort the others (its writer
        │       discards further blocks); afterwards, retryShardUpload
        │       re-encodes just that shard and retries the same bucket, up
        │       to --shard-retry-attempts times with a short backoff
        │
        ▼
  (concurrently, a second sequential read pass over the whole file computes
   the whole-object SHA-256)
        │
        ▼
  all segments done ──▶ CreateMetadata (format_version 2, upload_id, file_sha256,
                         placement_strategy, ...)
        │
        ▼ (only on overwrite, only after the above)
  delete the previous upload_id's shards

  (if any shard exhausted its retries: cancel the rest of the upload, return
   the error naming the bucket and shard, write no metadata, and best-effort
   delete every shard key this upload's segments could have written in a
   detached goroutine bounded by --cleanup-timeout - see WaitForCleanup)
```

**Steps** (`internal/service/segment_upload.go`):

1. **Plan** - stat the source file for its size; reject empty files (`ErrEmptyFile`). Look up any existing metadata at the key first, so a previous version-2 upload's shards can be cleaned up after the new one lands.
2. **Mint an upload_id** - a random 32-hex-character id; `placement.SeedFromUploadID` turns it into the seed `ComputePlacement` uses.
3. **Run segments** - up to `--parallel-segments` at once. Each segment opens `data_shards+parity_shards` `io.Pipe`s, one per shard, each feeding a goroutine calling `Upload(ctx, shardKey, pipeReader, quiet)`; `newShardWriter` (`internal/service/shard_stream.go`) frames the pipe with `internal/shardobjectformat.Writer`, which writes the 40-byte header immediately (so the upload goroutine must already be reading before the writer is constructed - see the goroutine order in `uploadSegmentV2`), then `striping.Encoder.EncodeSegment` reads the segment's bytes from an `io.SectionReader` of the source file and writes one checksummed block per shard per stripe into the pipes. Peak memory for this part is bounded by `block_size * data_shards * parallel_segments` plus a few pipe buffers, not by segment or object size.
4. **Hash concurrently** - a second goroutine does one more sequential pass over the whole source file into a SHA-256 hash, running at the same time as step 3 (not derived from the same bytes the segments read, since segments run out of order relative to each other and SHA-256 cannot be combined out of order).
5. **Shard upload retry, then fail** - if a shard's `Upload` call fails, the segment is not aborted: that shard's `BlockWriter` just discards the rest of its blocks (see `discardingShardWriter`), and after the segment's encode finishes, `retryShardUpload` re-encodes the segment once more (discarding every other shard's output) and retries the upload to the *same* bucket, with a short backoff between attempts, up to `--shard-retry-attempts` attempts in total. There is no fallback to a different bucket any more: if the shard still fails after every attempt, the whole upload fails, naming the segment, shard and bucket.
6. **Write metadata last** - only once every segment has landed and the hash is ready, `CreateMetadata` writes the format-version-2 item, including `placement_strategy` (the configured strategy's name) - see [DATA_MODEL.md](DATA_MODEL.md#version-2-metadata-streaming-stripe-based-erasure-coding).
7. **Clean up the old upload on overwrite** - only after the new metadata item has replaced the old one, the previous upload's shards (addressed by its own `upload_id` and *its own* stored `placement_strategy`, re-deriving keys and placement) are deleted, best-effort. There is no delete-prefix step before the new upload starts, unlike the legacy path - the old object stays fully readable for as long as the new upload is in flight.
8. **On failure, clean up asynchronously** - if a shard exhausts its retries, `UploadFileV2` returns the error immediately, without waiting. A detached goroutine with its own time-limited context (`--cleanup-timeout`) then best-effort deletes every shard key the upload's segments could have written (shard keys are deterministic from the key, segment and shard, so this needs no record of which uploads actually landed; a not-found delete is not a failure), logging each one it deletes or fails to delete. `FileService.WaitForCleanup(ctx)` lets a caller - the CLI prints the failure first, then calls this with the same timeout - wait for that cleanup to finish before exiting non-zero.

## Download (Version 2, streaming - default for format_version 2 items)

**Entry:** `cmd/file.go` → `downloadCmd` → `FileService.DownloadFile()` → (when `metadata.FormatVersion == 2`) `downloadFileV2()`

```
GetMetadata ──▶ FormatVersion == 2? ──yes──▶ downloadFileV2
                                                  │
                            resolve the object's own stored placement_strategy
                            (empty/unknown name: clear error, no segments run)
                                                  │
                                    for each segment (up to --parallel-segments):
                                      1. resolve each shard's bucket via that
                                         strategy's ComputePlacement(buckets,
                                         seed, seg, shard); skip immediately
                                         if bucketFailureTracker already
                                         marked that bucket down this download
                                      2. striping.Decoder.DecodeSegment reads
                                         data_shards shards; on a source
                                         error for one stripe, swaps in the
                                         next unused source and keeps going
                                         (the failure also counts toward that
                                         bucket's --bucket-failure-limit)
                                      3. write the decoded segment out
                                                  │
                        dest implements io.WriterAt? ──yes──▶ write straight into
                        (a real output file)                 dest at the segment's
                              │                               own offset, in parallel
                              no
                              │
                              ▼
                   decode into a per-segment buffer, but release buffers to
                   the destination strictly in order (a reorder buffer bounded
                   to --parallel-segments segments' worth of memory), hashing
                   as they are written
                                                  │
                                                  ▼
                              compare the recomputed SHA-256 against
                              metadata.FileSHA256 (ErrObjectHashMismatch on
                              mismatch, non-zero exit)
```

**Steps** (`internal/service/segment_download.go`):

1. **Dispatch** - `DownloadFile` fetches metadata as before; a `FormatVersion` of `2` routes to `downloadFileV2`, everything else (including items with no `FormatVersion` at all) keeps using the paths below, unchanged.
2. **Resolve the stored strategy** - look up `metadata.PlacementStrategy` in the strategy registry (`placement.New`, cached per name - `resolveStrategy`) once, up front. An empty or unknown name fails clearly before any segment runs, rather than failing confusingly per shard.
3. **Open sources per segment** - for each of `data_shards+parity_shards` shards, compute its bucket with that strategy's `ComputePlacement` over the object's own recorded `Buckets` list (`shardBucket` - never the live `Placer`'s configured strategy or currently registered buckets). If `bucketFailureTracker` has already marked that bucket down for this download (see below), the shard gets a `missingShardSource` immediately, no connection attempted; otherwise it gets a `striping.BlockSource` (`newShardSource`, wrapped in `trackedShardSource`) over the shard object format (`internal/shardobjectformat.Reader`) and a ranged `OpenReader`. No connection is made until `DecodeSegment` actually reads a block. `newShardSource` also compares the object's actual size (reported by `OpenReader` at no extra cost - S3's `Content-Range`, GCS's `Reader.Size`) against what the expected header implies; a mismatch fails every read of that shard, the same as a bad header.
4. **Decode** - `Decoder.DecodeSegment` reads from the `data_shards` sources normally. A block checksum mismatch (`ErrBlockChecksum`) is an erasure in that one stripe only: a spare source (a parity shard, or deeper spare) fills in for just that stripe, by a ranged read at the right frame offset, and the next stripe tries the same source again - a shard with one bad block elsewhere is otherwise still fully used, and this does *not* count toward the source's bucket in `bucketFailureTracker`. Any other read failure (the shard is unreachable, or its header or size is wrong) retires that source for the rest of the segment and swaps in the next unused source, and *does* count toward `bucketFailureTracker`, shared across this download's parallel segments; once a bucket reaches `--bucket-failure-limit` (default 3), every later segment skips it immediately instead of attempting another read. Every rejected block or shard is logged at warn level, naming the bucket, key, segment and stripe. More than `parity_shards` unavailable blocks on one stripe fails with `ErrStripeUnrecoverable`, naming the stripe (the segment index, and any bucket involved - skipped or failed to read - are added by the caller).
5. **Write** - straight into the destination's own byte range with `io.WriterAt` when the destination supports it (an output file, the common case; segments run in parallel with no reordering needed); otherwise through a bounded in-order buffer sized to `--parallel-segments` segments, for a destination like stdout that can only be written to once, in order.
6. **Verify** - the whole object's SHA-256 is recomputed (either by re-reading the completed `io.ReaderAt` destination once, or inline while writing the ordered-buffer path) and compared with `metadata.FileSHA256`. A mismatch returns `errors.ErrObjectHashMismatch` and a non-zero exit; this replaces the optional `--verify-integrity` flag for version-2 objects, which is always on.

## Upload (Erasure-Coded, legacy - `--legacy`)

**Entry:** `cmd/file.go` → `uploadCmd --legacy` → `FileService.UploadFile()`

```
file.txt ──Read──▶ []byte ──ShardFile──▶ [shard0, shard1, ..., shardN+M]
                                              │
                                    uploadShards (parallel)
                                              │
                          ┌───────────────────┼───────────────────┐
                          ▼                   ▼                   ▼
                     Bucket A            Bucket B            Bucket A
                    (shard 0)           (shard 1)           (shard 2) ...
                                              │
                                    Store metadata ──▶ DynamoDB
```

**Steps** (`internal/service/file_service.go`):

1. **Read file** — `io.ReadAll(reader)` loads the entire file into memory. Empty files are rejected (`ErrEmptyFile`).

2. **Shard** — `ShardFile(data, dataShards, parityShards)` (`erasure_coding_service.go`):
   - Creates a Reed-Solomon encoder with the specified data/parity ratio
   - `enc.Split(data)` splits data into `dataShards` equal-sized pieces (padded if needed)
   - `enc.Encode(shards)` generates `parityShards` additional shards
   - Computes CRC64/ISO hash for each shard
   - Returns `ObjectMetadata` (with hashes but empty storage locations) and the shard byte arrays

3. **Set metadata keys** — `Prefix = filepath.Dir(key)`, `FileName = filepath.Base(key)`

4. **Cleanup** — Deletes any existing objects with the same key prefix from all registered buckets. This handles re-uploads/overwrites.

5. **Upload shards in parallel** — `uploadShards()`:
   - Creates a semaphore channel of size `concurrency` to limit parallel uploads
   - For each shard, launches a goroutine that:
     - Acquires a semaphore slot
     - Calls `placer.Place(shardIndex)` to get the target bucket (round-robin: `shardIndex % numBuckets`)
     - Constructs shard key: `<original-key>/<crc64-hash>`
     - Calls `repo.Upload()` on the selected repository
     - Sends result (storage type, bucket name, key) to a channel
   - Waits for all goroutines to complete
   - **Fail-fast**: if more than `parityShards` uploads fail, returns an error immediately (since reconstruction would be impossible)
   - Updates `metadata.ShardHashes[i]` with actual storage locations from successful uploads

6. **Store metadata** — `metadataRepo.CreateMetadata()` writes the `ObjectMetadata` to DynamoDB via `PutItem`

## Download (Erasure-Coded, pre-version-2 items)

**Entry:** `cmd/file.go` → `downloadCmd` → `FileService.DownloadFile()` (metadata has no `FormatVersion`, or it is not `2`)

```
DynamoDB ──GetMetadata──▶ ObjectMetadata
                               │
                     downloadShards (dynamic concurrency)
                               │
              ┌────────────────┼────────────────┐
              ▼                ▼                ▼
         temp_shard_0     temp_shard_1    temp_shard_2
              │                │                │
              └────────────────┼────────────────┘
                               │
                   ReconstructFileFromPaths
                               │
                               ▼
                         output file
```

**Steps** (`internal/service/file_service.go`):

1. **Fetch metadata** — `metadataRepo.GetMetadata(prefix, fileName)` retrieves the `ObjectMetadata` from DynamoDB.

2. **Calculate minimum shards needed** — `minShardsNeeded = len(shardHashes) - parityShards`. With defaults (4 data + 2 parity = 6 total), you need at least 4 shards.

3. **Download shards with dynamic concurrency** — `downloadShards()`:
   - Starts an initial batch of downloads (up to `concurrency` limit)
   - Each `downloadShard()` goroutine:
     - Looks up the repository for the shard's bucket via `placer.GetRepositoryForBucket()`
     - Creates a temp file (`os.CreateTemp`)
     - Downloads shard to temp file via `repo.Download()` (uses `WriterAt` interface)
     - Reads temp file back to verify size
     - Optionally verifies CRC64 integrity against `shardInfo.Hash`
     - On success: increments `successfulShards` counter under mutex
     - **Early termination**: if `successfulShards >= minShardsNeeded`, cancels context (stops all remaining downloads)
     - On completion (success or failure): calls `maybeStartNext()` to potentially start downloading the next shard
   - `maybeStartNext()` — under mutex, checks if more shards are needed AND more are available. If both true, launches a new goroutine for the next shard index. This maintains the concurrency level as downloads complete.

4. **Reconstruct** — `ReconstructFileFromPaths(tempFilePaths, metadata)` (`erasure_coding_service.go`):
   - Reads each temp file into a byte slice
   - Creates a sparse array of shards (nil entries for missing shards)
   - `enc.Reconstruct()` fills in missing shards using Reed-Solomon math
   - `enc.Join()` concatenates data shards and truncates to `OriginalSize`

5. **Write output** — `dest.WriteAt(reconstructedData, 0)` writes to the output file.

6. **Cleanup** — Deferred removal of all temp files.

## Delete (Erasure-Coded)

**Entry:** `cmd/file.go` → `deleteCmd` → `FileService.DeleteFile()`

`DeleteFile` first fetches metadata to tell version-2 items from everything else, same as `DownloadFile`.

**Version-2 items** (`FormatVersion == 2`, `deleteShardsV2` in `internal/service/segment_upload.go`):

1. Resolve the object's own stored `placement_strategy` (same clear-error-on-empty/unknown behavior as download).
2. For every segment and shard, compute its bucket with `ComputePlacement` over the object's own recorded `Buckets` and call `repo.Delete(key)`. A bucket that fails to delete from is recorded (a not-found delete is not a failure) but every other shard - including other shards destined for that same bucket - is still attempted.
3. If any bucket failed, the returned error names all of them; the metadata item is deleted regardless (matching the legacy path's best-effort philosophy below).

**Everything else** (legacy and chunked items):

1. **Delete shards** — Iterates all registered buckets via `placer.ListBuckets()`. For each bucket, calls `repo.DeletePrefix(key)` which lists and deletes all objects with that prefix. Errors on individual buckets are skipped (best-effort).

2. **Delete metadata** — `metadataRepo.DeleteMetadata(prefix, fileName)` removes the DynamoDB item.

## List

**Entry:** `cmd/file.go` → `listCmd` → `FileService.ListFiles()`

1. Calls `metadataRepo.ListMetadataByPrefix(prefix)` which runs a DynamoDB `Query` on the partition key.
2. Returns all `ObjectMetadata` entries matching the prefix.

## Raw Operations

Raw operations bypass erasure coding and metadata entirely. They work directly with a single cloud storage bucket.

**Entry:** `cmd/file.go` → `uploadRawCmd` / `downloadRawCmd` / `deleteRawCmd` → `RawFileService`

### Upload Raw

1. Parse URL scheme (`s3://` or `gs://`) to determine provider type and extract bucket + key
2. `RawFileService.UploadToRepository()` creates a repository via the factory (with region for S3)
3. Calls `repo.Upload()` directly

### Download Raw

1. Parse URL, create repository via factory
2. `repo.Download()` writes directly to the output file via `WriterAt`

### Delete Raw

1. Parse URL, create repository via factory
2. `repo.Delete()` removes the single object

## Concurrency Model

### Upload concurrency

Uses a **semaphore pattern** (buffered channel of size `concurrency`). All shard goroutines are launched immediately but block on acquiring a semaphore slot. A `sync.WaitGroup` coordinates completion.

### Download concurrency

Uses a **dynamic concurrency** model. Instead of launching all downloads at once:

1. Start `concurrency` initial downloads
2. As each completes, `maybeStartNext()` decides whether to start another
3. Shared state (`successfulShards`, `nextShardIndex`) is protected by `sync.Mutex`
4. `context.WithCancel` enables early termination when enough shards are available

This avoids downloading unnecessary shards — with 6 total shards and 4 needed, if the first 4 downloads succeed, the remaining 2 are cancelled immediately.
