# Operation Flows

This document walks through what happens during each zstore operation, referencing the source files involved.

## Upload

**Entry:** `cmd/file.go` → `uploadCmd` → `FileService.UploadFile()`

```
file.txt ──Stat()──▶ size (reject if 0: ErrEmptyFile)
                       │
         GetMetadata(prefix, fileName) - any existing item?
         (ErrMetadataNotFound: no previous object; any other
          error fails the upload outright)
                       │
             mint upload_id, seed := SeedFromUploadID(upload_id)
             bucketSnapshot() - no buckets configured? ErrNoBucketsConfigured
                       │
                       ▼
             upload (one pass over the whole file):
               1. placer.ComputePlacement(bucketNames, seed, i) for
                  i in 0..data+parity-1
               2. io.Pipe per shard ──▶ Upload(ctx, shardKey, pipeReader)   (goroutine per shard)
               3. striping.Encoder.Encode(sectionReader, size, pipeWriters)
                  - reads data_shards*block_size bytes per stripe from the
                    source file
                  - Encode()s one stripe, writes one block per shard
               4. a failed shard upload doesn't abort the others (its writer
                  discards further blocks); afterwards, retryShardUpload
                  re-encodes just that shard and retries the same bucket, up
                  to shardRetryLimit (3, fixed) times with an exponential
                  backoff (1s, then 2s) between attempts, interrupted early
                  if the upload's context is cancelled (every return path
                  here closes the pipes already opened and waits for the
                  upload goroutines already started)
                       │
  (concurrently, a second sequential read pass over the whole file computes
   the whole-object SHA-256)
                       │
                       ▼
  upload done ──▶ CreateMetadata (format_version, upload_id, file_sha256,
                     placement_strategy, ...)
                       │
                       ▼ (only on overwrite, only after the above)
             delete the previous upload_id's shards

  (if any shard exhausted its retries: cancel the rest of the upload, return
   the error naming the bucket and shard, write no metadata, and best-effort
   delete every shard key this upload could have written in a detached
   goroutine bounded by cleanupTimeout (60s, fixed) - see WaitForCleanup)
```

**Steps** (`internal/service/upload.go`):

1. **Plan** - stat the source file for its size; reject empty files (`ErrEmptyFile`). Look up any existing metadata at the key first, so a previous upload's shards can be cleaned up after the new one lands; any error other than "not found" (`ErrMetadataNotFound`) fails the upload outright rather than silently skipping the overwrite-cleanup step.
2. **Mint an upload_id** - a random 32-hex-character id; `placement.SeedFromUploadID` turns it into the seed `ComputePlacement` uses. The registered bucket list is snapshotted here too; an empty list fails with `ErrNoBucketsConfigured` before any shard is touched.
3. **Run the upload** - `upload` opens `data_shards+parity_shards` `io.Pipe`s, one per shard, each feeding a goroutine calling `Upload(ctx, shardKey, pipeReader, quiet)`; `newShardWriter` (`internal/service/shard_stream.go`) frames the pipe with `internal/shardobjectformat.Writer`, which writes the 36-byte header immediately (so the upload goroutine must already be reading before the writer is constructed - see the goroutine order in `upload`), then `striping.Encoder.Encode` reads the file's bytes from an `io.SectionReader` and writes one checksummed block per shard per stripe into the pipes. Peak memory for this part is bounded by `block_size * data_shards` plus a few pipe buffers, not by object size. Every return path - including an early one, partway through opening shards - closes every pipe opened so far and waits for every upload goroutine already started, so a failure never leaks one.
4. **Hash concurrently** - a second goroutine does one more sequential pass over the whole source file into a SHA-256 hash, running at the same time as step 3 (not derived from the bytes step 3 reads, since the two reads aren't synchronized and SHA-256 cannot be combined out of order).
5. **Shard upload retry, then fail** - if a shard's `Upload` call fails, the upload is not aborted: that shard's `BlockWriter` just discards the rest of its blocks (see `discardingShardWriter`), and after the encode finishes, `retryShardUpload` re-encodes the file once more (discarding every other shard's output) and retries the upload to the *same* bucket, with an exponential backoff (`shardRetryBackoff`: 1s before the second attempt, 2s before the third, both fixed) between attempts, up to `shardRetryLimit` (3, fixed) attempts in total; the wait is interrupted immediately if the upload's context is cancelled. There is no fallback to a different bucket: if the shard still fails after every attempt, the whole upload fails, naming the shard and bucket.
6. **Write metadata last** - only once every shard has landed and the hash is ready, `CreateMetadata` writes the item, including `placement_strategy` (the configured strategy's name) - see [DATA_MODEL.md](DATA_MODEL.md).
7. **Clean up the old upload on overwrite** - only after the new metadata item has replaced the old one, the previous upload's shards (addressed by its own `upload_id` and *its own* stored `placement_strategy`, re-deriving keys and placement) are deleted, best-effort. There is no delete-prefix step before the new upload starts - the old object stays fully readable for as long as the new upload is in flight.
8. **On failure, clean up asynchronously** - if a shard exhausts its retries, `UploadFile` returns the error immediately, without waiting. A detached goroutine with its own time-limited context (`cleanupTimeout`, 60s fixed) then best-effort deletes every shard key the upload could have written (shard keys are deterministic from the key and shard, so this needs no record of which uploads actually landed; a not-found delete is not a failure), logging each one it deletes or fails to delete. `FileService.WaitForCleanup(ctx)` lets a caller - the CLI prints the failure first, then calls this with the same timeout - wait for that cleanup to finish before exiting non-zero.

## Download

**Entry:** `cmd/file.go` → `downloadCmd` → `FileService.DownloadFile()`

```
GetMetadata ──▶ FormatVersion == domain.FormatVersion? ──no──▶ ErrUnsupportedFormatVersion
                     │ yes
     resolve the object's own stored placement_strategy
     (empty/unknown name: clear error, nothing read)
                     │
     buildShardSources: for each of data_shards+parity_shards shards,
       resolve its bucket via that strategy's ComputePlacement(buckets,
       seed, shard); a bucket that is not currently registered gets a
       missingShardSource instead of failing the whole download
                     │
     striping.Decoder.Decode reads data_shards shards, writing straight
     into <output>.partial while hashing; on a source error for one
     stripe, swaps in the next unused source and keeps going (a
     non-checksum error retries once against a freshly reopened reader
     first - see shard_stream.go)
                     │
                     ▼
     compare the recomputed SHA-256 against metadata.FileSHA256
     (ErrObjectHashMismatch on mismatch)
                     │
          ok ──▶ rename .partial to the real output path
          fail ──▶ remove .partial, exit non-zero
```

**Steps** (`internal/service/download.go`):

1. **Fetch and validate metadata** - `DownloadFile` fetches metadata; a `FormatVersion` other than `domain.FormatVersion` is rejected with `ErrUnsupportedFormatVersion` rather than read some other way.
2. **Resolve the stored strategy** - look up `metadata.PlacementStrategy` in the strategy registry (`placement.New`, cached per name - `resolveStrategy`) once, up front. An empty or unknown name fails clearly before anything is read.
3. **Open sources once** - for each of `data_shards+parity_shards` shards, compute its bucket with that strategy's `ComputePlacement` over the object's own recorded `Buckets` list (`shardBucket` - never the live `Placer`'s configured strategy or currently registered buckets). A shard whose bucket is not currently registered gets a `missingShardSource` immediately, no connection attempted; otherwise it gets a `striping.BlockSource` (`newShardSource`, wrapped in `notingShardSource`) over the shard object format (`internal/shardobjectformat.Reader`) and a ranged `OpenReader`. No connection is made until `Decode` actually reads a block. `newShardSource` also compares the object's actual size (reported by `OpenReader` at no extra cost - S3's `Content-Range`, GCS's `Reader.Size`) against what the expected header implies; a mismatch fails every read of that shard, the same as a bad header. A non-checksum read error gets one retry against a freshly reopened reader before the shard counts as failed, and a ranged read that produces no bytes for 60s is cancelled and treated as a read failure on that shard (both fixed, not flags).
4. **Decode** - `Decoder.Decode` reads from the `data_shards` sources normally. A block checksum mismatch (`ErrBlockChecksum`) is an erasure in that one stripe only: a spare source (a parity shard, or deeper spare) fills in for just that stripe, by a ranged read at the right frame offset, and the next stripe tries the same source again - a shard with one bad block elsewhere is otherwise still fully used. Any other read failure (the shard is unreachable, or its header or size is wrong) retires that source for the rest of the download and swaps in the next unused source. Every rejected block or shard is logged at warn level, naming the bucket, key and stripe. More than `parity_shards` unavailable blocks on one stripe fails with `ErrStripeUnrecoverable`, naming the stripe (any bucket involved - missing or failed to read - is added by the caller).
5. **Write** - straight into the destination (`cmd` opens `<output>.partial`, a regular file, and passes it as a plain `io.Writer`) while hashing with `io.MultiWriter`, since the decode is already one sequential pass with no reordering to do.
6. **Verify and finalize** - the SHA-256 computed while writing is compared with `metadata.FileSHA256` (`ErrObjectHashMismatch` on mismatch). On success, `cmd` renames `<output>.partial` to the real output path; on any failure, it removes the partial file and the process exits non-zero.

## Delete

**Entry:** `cmd/file.go` → `deleteCmd` → `FileService.DeleteFile()`

`DeleteFile` fetches metadata and rejects an unsupported `FormatVersion`, the same as `DownloadFile`.

1. Resolve the object's own stored `placement_strategy` (same clear-error-on-empty/unknown behavior as download); this check happens before any shard is touched, so an unknown strategy fails before anything is deleted.
2. For every shard, compute its bucket with `ComputePlacement` over the object's own recorded `Buckets` and call `repo.Delete(key)`. A bucket that fails to delete from is recorded (a not-found delete is not a failure) but every other shard - including other shards destined for that same bucket - is still attempted.
3. If every shard delete succeeded or came back not-found, the metadata item is deleted too. Otherwise the metadata is left in place (so a re-run can finish) and the returned error names every bucket that failed.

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
