# Architecture

Zstore is a multi-provider erasure coding object storage system. It splits files into Reed-Solomon encoded shards, distributes them across multiple cloud storage backends (S3, GCS), and stores reconstruction metadata in DynamoDB. This provides fault tolerance (survive provider outages), load distribution, and cost optimization across providers.

## Upload paths: version 2 (default) vs. legacy

Two upload paths exist side by side:

- **Version 2 (default, `internal/service/segment_upload.go` + `segment_download.go`)** streams an object through fixed-size segments and stripes instead of holding a whole object or chunk in memory. `internal/chunking` turns the file's size into segment boundaries, `internal/striping` Reed-Solomon-encodes one small stripe at a time straight into per-shard upload streams, and `internal/domain`'s version-2 metadata fields (`FormatVersion`, `UploadID`, `FileSHA256`, ...) make shard keys and placement derivable instead of stored. See [DATA_MODEL.md](DATA_MODEL.md) and [FLOWS.md](FLOWS.md) for the full pipeline.
- **Legacy (`internal/service/file_service.go`, `--legacy` on the CLI)** is the original whole-object and chunked-upload code, kept working for existing objects and as an explicit opt-out. `DownloadFile` dispatches between the two paths by checking whether stored metadata has `FormatVersion == 2`, so objects written by either path stay readable regardless of which path is current.

Zstore does not judge the bucket/shard configuration it is given: it does not check or warn whether the configured bucket set and `data_shards`/`parity_shards` can survive an outage of any particular bucket or provider. That tradeoff is the operator's decision, made in `config.yaml`.

## High-Level Diagram

```
                         ┌─────────────┐
                         │   CLI (cmd/) │
                         │  Cobra cmds  │
                         └──────┬───────┘
                                │
                    ┌───────────┴───────────┐
                    │                       │
             ┌──────┴──────┐        ┌───────┴───────┐
             │ FileService │        │RawFileService │
             │ (erasure-   │        │ (direct ops)  │
             │  coded ops) │        └───────┬───────┘
             └──┬───┬──────┘                │
                │   │                       │
    ┌───────────┘   └──────────┐    ┌───────┴────────┐
    │                          │    │  ObjectRepo    │
┌───┴──────────┐    ┌──────────┴──┐ │  Factory       │
│   Placer     │    │ Metadata    │ └───────┬────────┘
│ (round-robin │    │ Repository  │         │
│  placement)  │    │ (DynamoDB)  │         │
└───┬──────────┘    └──────┬──────┘         │
    │                      │                │
    │    ┌─────────────────┼────────────────┘
    │    │                 │
┌───┴────┴───┐      ┌─────┴──────┐
│ ObjectRepo │      │  DynamoDB  │
│ S3 / GCS   │      │            │
└────────────┘      └────────────┘
```

## Package Structure

### `cmd/`

CLI entrypoint. Contains `main.go` (Cobra root command, flag definitions, initialization wiring) and `file.go` (all file operation subcommands: upload, download, delete, list, and their raw variants). The `initConfig()` function in `main.go` is where all dependencies are wired together: config loading, client creation, repository registration, and service construction.

### `internal/config/`

Configuration loading via Viper. Reads from `config.yaml`, environment variables, and CLI flags with priority: CLI flags > env vars > config file > defaults. Manages AWS SDK config, GCS client initialization, DynamoDB region resolution, and bucket configuration parsing.

### `internal/chunking/`

Pure segment-boundary calculation, with no I/O and no reader of its own. `Chunker.Segments(size)` turns a known file size into an ordered list of `Segment{Index, Offset, Length}`. `FixedChunker` (equal-sized segments, final one shorter) and `EqualSplitChunker` (minimum segment count, bytes spread evenly) are the two strategies; both the version-2 segment planner and the legacy chunked upload path use this package, each reading the bytes for a segment themselves.

### `internal/striping/`

The Reed-Solomon stripe codec used by the version-2 path, built on `github.com/klauspost/reedsolomon`. Does no I/O: `Encoder.EncodeSegment` reads one segment's bytes and writes one block per shard per stripe to caller-supplied `BlockWriter`s; `Decoder.DecodeSegment` does the reverse from caller-supplied `BlockSource`s. A block checksum mismatch (`ErrBlockChecksum`) is treated as an erasure in that one stripe only - a spare source fills in for just that stripe, and the same source is tried again at the next stripe; any other read failure retires the source for the rest of the segment, swapping in a spare permanently. Either way, failing with `ErrStripeUnrecoverable` if fewer than `data_shards` blocks are available for one stripe. `BlockWriter`/`BlockSource` are the shared contract with `internal/shardobjectformat`; see `internal/service/shard_stream.go` for how they map onto the framed shard object format.

### `internal/domain/`

Core data model. Defines `ObjectMetadata` (the DynamoDB record representing an erasure-coded file) and `ShardStorage` (per-shard storage location info), plus the version-2 fields (`FormatVersion`, `UploadID`, `FileSHA256`, `DataShards`, `SegmentSize`, `BlockSize`, `Buckets`, `PlacementStrategy`) and pure helpers (`ShardKey`, `SegmentCount`, `SegmentLength`, `StripesIn`) that compute segment/shard layout instead of storing it. Placement itself is not computed here any more - see `internal/placement`. These structs are the central data types passed between all layers. See [DATA_MODEL.md](DATA_MODEL.md) for field-by-field documentation.

### `internal/errors/`

Sentinel error definitions: `ErrInsufficientShards`, `ErrEmptyFile`, `ErrFileIntegrityCheck`, `ErrAWSRegionNotConfigured`, `ErrStripeUnrecoverable`, `ErrObjectHashMismatch`, `ErrUnknownPlacementStrategy`, etc.

### `internal/integration/`

External service integrations. Currently contains AWS SSM Parameter Store client for fetching secrets.

### `internal/logging/`

Logrus logger initialization based on config log level.

### `internal/placement/`

Shard placement strategy. Defines the `Placer` interface (methods: `Place`, `ComputePlacement`, `RegisterBucket`, `GetRepositoryForBucket`, `ListBuckets`) and the `RoundRobinPlacer` implementation. The placer sits between the service layer and storage layer, abstracting which bucket a shard goes to. `Place(shardIndex)` is the legacy round-robin method: shard `i` goes to bucket `i % numBuckets`. `ComputePlacement(buckets, seed, segment, shard)` is the version-2 method: `(seed + segment + shard) % len(buckets)` over the exact bucket list and order given - it is pure, depending only on its arguments, never on whatever buckets happen to be registered on the Placer instance it's called on. `seed` comes from `placement.SeedFromUploadID(uploadID)`.

`registry.go` holds the strategy registry: a `map[string]func() Placer` (currently just `round_robin`), `New(name)` to construct a fresh, unregistered instance of a named strategy (an unknown name wraps `errors.ErrUnknownPlacementStrategy`), and `Strategies()` for the sorted list of valid names. Adding a placer is one line in the map; there is no `init()` self-registration. The service layer uses this registry twice: `cmd` builds the *configured* strategy once at startup for new uploads, and `FileService` separately resolves each object's own *stored* strategy name on download/delete (caching one instance per name), so an object stays readable after the configuration switches strategies. A bucket that fails at upload time is retried (see `internal/service/segment_upload.go`); there is no fallback to a different bucket any more.

### `internal/repository/db/`

DynamoDB infrastructure. `db.go` creates the DynamoDB and Resource Groups Tagging API clients. `metadata_repository.go` implements CRUD operations for `ObjectMetadata` records (PutItem, GetItem, Query by prefix, DeleteItem). `migrate.go` runs the migration system using AWS Resource Groups Tagging API to track which migrations have been applied (tags on DynamoDB table resources).

### `internal/repository/migrate/`

Migration definitions. Each migration implements the `Migration` interface (`Up`, `Down`, `Version`, `TableName`). Currently contains `0001_create_object_metadata.go` which creates the `object_metadata` DynamoDB table.

### `internal/repository/objectstore/`

Storage backend implementations. Defines the `ObjectRepository` interface (`Upload`, `Download`, `OpenReader`, `Delete`, `DeletePrefix`, `GetBucketName`, `GetStorageType`). Contains `S3ObjectRepository` (uses AWS S3 Manager for multipart uploads/downloads, `GetObject`+`Range` for `OpenReader`, reporting the object's total size from the `Content-Range` header of that same request) and `GCSObjectRepository` (uses Google Cloud Storage client, `NewRangeReader` for `OpenReader`, total size from the returned reader's `Size()`). Also contains `ObjectRepositoryFactory` which creates the appropriate repository based on provider type, with S3 client caching by region.

#### `internal/repository/objectstore/memstore/`

An in-memory `ObjectRepository` fake used by service-layer tests: upload/download/delete against a plain map, plus `SetFailing`/`FailKey` to inject a dead bucket or a dead shard without touching real storage. It lives in its own package (not a `_test.go` helper) because several `internal/service` test files import it and a `_test.go`-defined type cannot be exported across files outside its own package.

### `internal/shardobjectformat/`

The on-disk byte format of one shard object: a 40-byte header (magic, version, shard/segment/upload identity, segment length, header CRC) followed by a sequence of `[crc32c][block]` frames. `Writer` frames a shard's blocks onto an `io.Writer`; `Reader` serves blocks back from a ranged-read `Opener`, validating the header once and reusing one open stream for sequential access or a single ranged read for an out-of-order block (a spare shard filling in for a missing one), and exposes `Close` to release that stream early. It does no I/O of its own — storage of the bytes is `objectstore`'s job — and is standard library only: it implements the shared `BlockWriter`/`BlockSource` contract (defined in `internal/striping`) structurally, without importing `striping`, Reed-Solomon or any storage SDK. `internal/service/shard_stream.go` is the only place that wires it into real storage - see that package's entry below. See [DATA_MODEL.md](DATA_MODEL.md#shard-object-format-version-2) for the byte layout.

### `internal/service/`

Business logic layer.

- **`file_service.go`** — `FileService` orchestrates the legacy erasure-coded operations: upload (shard + distribute + store metadata), download (fetch metadata + download shards with dynamic concurrency + reconstruct), delete (remove shards from all buckets + delete metadata), and list. `DownloadFile` also dispatches version-2 items (`FormatVersion == 2`) to `downloadFileV2`; `DeleteFile` dispatches them to a version-2-specific shard delete; everything else is unchanged. Also holds `resolveStrategy`/`shardBucket` (look up an object's own stored placement strategy, cached per name, and compute one shard's bucket from it) and `WaitForCleanup` (blocks until a failed upload's asynchronous shard cleanup finishes, or a deadline passes).
- **`segment_upload.go` / `segment_download.go`** — The version-2 streaming path: `UploadFileV2` plans segments, places shards via `ComputePlacement`, runs up to `--parallel-segments` segments at once (each striping straight into upload streams via `io.Pipe`), retries a shard that fails upload up to `--shard-retry-attempts` times, computes the whole-object SHA-256 concurrently, and writes metadata last. If a shard still fails, the whole upload fails (naming the bucket and shard) and a detached goroutine best-effort deletes every shard key the upload's segments could have written, within `--cleanup-timeout`. `downloadFileV2` opens each segment's shard sources (skipping any bucket a `bucketFailureTracker` has already marked down for this download, after `--bucket-failure-limit` failures), decodes straight into an `io.WriterAt` destination when available (else an ordered reorder buffer), and verifies the SHA-256 at the end. See [FLOWS.md](FLOWS.md) for the full sequence.
- **`shard_stream.go`** — The seam between `striping`'s `BlockWriter`/`BlockSource` contract and the shard byte format on the wire: `newShardWriter` frames a shard's blocks with `internal/shardobjectformat.Writer`; `newShardSource` reads them back through `shardobjectformat.Reader`, checking the object's actual size (from `OpenReader`'s reported total, at no extra cost) against what the expected header implies, and logging a warning naming the bucket, key, segment and stripe whenever a block or a whole shard is rejected.
- **`erasure_coding_service.go`** — Reed-Solomon encoding/decoding functions for the legacy path. `ShardFile` splits data into shards and computes CRC64 hashes. `ReconstructFile` and `ReconstructFileFromPaths` rebuild original data from available shards.
- **`raw_file_service.go`** — `RawFileService` provides direct upload/download/delete to a specific bucket without erasure coding or metadata, using the `ObjectRepositoryFactory`.

## Key Interfaces

### `ObjectRepository` (`internal/repository/objectstore/`)

Abstracts a single storage bucket. Implementations exist for S3 and GCS. Methods:

- `Upload(ctx, key, reader, quiet) (path, error)`
- `Download(ctx, key, dest WriterAt, quiet) error`
- `OpenReader(ctx, key, offset, length) (r io.ReadCloser, total int64, err error)`
- `Delete(ctx, key) error`
- `DeletePrefix(ctx, prefix) error`
- `GetBucketName() string`
- `GetStorageType() string`

The `Download` method takes an `io.WriterAt` (not `io.Writer`) because the S3 download manager writes chunks at arbitrary offsets in parallel. This is critical for performance. `OpenReader` opens a ranged read of part of an object (S3 `GetObject`+`Range`, GCS `NewRangeReader`) without downloading the whole object first, also reporting the object's total size at no extra cost; the version-2 download path uses it to read one block at a time from a shard (`internal/service/shard_stream.go`) and to detect a shard object of the wrong size.

### `Placer` (`internal/placement/`)

Abstracts shard-to-bucket mapping. The `Place(shardIndex)` method (legacy) returns which bucket and repository to use via simple round robin. `ComputePlacement(buckets, seed, segment, shard)` (version-2) is the deterministic, derivable equivalent described above - pure, so any registered strategy can compute placement for any object regardless of which buckets it was itself constructed with. `GetRepositoryForBucket(name)` is used during downloads when the bucket is already known from metadata (legacy) or computed from it (version-2).

### `MetadataRepository` (defined in `internal/service/file_service.go`)

Interface for metadata CRUD. Implemented by `db.MetadataRepository`. Methods: `CreateMetadata`, `GetMetadata`, `ListMetadataByPrefix`, `UpdateMetadata`, `DeleteMetadata`.

## Initialization Flow

`cmd/main.go` → `initConfig()`:

1. `config.LoadConfig()` — reads config file, env vars, CLI flags via Viper
2. `loadAWSConfig()` — creates AWS SDK config with DynamoDB region
3. `loadGCSClient()` — creates GCS client
4. `db.NewDatabase()` — creates DynamoDB + Tagging API clients
5. `initRepositories()` — builds the configured placement strategy via `placement.New(cfg.PlacementStrategy)` (fails startup fast on an unknown name, listing `placement.Strategies()`), creates `ObjectRepositoryFactory`, iterates configured buckets and registers each with the placer via the factory
6. `db.NewMetadataRepository()` — creates metadata repository with DynamoDB client
7. `service.NewFileService(placer, metadataRepo, cfg.PlacementStrategy)` — creates the erasure-coded file service, storing the configured strategy's name for new version-2 uploads
8. `service.NewRawFileService(factory)` — creates the raw file service
