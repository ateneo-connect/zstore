# Architecture

Zstore is a multi-provider erasure coding object storage system. It splits files into Reed-Solomon encoded shards, distributes them across multiple cloud storage backends (S3, GCS), and stores reconstruction metadata in DynamoDB. This provides fault tolerance (survive provider outages), load distribution, and cost optimization across providers.

## The upload path

There is exactly one upload path, and it streams: `internal/striping` Reed-Solomon-encodes the file one small stripe at a time straight into per-shard upload streams, never holding more than one stripe per shard in memory. `internal/domain`'s metadata fields (`FormatVersion`, `UploadID`, `FileSHA256`, ...) make shard keys and placement derivable instead of stored, so the metadata item stays a fixed size regardless of object size. See [DATA_MODEL.md](DATA_MODEL.md) and [FLOWS.md](FLOWS.md) for the full pipeline. A stored item whose `format_version` is anything other than `domain.FormatVersion` is rejected on read with a clear error.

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

### `internal/striping/`

The Reed-Solomon stripe codec, built on `github.com/klauspost/reedsolomon`. Does no I/O: `Encoder.Encode` reads an object's bytes and writes one block per shard per stripe to caller-supplied `BlockWriter`s; `Decoder.Decode` does the reverse from caller-supplied `BlockSource`s. A block checksum mismatch (`ErrBlockChecksum`) is treated as an erasure in that one stripe only - a spare source fills in for just that stripe, and the same source is tried again at the next stripe; any other read failure retires the source for the rest of the object, swapping in a spare permanently. Either way, failing with `ErrStripeUnrecoverable` if fewer than `data_shards` blocks are available for one stripe. `BlockWriter`/`BlockSource` are the shared contract with `internal/shardobjectformat`; see `internal/service/shard_stream.go` for how they map onto the framed shard object format.

### `internal/domain/`

Core data model. Defines `ObjectMetadata` (the DynamoDB record representing an erasure-coded file: `FormatVersion`, `UploadID`, `FileSHA256`, `DataShards`, `ParityShards`, `BlockSize`, `Buckets`, `PlacementStrategy`) and `BucketRef` (one entry of the upload-time bucket snapshot), plus the pure helper `ShardKey` that derives a shard's storage key instead of storing it. Placement itself is not computed here - see `internal/placement`. These structs are the central data types passed between all layers. See [DATA_MODEL.md](DATA_MODEL.md) for field-by-field documentation.

### `internal/errors/`

Sentinel error definitions: `ErrEmptyFile`, `ErrAWSRegionNotConfigured`, `ErrBlockChecksum`, `ErrBadShardHeader`, `ErrStripeUnrecoverable`, `ErrObjectHashMismatch`, `ErrUnknownPlacementStrategy`, `ErrMetadataNotFound`, `ErrUnsupportedFormatVersion`, `ErrNoBucketsConfigured`, etc.

### `internal/integration/`

External service integrations. Currently contains AWS SSM Parameter Store client for fetching secrets.

### `internal/logging/`

Logrus logger initialization based on config log level.

### `internal/placement/`

Shard placement strategy. Defines the `Placer` interface (methods: `ComputePlacement`, `RegisterBucket`, `GetRepositoryForBucket`, `ListBuckets`) and the `RoundRobinPlacer` implementation. The placer sits between the service layer and storage layer, abstracting which bucket a shard goes to. `ComputePlacement(buckets, seed, shard)` is `(seed + shard) % len(buckets)` over the exact bucket list and order given - it is pure, depending only on its arguments, never on whatever buckets happen to be registered on the Placer instance it's called on, and its precondition (`buckets` non-empty) is checked by every caller before it is invoked, never inside it. `seed` comes from `placement.SeedFromUploadID(uploadID)`.

`registry.go` holds the strategy registry: a `map[string]func() Placer` (currently just `round_robin`), `New(name)` to construct a fresh, unregistered instance of a named strategy (an unknown name wraps `errors.ErrUnknownPlacementStrategy`), and `Strategies()` for the sorted list of valid names. Adding a placer is one line in the map; there is no `init()` self-registration. The service layer uses this registry twice: `cmd` builds the *configured* strategy once at startup for new uploads, and `FileService` separately resolves each object's own *stored* strategy name on download/delete (caching one instance per name), so an object stays readable after the configuration switches strategies. A bucket that fails at upload time is retried (see `internal/service/upload.go`); there is no fallback to a different bucket any more.

### `internal/repository/db/`

DynamoDB infrastructure. `db.go` creates the DynamoDB and Resource Groups Tagging API clients. `metadata_repository.go` implements CRUD operations for `ObjectMetadata` records (PutItem, GetItem, Query by prefix, DeleteItem). `migrate.go` runs the migration system, recording and removing `Migration`/`MigratedAt` tags on the configured table via the Resource Groups Tagging API and checking applied state by describing that exact table and paging through its own tags via DynamoDB's `ListTagsOfResource`.

### `internal/repository/migrate/`

Migration definitions. Each migration implements the `Migration` interface (`Up`, `Down`, `Version`, `TableName`), constructed with the configured table name (`cfg.DynamoDBTable`, default `default-table`) rather than a hardcoded one. Currently contains `0001_create_object_metadata.go`, which creates that table.

### `internal/repository/objectstore/`

Storage backend implementations. Defines the `ObjectRepository` interface (`Upload`, `Download`, `OpenReader`, `Delete`, `DeletePrefix`, `GetBucketName`, `GetStorageType`). Contains `S3ObjectRepository` (uses AWS S3 Manager for multipart uploads/downloads, `GetObject`+`Range` for `OpenReader`, reporting the object's total size from the `Content-Range` header of that same request, and explicitly aborting a failed multipart upload with a detached context - see `abortFailedMultipart`) and `GCSObjectRepository` (uses Google Cloud Storage client, `NewRangeReader` for `OpenReader`, total size from the returned reader's `Size()`). Also contains `ObjectRepositoryFactory` which creates the appropriate repository based on provider type, with S3 client caching by region.

`upload_watchdog.go` defines the shared upload-only request-body inactivity guard both repositories' `Upload` methods use: `newUploadWatchdogContext` derives a cancelable context carrying a watchdog value, and `uploadWatchdogTransport` (installed via `NewUploadGuardedTransport`, used by both the S3 and GCS HTTP clients) looks for that value on every outgoing request, timing body reads only for the ones that carry it. A request without it - any non-upload operation - passes through unaffected.

#### `internal/repository/objectstore/memstore/`

An in-memory `ObjectRepository` fake used by service-layer tests: upload/download/delete against a plain map, plus `SetFailing`/`FailKey` to inject a dead bucket or a dead shard without touching real storage. It lives in its own package (not a `_test.go` helper) because several `internal/service` test files import it and a `_test.go`-defined type cannot be exported across files outside its own package.

### `internal/shardobjectformat/`

The on-disk byte format of one shard object: a 36-byte header (magic, version, shard/upload identity, object length, header CRC) followed by a sequence of `[crc32c][block]` frames. `Writer` frames a shard's blocks onto an `io.Writer`; `Reader` serves blocks back from a ranged-read `Opener`, validating the header once and reusing one open stream for sequential access or a single ranged read for an out-of-order block (a spare shard filling in for a missing one), and exposes `Close` to release that stream early. It does no I/O of its own — storage of the bytes is `objectstore`'s job — and is standard library only: it implements the shared `BlockWriter`/`BlockSource` contract (defined in `internal/striping`) structurally, without importing `striping`, Reed-Solomon or any storage SDK. `internal/service/shard_stream.go` is the only place that wires it into real storage - see that package's entry below. See [DATA_MODEL.md](DATA_MODEL.md#shard-object-format) for the byte layout.

`Header.checkShape` is the package's one semantic validator - nonzero data/parity counts, a total of at most 256, an in-range shard index, and a nonzero block size - called by `ParseHeader`, `MarshalBinary`, `Validate`, `NewReader`, `NewWriter`, and the exported arithmetic helpers (`StripeCount`, `ObjectSize`, `BlockOffset`), so none of them can be driven into a division by zero or an aliased shard index by a caller that never went through `ParseHeader`. Those three arithmetic helpers, and `NewReader`, return errors rather than panicking or wrapping silently: stripe counts use checked quotient/remainder division (never "add block_size-1 first," which can overflow for an object length near `MaxUint64`), and sizes/offsets are checked against `MaxInt64` before conversion.

### `internal/service/`

Business logic layer.

- **`file_service.go`** — `FileService` holds the shared state (`Placer`, `MetadataRepository`, the configured strategy name, a per-strategy-name `Placer` cache, the cleanup-goroutine `WaitGroup`) and the operations that don't need their own file: `ListFiles` and `DeleteFile` (delete every shard, computing placement the same way upload and download do, then the metadata item - only if every shard delete succeeded or came back not-found). Also holds `resolveStrategy`/`shardBucket` (look up an object's own stored placement strategy, cached per name, and compute one shard's bucket from it) and `WaitForCleanup` (blocks until a failed upload's asynchronous shard cleanup finishes, or a deadline passes).
- **`upload.go`** — `UploadFile` streams a file straight into per-shard upload streams via `io.Pipe`, places shards via `ComputePlacement`, retries a shard that fails upload up to `shardRetryLimit` attempts (a fixed constant, not a flag) with an exponential `shardRetryBackoff` (1s, then 2s) between attempts, computes the whole-object SHA-256 concurrently, and writes metadata last. If a shard still fails, the whole upload fails (naming the bucket and shard) and a detached goroutine best-effort deletes every shard key the upload could have written, within `cleanupTimeout`. Every return path closes the pipes already opened and waits for the shard-upload goroutines already started, so an early failure never leaks one.
- **`download.go`** — `DownloadFile` validates stored coding metadata (shard counts, block size, a positive original size, and the 256 MiB aggregate block-buffer budget - see `validateDownloadBufferBudget`) before building a decoder or opening any shard, then opens the object's shard sources once, decodes them in one pass straight into the destination while hashing, and verifies the SHA-256 at the end. `wrapObjectError` names every unavailable bucket in the returned error.
- **`shard_stream.go`** — The seam between `striping`'s `BlockWriter`/`BlockSource` contract and the shard byte format on the wire: `newShardWriter` frames a shard's blocks with `internal/shardobjectformat.Writer`; `newShardSource` reads them back through `shardobjectformat.Reader`, retrying once against a freshly reopened reader on a non-checksum error, enforcing a 60s per-read stall timeout, checking the object's actual size (from `OpenReader`'s reported total, at no extra cost) against what the expected header implies, and logging a warning naming the bucket, key and stripe whenever a block or a whole shard is rejected. `open` (the `Opener` behind `shardobjectformat.Reader`) returns immediately on caller cancellation or its own 60s stall timeout, whichever comes first, over an unbuffered result handoff: the same goroutine that called `OpenReader` is the one that notices if `open` already gave up and closes whatever reader it eventually gets, so there is no separate drainer goroutine. This bounds how long `open` itself waits, not how long that goroutine can run: a backend whose `OpenReader` call never returns at all - ignoring context cancellation entirely - leaves its one goroutine blocked forever, since Go cannot forcibly reclaim code stuck in arbitrary (e.g. uncooperative C or syscall) blocking; production SDK cancellation support remains what actually bounds that in practice.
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

The `Download` method takes an `io.WriterAt` (not `io.Writer`) because the S3 download manager writes at arbitrary offsets in parallel; `RawFileService` is the only caller that uses it this way. This is critical for performance. `OpenReader` opens a ranged read of part of an object (S3 `GetObject`+`Range`, GCS `NewRangeReader`) without downloading the whole object first, also reporting the object's total size at no extra cost; the download path uses it to read one block at a time from a shard (`internal/service/shard_stream.go`) and to detect a shard object of the wrong size.

### `Placer` (`internal/placement/`)

Abstracts shard-to-bucket mapping. `ComputePlacement(buckets, seed, shard)` is the deterministic, derivable placement function described above - pure, so any registered strategy can compute placement for any object regardless of which buckets it was itself constructed with. `GetRepositoryForBucket(name)` is used during downloads and deletes, once the bucket name is known (computed from the object's own stored strategy and bucket list).

### `MetadataRepository` (defined in `internal/service/file_service.go`)

Interface for metadata CRUD. Implemented by `db.MetadataRepository`. Methods: `CreateMetadata`, `GetMetadata`, `ListMetadataByPrefix`, `DeleteMetadata`.

`GetMetadata`'s `GetItem` always requests `ConsistentRead=true`: once a write to a key succeeds, the very next read of that key - immediately, with no wait - is guaranteed to observe it or a later completed write, instead of a replica that has not yet caught up. This is what makes upload's and delete's own immediately-sequential reads (the "existing metadata" lookup before an overwrite, and the lookup before a delete) target the record an immediately preceding write actually produced. `ListMetadataByPrefix` remains eventually consistent. Strong reads do not add conditional writes or any coordination between two genuinely concurrent writers to the same key: two uploads (or an upload racing a delete) to the same key can still overwrite each other's metadata, orphan shards, or remove the record for another upload - that remains an explicitly out-of-scope limitation, not something this read-consistency change addresses.

## Initialization Flow

`cmd/main.go` → `initConfig()`:

1. `config.LoadConfig()` — reads config file, env vars, CLI flags via Viper
2. `loadAWSConfig()` — creates AWS SDK config with DynamoDB region
3. `loadGCSClient()` — creates GCS client
4. `db.NewDatabase()` — creates DynamoDB + Tagging API clients
5. `initRepositories()` — builds the configured placement strategy via `placement.New(cfg.PlacementStrategy)` (fails startup fast on an unknown name, listing `placement.Strategies()`), creates `ObjectRepositoryFactory`, iterates configured buckets and registers each with the placer via the factory
6. `db.NewMetadataRepository()` — creates metadata repository with DynamoDB client
7. `service.NewFileService(placer, metadataRepo, cfg.PlacementStrategy)` — creates the erasure-coded file service, storing the configured strategy's name for new uploads
8. `service.NewRawFileService(factory)` — creates the raw file service
