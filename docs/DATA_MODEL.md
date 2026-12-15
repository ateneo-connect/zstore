# Data Model

All metadata for erasure-coded files is stored in a single DynamoDB table. This document describes the schema, struct mappings, key construction, and the migration system.

## DynamoDB Table: `object_metadata`

| Attribute | Type | Role |
|-----------|------|------|
| `prefix` | String (S) | Partition Key |
| `file_name` | String (S) | Sort Key |
| `format_version` | Number (N) | always `2`; any other value is rejected on read |
| `upload_id` | String (S) | |
| `original_size` | Number (N) | |
| `file_sha256` | String (S) | |
| `data_shards` | Number (N) | |
| `parity_shards` | Number (N) | |
| `block_size` | Number (N) | |
| `buckets` | List (L) | Array of maps |
| `placement_strategy` | String (S) | |

Billing mode: on-demand (pay-per-request). No GSIs.

## ObjectMetadata

Defined in `internal/domain/object_metadata.go`. Represents one stored file. Fixed-size: nothing here grows with object size, since shard keys (`domain.ShardKey`) and placement (`placement.ComputePlacement`) are both derived from `UploadID`, not stored as a list.

```go
type ObjectMetadata struct {
    Prefix            string      `dynamodbav:"prefix"`
    FileName          string      `dynamodbav:"file_name"`
    FormatVersion     int         `dynamodbav:"format_version"`
    UploadID          string      `dynamodbav:"upload_id"`
    OriginalSize      int64       `dynamodbav:"original_size"`
    FileSHA256        string      `dynamodbav:"file_sha256"`
    DataShards        int         `dynamodbav:"data_shards"`
    ParityShards      int         `dynamodbav:"parity_shards"`
    BlockSize         int64       `dynamodbav:"block_size"`
    Buckets           []BucketRef `dynamodbav:"buckets,omitempty"`
    PlacementStrategy string      `dynamodbav:"placement_strategy"`
}
```

### Fields

- **`Prefix`** (partition key) — The directory path portion of the object key. Derived from `filepath.Dir(key)`. For `zs://mybucket/photos/vacation/img.jpg`, the prefix is `mybucket/photos/vacation`.

- **`FileName`** (sort key) — The filename portion. Derived from `filepath.Base(key)`. For the example above: `img.jpg`.

- **`FormatVersion`** — `domain.FormatVersion` (`2`) for every item this binary writes; the only value it accepts on read. A stored item with any other value is rejected with a clear error rather than read some other way.

- **`UploadID`** — a random 32-character hex id minted once per upload attempt (`generateUploadID`). Nothing about shard location is stored: shard keys (`domain.ShardKey`) and the placement seed (`placement.SeedFromUploadID`) are both derived from it, so the metadata item does not grow with shard count. Overwriting a key uploads under a fresh `UploadID`, swaps this metadata item to point at it, and only then deletes the previous `UploadID`'s shards - so a crash or failure mid-overwrite always leaves either the old or the new object fully readable, never a mix.

- **`OriginalSize`** — Size of the original file in bytes. Used during reconstruction to trim the zero padding on the last stripe, and as the input to `StripeCount`/`ObjectSize` for sizing shard objects.

- **`FileSHA256`** — the SHA-256 of the whole original object, computed while uploading (a dedicated sequential read pass, run concurrently with the stripe encode/upload work) and re-verified while downloading. A mismatch on download returns `errors.ErrObjectHashMismatch`.

- **`DataShards`** / **`ParityShards`** — the erasure coding shape: `DataShards + ParityShards` is the total shard count, and the system tolerates up to `ParityShards` lost or corrupted shards.

- **`BlockSize`** — the size in bytes of one stripe block - one shard's share of one stripe, the unit of encoding and memory (fixed default 1 MiB; see `cmd`'s `defaultBlockSize`).

- **`Buckets`** — a snapshot of which buckets and storage types were registered at upload time, in the order `ComputePlacement` was given them. Upload, download and delete all always derive placement from *this* snapshot - never from the `Placer`'s currently registered buckets - so a `Placer` reconfigured between upload and download (buckets added, removed, or renamed) does not change where an already-written object's shards are looked for.

- **`PlacementStrategy`** — the name (from the `internal/placement` strategy registry, e.g. `"round_robin"`) of the algorithm that computed this object's placement over `Buckets`. Required for every item. Download and delete look this name up in the registry and use *that* placer's `ComputePlacement`, not whatever strategy the running configuration currently names - so an object stays readable after the configuration switches strategies. An empty or unknown stored name is a clear error (`errors.ErrUnknownPlacementStrategy`), not a silent fallback.

## BucketRef

Defined in `internal/domain/object_metadata.go`. Identifies one storage bucket an object's shards are placed across.

```go
type BucketRef struct {
    StorageType string `dynamodbav:"storage_type"`
    BucketName  string `dynamodbav:"bucket_name"`
}
```

- **`StorageType`** — the storage provider: `"s3"` or `"gcs"`.
- **`BucketName`** — the logical bucket name (the config key, not necessarily the physical cloud bucket name), matching the keys in the `Placer`'s registry.

## Key Construction

Given a CLI command like:

```bash
./zstore upload photo.jpg zs://data/photos/photo.jpg
```

The following keys are derived:

| Value | Source | Example |
|-------|--------|---------|
| Full key | Parsed from `zs://` URL | `data/photos/photo.jpg` |
| Prefix (PK) | `domain.SplitKey(key)` (`path.Dir` of the normalized key) | `data/photos` |
| FileName (SK) | `domain.SplitKey(key)` (`path.Base` of the normalized key) | `photo.jpg` |
| Shard object key | `domain.ShardKey(prefix, fileName, uploadID, shard)` | `data/photos/photo.jpg/<upload_id>/shard_0` |

Shard keys are never stored - every caller (upload, download, delete) derives them the same way from the metadata fields that are stored.

`domain.SplitKey` always uses `path` (`/`-separated) semantics, never the host's `filepath`, and normalizes the key with `path.Clean` before splitting it. This makes several input keys aliases for the same stored record: repeated slashes (`a//b` and `a/b`), and a key ending in `.` or `..` (`a/.` and `a/b/..` both store as prefix `.`, file name `a` - the directory entry `a` itself, never a literal file named `.` or `..`). Upload rejects a key whose normalized basename is `.`, `..` or `/` (nothing left to name) with `ErrInvalidObjectKey` before any metadata lookup; existing records written before this normalization was added are not automatically renamed.

## Example DynamoDB Item

For a file uploaded with 4 data shards and 2 parity shards across 2 buckets:

```json
{
  "prefix": {"S": "data/photos"},
  "file_name": {"S": "photo.jpg"},
  "format_version": {"N": "2"},
  "upload_id": {"S": "a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4"},
  "original_size": {"N": "1048576"},
  "file_sha256": {"S": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b85"},
  "data_shards": {"N": "4"},
  "parity_shards": {"N": "2"},
  "block_size": {"N": "1048576"},
  "placement_strategy": {"S": "round_robin"},
  "buckets": {"L": [
    {"M": {"storage_type": {"S": "s3"}, "bucket_name": {"S": "primary"}}},
    {"M": {"storage_type": {"S": "gcs"}, "bucket_name": {"S": "secondary"}}}
  ]}
}
```

A test (`TestObjectMetadata_ItemSizeIndependentOfObjectSize` in `internal/service`) asserts that this item's marshalled size stays essentially constant regardless of object size: synthetic 1 MiB and 100 GiB objects differ only by the few extra decimal digits in `OriginalSize`, not by anything proportional to the 100,000x size difference.

## Access Patterns

| Operation | DynamoDB API | Key |
|-----------|-------------|-----|
| Get file metadata | `GetItem` | PK=prefix, SK=file_name |
| List files in directory | `Query` | PK=prefix (returns all files) |
| Store metadata | `PutItem` | Full item |
| Update metadata | `PutItem` (full replacement) | Full item |
| Delete metadata | `DeleteItem` | PK=prefix, SK=file_name |

## Migration System

Migrations are tracked using AWS Resource Groups Tagging API tags on DynamoDB table resources, not a separate migrations table.

### How it works

1. Each migration has a version string (format: `YYYYMMDDHHMMSS_description`) and a table name
2. On `zstore init`, the system checks for a `Migration` tag on the table with the version value
3. If the tag exists, the migration is skipped
4. If not, the migration's `Up()` is executed, then the table is tagged with `Migration=<version>` and `MigratedAt=<timestamp>`
5. On `zstore down`, migrations run in reverse order, and the tags are removed

### Adding a new migration

1. Create a new file in `internal/repository/migrate/` (e.g., `0002_add_index.go`)
2. Implement the `Migration` interface:
   - `Up(ctx, *dynamodb.Client) error`
   - `Down(ctx, *dynamodb.Client) error`
   - `Version() string` — e.g., `"20260101000000_add_index"`
   - `TableName() string`
3. Register it in the `migrations` slice in `internal/repository/db/migrate.go`

Migrations run in the order they appear in the `migrations` slice.

## Shard object format

Defined in `internal/shardobjectformat/`. This is the byte layout of one shard object as stored by `objectstore`, independent of the DynamoDB schema above: a 36-byte header followed by one checksummed frame per block.

```
offset 0                 header, 36 bytes
36                       [crc32c 4 B][block 0, block_size bytes]
36 + 1*(4+block_size)    [crc32c 4 B][block 1]
...
36 + j*(4+block_size)    [crc32c 4 B][block j]   (last block zero-padded to block_size)

stripes = ceil(object_length / (data_shards * block_size))
object size = 36 + stripes * (4 + block_size)
```

### Header

All integers are big-endian.

| Bytes | Field | Type |
|---|---|---|
| 0-3 | magic `ZSH1` (`5A 53 48 31`) | 4 bytes |
| 4 | format version | uint8 |
| 5 | data shards | uint8 |
| 6 | parity shards | uint8 |
| 7 | shard index | uint8 |
| 8-11 | block size | uint32 |
| 12-23 | first 12 bytes of SHA-256(upload_id) | 12 bytes |
| 24-31 | object length in bytes | uint64 |
| 32-35 | CRC-32C of bytes 0-31 | uint32 |

The header binds a shard object to its position: a shard stored under the wrong key, shard index, object length or upload fails validation against the header expected at that position, instead of being read as if it were correct.

The object length is a decoding fact, not a placement fact: it is the only way to know, from a shard object alone, how many stripes it holds and where the real data ends on the last (zero-padded) stripe, without consulting the metadata store. `ParseHeader` rejects an object length of zero, since an empty file has no stripes and so no shard objects.

### Block checksum

```
crc = CRC32C( uint64_be(block_index) || block_bytes )
```

CRC-32C (Castagnoli, polynomial `0x1EDC6F41`), stored big-endian, 4 bytes, immediately before the block it covers. Including the block index in the checksum catches two valid blocks swapped within a shard. Check value: `CRC32C("123456789")` = `0xE3069283`.

### Offsets

- `BlockOffset(header, j)` = `36 + j*(4+block_size)`, the byte offset of block `j`.
- `StripeCount(header)` = `ceil(object_length / (data_shards*block_size))`, the number of stripes in the object, and so the number of blocks held by any one of its shards.
- `ObjectSize(header)` = `36 + StripeCount(header)*(4+block_size)`, the total size of a shard object with this header.

### Worked example

4+2 erasure coding, `block_size` = 4 bytes, input `"The quick brown fox jumps over"` (30 bytes, object length 30, 2 stripes, zero-padded to 32 bytes), upload id `demo-upload`. `shard_1` as stored (52 bytes):

```
@0   5a 53 48 31 02 04 02 01 00 00 00 04 d3 eb 49 72   "ZSH1" v2 k=4 m=2 idx=1 bs=4 | upload hash, first 4 bytes
@16  3c 3d 3f 5e c2 e2 29 be 00 00 00 00 00 00 00 1e   upload hash, remaining 8 bytes | object length (=30)
@32  60 bb 46 64                                       header CRC
@36  72 62 cb c8  71 75 69 63                          CRC | "quic"   (block 0)
@44  7a f5 aa c1  6a 75 6d 70                          CRC | "jump"   (block 1)
```

The exact bytes of all 6 shards (4 data, 2 parity) for this example are checked in `internal/shardobjectformat` against hex fixtures in `internal/shardobjectformat/testdata/`; the parity shards double as a golden `klauspost/reedsolomon` vector.

### Reading a shard

1. Validate the header (magic, version, header CRC, then shard index/upload/shard-and-parity-count/object-length against the header expected for this shard's position). Any mismatch marks the whole shard invalid. The caller also compares the object's actual size (as reported by the storage backend) against `ObjectSize(header)`; a shorter object (truncated) or a longer one (extra trailing bytes) is rejected the same way, before any block is read.
2. Read `4 + block_size` bytes per frame, recompute the CRC and compare against the stored value.
3. A checksum mismatch marks only that one block missing - an erasure in that stripe only. `internal/service` fetches the same frame from a spare shard with a ranged read at `36 + j*(4+block_size)` to reconstruct the stripe, and tries the original shard again at the next stripe: a shard with one bad block elsewhere is still fully used. A bad header or wrong object size, by contrast, makes every read of that shard fail, so the decoder treats the whole shard as missing for the rest of the download - see [FLOWS.md](FLOWS.md) for how this plays out across a file's stripes.
