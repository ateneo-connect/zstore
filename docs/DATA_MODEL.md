# Data Model

All metadata for erasure-coded files is stored in a single DynamoDB table. This document describes the schema, struct mappings, key construction, and the migration system.

## DynamoDB Table: `object_metadata`

| Attribute | Type | Role |
|-----------|------|------|
| `prefix` | String (S) | Partition Key |
| `file_name` | String (S) | Sort Key |
| `original_size` | Number (N) | |
| `shard_size` | Number (N) | |
| `parity_shards` | Number (N) | |
| `shard_hashes` | List (L) | Array of maps |

Billing mode: on-demand (pay-per-request). No GSIs.

## ObjectMetadata

Defined in `internal/domain/object_metadata.go`. Represents one stored file.

```go
type ObjectMetadata struct {
    Prefix       string         `dynamodbav:"prefix"`
    FileName     string         `dynamodbav:"file_name"`
    OriginalSize int64          `dynamodbav:"original_size"`
    ShardSize    int64          `dynamodbav:"shard_size"`
    ParityShards int            `dynamodbav:"parity_shards"`
    ShardHashes  []ShardStorage `dynamodbav:"shard_hashes"`
}
```

### Fields

- **`Prefix`** (partition key) — The directory path portion of the object key. Derived from `filepath.Dir(key)`. For `zs://mybucket/photos/vacation/img.jpg`, the prefix is `mybucket/photos/vacation`.

- **`FileName`** (sort key) — The filename portion. Derived from `filepath.Base(key)`. For the example above: `img.jpg`.

- **`OriginalSize`** — Size of the original file in bytes before sharding. Used during reconstruction: Reed-Solomon `Join()` truncates the reassembled data to this length (since shards are padded to equal size).

- **`ShardSize`** — Size of each individual shard in bytes. All shards (data + parity) are the same size after Reed-Solomon encoding.

- **`ParityShards`** — Number of parity shards used during encoding. The number of data shards is derived at reconstruction time: `dataShards = len(ShardHashes) - ParityShards`. This means the system can tolerate up to `ParityShards` lost/corrupted shards.

- **`ShardHashes`** — Ordered array of `ShardStorage` entries, one per shard (data shards first, then parity shards). The array index corresponds to the shard index used during Reed-Solomon encoding/decoding.

## ShardStorage

Defined in `internal/domain/object_metadata.go`. Tracks where a single shard is stored.

```go
type ShardStorage struct {
    Hash        string `dynamodbav:"hash"`
    StorageType string `dynamodbav:"storage_type"`
    BucketName  string `dynamodbav:"bucket_name"`
    Key         string `dynamodbav:"key"`
}
```

### Fields

- **`Hash`** — CRC64/ISO checksum of the shard data, formatted as a 16-character lowercase hex string (e.g., `00a1b2c3d4e5f678`). Computed during upload using `crc64.MakeTable(crc64.ISO)`. Serves two purposes:
  1. Used as the shard's object key suffix in cloud storage
  2. Used for optional integrity verification during download (`--verify-integrity` flag)

- **`StorageType`** — The storage provider: `"s3"` or `"gcs"`. Set after successful upload based on which repository handled the shard.

- **`BucketName`** — The config key name of the bucket this shard was stored in (e.g., `"primary"`, `"secondary"`). This maps to the bucket registered in the placement system, not the actual cloud bucket name.

- **`Key`** — The actual object key in cloud storage where the shard lives. Format: `<original-key>/<crc64-hash>` with the bucket prefix stripped. For example, if the file key is `photos/img.jpg` and the shard hash is `00a1b2c3d4e5f678`, the key stored here is `photos/img.jpg/00a1b2c3d4e5f678`.

## Key Construction

Given a CLI command like:

```bash
./zstore upload photo.jpg zs://data/photos/photo.jpg
```

The following keys are derived:

| Value | Source | Example |
|-------|--------|---------|
| Full key | Parsed from `zs://` URL | `data/photos/photo.jpg` |
| Prefix (PK) | `filepath.Dir(key)` | `data/photos` |
| FileName (SK) | `filepath.Base(key)` | `photo.jpg` |
| Shard object key | `<key>/<crc64-hash>` | `data/photos/photo.jpg/00a1b2c3d4e5f678` |

## Example DynamoDB Item

For a file uploaded with 4 data shards and 2 parity shards across 2 buckets:

```json
{
  "prefix": {"S": "data/photos"},
  "file_name": {"S": "photo.jpg"},
  "original_size": {"N": "1048576"},
  "shard_size": {"N": "262144"},
  "parity_shards": {"N": "2"},
  "shard_hashes": {"L": [
    {"M": {
      "hash": {"S": "00a1b2c3d4e5f678"},
      "storage_type": {"S": "s3"},
      "bucket_name": {"S": "primary"},
      "key": {"S": "data/photos/photo.jpg/00a1b2c3d4e5f678"}
    }},
    {"M": {
      "hash": {"S": "11b2c3d4e5f67890"},
      "storage_type": {"S": "gcs"},
      "bucket_name": {"S": "secondary"},
      "key": {"S": "data/photos/photo.jpg/11b2c3d4e5f67890"}
    }}
  ]}
}
```

(6 entries total in `shard_hashes` — shown truncated)

## Access Patterns

| Operation | DynamoDB API | Key |
|-----------|-------------|-----|
| Get file metadata | `GetItem` | PK=prefix, SK=file_name |
| List files in directory | `Query` | PK=prefix (returns all files) |
| Store metadata | `PutItem` | Full item |
| Update metadata | `PutItem` (full replacement) | Full item |
| Delete metadata | `DeleteItem` | PK=prefix, SK=file_name |

## Version-2 metadata (streaming stripe-based erasure coding)

Objects written by the version-2 upload path (`internal/service/segment_upload.go`, the default upload path) carry a second set of fields on the same `ObjectMetadata` struct and the same DynamoDB table/item - there is no separate table or migration. An item without `format_version` is a pre-version-2 item and is read entirely through the legacy fields above; `DownloadFile` checks `FormatVersion == 2` to decide which set of fields to trust.

```go
// Added to ObjectMetadata (internal/domain/object_metadata.go):
FormatVersion     int         `dynamodbav:"format_version,omitempty"`
UploadID          string      `dynamodbav:"upload_id,omitempty"`
FileSHA256        string      `dynamodbav:"file_sha256,omitempty"`
DataShards        int         `dynamodbav:"data_shards,omitempty"`
SegmentSize       int64       `dynamodbav:"segment_size,omitempty"`
BlockSize         int64       `dynamodbav:"block_size,omitempty"`
Buckets           []BucketRef `dynamodbav:"buckets,omitempty"`
PlacementStrategy string      `dynamodbav:"placement_strategy,omitempty"`
```

`ParityShards` and `OriginalSize` are shared with the legacy fields above - a version-2 item sets those two plus the ones listed here, and leaves `ShardSize`/`ShardHashes`/`ChunkSize`/`TotalChunks`/`Chunks` at their zero values.

### Fields

- **`FormatVersion`** - `2` for every item this path writes. Its absence (the Go zero value, `0`) is exactly how `DownloadFile` recognizes a pre-version-2 item; this field is never written as `0` by new code.
- **`UploadID`** - a random 32-character hex id minted once per upload attempt (`generateUploadID` in `segment_upload.go`). Nothing about shard location is stored: shard keys (`domain.ShardKey`) and the placement seed (`placement.SeedFromUploadID`) are both derived from it, so the metadata item does not grow with segment or shard count. Overwriting a key uploads under a fresh `UploadID`, swaps this metadata item to point at it, and only then deletes the previous `UploadID`'s shards - so a crash or failure mid-overwrite always leaves either the old or the new object fully readable, never a mix.
- **`FileSHA256`** - the SHA-256 of the whole original object, computed while uploading (a dedicated sequential read pass, run concurrently with the per-segment encode/upload work) and re-verified while downloading. A mismatch on download returns `errors.ErrObjectHashMismatch`.
- **`DataShards`** - the number of data shards (`ParityShards`, shared with the legacy fields, is the number of parity shards). `DataShards + ParityShards` is the total shard count per segment.
- **`SegmentSize`** - the target size in bytes of a segment, the unit of upload parallelism, retry and placement (default 1 GiB, `--segment-size`).
- **`BlockSize`** - the size in bytes of one stripe block - one shard's share of one stripe, the unit of encoding and memory (default 1 MiB, `--block-size`).
- **`Buckets`** - a snapshot of which buckets and storage types were registered at upload time, in the order `ComputePlacement` was given them. Upload and download both always derive placement from *this* snapshot - never from the `Placer`'s currently registered buckets - so a `Placer` reconfigured between upload and download (buckets added, removed, or renamed) does not change where an already-written object's shards are looked for.
- **`PlacementStrategy`** - the name (from the `internal/placement` strategy registry, e.g. `"round_robin"`) of the algorithm that computed this object's placement over `Buckets`. Required for every version-2 item. Download and delete look this name up in the registry and use *that* placer's `ComputePlacement`, not whatever strategy the running configuration currently names - so an object stays readable after the configuration switches strategies. An empty or unknown stored name is a clear error (`errors.ErrUnknownPlacementStrategy`), not a silent fallback.

### Why the item stays a fixed size

Nothing above scales with object size:

- Segment count, segment lengths, stripes per segment and shard object sizes are all *computed* from `OriginalSize`, `SegmentSize`, `BlockSize` and the shard counts (`domain.SegmentCount`, `domain.SegmentLength`, `domain.StripesIn`) - never stored.
- Shard keys are computed (`domain.ShardKey`), not stored as a list - this is what let the old `shard_hashes`/`chunks` lists (which did grow with chunk/shard count, see #13) go away for this path.
- There is no per-shard placement exception list any more: a shard that fails upload is retried against the same bucket (see FLOWS.md), and if it still fails the whole upload fails rather than falling back to a different bucket and recording the exception.

A test (`TestObjectMetadata_ItemSizeIndependentOfObjectSize` in `internal/service`) asserts this directly: the marshalled item size for synthetic 1 MiB and 100 GiB objects differs only by the few extra decimal digits in `OriginalSize`, not by anything proportional to the 100,000x size difference.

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

## Shard object format (version 2)

Defined in `internal/shardobjectformat/`. This is the byte layout of one shard object as stored by `objectstore`, independent of the DynamoDB schema above: a 40-byte header followed by one checksummed frame per block.

```
offset 0                 header, 40 bytes
40                       [crc32c 4 B][block 0, block_size bytes]
40 + 1*(4+block_size)    [crc32c 4 B][block 1]
...
40 + j*(4+block_size)    [crc32c 4 B][block j]   (last block zero-padded to block_size)

stripes = ceil(segment_length / (data_shards * block_size))
object size = 40 + stripes * (4 + block_size)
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
| 12-15 | segment index | uint32 |
| 16-27 | first 12 bytes of SHA-256(upload_id) | 12 bytes |
| 28-35 | segment length in bytes | uint64 |
| 36-39 | CRC-32C of bytes 0-35 | uint32 |

The header binds a shard object to its position: a shard stored under the wrong key, segment, shard index, segment length or upload fails validation against the header expected at that position, instead of being read as if it were correct.

The segment length is a decoding fact, not a placement fact: it is the only way to know, from a shard object alone, how many stripes it holds and where the real data ends on the last (zero-padded) stripe, without consulting the metadata store. `ParseHeader` rejects a segment length of zero, since an empty file has no segments and so no shard objects.

### Block checksum

```
crc = CRC32C( uint64_be(block_index) || block_bytes )
```

CRC-32C (Castagnoli, polynomial `0x1EDC6F41`), stored big-endian, 4 bytes, immediately before the block it covers. Including the block index in the checksum catches two valid blocks swapped within a shard. Check value: `CRC32C("123456789")` = `0xE3069283`.

### Offsets

- `BlockOffset(header, j)` = `40 + j*(4+block_size)`, the byte offset of block `j`.
- `StripeCount(header)` = `ceil(segment_length / (data_shards*block_size))`, the number of stripes in the segment, and so the number of blocks held by any one of its shards.
- `ObjectSize(header)` = `40 + StripeCount(header)*(4+block_size)`, the total size of a shard object with this header.

### Worked example

4+2 erasure coding, `block_size` = 4 bytes, input `"The quick brown fox jumps over"` (30 bytes, segment length 30, 2 stripes, zero-padded to 32 bytes), upload id `demo-upload`, segment 0. `shard_1` as stored (56 bytes):

```
@0   5a 53 48 31 02 04 02 01 00 00 00 04 00 00 00 00   "ZSH1" v2 k=4 m=2 idx=1 bs=4 seg=0
@16  d3 eb 49 72 3c 3d 3f 5e c2 e2 29 be 00 00 00 00   upload hash | segment length, high 4 bytes (=0)
@32  00 00 00 1e a7 16 69 bb                          segment length, low 4 bytes (=30) | header CRC
@40  72 62 cb c8  71 75 69 63                          CRC | "quic"   (block 0)
@48  7a f5 aa c1  6a 75 6d 70                          CRC | "jump"   (block 1)
```

The exact bytes of all 6 shards (4 data, 2 parity) for this example are checked in `internal/shardobjectformat` against hex fixtures in `internal/shardobjectformat/testdata/`; the parity shards double as a golden `klauspost/reedsolomon` vector.

### Reading a shard

1. Validate the header (magic, version, header CRC, then shard index/segment/upload/shard-and-parity-count/segment-length against the header expected for this shard's position). Any mismatch marks the whole shard invalid. The caller also compares the object's actual size (as reported by the storage backend) against `ObjectSize(header)`; a shorter object (truncated) or a longer one (extra trailing bytes) is rejected the same way, before any block is read.
2. Read `4 + block_size` bytes per frame, recompute the CRC and compare against the stored value.
3. A checksum mismatch marks only that one block missing - an erasure in that stripe only. `internal/service` (`newShardSource`/`DecodeSegment`) fetches the same frame from a spare shard with a ranged read at `40 + j*(4+block_size)` to reconstruct the stripe, and tries the original shard again at the next stripe: a shard with one bad block elsewhere is still fully used. A bad header or wrong object size, by contrast, makes every read of that shard fail, so the decoder treats the whole shard as missing for the rest of the segment - see [FLOWS.md](FLOWS.md) for how this plays out across a segment's stripes.
