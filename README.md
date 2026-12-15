# Zstore

A multi-provider erasure coding object storage system that distributes file shards across multiple cloud storage backends (S3, GCS) for fault tolerance and performance.

## First-Time Setup & Prerequisites

Follow these steps to set up your environment, credentials, cloud resources, and initialize the project.

### 1. System Requirements & Build
Ensure you have **Go (v1.18+)** installed on your system (Debian/Linux or macOS).

1. Clone the repository and navigate to the project root directory.
2. Compile the application binary:
   ```bash
   go build -o zstore ./cmd
   ```

### 2. Cloud Storage Provisioning

Create your cloud storage buckets before running the application:

* **AWS S3 Bucket**:
  1. Open the **AWS Management Console** and switch the active region to **Asia Pacific (Singapore) `ap-southeast-1`** in the top-right header.
  2. Navigate to **S3** and click **Create bucket**.
  3. Enter a unique bucket name (e.g., `my-zstore-s3-bucket`).
  4. Keep all default settings (ACLs disabled, Block Public Access enabled) and click **Create bucket**.

* **GCP Storage Bucket**:
  1. Open the **Google Cloud Console** and navigate to **Cloud Storage** $\rightarrow$ **Buckets**.
  2. Click **Create Bucket**.
  3. Select **Region** as the Location Type and choose **`asia-southeast1` (Singapore)**.
  4. Enter a unique bucket name (e.g., `my-zstore-gcs-bucket`) and create it.

### 3. Credential & Environment Setup

#### GCP Service Account Key
1. Go to **IAM & Admin** $\rightarrow$ **Service Accounts** in the GCP Console.
    - If you don't have a service account yet, create one with the role of **Storage Object Admin**.
2. Select your service account, navigate to the **Keys** tab, and click **Add Key** $\rightarrow$ **Create new key**.
3. Choose **JSON** format and download the file to your machine.

#### AWS Programmatic Credentials
1. In the **AWS Access Portal**, navigate to **Accounts** and click **Access keys 🔑** next to your Account ID.
2. Follow the instructions for **AWS IAM Identity Center credentials (Recommended)** under *macOS and Linux (Bash)*.

*Note: AWS sessions last for a few hours. Refresh these keys whenever a new session starts.*


## Quick Start

### 1. Configuration

Create a `config.yaml` file:

```yaml
# Zstore Configuration File
log_level: info
dynamodb_table: object_metadata

# DynamoDB region (required)
# Can also be set via AWS_REGION or AWS_DEFAULT_REGION environment variables
dynamodb_region: us-east-1

# Multi-bucket configuration with per-bucket regions
buckets:
  primary:
    bucket_name: my-gcs-bucket
    platform: gcs
    # region not needed for GCS
  secondary:
    bucket_name: my-s3-bucket
    platform: s3
    region: us-west-2  # Required for S3 buckets
```

`buckets` must be a map of bucket definitions, and each bucket definition a map; `bucket_name`, `platform`, and `region`, if present at all (including explicitly `null`), must be strings. A malformed `buckets` value, bucket entry, or field fails configuration loading outright, naming the offending setting or bucket - it never silently drops that bucket or falls back to a default for a field you did set. Omitting a field entirely still defaults it: `bucket_name` to the map key, `platform` to `s3`, `region` to `""`.

### 2. Environment Setup

```bash
# Set config file path
export ZSTORE_CONFIG_PATH=/path/to/your/config.yaml

# AWS credentials (for S3 and DynamoDB)
export AWS_ACCESS_KEY_ID=your_access_key
export AWS_SECRET_ACCESS_KEY=your_secret_key
export AWS_REGION=us-east-1

# GCS credentials (for GCS buckets)
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/service-account.json
```

Note: use `source .env` to ensure that your shell is using the correct environment variables.


### 3. Initialize Database

```bash
./zstore init
```

### 4. Basic Usage

#### Upload Commands

**Upload with Erasure Coding (default: 4 data + 2 parity shards)**

`upload` streams the file one small stripe at a time straight into per-shard uploads (block size fixed at 1 MiB), so peak memory stays bounded regardless of file size - see [docs/FLOWS.md](docs/FLOWS.md#upload) for how this works.

```bash
# Upload a file with erasure coding
./zstore upload /path/to/file.txt zs://my-bucket/path/file.txt

# Upload with auto-detected filename to specific prefix
./zstore upload /path/to/file.txt zs://my-bucket/folder/

# Upload with custom shard configuration
./zstore upload /path/to/file.txt zs://my-bucket/path/file.txt --data-shards 6 --parity-shards 3

# Upload in quiet mode (suppress progress bars)
./zstore upload /path/to/file.txt zs://my-bucket/path/file.txt --quiet
```

**Memory Limit Options:**
- `--memory-limit`: Soft memory target for the operation (e.g., `512MB`, `1GB`, `1TB`). Implemented using Go's `runtime/debug.SetMemoryLimit()` (Go 1.21+).

#### Usage Examples
```bash
 # Set a soft memory target of 512MB for the upload
 ./zstore upload large_file.zip zs://bucket/large_file.zip --memory-limit 512MB

 # Set a soft memory target of 1GB during reconstruction
 ./zstore download zs://bucket/huge_file.zip /output/huge_file.zip --memory-limit 1GB
 ```

 #### How It Works
 - `--memory-limit` sets a soft target for the Go heap via `runtime/debug.SetMemoryLimit()`. As the heap approaches this target, the garbage collector runs more often to try to stay under it.
 - It does **not** cap allocations and cannot prevent an out-of-memory crash on its own — a program that allocates faster than the GC can reclaim memory will still OOM. Use it as a GC tuning hint, not a memory ceiling.
 - The streaming upload/download path already bounds peak memory on its own (one stripe per shard at a time); `--memory-limit` is an additional GC tuning hint, not a substitute for it.

 #### Supported Formats
 Sizes use binary units (`MB` = 1024×1024 bytes, etc.), not decimal (SI) units:
 - `512KB` - Kibibytes (1024 bytes)
 - `1MB` or `1M` - Mebibytes (1024×1024 bytes)
 - `1GB` or `1G` - Gibibytes (1024×1024×1024 bytes)
- `1TB` or `1T` - Tebibytes (1024×1024×1024×1024 bytes)
- A fractional value (`2.5GB`, `.5KB`, `1.`) and surrounding or number/unit whitespace (` 512 MB `) are also accepted; a fractional byte truncates toward zero (`1.9B` → 1 byte). Empty or whitespace-only input means no limit (0).
- Rejected: a sign (`-1GB`, `+1GB`), exponent notation (`1e3B`), a digit separator (`1,000MB`), an internal space inside the number (`1 2GB`), a non-numeric value (`NaN`, `Inf`), an unknown unit, or a value whose exact byte count exceeds `MaxInt64` (even a fraction of a byte over the boundary, e.g. `9223372036854775807.1B`) - these fail with an error rather than silently dropping characters or substituting a different limit.

**Upload Raw Files (without erasure coding)**
```bash
# Upload without erasure coding (raw file) - region required for S3
./zstore upload-raw /path/to/file.txt s3://my-bucket/path/file.txt --region us-west-2

# Upload raw file to GCS (no region needed)
./zstore upload-raw /path/to/file.txt gs://my-bucket/path/file.txt

# Upload raw file in quiet mode
./zstore upload-raw /path/to/file.txt s3://my-bucket/path/file.txt --region us-west-2 --quiet
```

#### Download Commands

**Download with Erasure Coding**
```bash
# Download a file with erasure coding reconstruction
./zstore download zs://my-bucket/path/file.txt /path/to/output.txt

# Download in quiet mode
./zstore download zs://my-bucket/path/file.txt /path/to/output.txt --quiet
```

Download writes to `<output-path>.partial` and renames it into place only after the whole object's SHA-256 checks out; on any failure the partial file is removed and the process exits non-zero. The output path must be a regular file - a pipe, a character device such as `/dev/stdout`, or a symlink to one fails clearly before anything is written.

**Memory Limit Options:**
- `--memory-limit`: Memory limit for download operations (e.g., `512MB`, `1GB`). Prevents OOM errors using Go's `runtime/debug.SetMemoryLimit()` (Go 1.21+).

Independent of `--memory-limit`, erasure-coded download also caps the combined size of every shard-block and reconstruction buffer it holds at once - `(data_shards + parity_shards) * block_size` - at 256 MiB, a fixed default with no flag. An object whose stored coding metadata would need more than that is rejected before the decoder is built or any shard is opened, naming the requested byte count. This covers only that fixed per-download block-buffer footprint (reconstruction reuses the same buffers across every stripe, not one allocation per stripe); it is not a process-wide memory ceiling and does not apply to `delete`, which never allocates a download buffer in the first place.

**Download Raw Files (without erasure coding)**
```bash
# Download without erasure coding (raw file) - region required for S3
./zstore download-raw s3://my-bucket/path/file.txt /path/to/output.txt --region us-west-2

# Download raw file from GCS (no region needed)
./zstore download-raw gs://my-bucket/path/file.txt /path/to/output.txt

# Download raw file in quiet mode
./zstore download-raw s3://my-bucket/path/file.txt /path/to/output.txt --region us-west-2 --quiet
```

`download-raw` follows the same staged-write rules as erasure-coded `download`: it validates the URL, destination, and (for S3) the required `--region` flag before touching the output at all, writes the backend's bytes to a sibling `.partial` file, and publishes by rename only after that transfer, a chmod, and an fsync all succeed. A failed or canceled download, or a finalization (chmod/sync/close/rename) failure, therefore never truncates or otherwise modifies an existing output file - it preserves it exactly and removes the partial. A raw download has no stored hash to verify against; a successful backend transfer plus successful finalization is its only completion criterion. New outputs get the normal umask-reduced default mode (`0666 &^ umask`); overwriting an existing regular file keeps that file's mode. An output path that already exists but isn't a regular file fails clearly, the same as `download`'s own rule.

#### Delete Commands

**Delete with Erasure Coding**
```bash
# Delete a file (removes all shards and metadata)
./zstore delete zs://my-bucket/path/file.txt
```

**Delete Raw Files**
```bash
# Delete a raw file from S3 - region required
./zstore delete-raw s3://my-bucket/path/file.txt --region us-west-2

# Delete a raw file from GCS (no region needed)
./zstore delete-raw gs://my-bucket/path/file.txt
```

#### List Commands

```bash
# List files in a bucket/prefix
./zstore list zs://my-bucket/path/
```

## Command Options

### Progress Bars

`upload`, `upload-raw`, `download`, and `download-raw` each show one whole-file progress bar on stderr unless `--quiet` is set. Its displayed percentage never reaches 100% on its own, no matter how many bytes have moved - only reaching 100% once the operation has actually finished: for upload, once metadata has been published; for download and download-raw, once the backend transfer, verification (where applicable - download-raw has no stored hash to check against), and the output file's finalization (chmod, fsync, close, rename) have all succeeded. A failure at any point, including after every byte has already passed through the bar, leaves it short of 100% and exits it in place instead.

### Global Options
- `--quiet, -q`: Suppress progress bars and verbose output
- `--config`: Config file path (default: ./config.yaml)
- `--log-level`: Log level - debug, info, warn, error (default: info)
- `--dynamodb-table`: DynamoDB table name (default: default-table)
- `--placement-strategy`: Placement strategy new uploads use (default: `round_robin`; run `zstore upload --help` for the full list of valid strategies). Fails at startup, listing the valid strategies, if set to an unknown name. Download and delete always use the strategy an object was actually written with, not this setting - see [docs/DATA_MODEL.md](docs/DATA_MODEL.md).

### Upload Options
- `--data-shards`: Number of data shards for erasure coding (default: 4)
- `--parity-shards`: Number of parity shards for erasure coding (default: 2)
- `--memory-limit`: Soft memory target for the operation (e.g., `512MB`, `1GB`). Sets a soft Go heap limit via `runtime/debug.SetMemoryLimit()`; does not cap allocations.

A handful of things that used to be flags are now fixed defaults: the stripe block size (1 MiB), the shard upload retry limit (3 attempts), and the failed-upload cleanup timeout (60s). An upload that still fails after exhausting its retries on some shard reports the error (naming the shard and bucket) and writes no metadata; shards already written for that upload are deleted best-effort in the background.

Each shard upload (to S3 or GCS) is also bounded by a 60-second request-body inactivity timer, a fixed default: if the HTTP transport goes 60 seconds without reading any further bytes from the request body - including after the body has been fully sent but before response headers arrive - that shard's upload is canceled and reported as a retryable stall, counting as one of the 3 attempts above. This measures bytes the transport has actually read from the body, not bytes the remote peer has acknowledged, and resets on every such read, however the source happens to chunk them; a slow but steadily progressing upload has no overall time limit. Cleanup of a canceled multipart upload (see below) runs on its own independent 60-second budget, separate from both this timer and the upload's own retry budget.

### Download Options
- `--memory-limit`: Soft memory target for the operation (e.g., `512MB`, `1GB`). Sets a soft Go heap limit via `runtime/debug.SetMemoryLimit()`; does not cap allocations.

The per-read stall timeout (60s) is a fixed default, not a flag.

### Raw Operations
- `upload-raw`: Upload files directly to S3/GCS without erasure coding (uses s3:// or gs:// URLs, --region required for S3)
- `download-raw`: Download files directly from S3/GCS without erasure coding (uses s3:// or gs:// URLs, --region required for S3)
- `delete-raw`: Delete files directly from S3/GCS without erasure coding (uses s3:// or gs:// URLs, --region required for S3)

## Configuration

### Config File Format

The `config.yaml` file supports:

```yaml
# Logging level (debug, info, warn, error)
log_level: info

# DynamoDB region (required)
# Priority: config.yaml > AWS_REGION env > AWS_DEFAULT_REGION env
dynamodb_region: us-east-1

# DynamoDB table for metadata storage
dynamodb_table: object_metadata

# Storage buckets configuration
buckets:
  bucket_key_1:
    bucket_name: actual-bucket-name
    platform: s3
    region: us-west-2  # Required for S3 buckets
  bucket_key_2:
    bucket_name: another-bucket
    platform: gcs
    # region not needed for GCS

# Placement strategy new uploads use; see `zstore upload --help` for the
# full list of valid strategies. The matching CLI flag (--placement-strategy)
# takes priority over this.
placement_strategy: round_robin
```

### Supported Platforms

- **s3**: Amazon S3 buckets
- **gcs**: Google Cloud Storage buckets

### Multi-Provider Setup

Zstore automatically distributes shards across all configured buckets using round-robin placement:

- **Shard 0** → bucket_key_1
- **Shard 1** → bucket_key_2  
- **Shard 2** → bucket_key_1
- **Shard 3** → bucket_key_2
- etc.

## Features

### Erasure Coding
- **Reed-Solomon encoding** for fault tolerance
- **Configurable shards**: Choose data and parity shard counts
- **Automatic reconstruction** from available shards, tolerating up to `parity_shards` lost or corrupted shards
- **Integrity verification** at the block level (CRC-32C, every block) and the whole-object level (SHA-256, every download)

### Multi-Provider Storage
- **Cross-cloud distribution** (mix S3 and GCS)
- **Round-robin placement** for load balancing
- **Fault tolerance** across providers
- **Cost optimization** through provider diversity

### Performance
- **Streaming upload/download**: one stripe per shard at a time, so peak memory stays bounded regardless of object size - no whole-object buffering
- **Fixed-size metadata**: shard keys and placement are derived from the upload ID, not stored, so the DynamoDB item size doesn't grow with object size
- **Soft GC tuning** via `--memory-limit` (makes the garbage collector run more often near the limit; does not cap allocations)

## Testing

### Running Tests

```bash
# Set config file for tests
export ZSTORE_CONFIG_PATH=/path/to/test-config.yaml

# Run integration tests
go test ./tests/service/

# Run benchmarks
go test -bench=. ./tests/service/
```

### Test Configuration

Tests require the `ZSTORE_CONFIG_PATH` environment variable to be set. Create a test-specific config file with test buckets.

### Benchmarks

Zstore includes comprehensive benchmarks to measure performance across different scenarios:

```bash
# Run all benchmarks (both erasure-coded and raw operations)
go test -bench=. "-run=^$" ./tests/service/

# Run only erasure-coded benchmarks
go test -bench=BenchmarkFileService_ErasureCoded "-run=^$" ./tests/service/

# Run only raw operation benchmarks
go test -bench=BenchmarkRawFileService "-run=^$" ./tests/service/

# Run specific benchmark categories
go test -bench=BenchmarkFileService_ErasureCoded_UploadFile "-run=^$" ./tests/service/
go test -bench=BenchmarkRawFileService_UploadFile "-run=^$" ./tests/service/
go test -bench=BenchmarkRawFileService_CrossProvider_Comparison "-run=^$" ./tests/service/
```

**Benchmark Categories:**
- **Erasure-Coded Operations**: Tests file operations with Reed-Solomon encoding across multiple buckets
  - `BenchmarkFileService_ErasureCoded_UploadFile`: Upload performance across file sizes (1KB to 10MB)
  - `BenchmarkFileService_ErasureCoded_DownloadFile`: Download performance with shard reconstruction
- **Raw Operations**: Direct storage operations without erasure coding
  - `BenchmarkRawFileService_UploadFile`: Direct uploads to S3/GCS buckets by provider
  - `BenchmarkRawFileService_DownloadFile`: Direct downloads from S3/GCS buckets by provider
  - `BenchmarkRawFileService_CrossProvider_Comparison`: Performance comparison between S3 and GCS

**Benchmark Results Format:**
- **Erasure-coded**: `BenchmarkFileService_ErasureCoded_UploadFile/1KB-16`
- **Raw S3**: `BenchmarkRawFileService_UploadFile/s3_primary/1KB-16`
- **Raw GCS**: `BenchmarkRawFileService_UploadFile/gcs_secondary/1KB-16`
- **Cross-provider**: `BenchmarkRawFileService_CrossProvider_Comparison/Raw_s3_primary-16`

**Metrics Measured:**
- **Throughput**: MB/s for upload/download operations
- **Latency**: Time per operation (GET, PUT, DELETE)
- **Memory Usage**: Allocation patterns and peak memory consumption

## Architecture

### Components

- **Placement System**: Distributes shards across multiple storage backends
- **Erasure Coding Service**: Reed-Solomon encoding/decoding
- **Object Repositories**: S3 and GCS storage implementations
- **Metadata Repository**: DynamoDB for file reconstruction metadata
- **File Service**: High-level file operations with erasure coding
- **Raw File Service**: Direct storage operations without erasure coding

### Data Flow

1. **Upload**: File → Shards → Distribute across buckets → Store metadata
2. **Download**: Retrieve metadata → Download shards → Verify integrity → Reconstruct file
3. **Delete**: Remove shards from all buckets → Delete metadata

## Contributing

See [docs/CONTRIBUTING.md](docs/CONTRIBUTING.md) for development setup, running tests, and how to add new storage providers or migrations.

## Documentation

- [Architecture](docs/ARCHITECTURE.md): System architecture, package structure, key interfaces, and initialization flow
- [Data Model](docs/DATA_MODEL.md): DynamoDB schema, ObjectMetadata/BucketRef structs, key construction, migration system
- [Operation Flows](docs/FLOWS.md): Step-by-step upload, download, delete, and list flows
- [Contributing](docs/CONTRIBUTING.md): Developer setup, build/test/lint, adding providers and migrations
- [IAM Permissions](docs/IAM_PERMISSIONS.md): Minimum AWS and GCP permissions with example policies
- [Performance Improvements](docs/PERFORMANCE_IMPROVEMENTS.md): Optimization roadmap
- [TODOs](docs/TODO.md): Development tasks and feature roadmap
- [Git Checkpoints](docs/GIT_CHECKPOINTS.md): Stable version tags and restore instructions