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

**Upload with Erasure Coding (default: 4 data + 2 parity shards, version-2 streaming)**

By default, `upload` streams the file through fixed-size segments and stripes (`--segment-size`, default `1GB`; `--block-size`, default `1MB`), so peak memory stays bounded regardless of file size - see [docs/FLOWS.md](docs/FLOWS.md#upload-version-2-streaming---default) for how this works. `--parallel-segments` (default: `min(NumCPU, 4)`) controls how many segments are in flight at once.

```bash
# Upload a file with erasure coding (version-2 streaming path)
./zstore upload /path/to/file.txt zs://my-bucket/path/file.txt

# Upload with auto-detected filename to specific prefix
./zstore upload /path/to/file.txt zs://my-bucket/folder/

# Upload with custom shard configuration
./zstore upload /path/to/file.txt zs://my-bucket/path/file.txt --data-shards 6 --parity-shards 3

# Tune segment/stripe size and parallelism
./zstore upload /path/to/largefile.zip zs://my-bucket/largefile.zip --segment-size 256MB --block-size 2MB --parallel-segments 4

# Upload in quiet mode (suppress progress bars)
./zstore upload /path/to/file.txt zs://my-bucket/path/file.txt --quiet
```

**Legacy Uploads (`--legacy`)**

`--legacy` opts back into the pre-streaming path: either the original whole-object upload, or chunked upload (splitting the file into independently erasure-coded chunks). This path is kept for existing objects and as an explicit fallback; new uploads should use the default version-2 path above.

Chunking reduces memory usage by splitting files into smaller pieces that are uploaded independently.

**Fixed Chunking (default for large files)**

Upload with fixed-size chunks where the last chunk may be smaller:

```bash
./zstore upload /path/to/largefile.zip zs://my-bucket/largefile.zip --legacy --chunk-size=16MB
./zstore upload /path/to/largefile.zip zs://my-bucket/largefile.zip --legacy --chunk-size=32MB
```

**Equal-Split Chunking (balanced chunks)**

Upload with equally-sized chunks (max 1 byte difference between them):

```bash
./zstore upload /path/to/largefile.zip zs://my-bucket/largefile.zip --legacy --chunk-size=16MB --chunk-method=equal-split
./zstore upload /path/to/largefile.zip zs://my-bucket/largefile.zip --legacy --chunk-size=32MB --chunk-method=equal-split
```

**Chunking Options (`--legacy` only):**

- `--chunk-size`: Target chunk size (supports `16MB`, `1GB`, `512KB`, `2.5GB`). Default: `16MB`. Enables `fixed` chunking method automatically.
- `--chunk-method`: Chunking strategy: `fixed`, `equal-split`, `none`. Note: reduces memory but may increase API calls.

**Memory Limit Options:**
- `--memory-limit`: Soft memory target for the operation (e.g., `512MB`, `1GB`, `1TB`). Implemented using Go's `runtime/debug.SetMemoryLimit()` (Go 1.21+).

#### Usage Examples
```bash
 # Set a soft memory target of 512MB for the upload
 ./zstore upload large_file.zip zs://bucket/large_file.zip --memory-limit 512MB

 # Set a soft memory target of 1GB during reconstruction
 ./zstore download zs://bucket/huge_file.zip /output/huge_file.zip --memory-limit 1GB

# Combine with chunking, which is what actually bounds peak memory usage
./zstore upload huge_file.zip zs://bucket/huge_file.zip --chunk-size 32MB --memory-limit 512MB
 ```

 #### How It Works
 - `--memory-limit` sets a soft target for the Go heap via `runtime/debug.SetMemoryLimit()`. As the heap approaches this target, the garbage collector runs more often to try to stay under it.
 - It does **not** cap allocations and cannot prevent an out-of-memory crash on its own — a program that allocates faster than the GC can reclaim memory will still OOM. Use it as a GC tuning hint, not a memory ceiling.
 - **Chunking is what bounds memory**: `--chunk-size` / `--chunk-method` limit how much of a file is held in memory at once (roughly one chunk at a time). Use `--memory-limit` alongside chunking to encourage more frequent GC, not as a substitute for it.

 #### Supported Formats
 Sizes use binary units (`MB` = 1024×1024 bytes, etc.), not decimal (SI) units:
 - `512KB` - Kibibytes (1024 bytes)
 - `1MB` or `1M` - Mebibytes (1024×1024 bytes)
 - `1GB` or `1G` - Gibibytes (1024×1024×1024 bytes)
- `1TB` or `1T` - Tebibytes (1024×1024×1024×1024 bytes)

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

**Download with Erasure Coding (default concurrency: 3)**
```bash
# Download a file with erasure coding reconstruction
./zstore download zs://my-bucket/path/file.txt /path/to/output.txt

# Download with custom concurrency
./zstore download zs://my-bucket/path/file.txt /path/to/output.txt --concurrency 5

# Download in quiet mode
./zstore download zs://my-bucket/path/file.txt /path/to/output.txt --quiet
```

**Chunked Downloads**

For large files that were uploaded with chunking, you can enable chunked download for memory-efficient operations:

```bash
# Download with chunked download enabled (default)
./zstore download zs://my-bucket/large-file.zip /path/to/output.zip

# Force legacy download (may fail for chunked files)
./zstore download zs://my-bucket/large-file.zip /path/to/output.zip --chunked=false
```

**Chunked Download Options:**
- `--chunked`: Enable chunked download for memory-efficient large file downloads (default: true)
- `--verify-integrity`: Verify shard integrity using CRC64 hashes (default: false)

**Memory Limit Options:**
- `--memory-limit`: Memory limit for download operations (e.g., `512MB`, `1GB`). Prevents OOM errors using Go's `runtime/debug.SetMemoryLimit()` (Go 1.21+).

**Download Raw Files (without erasure coding)**
```bash
# Download without erasure coding (raw file) - region required for S3
./zstore download-raw s3://my-bucket/path/file.txt /path/to/output.txt --region us-west-2

# Download raw file from GCS (no region needed)
./zstore download-raw gs://my-bucket/path/file.txt /path/to/output.txt

# Download raw file in quiet mode
./zstore download-raw s3://my-bucket/path/file.txt /path/to/output.txt --region us-west-2 --quiet
```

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

### Global Options
- `--quiet, -q`: Suppress progress bars and verbose output
- `--config`: Config file path (default: ./config.yaml)
- `--log-level`: Log level - debug, info, warn, error (default: info)
- `--dynamodb-table`: DynamoDB table name (default: default-table)
- `--placement-strategy`: Placement strategy new version-2 uploads use (default: `round_robin`; run `zstore upload --help` for the full list of valid strategies). Fails at startup, listing the valid strategies, if set to an unknown name. Download and delete always use the strategy an object was actually written with, not this setting - see [docs/DATA_MODEL.md](docs/DATA_MODEL.md#version-2-metadata-streaming-stripe-based-erasure-coding).

### Upload Options
- `--data-shards`: Number of data shards for erasure coding (default: 4)
- `--parity-shards`: Number of parity shards for erasure coding (default: 2)
- `--legacy`: Use the pre-streaming upload path (whole-object, or chunked via `--chunk-method`) instead of the default version-2 streaming path
- `--segment-size`: Segment size for the version-2 path - the unit of parallelism, retry and placement (default: `1GB`)
- `--block-size`: Stripe block size for the version-2 path - the unit of encoding and memory (default: `1MB`)
- `--parallel-segments`: Number of segments to encode and upload at once, version-2 path only (default: `min(NumCPU, 4)`)
- `--shard-retry-attempts`: Maximum attempts (first try plus retries) for one shard's upload before the version-2 upload fails it (default: 3)
- `--cleanup-timeout`: Time budget for best-effort cleanup of a failed version-2 upload's shards, and how long the CLI waits for it to finish before exiting non-zero (default: `60s`)
- `--concurrency`: Number of concurrent shard uploads, `--legacy` path only (default: 3)
- `--chunk-size`: Target chunk size, `--legacy` path only (supports `16MB`, `1GB`, `512KB`). Default: `16MB`. Enables chunking automatically when set.
- `--chunk-method`: Chunking strategy, `--legacy` path only: `fixed`, `equal-split`, or `none`. Default: `none`. Note: reduces memory but may increase API calls.
 - `--memory-limit`: Soft memory target for the operation (e.g., `512MB`, `1GB`). Sets a soft Go heap limit via `runtime/debug.SetMemoryLimit()`; does not cap allocations.

A version-2 upload that still fails after `--shard-retry-attempts` attempts on some shard reports the error (naming the segment, shard and bucket) and writes no metadata; shards already written for that upload are deleted best-effort in the background, within `--cleanup-timeout`.

### Download Options
- `--concurrency`: Number of concurrent shard downloads, pre-version-2 objects only (default: 3)
- `--parallel-segments`: Number of segments to decode at once, version-2 objects only (default: `min(NumCPU, 4)`)
- `--bucket-failure-limit`: Read failures tolerated from one bucket before treating it as down for the rest of the download, version-2 objects only (default: 3)
- `--verify-integrity`: Enable CRC64 hash verification of downloaded shards, pre-version-2 objects only (default: false). Version-2 objects always verify the whole-object SHA-256.
- `--chunked`: Download as chunked if available, pre-version-2 objects only (default: true)
 - `--memory-limit`: Soft memory target for the operation (e.g., `512MB`, `1GB`). Sets a soft Go heap limit via `runtime/debug.SetMemoryLimit()`; does not cap allocations.

Which path a download uses is decided automatically from the object's stored metadata (`format_version`), not by a flag - you never need to tell `download` whether an object was written by the version-2 or legacy upload path.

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

# Version-2 (streaming) path tuning; see Command Options above for the
# matching CLI flags, which take priority over these
placement_strategy: round_robin   # see `zstore upload --help` for valid strategies
shard_retry_attempts: 3
cleanup_timeout: 60s
bucket_failure_limit: 3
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
- **Automatic reconstruction** from available shards
- **Integrity verification** using CRC64 hashes

### Multi-Provider Storage
- **Cross-cloud distribution** (mix S3 and GCS)
- **Round-robin placement** for load balancing
- **Fault tolerance** across providers
- **Cost optimization** through provider diversity

### Performance
- **Concurrent uploads/downloads** with configurable concurrency
- **Dynamic concurrency control** for optimal performance
- **Early termination** when sufficient shards are available
- **Progress indicators** for large file operations
- **Chunked uploads/downloads** via `--chunk-size`/`--chunk-method` to bound peak memory to roughly one chunk at a time
- **Soft GC tuning** via `--memory-limit` (makes the garbage collector run more often near the limit; does not cap allocations)

## Known Limitations

Chunked objects (`--chunk-method fixed`/`equal-split`) have a few known gaps, tracked upstream:

- Chunked downloads fetch all shards of every chunk instead of stopping once enough data shards are in ([#11](https://github.com/ateneo-connect/zstore/issues/11)).
- Each chunk's shards are stored as a single DynamoDB item, so very large files (many chunks) can run into DynamoDB's 400 KB item size ceiling ([#13](https://github.com/ateneo-connect/zstore/issues/13)).
- Passing `--chunked=false` against an object that was uploaded chunked does not work ([#14](https://github.com/ateneo-connect/zstore/issues/14)).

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
  - `BenchmarkFileService_ErasureCoded_ConcurrencyComparison`: Impact of concurrency levels (1-5)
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
- **Concurrency Scaling**: Performance gains from parallel operations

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
- [Data Model](docs/DATA_MODEL.md): DynamoDB schema, ObjectMetadata/ShardStorage structs, key construction, migration system
- [Operation Flows](docs/FLOWS.md): Step-by-step upload, download, delete, and list flows with concurrency model
- [Contributing](docs/CONTRIBUTING.md): Developer setup, build/test/lint, adding providers and migrations
- [IAM Permissions](docs/IAM_PERMISSIONS.md): Minimum AWS and GCP permissions with example policies
- [Performance Improvements](docs/PERFORMANCE_IMPROVEMENTS.md): Optimization roadmap
- [TODOs](docs/TODO.md): Development tasks and feature roadmap
- [Git Checkpoints](docs/GIT_CHECKPOINTS.md): Stable version tags and restore instructions