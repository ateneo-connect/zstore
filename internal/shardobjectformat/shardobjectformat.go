// Package shardobjectformat defines the on-disk byte format of one shard
// object: a 36-byte header followed by a sequence of checksummed blocks.
//
// A shard object holds one data or parity shard of an erasure-coded
// upload. Nothing ties a shard to its position by default, so the header
// binds every shard object to its upload and shard index; a shard stored
// under the wrong key, index or upload is detected instead of silently
// accepted. The header also carries the object's real byte length, so
// the zero padding on the last stripe can be trimmed and the object's
// expected size computed from the shard object alone, without the
// metadata store.
//
// Layout:
//
//	offset 0                 header, 36 bytes
//	36                       [crc32c 4 B][block 0, block_size bytes]
//	36 + 1*(4+block_size)    [crc32c 4 B][block 1]
//	...
//	36 + j*(4+block_size)    [crc32c 4 B][block j]   (last block zero-padded to block_size)
//
//	stripes = ceil(object_length / (data_shards * block_size))
//	object size = 36 + stripes * (4 + block_size)
//
// Header (all integers big-endian):
//
//	bytes 0-3   magic "ZSH1"
//	byte  4     format version
//	byte  5     data shards
//	byte  6     parity shards
//	byte  7     shard index
//	bytes 8-11  block size (uint32)
//	bytes 12-23 first 12 bytes of SHA-256(upload_id)
//	bytes 24-31 object length in bytes (uint64)
//	bytes 32-35 CRC32C of bytes 0-31
//
// Architecture role:
//
// This package does no I/O of its own; storage of the bytes (uploading to
// S3/GCS, multipart part boundaries, ranged GETs) is handled entirely by
// internal/repository/objectstore. shardobjectformat only reads and
// writes bytes through the standard io interfaces: Writer wraps an
// io.Writer, and Reader wraps a ranged-read Opener. It is standard
// library only and does not import striping, Reed-Solomon or any storage
// SDK; it implements the shared BlockWriter/BlockSource contract (defined
// in internal/striping) structurally, so neither package imports the
// other.
//
// Writer writes the header on creation and then one [crc32c][block] frame
// per WriteBlock call, in index order. Reader validates the header once
// (caching the result) and serves blocks either from one reused
// sequential stream, for in-order access, or from a ranged read of
// exactly one frame, for a single out-of-order block such as a spare
// shard filling in for a missing one during reconstruction.
package shardobjectformat
