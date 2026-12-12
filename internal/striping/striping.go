// Package striping implements a streaming Reed-Solomon stripe codec.
//
// Architecture Role:
// striping sits between the service layer and the shard storage streams. It
// knows nothing about objects, segments, placement or storage: it turns one
// segment's worth of bytes into a set of block streams (encode) and turns a
// set of block streams back into bytes (decode), one small stripe at a time.
// This bounds memory to the stripe size regardless of segment or object size.
//
// Key Concepts:
//   - Stripe: one Reed-Solomon codeword, made of one block from every shard.
//   - Block: a fixed-size piece of one shard's stream, identified by index.
//   - BlockWriter / BlockSource: the consumer-defined seam to the shard
//     streams. They are defined here (the shared contract with issue #16's
//     shardobjectformat package) and this package does no I/O of its own;
//     callers provide the writers/sources, typically backed by storage
//     streams or (until #16 lands) a plain unframed stream.
//
// The package depends only on the standard library and
// github.com/klauspost/reedsolomon.
package striping

// BlockWriter receives one shard's blocks in index order 0, 1, 2, ...
// len(block) == block size; the caller may reuse block after WriteBlock returns.
type BlockWriter interface {
	WriteBlock(idx uint64, block []byte) error
	Close() error
}

// BlockSource fills buf (len == block size) with block idx of one shard.
// Any error means the block is unavailable; the decoder treats it as missing.
type BlockSource interface {
	ReadBlock(idx uint64, buf []byte) error
}
