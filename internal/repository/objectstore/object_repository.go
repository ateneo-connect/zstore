package objectstore

import (
	"context"
	"io"
)

// ObjectRepository defines the interface for object storage operations. It
// carries no provider-specific type anywhere in its signatures: every S3,
// GCS, or in-memory detail (SDK error types, HTTP status, multipart
// mechanics) is classified into the neutral markers in errors.go before an
// error crosses this boundary. internal/service, internal/striping,
// internal/shardobjectformat, and internal/placement depend only on this
// interface and those markers, never on a provider SDK.
type ObjectRepository interface {
	// Upload stores the full contents of r under key, returning
	// "<bucket>/<key>" on success. A failure is classified at this
	// boundary: ErrPermanent marks one no retry can fix, and
	// ErrCleanupFailed marks only a failed best-effort cleanup branch
	// (e.g. a denied multipart abort) - never the transfer failure
	// itself.
	Upload(ctx context.Context, key string, r io.Reader) (string, error)
	// Download writes the full contents of key to dest. The caller owns
	// dest: it is never closed here, and success means every byte has
	// landed.
	Download(ctx context.Context, key string, dest io.WriterAt) error
	// OpenReader opens a ranged read of length bytes starting at offset in
	// the object at key. The caller must Close the returned reader. Used
	// by the download path to read individual shard blocks without
	// downloading a whole shard object first. total is the object's full
	// size, reported by the backend on this same request (S3's
	// Content-Range, GCS's Reader.Attrs.Size) at no extra cost, so the
	// download path can detect a shard object of the wrong size without a
	// separate call; it is -1 if the backend did not report it.
	OpenReader(ctx context.Context, key string, offset, length int64) (r io.ReadCloser, total int64, err error)
	Delete(ctx context.Context, key string) error
	DeletePrefix(ctx context.Context, prefix string) error
	GetBucketName() string
	GetStorageType() string
}
