package objectstore

import (
	"context"
	"fmt"
	"io"
)

// UploadOptions carries the neutral, provider-independent knowledge Upload
// has about the body it is about to store. It is the one extension point
// through which a known size reaches a repository: no provider SDK type
// ever crosses this boundary.
type UploadOptions struct {
	// Size is the exact number of bytes remaining in the reader passed to
	// Upload: nil means unknown, zero means a known empty body, and a
	// positive value is the expected remaining byte count. Negative is
	// invalid (see Validate). Size is not a resource limit: Upload still
	// reads the body to EOF regardless of its value, and this does not
	// add truncation or an independent length-mismatch check. A caller
	// supplying Size must describe a stable body and must not mutate the
	// pointed value during the synchronous Upload call.
	Size *int64
}

// Validate returns a permanent error (see MarkPermanent) if o.Size is
// negative, or nil otherwise. Every ObjectRepository.Upload implementation
// calls this before reading the body or starting any backend I/O.
func (o UploadOptions) Validate() error {
	if o.Size != nil && *o.Size < 0 {
		return MarkPermanent(fmt.Errorf("upload options: size %d must not be negative", *o.Size))
	}
	return nil
}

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
	// itself. options.Size, if present, is the exact remaining byte
	// count; see UploadOptions. A negative Size is rejected (see
	// UploadOptions.Validate) before any read or backend request.
	Upload(ctx context.Context, key string, r io.Reader, options UploadOptions) (string, error)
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
