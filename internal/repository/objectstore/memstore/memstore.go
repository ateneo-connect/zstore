// Package memstore provides an in-memory objectstore.ObjectRepository fake
// for tests.
//
// Architecture Role:
// It stands in for S3ObjectRepository/GCSObjectRepository in service-layer
// tests, so upload/download/delete round trips, shard drops, a failing
// bucket, cancellation and overwrite semantics can all be exercised without
// real network calls or a running AWS/GCS account. It lives alongside the
// real implementations (rather than in internal/service or a _test.go file)
// because it implements the public ObjectRepository interface and is
// reused across multiple _test.go files in internal/service; a plain test
// helper would either have to be duplicated per test file or exported from
// a _test.go file, which the rest of the module cannot import.
package memstore

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

// Store is an in-memory, goroutine-safe ObjectRepository.
type Store struct {
	mu          sync.RWMutex
	objects     map[string][]byte
	bucketName  string
	storageType string

	// failing, when true, makes every operation return an error -
	// standing in for a whole bucket being unavailable.
	failing bool

	// failKeys marks specific keys as unavailable - standing in for
	// individual dropped/corrupted shard objects.
	failKeys map[string]bool

	// openReaderCalls counts OpenReader calls, successful or not - lets a
	// test confirm a bucket is attempted at most some limit of times (see
	// OpenReaderCalls).
	openReaderCalls int
}

// New creates an empty in-memory repository identifying itself as
// bucketName/storageType (e.g. "s3" or "gcs") in callers that check
// GetStorageType.
func New(bucketName, storageType string) *Store {
	return &Store{
		objects:     make(map[string][]byte),
		bucketName:  bucketName,
		storageType: storageType,
		failKeys:    make(map[string]bool),
	}
}

// GetBucketName returns the configured logical bucket name.
func (s *Store) GetBucketName() string { return s.bucketName }

// GetStorageType returns the configured storage type.
func (s *Store) GetStorageType() string { return s.storageType }

// SetFailing makes every subsequent operation on this store return an
// error, standing in for a whole bucket/provider being unavailable.
func (s *Store) SetFailing(failing bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failing = failing
}

// FailKey makes every subsequent operation on the given key return an
// error, standing in for one dropped or corrupted shard object, without
// affecting the rest of the bucket.
func (s *Store) FailKey(key string, fail bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if fail {
		s.failKeys[key] = true
	} else {
		delete(s.failKeys, key)
	}
}

// Len returns the number of objects currently stored, for assertions.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.objects)
}

// Has reports whether key is currently stored.
func (s *Store) Has(key string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.objects[key]
	return ok
}

// Get returns a copy of the raw bytes stored under key, for tests that
// need to inspect or corrupt a shard object directly rather than through
// Upload/OpenReader.
func (s *Store) Get(key string) ([]byte, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	data, ok := s.objects[key]
	if !ok {
		return nil, false
	}
	return append([]byte(nil), data...), true
}

// Put stores data under key directly, overwriting whatever was there -
// for tests that need to inject corrupted, truncated or padded shard
// bytes without going through Upload.
func (s *Store) Put(key string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = append([]byte(nil), data...)
}

func (s *Store) checkAvailable(key string) error {
	if s.failing {
		// An injected whole-bucket outage stands in for a transient
		// backend failure: left unmarked so it stays retryable, the
		// same as a real outage would.
		return fmt.Errorf("memstore: bucket %s is unavailable", s.bucketName)
	}
	if s.failKeys[key] {
		// An injected key-level fault also stands in for a transient
		// failure (a dropped or corrupted shard object, not a
		// permanently invalid request), so it too stays unmarked.
		return fmt.Errorf("memstore: key %s is unavailable", key)
	}
	return nil
}

// Upload stores the full contents of r under key. options.Size, if
// present, is accepted and validated but otherwise ignored: this store
// needs no size hint to buffer or tune a transfer.
func (s *Store) Upload(ctx context.Context, key string, r io.Reader, options objectstore.UploadOptions) (string, error) {
	if err := options.Validate(); err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	s.mu.RLock()
	err := s.checkAvailable(key)
	s.mu.RUnlock()
	if err != nil {
		return "", err
	}

	data, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}

	if err := ctx.Err(); err != nil {
		return "", err
	}

	s.mu.Lock()
	s.objects[key] = data
	s.mu.Unlock()

	return s.bucketName + "/" + key, nil
}

// Download writes the full contents of key to dest at offset 0.
func (s *Store) Download(ctx context.Context, key string, dest io.WriterAt) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.RLock()
	err := s.checkAvailable(key)
	data, ok := s.objects[key]
	s.mu.RUnlock()
	if err != nil {
		return err
	}
	if !ok {
		return objectstore.MarkPermanent(fmt.Errorf("memstore: key %s not found", key))
	}

	_, err = dest.WriteAt(data, 0)
	return err
}

// OpenReaderCalls returns how many times OpenReader has been called on
// this store, successful or not.
func (s *Store) OpenReaderCalls() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.openReaderCalls
}

// OpenReader opens a ranged read of [offset, offset+length) of key,
// clamped to the object's actual length the way a real S3/GCS ranged GET
// would be - a request that reaches past the end of a shorter-than-expected
// object returns fewer bytes, not an error, so callers see the same
// truncation signal (an early EOF) they would against real storage. total
// is the object's actual length.
func (s *Store) OpenReader(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, -1, err
	}

	s.mu.Lock()
	s.openReaderCalls++
	s.mu.Unlock()

	s.mu.RLock()
	err := s.checkAvailable(key)
	data, ok := s.objects[key]
	s.mu.RUnlock()
	if err != nil {
		return nil, -1, err
	}
	if !ok {
		return nil, -1, objectstore.MarkPermanent(fmt.Errorf("memstore: key %s not found", key))
	}

	total := int64(len(data))
	if offset < 0 || offset > total {
		return nil, total, objectstore.MarkPermanent(fmt.Errorf("memstore: range [%d, %d) out of bounds for key %s (len %d)", offset, offset+length, key, total))
	}
	end := offset + length
	if end > total {
		end = total
	}
	return io.NopCloser(bytes.NewReader(data[offset:end])), total, nil
}

// Delete removes key, if present.
func (s *Store) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.RLock()
	err := s.checkAvailable(key)
	s.mu.RUnlock()
	if err != nil {
		return err
	}

	s.mu.Lock()
	delete(s.objects, key)
	s.mu.Unlock()
	return nil
}

// DeletePrefix removes every key starting with prefix. prefix must end
// in "/"; see objectstore.RequireTrailingSlash.
func (s *Store) DeletePrefix(ctx context.Context, prefix string) error {
	if err := objectstore.RequireTrailingSlash(prefix); err != nil {
		return objectstore.MarkPermanent(err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.RLock()
	err := s.checkAvailable(prefix)
	s.mu.RUnlock()
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for key := range s.objects {
		if strings.HasPrefix(key, prefix) {
			delete(s.objects, key)
		}
	}
	return nil
}
