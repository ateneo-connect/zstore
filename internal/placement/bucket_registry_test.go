package placement

import (
	"context"
	"io"
	"sync"
	"testing"

	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

// fakeRepo is a minimal, comparable objectstore.ObjectRepository: every
// method is a no-op. BucketRegistry only stores and returns these values,
// so tests just need something satisfying the interface, not a working
// backend.
type fakeRepo struct{ name string }

func (fakeRepo) Upload(context.Context, string, io.Reader, objectstore.UploadOptions) (string, error) {
	return "", nil
}
func (fakeRepo) Download(context.Context, string, io.WriterAt) error { return nil }
func (fakeRepo) OpenReader(context.Context, string, int64, int64) (io.ReadCloser, int64, error) {
	return nil, 0, nil
}
func (fakeRepo) Delete(context.Context, string) error       { return nil }
func (fakeRepo) DeletePrefix(context.Context, string) error { return nil }
func (fakeRepo) GetBucketName() string                      { return "" }
func (fakeRepo) GetStorageType() string                     { return "" }

func TestBucketRegistry_RegisterAndLookup(t *testing.T) {
	r := NewBucketRegistry()
	repo := fakeRepo{name: "a"}

	if err := r.RegisterBucket("bucket-a", repo); err != nil {
		t.Fatalf("RegisterBucket: %v", err)
	}

	got, err := r.GetRepositoryForBucket("bucket-a")
	if err != nil {
		t.Fatalf("GetRepositoryForBucket: %v", err)
	}
	if got != repo {
		t.Error("GetRepositoryForBucket returned a different repository than registered")
	}
}

func TestBucketRegistry_UnknownBucketIsAnError(t *testing.T) {
	r := NewBucketRegistry()
	if _, err := r.GetRepositoryForBucket("does-not-exist"); err == nil {
		t.Fatal("expected an error looking up an unregistered bucket")
	}
}

func TestBucketRegistry_DuplicateRegistrationRejected(t *testing.T) {
	r := NewBucketRegistry()
	repo := fakeRepo{}
	if err := r.RegisterBucket("bucket-a", repo); err != nil {
		t.Fatalf("RegisterBucket: %v", err)
	}
	if err := r.RegisterBucket("bucket-a", repo); err == nil {
		t.Fatal("expected an error registering the same bucket name twice")
	}
}

func TestBucketRegistry_ListBuckets(t *testing.T) {
	r := NewBucketRegistry()
	repo := fakeRepo{}
	for _, name := range []string{"bucket-a", "bucket-b", "bucket-c"} {
		if err := r.RegisterBucket(name, repo); err != nil {
			t.Fatalf("RegisterBucket(%s): %v", name, err)
		}
	}

	got := r.ListBuckets()
	if len(got) != 3 {
		t.Fatalf("ListBuckets() = %v, want 3 entries", got)
	}
	seen := map[string]bool{}
	for _, name := range got {
		seen[name] = true
	}
	for _, name := range []string{"bucket-a", "bucket-b", "bucket-c"} {
		if !seen[name] {
			t.Errorf("ListBuckets() = %v, missing %q", got, name)
		}
	}
}

// TestBucketRegistry_ConcurrentUse exercises RegisterBucket,
// GetRepositoryForBucket and ListBuckets from multiple goroutines at
// once, for the race detector to catch any unsynchronized access.
func TestBucketRegistry_ConcurrentUse(t *testing.T) {
	r := NewBucketRegistry()
	repo := fakeRepo{}
	names := make([]string, 20)
	for i := range names {
		names[i] = string(rune('a' + i))
	}

	var wg sync.WaitGroup
	for _, name := range names {
		name := name
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = r.RegisterBucket(name, repo)
			_, _ = r.GetRepositoryForBucket(name)
			_ = r.ListBuckets()
		}()
	}
	wg.Wait()

	if len(r.ListBuckets()) != len(names) {
		t.Errorf("ListBuckets() = %v, want %d entries", r.ListBuckets(), len(names))
	}
}
