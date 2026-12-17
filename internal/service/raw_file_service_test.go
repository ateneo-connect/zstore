package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

// recordingRawRepo is a minimal objectstore.ObjectRepository that
// records exactly what Upload received, for asserting RawFileService
// forwards its caller's reader and options unchanged. No provider SDK
// is involved.
type recordingRawRepo struct {
	bucketName string
	uploadErr  error

	gotKey     string
	gotReader  io.Reader
	gotBody    []byte
	gotOptions objectstore.UploadOptions
}

func (r *recordingRawRepo) Upload(ctx context.Context, key string, rd io.Reader, options objectstore.UploadOptions) (string, error) {
	r.gotKey = key
	r.gotReader = rd
	r.gotOptions = options
	data, err := io.ReadAll(rd)
	if err != nil {
		return "", err
	}
	r.gotBody = data
	if r.uploadErr != nil {
		return "", r.uploadErr
	}
	return r.bucketName + "/" + key, nil
}

func (r *recordingRawRepo) Download(ctx context.Context, key string, dest io.WriterAt) error {
	return nil
}
func (r *recordingRawRepo) OpenReader(ctx context.Context, key string, offset, length int64) (io.ReadCloser, int64, error) {
	return nil, -1, nil
}
func (r *recordingRawRepo) Delete(ctx context.Context, key string) error          { return nil }
func (r *recordingRawRepo) DeletePrefix(ctx context.Context, prefix string) error { return nil }
func (r *recordingRawRepo) GetBucketName() string                                 { return r.bucketName }
func (r *recordingRawRepo) GetStorageType() string                                { return "gcs" }

// recordingRawFactory is a neutral repositoryFactory fake: it records
// the BucketConfig CreateRepository receives and returns a fixed
// recordingRawRepo, without any provider SDK or production provider
// switch.
type recordingRawFactory struct {
	repo      *recordingRawRepo
	gotConfig objectstore.BucketConfig
}

func (f *recordingRawFactory) CreateRepository(config objectstore.BucketConfig) (objectstore.ObjectRepository, error) {
	f.gotConfig = config
	return f.repo, nil
}

// TestRawUploadForwardsSizeOptions covers "Raw upload forwarding":
// RawFileService.UploadToRepository must build a repository for the
// caller's exact bucket/provider/region, then forward the caller's
// reader (the identical value, never wrapped or copied) and size
// option - known, zero, or unknown - to that repository's Upload
// unchanged under the caller's key, propagating whatever error Upload
// itself returns.
func TestRawUploadForwardsSizeOptions(t *testing.T) {
	known := int64(5)
	zero := int64(0)
	cases := []struct {
		name string
		size *int64
	}{
		{"known positive", &known},
		{"known zero", &zero},
		{"unknown (absent)", nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			repo := &recordingRawRepo{bucketName: "archive"}
			factory := &recordingRawFactory{repo: repo}
			svc := NewRawFileService(factory)

			body := "hello"
			reader := strings.NewReader(body)
			err := svc.UploadToRepository(context.Background(), "archive", "a.bin", reader, objectstore.GCSType, "", objectstore.UploadOptions{Size: c.size})
			if err != nil {
				t.Fatalf("UploadToRepository: %v", err)
			}

			if factory.gotConfig.Name != "archive" || factory.gotConfig.Type != objectstore.GCSType || factory.gotConfig.Region != "" {
				t.Errorf("CreateRepository config = %+v, want bucket archive, type gcs, region \"\"", factory.gotConfig)
			}
			if repo.gotKey != "a.bin" {
				t.Errorf("Upload key = %q, want %q", repo.gotKey, "a.bin")
			}
			if repo.gotReader != io.Reader(reader) {
				t.Error("Upload did not receive the caller's exact reader value")
			}
			if string(repo.gotBody) != body {
				t.Errorf("Upload body = %q, want %q", repo.gotBody, body)
			}
			if (repo.gotOptions.Size == nil) != (c.size == nil) {
				t.Fatalf("Upload options.Size presence = %v, want %v", repo.gotOptions.Size != nil, c.size != nil)
			}
			if c.size != nil && *repo.gotOptions.Size != *c.size {
				t.Errorf("Upload options.Size = %d, want %d", *repo.gotOptions.Size, *c.size)
			}
		})
	}

	t.Run("original error propagates", func(t *testing.T) {
		cause := errors.New("backend failure")
		repo := &recordingRawRepo{bucketName: "archive", uploadErr: cause}
		factory := &recordingRawFactory{repo: repo}
		svc := NewRawFileService(factory)

		err := svc.UploadToRepository(context.Background(), "archive", "a.bin", bytes.NewReader(nil), objectstore.GCSType, "", objectstore.UploadOptions{})
		if !errors.Is(err, cause) {
			t.Errorf("expected the repository's own error to propagate, got %v", err)
		}
	})
}
