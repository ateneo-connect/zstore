package service

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
)

// memMetadataRepo is an in-memory MetadataRepository for testing.
type memMetadataRepo struct {
	mu      sync.Mutex
	records map[string]domain.ObjectMetadata // key: prefix + "/" + fileName
}

func newMemMetadataRepo() *memMetadataRepo {
	return &memMetadataRepo{records: make(map[string]domain.ObjectMetadata)}
}

func metaKey(prefix, fileName string) string { return prefix + "/" + fileName }

func (r *memMetadataRepo) CreateMetadata(_ context.Context, metadata domain.ObjectMetadata) (domain.ObjectMetadata, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records[metaKey(metadata.Prefix, metadata.FileName)] = metadata
	return metadata, nil
}

func (r *memMetadataRepo) GetMetadata(_ context.Context, prefix, fileName string) (domain.ObjectMetadata, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.records[metaKey(prefix, fileName)]
	if !ok {
		return domain.ObjectMetadata{}, fmt.Errorf("%w: %s/%s", zerrors.ErrMetadataNotFound, prefix, fileName)
	}
	return m, nil
}

func (r *memMetadataRepo) ListMetadataByPrefix(_ context.Context, prefix string) ([]domain.ObjectMetadata, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []domain.ObjectMetadata
	for k, m := range r.records {
		if strings.HasPrefix(k, prefix) {
			out = append(out, m)
		}
	}
	return out, nil
}

func (r *memMetadataRepo) UpdateMetadata(_ context.Context, metadata domain.ObjectMetadata) (domain.ObjectMetadata, error) {
	return r.CreateMetadata(context.Background(), metadata)
}

func (r *memMetadataRepo) DeleteMetadata(_ context.Context, prefix, fileName string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.records, metaKey(prefix, fileName))
	return nil
}

// makeTestData returns size bytes of a deterministic, non-repeating-looking
// pattern, for tests that need file content without caring what it is.
func makeTestData(size int) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i % 251) // 251 is prime, keeps the pattern interesting
	}
	return data
}

// dirOf / baseOf mirror filepath.Dir / filepath.Base for the simple "dir/file"
// keys used in these tests, avoiding an extra dependency in the test helpers.
func dirOf(key string) string {
	if i := strings.LastIndex(key, "/"); i >= 0 {
		return key[:i]
	}
	return "."
}

func baseOf(key string) string {
	if i := strings.LastIndex(key, "/"); i >= 0 {
		return key[i+1:]
	}
	return key
}
