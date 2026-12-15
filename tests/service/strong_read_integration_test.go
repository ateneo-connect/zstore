package service

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/zzenonn/zstore/internal/config"
	"github.com/zzenonn/zstore/internal/domain"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/db"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/service"
)

// strongReadHarness bundles a real FileService with direct handles to
// its metadata repository and per-bucket object repositories, so a
// test can independently inspect exactly what got written where,
// instead of only observing FileService's own return values.
type strongReadHarness struct {
	fileService  *service.FileService
	metadataRepo db.MetadataRepository
	repos        map[string]objectstore.ObjectRepository
}

func newStrongReadHarness(t *testing.T) *strongReadHarness {
	t.Helper()
	configPath := os.Getenv("ZSTORE_CONFIG_PATH")
	if configPath == "" {
		t.Fatal("ZSTORE_CONFIG_PATH environment variable must be set")
	}
	cfg, err := config.LoadConfig(configPath, &cobra.Command{})
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}

	dynamoDb, err := db.NewDatabase(cfg.AwsConfig)
	if err != nil {
		t.Fatalf("NewDatabase: %v", err)
	}

	factory := objectstore.NewObjectRepositoryFactory(cfg.AwsConfig, cfg.GcsClient)
	registry := placement.NewBucketRegistry()
	repos := make(map[string]objectstore.ObjectRepository)
	for bucketKey, bucketConfig := range cfg.Buckets {
		repo, err := factory.CreateRepository(objectstore.BucketConfig{
			Name: bucketConfig.BucketName, Type: objectstore.RepositoryType(bucketConfig.Platform), Region: bucketConfig.Region,
		})
		if err != nil {
			t.Fatalf("CreateRepository(%s): %v", bucketKey, err)
		}
		if err := registry.RegisterBucket(bucketKey, repo); err != nil {
			t.Fatalf("RegisterBucket(%s): %v", bucketKey, err)
		}
		repos[bucketKey] = repo
	}

	metadataRepo := db.NewMetadataRepository(dynamoDb.Client, cfg.DynamoDBTable)
	return &strongReadHarness{
		fileService:  service.NewFileService(registry, &metadataRepo, placement.RoundRobinStrategy),
		metadataRepo: metadataRepo,
		repos:        repos,
	}
}

// shardExists reports whether shard of meta still has a real object
// behind it, by attempting a 1-byte ranged read: a repository error
// (NoSuchKey, ErrObjectNotExist, or any other open failure) counts as
// "does not exist", matching real backend absence semantics. The
// bucket is resolved the same way FileService itself does - via the
// recorded strategy and bucket list, never shard modulo len(Buckets)
// - since meta.Buckets.BucketName holds the logical registry key
// (e.g. "primary"), not a per-shard slot.
func (h *strongReadHarness) shardExists(t *testing.T, meta domain.ObjectMetadata, shard int) bool {
	t.Helper()
	strat, err := placement.New(meta.PlacementStrategy)
	if err != nil {
		t.Fatalf("placement.New(%q): %v", meta.PlacementStrategy, err)
	}
	names := make([]string, len(meta.Buckets))
	for i, ref := range meta.Buckets {
		names[i] = ref.BucketName
	}
	seed := placement.SeedFromUploadID(meta.UploadID)
	bucketKey := strat.ComputePlacement(names, seed, shard)

	repo, ok := h.repos[bucketKey]
	if !ok {
		t.Fatalf("no repository registered for recorded bucket %q", bucketKey)
	}
	key := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, shard)
	rc, _, err := repo.OpenReader(context.Background(), key, 0, 1)
	if err != nil {
		return false
	}
	rc.Close()
	return true
}

func writeTempFileWithData(t *testing.T, data []byte) *os.File {
	t.Helper()
	f, err := os.CreateTemp("/data", "strong-read-integration-*.tmp")
	if err != nil {
		f, err = os.CreateTemp("", "strong-read-integration-*.tmp")
		if err != nil {
			t.Fatalf("create temp file: %v", err)
		}
	}
	t.Cleanup(func() { os.Remove(f.Name()) })
	if _, err := f.Write(data); err != nil {
		t.Fatalf("write temp file: %v", err)
	}
	if _, err := f.Seek(0, 0); err != nil {
		t.Fatalf("seek temp file: %v", err)
	}
	return f
}

// TestSequentialOverwriteStrongReadsRemovePriorShardsIntegration
// covers the metadata delta's "Immediate sequential cloud overwrite":
// against the real, isolated test instance, an object uploaded and
// immediately overwritten repeatedly, with no sleeps and no other
// writer, must have each overwrite find the immediately preceding
// upload ID, publish the new record, and remove that preceding
// shard set - never leaving an earlier round's shards orphaned.
func TestSequentialOverwriteStrongReadsRemovePriorShardsIntegration(t *testing.T) {
	h := newStrongReadHarness(t)
	ctx := context.Background()
	key := fmt.Sprintf("fixspec-sequential-overwrite-%d.bin", time.Now().UnixNano())
	t.Cleanup(func() { h.fileService.DeleteFile(ctx, key) })

	const rounds = 4
	params := service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 1 << 20}
	prefix, fileName := domain.SplitKey(key)

	var metas []domain.ObjectMetadata
	for i := 0; i < rounds; i++ {
		data := make([]byte, 4096)
		if _, err := rand.Read(data); err != nil {
			t.Fatalf("round %d: rand.Read: %v", i, err)
		}
		if err := h.fileService.UploadFile(ctx, key, writeTempFileWithData(t, data), params); err != nil {
			t.Fatalf("round %d: UploadFile: %v", i, err)
		}
		meta, err := h.metadataRepo.GetMetadata(ctx, prefix, fileName)
		if err != nil {
			t.Fatalf("round %d: GetMetadata: %v", i, err)
		}
		metas = append(metas, meta)

		// Immediately (no sleep) after this round's upload, every
		// strictly earlier round's shards must already be gone.
		for r := 0; r < i; r++ {
			total := metas[r].DataShards + metas[r].ParityShards
			for shard := 0; shard < total; shard++ {
				if h.shardExists(t, metas[r], shard) {
					t.Errorf("round %d: round %d's shard %d (upload %s) still exists", i, r, shard, metas[r].UploadID)
				}
			}
		}
	}

	last := metas[len(metas)-1]
	total := last.DataShards + last.ParityShards
	for shard := 0; shard < total; shard++ {
		if !h.shardExists(t, last, shard) {
			t.Errorf("final round's shard %d (upload %s) is missing", shard, last.UploadID)
		}
	}
}

// TestImmediateDeleteStrongReadsRemoveLatestShardsIntegration covers
// the metadata delta's "Immediate sequential cloud delete": against
// the real, isolated test instance, an object uploaded, immediately
// overwritten, and immediately deleted - no sleeps, no concurrent
// writer - must have delete read the latest upload ID and remove its
// shards and metadata; neither the replaced nor the latest shard set
// may remain.
func TestImmediateDeleteStrongReadsRemoveLatestShardsIntegration(t *testing.T) {
	h := newStrongReadHarness(t)
	ctx := context.Background()
	key := fmt.Sprintf("fixspec-immediate-delete-%d.bin", time.Now().UnixNano())
	t.Cleanup(func() { h.fileService.DeleteFile(ctx, key) })

	params := service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 1 << 20}
	prefix, fileName := domain.SplitKey(key)

	data1 := make([]byte, 4096)
	rand.Read(data1)
	if err := h.fileService.UploadFile(ctx, key, writeTempFileWithData(t, data1), params); err != nil {
		t.Fatalf("UploadFile (1): %v", err)
	}
	meta1, err := h.metadataRepo.GetMetadata(ctx, prefix, fileName)
	if err != nil {
		t.Fatalf("GetMetadata (1): %v", err)
	}

	data2 := make([]byte, 4096)
	rand.Read(data2)
	if err := h.fileService.UploadFile(ctx, key, writeTempFileWithData(t, data2), params); err != nil {
		t.Fatalf("UploadFile (2): %v", err)
	}
	meta2, err := h.metadataRepo.GetMetadata(ctx, prefix, fileName)
	if err != nil {
		t.Fatalf("GetMetadata (2): %v", err)
	}
	if meta2.UploadID == meta1.UploadID {
		t.Fatal("test setup bug: overwrite produced the same upload ID")
	}

	if err := h.fileService.DeleteFile(ctx, key); err != nil {
		t.Fatalf("DeleteFile: %v", err)
	}

	total := meta2.DataShards + meta2.ParityShards
	for shard := 0; shard < total; shard++ {
		if h.shardExists(t, meta1, shard) {
			t.Errorf("replaced upload %s's shard %d still exists after delete", meta1.UploadID, shard)
		}
		if h.shardExists(t, meta2, shard) {
			t.Errorf("latest upload %s's shard %d still exists after delete", meta2.UploadID, shard)
		}
	}
	if _, err := h.metadataRepo.GetMetadata(ctx, prefix, fileName); err == nil {
		t.Error("expected the metadata record to be gone after delete")
	}
}
