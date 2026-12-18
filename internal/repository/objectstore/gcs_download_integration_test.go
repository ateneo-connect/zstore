//go:build integration

package objectstore_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/spf13/cobra"
	"github.com/zzenonn/zstore/internal/config"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

// loadIntegrationGCSBucket loads the real config this test instance
// is configured with and returns its first configured GCS bucket,
// failing (not skipping - an orchestrated run must actually exercise
// this test, never silently pass by skipping it) if none is
// configured.
func loadIntegrationGCSBucket(t *testing.T) (*config.Config, config.BucketConfig) {
	t.Helper()
	configPath := os.Getenv("ZSTORE_CONFIG_PATH")
	if configPath == "" {
		t.Fatal("ZSTORE_CONFIG_PATH environment variable must be set")
	}
	cfg, err := config.LoadConfig(configPath, &cobra.Command{})
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	for _, b := range cfg.Buckets {
		if b.Platform == "gcs" {
			return cfg, b
		}
	}
	t.Fatal("no GCS bucket configured; this test requires exactly one orchestrator-created throwaway bucket")
	return nil, config.BucketConfig{}
}

func assertDownloadedFileMatches(t *testing.T, path string, wantSize int, wantSum [32]byte) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if len(got) != wantSize {
		t.Fatalf("downloaded %d bytes, want %d", len(got), wantSize)
	}
	if sha256.Sum256(got) != wantSum {
		t.Error("downloaded content SHA-256 does not match the uploaded object")
	}
}

// TestGCSRawRoundTrip16MiBIntegration covers "Real GCS raw round
// trip": against a real, orchestrator-created throwaway GCS bucket, a
// deterministic 16 MiB object uploaded once must come back byte-exact
// (length and SHA-256) through both the repository and a freshly
// built zstore CLI (quiet and visible-progress modes), and its
// deletion must then make it absent. The orchestrator owns bucket
// creation/deletion; this test operates only on the exact key it
// generates below, and leaves nothing else behind on success or
// failure (the t.Cleanup delete runs regardless).
func TestGCSRawRoundTrip16MiBIntegration(t *testing.T) {
	cfg, bucketCfg := loadIntegrationGCSBucket(t)

	factory := objectstore.NewObjectRepositoryFactory(cfg.AwsConfig, cfg.GcsClient)
	repo, err := factory.CreateRepository(objectstore.BucketConfig{
		Name: bucketCfg.BucketName,
		Type: objectstore.GCSType,
	})
	if err != nil {
		t.Fatalf("CreateRepository: %v", err)
	}

	const size = 16 * 1024 * 1024
	data := bigPayload(size)
	wantSum := sha256.Sum256(data)

	key := fmt.Sprintf("fixspec-gcs-raw-roundtrip-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		if err := repo.Delete(context.Background(), key); err != nil && !objectstore.IsNotFound(err) {
			t.Logf("cleanup: failed to delete %s/%s: %v", bucketCfg.BucketName, key, err)
		}
	})

	srcPath := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(srcPath, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	src, err := os.Open(srcPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Close()

	uploadCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	size64 := int64(size)
	if _, err := repo.Upload(uploadCtx, key, src, objectstore.UploadOptions{Size: &size64}); err != nil {
		t.Fatalf("Upload: %v", err)
	}

	t.Run("repository download reproduces exact bytes", func(t *testing.T) {
		destPath := filepath.Join(t.TempDir(), "repo-download.bin")
		dest, err := os.Create(destPath)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		downloadCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		downloadErr := repo.Download(downloadCtx, key, dest)
		dest.Close()
		if downloadErr != nil {
			t.Fatalf("Download: %v", downloadErr)
		}
		assertDownloadedFileMatches(t, destPath, size, wantSum)
	})

	for _, quiet := range []bool{true, false} {
		t.Run(fmt.Sprintf("CLI download reproduces exact bytes quiet=%v", quiet), func(t *testing.T) {
			outPath := filepath.Join(t.TempDir(), "cli-download.bin")
			args := []string{"download-raw", "gs://" + bucketCfg.BucketName + "/" + key, outPath}
			if quiet {
				args = append(args, "--quiet")
			}
			cmd := exec.Command("zstore", args...)
			cmd.Env = os.Environ()
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("zstore %v: %v\n%s", args, err, out)
			}
			assertDownloadedFileMatches(t, outPath, size, wantSum)
		})
	}

	if err := repo.Delete(context.Background(), key); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, _, err := repo.OpenReader(context.Background(), key, 0, 1); !objectstore.IsNotFound(err) {
		t.Errorf("expected the object to be absent after deletion, got: %v", err)
	}
}
