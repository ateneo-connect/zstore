package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"testing"

	"github.com/spf13/cobra"
	"github.com/zzenonn/zstore/internal/config"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/db"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
	"github.com/zzenonn/zstore/internal/service"
)

func setupTestServices(b *testing.B) (*service.FileService, *service.RawFileService, *config.Config) {
	rootCmd := &cobra.Command{}
	configPath := os.Getenv("ZSTORE_CONFIG_PATH")
	if configPath == "" {
		b.Fatalf("ZSTORE_CONFIG_PATH environment variable must be set")
	}
	cfg, err := config.LoadConfig(configPath, rootCmd)
	if err != nil {
		b.Fatalf("Failed to load config: %v", err)
	}

	dynamoDb, err := db.NewDatabase(cfg.AwsConfig)
	if err != nil {
		b.Fatalf("Failed to connect to database: %v", err)
	}

	factory := objectstore.NewObjectRepositoryFactory(cfg.AwsConfig, cfg.GcsClient)
	registry := placement.NewBucketRegistry()

	for bucketKey, bucketConfig := range cfg.Buckets {
		repoConfig := objectstore.BucketConfig{
			Name:   bucketConfig.BucketName,
			Type:   objectstore.RepositoryType(bucketConfig.Platform),
			Region: bucketConfig.Region,
		}
		repo, err := factory.CreateRepository(repoConfig)
		if err != nil {
			b.Fatalf("Failed to create repository: %v", err)
		}
		registry.RegisterBucket(bucketKey, repo)
	}

	metadataRepository := db.NewMetadataRepository(dynamoDb.Client, cfg.DynamoDBTable)
	fileService := service.NewFileService(registry, &metadataRepository, placement.RoundRobinStrategy)
	rawFileService := service.NewRawFileService(factory)

	return fileService, rawFileService, cfg
}

// benchmarkUploadParams is the fixed upload shape every erasure-coded
// benchmark below uses.
func benchmarkUploadParams() service.UploadParams {
	return service.UploadParams{DataShards: 4, ParityShards: 2, BlockSize: 1 << 20}
}

// benchmarkSrcFile writes data to a fresh temp file and returns it open
// for reading from the start, since UploadFile takes a *os.File.
func benchmarkSrcFile(b *testing.B, data []byte) *os.File {
	b.Helper()
	f, err := os.CreateTemp("", "benchmark-src-*.tmp")
	if err != nil {
		b.Fatalf("create temp file: %v", err)
	}
	if _, err := f.Write(data); err != nil {
		b.Fatalf("write temp file: %v", err)
	}
	return f
}

func BenchmarkFileService_ErasureCoded_UploadFile(b *testing.B) {
	fileService, _, _ := setupTestServices(b)

	testSizes := []struct {
		name string
		size int
	}{
		{"1KB", 1024},
		{"10KB", 10 * 1024},
		{"100KB", 100 * 1024},
		{"1MB", 1024 * 1024},
		{"10MB", 10 * 1024 * 1024},
		{"100MB", 100 * 1024 * 1024},
		{"1GB", 1024 * 1024 * 1024},
		{"10GB", 10 * 1024 * 1024 * 1024},
	}

	for _, size := range testSizes {
		b.Run(size.name, func(b *testing.B) {
			data := make([]byte, size.size)
			rand.Read(data)

			b.ResetTimer()
			b.ReportAllocs()
			b.SetBytes(int64(size.size))

			for i := 0; i < b.N; i++ {
				key := "benchmark/test-file"
				src := benchmarkSrcFile(b, data)

				err := fileService.UploadFile(context.Background(), key, src, benchmarkUploadParams())
				src.Close()
				os.Remove(src.Name())
				if err != nil {
					b.Fatalf("UploadFile failed: %v", err)
				}

				fileService.DeleteFile(context.Background(), key)
			}
		})
	}
}

func BenchmarkFileService_ErasureCoded_DownloadFile(b *testing.B) {
	fileService, _, _ := setupTestServices(b)

	testSizes := []struct {
		name string
		size int
	}{
		{"1KB", 1024},
		{"10KB", 10 * 1024},
		{"100KB", 100 * 1024},
		{"1MB", 1024 * 1024},
		{"10MB", 10 * 1024 * 1024},
		{"100MB", 100 * 1024 * 1024},
		{"1GB", 1024 * 1024 * 1024},
		{"10GB", 10 * 1024 * 1024 * 1024},
	}

	for _, size := range testSizes {
		b.Run(size.name, func(b *testing.B) {
			data := make([]byte, size.size)
			rand.Read(data)
			key := "benchmark/download-test-file"

			src := benchmarkSrcFile(b, data)
			err := fileService.UploadFile(context.Background(), key, src, benchmarkUploadParams())
			src.Close()
			os.Remove(src.Name())
			if err != nil {
				b.Fatalf("Setup failed: %v", err)
			}

			b.ResetTimer()
			b.ReportAllocs()
			b.SetBytes(int64(size.size))

			for i := 0; i < b.N; i++ {
				var out bytes.Buffer
				if err := fileService.DownloadFile(context.Background(), key, &out, nil); err != nil {
					b.Fatalf("DownloadFile failed: %v", err)
				}
			}

			fileService.DeleteFile(context.Background(), key)
		})
	}
}

func BenchmarkRawFileService_UploadFile(b *testing.B) {
	_, rawFileService, cfg := setupTestServices(b)

	testSizes := []struct {
		name string
		size int
	}{
		{"1KB", 1024},
		{"10KB", 10 * 1024},
		{"100KB", 100 * 1024},
		{"1MB", 1024 * 1024},
		{"10MB", 10 * 1024 * 1024},
		{"100MB", 100 * 1024 * 1024},
		{"1GB", 1024 * 1024 * 1024},
		{"10GB", 10 * 1024 * 1024 * 1024},
	}

	// Test both S3 and GCS buckets
	for bucketKey, bucketConfig := range cfg.Buckets {
		b.Run(fmt.Sprintf("%s_%s", bucketConfig.Platform, bucketKey), func(b *testing.B) {
			for _, size := range testSizes {
				b.Run(size.name, func(b *testing.B) {
					data := make([]byte, size.size)
					rand.Read(data)

					b.ResetTimer()
					b.ReportAllocs()
					b.SetBytes(int64(size.size))

					for i := 0; i < b.N; i++ {
						key := "benchmark/raw-test-file"
						reader := bytes.NewReader(data)
						knownSize := int64(size.size)

						err := rawFileService.UploadToRepository(context.Background(), bucketConfig.BucketName, key, reader, objectstore.RepositoryType(bucketConfig.Platform), bucketConfig.Region, objectstore.UploadOptions{Size: &knownSize})
						if err != nil {
							b.Fatalf("Raw UploadFile failed: %v", err)
						}

						rawFileService.DeleteFromRepository(context.Background(), bucketConfig.BucketName, key, objectstore.RepositoryType(bucketConfig.Platform), bucketConfig.Region)
					}
				})
			}
		})
	}
}

func BenchmarkRawFileService_DownloadFile(b *testing.B) {
	_, rawFileService, cfg := setupTestServices(b)

	testSizes := []struct {
		name string
		size int
	}{
		{"1KB", 1024},
		{"10KB", 10 * 1024},
		{"100KB", 100 * 1024},
		{"1MB", 1024 * 1024},
		{"10MB", 10 * 1024 * 1024},
		{"100MB", 100 * 1024 * 1024},
		{"1GB", 1024 * 1024 * 1024},
		{"10GB", 10 * 1024 * 1024 * 1024},
	}

	// Test both S3 and GCS buckets
	for bucketKey, bucketConfig := range cfg.Buckets {
		b.Run(fmt.Sprintf("%s_%s", bucketConfig.Platform, bucketKey), func(b *testing.B) {
			for _, size := range testSizes {
				b.Run(size.name, func(b *testing.B) {
					data := make([]byte, size.size)
					rand.Read(data)
					key := "benchmark/raw-download-test-file"
					knownSize := int64(size.size)

					err := rawFileService.UploadToRepository(context.Background(), bucketConfig.BucketName, key, bytes.NewReader(data), objectstore.RepositoryType(bucketConfig.Platform), bucketConfig.Region, objectstore.UploadOptions{Size: &knownSize})
					if err != nil {
						b.Fatalf("Setup failed: %v", err)
					}

					b.ResetTimer()
					b.ReportAllocs()
					b.SetBytes(int64(size.size))

					for i := 0; i < b.N; i++ {
						tempFile, err := os.CreateTemp("", "benchmark_*.tmp")
						if err != nil {
							b.Fatalf("Failed to create temp file: %v", err)
						}
						err = rawFileService.DownloadFromRepository(context.Background(), bucketConfig.BucketName, key, tempFile, objectstore.RepositoryType(bucketConfig.Platform), bucketConfig.Region)
						tempFile.Close()
						os.Remove(tempFile.Name())
						if err != nil {
							b.Fatalf("Raw DownloadFile failed: %v", err)
						}
					}

					rawFileService.DeleteFromRepository(context.Background(), bucketConfig.BucketName, key, objectstore.RepositoryType(bucketConfig.Platform), bucketConfig.Region)
				})
			}
		})
	}
}

func BenchmarkRawFileService_CrossProvider_Comparison(b *testing.B) {
	_, rawFileService, cfg := setupTestServices(b)

	data := make([]byte, 1024*1024) // 1MB test file
	rand.Read(data)

	for bucketKey, bucketConfig := range cfg.Buckets {
		b.Run(fmt.Sprintf("Raw_%s_%s", bucketConfig.Platform, bucketKey), func(b *testing.B) {
			b.ResetTimer()
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))

			for i := 0; i < b.N; i++ {
				key := "benchmark/cross-provider-test"
				reader := bytes.NewReader(data)
				knownSize := int64(len(data))

				err := rawFileService.UploadToRepository(context.Background(), bucketConfig.BucketName, key, reader, objectstore.RepositoryType(bucketConfig.Platform), bucketConfig.Region, objectstore.UploadOptions{Size: &knownSize})
				if err != nil {
					b.Fatalf("Raw UploadFile failed: %v", err)
				}

				rawFileService.DeleteFromRepository(context.Background(), bucketConfig.BucketName, key, objectstore.RepositoryType(bucketConfig.Platform), bucketConfig.Region)
			}
		})
	}
}
