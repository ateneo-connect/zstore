// Command fault is a small helper for the remote fault-injection run
// described in the streaming-striping brief. It operates directly on one
// shard object of a stored version-2 object in S3/GCS via the AWS/GCS SDK
// (never the `aws` CLI), so a subsequent `zstore download` of that object
// can be checked for a correct SHA-256 despite the fault:
//
//   - delete (default): removes the shard object outright.
//   - flip: downloads the shard object, flips one bit at a given byte
//     offset within it, and uploads it back under the same key - for
//     example an offset inside a block's frame damages one block (an
//     erasure in one stripe), while an offset inside the 40-byte header
//     damages the whole shard.
//
// Usage:
//
//	go run ./tests/fault -key <prefix/filename-as-stored-in-zstore> [-segment 0] [-shard 0] [-mode delete|flip] [-offset 0]
//
// Reads configuration the same way the zstore CLI does (ZSTORE_CONFIG_PATH
// or ./config.yaml), looks up the object's metadata, and derives the
// shard's key and bucket exactly as the service layer would.
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/spf13/cobra"
	"github.com/zzenonn/zstore/internal/config"
	"github.com/zzenonn/zstore/internal/domain"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/db"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

func main() {
	key := flag.String("key", "", "zstore key, as passed to 'zstore upload' (without the zs:// prefix)")
	segment := flag.Int("segment", 0, "segment index of the shard to target")
	shard := flag.Int("shard", 0, "shard index of the shard to target")
	mode := flag.String("mode", "delete", "fault to inject: delete or flip")
	offset := flag.Int64("offset", 0, "flip mode: byte offset within the shard object to flip one bit of")
	configPath := flag.String("config", "", "config file path (defaults to ZSTORE_CONFIG_PATH or ./config.yaml)")
	flag.Parse()

	if *mode != "delete" && *mode != "flip" {
		fmt.Fprintf(os.Stderr, "fault: -mode must be delete or flip, got %q\n", *mode)
		os.Exit(2)
	}

	if *key == "" {
		fmt.Fprintln(os.Stderr, "fault: -key is required")
		os.Exit(2)
	}

	cfg, err := config.LoadConfig(*configPath, &cobra.Command{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "fault: load config: %v\n", err)
		os.Exit(1)
	}

	ctx := context.Background()
	dynamoDb, err := db.NewDatabase(cfg.AwsConfig)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fault: connect to DynamoDB: %v\n", err)
		os.Exit(1)
	}
	metadataRepo := db.NewMetadataRepository(dynamoDb.Client, cfg.DynamoDBTable)

	prefix := filepath.Dir(*key)
	fileName := filepath.Base(*key)
	meta, err := metadataRepo.GetMetadata(ctx, prefix, fileName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fault: get metadata for %s: %v\n", *key, err)
		os.Exit(1)
	}
	if meta.FormatVersion != 2 {
		fmt.Fprintf(os.Stderr, "fault: %s is not a version-2 object (FormatVersion=%d)\n", *key, meta.FormatVersion)
		os.Exit(1)
	}

	// Resolve the shard's bucket exactly as the service layer would:
	// the object's own recorded placement strategy, over the Buckets
	// snapshot recorded at upload time.
	if len(meta.Buckets) == 0 {
		fmt.Fprintln(os.Stderr, "fault: metadata has no recorded buckets")
		os.Exit(1)
	}
	strategy, err := placement.New(meta.PlacementStrategy)
	if err != nil {
		fmt.Fprintf(os.Stderr, "fault: resolve placement strategy %q: %v\n", meta.PlacementStrategy, err)
		os.Exit(1)
	}
	names := make([]string, len(meta.Buckets))
	for i, b := range meta.Buckets {
		names[i] = b.BucketName
	}
	seed := placement.SeedFromUploadID(meta.UploadID)
	bucketName := strategy.ComputePlacement(names, seed, *segment, *shard)

	objectKey := domain.ShardKey(meta.Prefix, meta.FileName, meta.UploadID, *segment, *shard)

	bucketCfg, ok := cfg.Buckets[bucketName]
	if !ok {
		fmt.Fprintf(os.Stderr, "fault: bucket %q is not present in the current config (buckets reconfigured since upload?)\n", bucketName)
		os.Exit(1)
	}
	factory := objectstore.NewObjectRepositoryFactory(cfg.AwsConfig, cfg.GcsClient)
	repo, err := factory.CreateRepository(objectstore.BucketConfig{
		Name:   bucketCfg.BucketName,
		Type:   objectstore.RepositoryType(bucketCfg.Platform),
		Region: bucketCfg.Region,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "fault: create repository for bucket %s: %v\n", bucketName, err)
		os.Exit(1)
	}

	switch *mode {
	case "delete":
		if err := repo.Delete(ctx, objectKey); err != nil {
			fmt.Fprintf(os.Stderr, "fault: delete %s/%s: %v\n", bucketName, objectKey, err)
			os.Exit(1)
		}
		fmt.Printf("deleted shard: bucket=%s key=%s (segment=%d shard=%d)\n", bucketName, objectKey, *segment, *shard)

	case "flip":
		if err := flipByteInObject(ctx, repo, objectKey, *offset); err != nil {
			fmt.Fprintf(os.Stderr, "fault: flip byte in %s/%s: %v\n", bucketName, objectKey, err)
			os.Exit(1)
		}
		fmt.Printf("flipped one bit at offset %d: bucket=%s key=%s (segment=%d shard=%d)\n", *offset, bucketName, objectKey, *segment, *shard)
	}
}

// flipByteInObject downloads the whole object at key, flips one bit of
// the byte at offset, and uploads it back under the same key - so a
// subsequent read sees the same object, byte-for-byte except that one
// bit.
func flipByteInObject(ctx context.Context, repo objectstore.ObjectRepository, key string, offset int64) error {
	probe, total, err := repo.OpenReader(ctx, key, 0, 1)
	if err != nil {
		return fmt.Errorf("probe size: %w", err)
	}
	probe.Close()
	if total < 0 {
		return fmt.Errorf("backend did not report the object's size")
	}
	if offset < 0 || offset >= total {
		return fmt.Errorf("offset %d out of range for a %d-byte object", offset, total)
	}

	rc, _, err := repo.OpenReader(ctx, key, 0, total)
	if err != nil {
		return fmt.Errorf("download: %w", err)
	}
	data, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}
	if int64(len(data)) != total {
		return fmt.Errorf("read %d bytes, want %d", len(data), total)
	}

	data[offset] ^= 0x01

	if _, err := repo.Upload(ctx, key, bytes.NewReader(data), true); err != nil {
		return fmt.Errorf("upload: %w", err)
	}
	return nil
}
