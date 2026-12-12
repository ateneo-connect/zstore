// Command fault is a small helper for the remote fault-injection run
// described in the streaming-striping brief: it deletes one shard object
// of a stored version-2 object directly in S3/GCS via the AWS/GCS SDK
// (never the `aws` CLI), so a subsequent `zstore download` of that object
// can be checked for a correct SHA-256 despite the missing shard.
//
// Usage:
//
//	go run ./tests/fault -key <prefix/filename-as-stored-in-zstore> [-segment 0] [-shard 0]
//
// Reads configuration the same way the zstore CLI does (ZSTORE_CONFIG_PATH
// or ./config.yaml), looks up the object's metadata, derives the shard's
// key and bucket exactly as the service layer would, and deletes it.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"github.com/spf13/cobra"
	"github.com/zzenonn/zstore/internal/config"
	"github.com/zzenonn/zstore/internal/domain"
	"github.com/zzenonn/zstore/internal/placement"
	"github.com/zzenonn/zstore/internal/repository/db"
	"github.com/zzenonn/zstore/internal/repository/objectstore"
)

func main() {
	key := flag.String("key", "", "zstore key, as passed to 'zstore upload' (without the zs:// prefix)")
	segment := flag.Int("segment", 0, "segment index of the shard to delete")
	shard := flag.Int("shard", 0, "shard index of the shard to delete")
	configPath := flag.String("config", "", "config file path (defaults to ZSTORE_CONFIG_PATH or ./config.yaml)")
	flag.Parse()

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

	// Resolve the shard's bucket exactly as placement.PlaceShard would:
	// deterministic (seed + segment + shard) % n over bucket names sorted
	// stably, using the Buckets snapshot recorded at upload time.
	seed := placement.SeedFromUploadID(meta.UploadID)
	names := make([]string, len(meta.Buckets))
	for i, b := range meta.Buckets {
		names[i] = b.BucketName
	}
	sort.Strings(names)
	if len(names) == 0 {
		fmt.Fprintln(os.Stderr, "fault: metadata has no recorded buckets")
		os.Exit(1)
	}
	bucketName := names[(seed+uint64(*segment)+uint64(*shard))%uint64(len(names))]

	// An explicit placement override, if any, wins over the derived bucket.
	for _, o := range meta.PlacementOverrides {
		if o.Segment == *segment && o.Shard == *shard {
			bucketName = o.BucketName
			break
		}
	}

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

	if err := repo.Delete(ctx, objectKey); err != nil {
		fmt.Fprintf(os.Stderr, "fault: delete %s/%s: %v\n", bucketName, objectKey, err)
		os.Exit(1)
	}
	fmt.Printf("deleted shard: bucket=%s key=%s (segment=%d shard=%d)\n", bucketName, objectKey, *segment, *shard)
}
