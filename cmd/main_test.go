package main

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/zzenonn/zstore/internal/config"
)

// TestInitRepositories_NamesBucketsThatFailedToBuild covers S5: a bucket
// whose repository fails to build (here, an unsupported platform type -
// fast and network-free, unlike a real S3/GCS failure) must be named in
// the returned list, while a bucket that built fine is still registered
// with the placer.
func TestInitRepositories_NamesBucketsThatFailedToBuild(t *testing.T) {
	buckets := map[string]config.BucketConfig{
		"good": {BucketName: "good-bucket", Platform: "s3", Region: "us-east-1"},
		"bad":  {BucketName: "bad-bucket", Platform: "ftp"},
	}

	placer, unavailable, err := initRepositories("round_robin", aws.Config{}, nil, buckets)
	if err != nil {
		t.Fatalf("initRepositories: %v", err)
	}
	if len(unavailable) != 1 || unavailable[0] != "bad" {
		t.Errorf("unavailable = %v, want [bad]", unavailable)
	}

	names := placer.ListBuckets()
	if len(names) != 1 || names[0] != "good" {
		t.Errorf("registered buckets = %v, want [good]", names)
	}
}

// TestInitRepositories_AllBucketsFail checks that every configured
// bucket can fail at once, naming all of them, with the placer left
// registered with none.
func TestInitRepositories_AllBucketsFail(t *testing.T) {
	buckets := map[string]config.BucketConfig{
		"bad-a": {BucketName: "a", Platform: "ftp"},
		"bad-b": {BucketName: "b", Platform: "sftp"},
	}

	placer, unavailable, err := initRepositories("round_robin", aws.Config{}, nil, buckets)
	if err != nil {
		t.Fatalf("initRepositories: %v", err)
	}
	if len(unavailable) != 2 {
		t.Errorf("unavailable = %v, want 2 entries", unavailable)
	}
	if len(placer.ListBuckets()) != 0 {
		t.Errorf("expected no registered buckets, got %v", placer.ListBuckets())
	}
}
