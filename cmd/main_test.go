package main

import (
	"errors"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/zzenonn/zstore/internal/config"
	"github.com/zzenonn/zstore/internal/domain"
	zerrors "github.com/zzenonn/zstore/internal/errors"
	"github.com/zzenonn/zstore/internal/placement"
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

	registry, unavailable, err := initRepositories("round_robin", aws.Config{}, nil, buckets)
	if err != nil {
		t.Fatalf("initRepositories: %v", err)
	}
	if len(unavailable) != 1 || unavailable[0] != "bad" {
		t.Errorf("unavailable = %v, want [bad]", unavailable)
	}

	names := registry.ListBuckets()
	if len(names) != 1 || names[0] != "good" {
		t.Errorf("registered buckets = %v, want [good]", names)
	}
}

// TestInitRepositories_AllBucketsFail checks that every configured
// bucket can fail at once, naming all of them, with the registry left
// with none registered.
func TestInitRepositories_AllBucketsFail(t *testing.T) {
	buckets := map[string]config.BucketConfig{
		"bad-a": {BucketName: "a", Platform: "ftp"},
		"bad-b": {BucketName: "b", Platform: "sftp"},
	}

	registry, unavailable, err := initRepositories("round_robin", aws.Config{}, nil, buckets)
	if err != nil {
		t.Fatalf("initRepositories: %v", err)
	}
	if len(unavailable) != 2 {
		t.Errorf("unavailable = %v, want 2 entries", unavailable)
	}
	if len(registry.ListBuckets()) != 0 {
		t.Errorf("expected no registered buckets, got %v", registry.ListBuckets())
	}
}

// TestInitRepositories_UnknownStrategyReturnsError covers S9: an unknown
// --placement-strategy must come back as an ordinary error, not a
// log.Fatalf call - initConfig stores it in placementErr instead of
// dying, so init, down and debug (which don't call requireBuckets)
// still run.
func TestInitRepositories_UnknownStrategyReturnsError(t *testing.T) {
	_, _, err := initRepositories("not-a-real-strategy", aws.Config{}, nil, nil)
	if !errors.Is(err, zerrors.ErrUnknownPlacementStrategy) {
		t.Fatalf("initRepositories with an unknown strategy: got %v, want ErrUnknownPlacementStrategy", err)
	}
}

// withPlacementState saves and restores the package-level bucketRegistry
// and placementErr vars around a test that needs to set them directly.
func withPlacementState(t *testing.T) {
	t.Helper()
	prevRegistry, prevErr := bucketRegistry, placementErr
	t.Cleanup(func() { bucketRegistry, placementErr = prevRegistry, prevErr })
}

// TestBucketsError covers S9/requireBuckets: a deferred placement-
// strategy error takes priority over "no buckets configured", and
// having at least one registered bucket means no error at all.
func TestBucketsError(t *testing.T) {
	withPlacementState(t)

	bucketRegistry, placementErr = nil, errors.New("unknown placement strategy: bogus")
	if err := bucketsError(); err != placementErr {
		t.Errorf("bucketsError() = %v, want the placement error", err)
	}

	placementErr = nil
	bucketRegistry = placement.NewBucketRegistry()
	if err := bucketsError(); !errors.Is(err, zerrors.ErrNoBucketsConfigured) {
		t.Errorf("bucketsError() with zero registered buckets = %v, want ErrNoBucketsConfigured", err)
	}

	if err := bucketRegistry.RegisterBucket("bucket-a", nil); err != nil {
		t.Fatalf("RegisterBucket: %v", err)
	}
	if err := bucketsError(); err != nil {
		t.Errorf("bucketsError() with a registered bucket = %v, want nil", err)
	}
}

// TestListingPrefix covers S8: a request for the bucket root ("" after
// parsing zs://) must query domain.RootPrefix, the prefix a root-level
// object is actually stored under, since DynamoDB's prefix hash key
// can never be an empty string. Any other prefix passes through
// unchanged.
func TestListingPrefix(t *testing.T) {
	if got, want := listingPrefix(""), domain.RootPrefix; got != want {
		t.Errorf("listingPrefix(%q) = %q, want %q", "", got, want)
	}
	if got, want := listingPrefix("data/sub"), "data/sub"; got != want {
		t.Errorf("listingPrefix(%q) = %q, want %q", "data/sub", got, want)
	}
}

// TestDebugExitCode covers S9: debug must exit non-zero when any
// configured bucket - not only when every one of them - is unavailable.
func TestDebugExitCode(t *testing.T) {
	cases := []struct {
		available, total, want int
	}{
		{0, 0, 0},
		{3, 3, 0},
		{2, 3, 1},
		{0, 3, 1},
	}
	for _, c := range cases {
		if got := debugExitCode(c.available, c.total); got != c.want {
			t.Errorf("debugExitCode(%d, %d) = %d, want %d", c.available, c.total, got, c.want)
		}
	}
}
