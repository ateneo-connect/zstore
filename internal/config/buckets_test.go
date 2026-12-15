package config

import (
	"bytes"
	"strings"
	"testing"

	"github.com/spf13/viper"
)

// loadBucketsYAML resets Viper and loads exactly the given YAML
// document, so parseBuckets() sees only what the test wrote - no
// defaults, no environment, and no real credential discovery (this
// never calls LoadConfig).
func loadBucketsYAML(t *testing.T, yamlDoc string) {
	t.Helper()
	viper.Reset()
	t.Cleanup(viper.Reset)
	viper.SetConfigType("yaml")
	if err := viper.ReadConfig(bytes.NewBufferString(yamlDoc)); err != nil {
		t.Fatalf("ReadConfig: %v", err)
	}
}

// TestBucketDefinitionsRejectMalformedContainers covers "Invalid
// collection or entry shape": a non-map "buckets" value, or a logical
// bucket whose own value is a scalar, list, or null, must fail loading
// by naming the offending setting or bucket - never silently return a
// reduced bucket set.
func TestBucketDefinitionsRejectMalformedContainers(t *testing.T) {
	cases := []struct {
		name    string
		yaml    string
		wantErr string
	}{
		{"buckets is a scalar", "buckets: not-a-map\n", `"buckets"`},
		{"buckets is a list", "buckets:\n  - a\n  - b\n", `"buckets"`},
		{"bucket value is a scalar", "buckets:\n  archive: not-a-map\n", `"archive"`},
		{"bucket value is a list", "buckets:\n  archive:\n    - a\n", `"archive"`},
		{"bucket value is null", "buckets:\n  archive: null\n", `"archive"`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			loadBucketsYAML(t, c.yaml)
			_, err := parseBuckets()
			if err == nil {
				t.Fatalf("parseBuckets(): expected an error, got nil")
			}
			if !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("parseBuckets() error %q does not name %s", err, c.wantErr)
			}
		})
	}
}

// TestBucketDefinitionsRejectNonStringFields covers "Invalid field
// type": any bucket explicitly supplying a non-string bucket_name,
// platform, or region must fail loading, naming the bucket and field,
// even when another configured bucket is entirely valid.
func TestBucketDefinitionsRejectNonStringFields(t *testing.T) {
	cases := []struct {
		name string
		yaml string
	}{
		{"number bucket_name", "buckets:\n  good:\n    bucket_name: good\n    platform: s3\n  bad:\n    bucket_name: 123\n"},
		{"boolean platform", "buckets:\n  good:\n    bucket_name: good\n    platform: s3\n  bad:\n    bucket_name: bad\n    platform: true\n"},
		{"map region", "buckets:\n  good:\n    bucket_name: good\n    platform: s3\n  bad:\n    bucket_name: bad\n    region:\n      nested: oops\n"},
		{"list bucket_name", "buckets:\n  good:\n    bucket_name: good\n    platform: s3\n  bad:\n    bucket_name:\n      - a\n"},
		{"null platform", "buckets:\n  good:\n    bucket_name: good\n    platform: s3\n  bad:\n    bucket_name: bad\n    platform: null\n"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			loadBucketsYAML(t, c.yaml)
			_, err := parseBuckets()
			if err == nil {
				t.Fatalf("parseBuckets(): expected an error, got nil")
			}
			if !strings.Contains(err.Error(), `"bad"`) {
				t.Errorf("parseBuckets() error %q does not name the offending bucket \"bad\"", err)
			}
		})
	}
}

// TestBucketDefinitionsDefaultOnlyMissingFields covers "Absent fields
// retain defaults": a bucket's omitted fields default to the bucket
// key as bucket_name, platform "s3", and region "", but an explicit
// (even empty-string) value for a present field is never overridden.
func TestBucketDefinitionsDefaultOnlyMissingFields(t *testing.T) {
	loadBucketsYAML(t, `
buckets:
  archive: {}
  partial:
    bucket_name: explicit-name
    region: ""
`)
	buckets, err := parseBuckets()
	if err != nil {
		t.Fatalf("parseBuckets(): %v", err)
	}

	archive, ok := buckets["archive"]
	if !ok {
		t.Fatal(`expected bucket "archive" to be present`)
	}
	if archive.BucketName != "archive" || archive.Platform != "s3" || archive.Region != "" {
		t.Errorf("archive = %+v, want BucketName=archive Platform=s3 Region=\"\" (all defaulted)", archive)
	}

	partial, ok := buckets["partial"]
	if !ok {
		t.Fatal(`expected bucket "partial" to be present`)
	}
	if partial.BucketName != "explicit-name" {
		t.Errorf("partial.BucketName = %q, want the explicit value %q", partial.BucketName, "explicit-name")
	}
	if partial.Platform != "s3" {
		t.Errorf("partial.Platform = %q, want the default %q (field was omitted)", partial.Platform, "s3")
	}
	if partial.Region != "" {
		t.Errorf("partial.Region = %q, want the explicit empty string to be preserved", partial.Region)
	}
}

// TestBucketDefinitionsAbsentKeyAndStringValue covers "Absent buckets
// key and string-valued buckets": an absent "buckets" key must still
// yield the default bucket set (setDefaults' map, not an error), and
// a "buckets" value supplied as a plain string - as viper.AutomaticEnv
// would read it from an environment variable - must fail loading with
// an error naming the "buckets" setting.
func TestBucketDefinitionsAbsentKeyAndStringValue(t *testing.T) {
	t.Run("absent key yields the default bucket set", func(t *testing.T) {
		viper.Reset()
		t.Cleanup(viper.Reset)
		setDefaults()

		buckets, err := parseBuckets()
		if err != nil {
			t.Fatalf("parseBuckets(): %v", err)
		}
		def, ok := buckets["default-bucket"]
		if !ok {
			t.Fatalf(`expected the default bucket set, "default-bucket" missing from %+v`, buckets)
		}
		if def.BucketName != "default-bucket" || def.Platform != "s3" {
			t.Errorf("default bucket = %+v, want the default shape", def)
		}
	})

	t.Run("string-valued buckets fails and names the setting", func(t *testing.T) {
		viper.Reset()
		t.Cleanup(viper.Reset)
		setDefaults()
		// viper.Set mirrors how an environment variable (read via
		// viper.AutomaticEnv) overrides the default: both replace
		// "buckets" with a plain string rather than a map.
		viper.Set("buckets", "not-a-map")

		_, err := parseBuckets()
		if err == nil {
			t.Fatal("parseBuckets(): expected an error, got nil")
		}
		if !strings.Contains(err.Error(), `"buckets"`) {
			t.Errorf(`parseBuckets() error %q does not name the "buckets" setting`, err)
		}
	})
}
