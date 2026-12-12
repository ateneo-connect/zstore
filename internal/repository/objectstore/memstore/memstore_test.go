package memstore

import (
	"context"
	"testing"
)

func TestDeletePrefix_RejectsMissingTrailingSlash(t *testing.T) {
	s := New("bucket", "s3")
	s.Put("data/file/shard_0", []byte("x"))

	if err := s.DeletePrefix(context.Background(), "data/file"); err == nil {
		t.Fatal("DeletePrefix without a trailing slash: expected an error, got nil")
	}
	if !s.Has("data/file/shard_0") {
		t.Fatal("DeletePrefix without a trailing slash must not delete anything")
	}
}

func TestDeletePrefix_DeletesMatchingKeys(t *testing.T) {
	s := New("bucket", "s3")
	s.Put("data/file/shard_0", []byte("x"))
	s.Put("data/file/shard_1", []byte("y"))
	s.Put("data/other/shard_0", []byte("z"))

	if err := s.DeletePrefix(context.Background(), "data/file/"); err != nil {
		t.Fatalf("DeletePrefix: %v", err)
	}
	if s.Has("data/file/shard_0") || s.Has("data/file/shard_1") {
		t.Error("expected keys under the prefix to be deleted")
	}
	if !s.Has("data/other/shard_0") {
		t.Error("expected a sibling key outside the prefix to survive")
	}
}
