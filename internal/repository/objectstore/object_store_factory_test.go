package objectstore

import "testing"

func TestRequireTrailingSlash(t *testing.T) {
	if err := RequireTrailingSlash("data/file/"); err != nil {
		t.Errorf("RequireTrailingSlash(%q): unexpected error: %v", "data/file/", err)
	}
	if err := RequireTrailingSlash("data/file"); err == nil {
		t.Error("RequireTrailingSlash without a trailing slash: expected an error, got nil")
	}
}
