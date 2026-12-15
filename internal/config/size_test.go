package config

import (
	"math"
	"strings"
	"testing"
)

func TestParseSize(t *testing.T) {
	tests := []struct {
		input    string
		expected int64
		hasError bool
	}{
		{"", 0, false},
		{"512", 512, false},
		{"1B", 1, false},
		{"512B", 512, false},
		{"1KB", 1024, false},
		{"1K", 1024, false},
		{"1MB", 1024 * 1024, false},
		{"1M", 1024 * 1024, false},
		{"1GB", 1024 * 1024 * 1024, false},
		{"1G", 1024 * 1024 * 1024, false},
		{"1TB", 1024 * 1024 * 1024 * 1024, false},
		{"1T", 1024 * 1024 * 1024 * 1024, false},
		{"512MB", 512 * 1024 * 1024, false},
		{"2.5GB", 2*1024*1024*1024 + 512*1024*1024, false},
		{"16MB", 16 * 1024 * 1024, false},
		{"32MB", 32 * 1024 * 1024, false},
		{"512KB", 512 * 1024, false},
		{"1.5GB", int64(1.5 * 1024 * 1024 * 1024), false},
		{"invalid", 0, true},
		{"512XY", 0, true},
	}

	for _, tt := range tests {
		result, err := ParseSize(tt.input)
		if tt.hasError {
			if err == nil {
				t.Errorf("ParseSize(%q) expected error, got none", tt.input)
			}
		} else {
			if err != nil {
				t.Errorf("ParseSize(%q) unexpected error: %v", tt.input, err)
			}
			if result != tt.expected {
				t.Errorf("ParseSize(%q) = %d, want %d", tt.input, result, tt.expected)
			}
		}
	}
}

// TestParseSizeAcceptsStrictDecimalUnits covers the "Binary units and
// fractions" scenario: exact byte values for mixed-unit, fractional,
// unitless, whitespace-padded, and truncating inputs, plus empty or
// whitespace-only input yielding zero.
func TestParseSizeAcceptsStrictDecimalUnits(t *testing.T) {
	cases := []struct {
		input string
		want  int64
	}{
		{"512MB", 536870912},
		{"2.5GB", 2684354560},
		{"512", 512},
		{" .5 kb ", 512},
		{"1.9B", 1},
		{"", 0},
		{"   ", 0},
	}
	for _, c := range cases {
		got, err := ParseSize(c.input)
		if err != nil {
			t.Errorf("ParseSize(%q) unexpected error: %v", c.input, err)
			continue
		}
		if got != c.want {
			t.Errorf("ParseSize(%q) = %d, want %d", c.input, got, c.want)
		}
	}
}

// TestParseSizeRejectsMalformedLimits covers the "Invalid size"
// scenario: inputs that must fail without silently deleting
// characters (dropping the sign, exponent, separator, or extra
// whitespace instead of erroring) or substituting a different limit.
func TestParseSizeRejectsMalformedLimits(t *testing.T) {
	inputs := []string{
		"invalid", "512XY", "-1GB", "+1GB", "1/2GB", "1,000MB",
		"1e3B", "1 2GB", "NaN", "Inf",
	}
	for _, in := range inputs {
		if _, err := ParseSize(in); err == nil {
			t.Errorf("ParseSize(%q): expected an error, got none", in)
		}
	}
}

// TestParseSizeChecksExactByteOverflow covers the "Exact range
// boundary" scenario: only the exact MaxInt64-byte boundary succeeds;
// one byte over, a fractional byte over, and a representable-shaped
// but numerically overflowing input (8388608TB == 2^63 bytes) must all
// fail before any conversion to int64.
func TestParseSizeChecksExactByteOverflow(t *testing.T) {
	got, err := ParseSize("9223372036854775807B")
	if err != nil {
		t.Fatalf("ParseSize(MaxInt64 B): unexpected error: %v", err)
	}
	if got != math.MaxInt64 {
		t.Errorf("ParseSize(MaxInt64 B) = %d, want %d", got, int64(math.MaxInt64))
	}

	overflowing := []string{
		"9223372036854775808B",
		"9223372036854775807.1B",
		"8388608TB",
	}
	for _, in := range overflowing {
		if _, err := ParseSize(in); err == nil {
			t.Errorf("ParseSize(%q): expected an overflow error, got none", in)
		}
	}
}

// TestParseSize_UnitsAreNotSubstrings guards the exact-match regex
// itself: a unit string like "XY" that happens to be letters must
// still be rejected as unknown rather than quietly matched to some
// known unit's prefix.
func TestParseSize_UnitsAreNotSubstrings(t *testing.T) {
	_, err := ParseSize("512XY")
	if err == nil || !strings.Contains(err.Error(), "XY") {
		t.Errorf("ParseSize(%q): expected an error naming the unknown unit, got %v", "512XY", err)
	}
}
