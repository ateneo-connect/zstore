// Package config provides size parsing utilities for CLI flags.
package config

import (
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strings"
)

// sizePattern matches a whole-string unsigned decimal - digits with at
// most one decimal point, including a trailing ("1.") or leading
// (".5") empty side - followed by optional whitespace and a unit made
// only of letters. It intentionally has no sign, exponent, digit
// separator, or internal-whitespace allowance: ParseSize rejects
// anything those would require (see the package's size tests for the
// exact malformed-input list this is meant to catch).
var sizePattern = regexp.MustCompile(`^(\d+\.\d*|\.\d+|\d+)[ \t]*([A-Za-z]*)$`)

// sizeUnitMultipliers maps a (case-folded) unit suffix to its value in
// bytes, using binary (1024-based) units throughout.
var sizeUnitMultipliers = map[string]int64{
	"":   1,
	"B":  1,
	"K":  1024,
	"KB": 1024,
	"M":  1024 * 1024,
	"MB": 1024 * 1024,
	"G":  1024 * 1024 * 1024,
	"GB": 1024 * 1024 * 1024,
	"T":  1024 * 1024 * 1024 * 1024,
	"TB": 1024 * 1024 * 1024 * 1024,
}

// ParseSize parses a human-readable size string (e.g. "512MB", "1GB",
// "1024KB") into bytes. Supported units: B, KB/K, MB/M, GB/G, TB/T
// (case-insensitive), using powers of 1024.
//
// Surrounding whitespace is trimmed first; empty trimmed input is 0.
// The number and unit are otherwise matched as one whole string -
// signs, exponents, digit separators, and any other stray characters
// make the whole input invalid rather than being silently dropped. The
// decimal value is converted with exact (math/big) integer arithmetic,
// not float64, so a value's exact relationship to MaxInt64 bytes is
// never blurred by floating-point rounding: any input whose
// mathematical byte value exceeds MaxInt64 fails before conversion,
// and only a representable value is truncated toward zero.
func ParseSize(s string) (int64, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return 0, nil
	}

	m := sizePattern.FindStringSubmatch(trimmed)
	if m == nil {
		return 0, fmt.Errorf("invalid size format: %q", s)
	}
	numStr, unitStr := m[1], strings.ToUpper(m[2])

	multiplier, ok := sizeUnitMultipliers[unitStr]
	if !ok {
		return 0, fmt.Errorf("unknown size unit: %q", m[2])
	}

	intPart, fracPart, _ := strings.Cut(numStr, ".")
	numerator, ok := new(big.Int).SetString(intPart+fracPart, 10)
	if !ok {
		return 0, fmt.Errorf("invalid size value: %q", s)
	}

	// value = numerator / 10^fracLen * multiplier bytes, computed as an
	// exact integer ratio rather than a float: compare the product
	// against MaxInt64*scale before dividing, so the comparison is
	// exact at the boundary instead of being decided by a rounded
	// intermediate value.
	fracLen := len(fracPart)
	scale := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(fracLen)), nil)
	product := new(big.Int).Mul(numerator, big.NewInt(multiplier))
	limit := new(big.Int).Mul(big.NewInt(math.MaxInt64), scale)
	if product.Cmp(limit) > 0 {
		return 0, fmt.Errorf("size %q exceeds the maximum representable byte value (%d)", s, int64(math.MaxInt64))
	}

	return new(big.Int).Div(product, scale).Int64(), nil
}
