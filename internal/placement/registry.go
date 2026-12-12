package placement

import (
	"fmt"
	"sort"
	"strings"

	"github.com/zzenonn/zstore/internal/errors"
)

// strategies is the explicit registry of placement algorithms: one entry
// per Placer implementation, each a constructor for a fresh, unregistered
// instance. Adding a placer is one line here; there is no init()
// self-registration, so the full set of available strategies is always
// visible in this one place.
var strategies = map[string]func() Placer{
	RoundRobinStrategy: func() Placer { return NewRoundRobinPlacer() },
}

// New returns a fresh instance of the named placement strategy, with no
// buckets registered. An unknown name - including the empty string -
// wraps errors.ErrUnknownPlacementStrategy, naming it and listing the
// valid strategies from Strategies().
func New(name string) (Placer, error) {
	ctor, ok := strategies[name]
	if !ok {
		return nil, fmt.Errorf("%w: %q (valid strategies: %s)", errors.ErrUnknownPlacementStrategy, name, strings.Join(Strategies(), ", "))
	}
	return ctor(), nil
}

// RegisterStrategyForTest adds name to the strategy registry, returning a
// cleanup function that removes it again. It exists only so tests outside
// this package (for example, the service-layer "an object stays readable
// after the configured strategy changes" test) can exercise a second
// strategy without this package needing to ship one.
func RegisterStrategyForTest(name string, ctor func() Placer) func() {
	strategies[name] = ctor
	return func() { delete(strategies, name) }
}

// Strategies returns the names of every registered placement strategy,
// sorted.
func Strategies() []string {
	names := make([]string, 0, len(strategies))
	for name := range strategies {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
