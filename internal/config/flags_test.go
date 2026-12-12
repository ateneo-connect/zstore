package config

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

// newFlagsTestCommand builds a *cobra.Command carrying exactly the root
// persistent flags cmd/main.go's setupFlags registers, so this test
// exercises the same flag-to-config-key bindings the CLI relies on.
func newFlagsTestCommand(t *testing.T) *cobra.Command {
	t.Helper()
	cmd := &cobra.Command{Use: "zstore"}
	cmd.PersistentFlags().String("log-level", "info", "")
	cmd.PersistentFlags().String("dynamodb-table", "default-table", "")
	cmd.PersistentFlags().String("placement-strategy", "round_robin", "")
	return cmd
}

// TestRemainingFlagsReachConfig checks that every flag still registered
// on the root command (log-level, dynamodb-table, placement-strategy) is
// bound to the exact underscored config key LoadConfig reads - not
// viper.BindPFlags' default (and wrong) hyphenated key, which earlier
// silently dropped every one of these flags (§4.3 of the review).
func TestRemainingFlagsReachConfig(t *testing.T) {
	cases := []struct {
		flag      string
		value     string
		configKey string
	}{
		{"log-level", "debug", "log_level"},
		{"dynamodb-table", "my-table", "dynamodb_table"},
		{"placement-strategy", "custom-strategy", "placement_strategy"},
	}

	for _, tc := range cases {
		t.Run(tc.flag, func(t *testing.T) {
			viper.Reset()
			cmd := newFlagsTestCommand(t)
			if err := cmd.PersistentFlags().Set(tc.flag, tc.value); err != nil {
				t.Fatalf("set --%s: %v", tc.flag, err)
			}

			if err := setupViper("", cmd); err != nil {
				t.Fatalf("setupViper: %v", err)
			}

			if got := viper.GetString(tc.configKey); got != tc.value {
				t.Errorf("--%s=%s: viper key %q = %q, want %q", tc.flag, tc.value, tc.configKey, got, tc.value)
			}
		})
	}
}
