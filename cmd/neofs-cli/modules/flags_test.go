package cmd

import (
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
)

// TestOneRequiredFlagsAreMutuallyExclusive checks that flag groups where
// exactly one flag must be set reject both a missing and a doubled choice.
func TestOneRequiredFlagsAreMutuallyExclusive(t *testing.T) {
	for _, tc := range []struct {
		cmd   string
		flags map[string]string // flag -> value
		other []string          // flags required by other groups
	}{
		{cmd: "control shards set-mode", flags: map[string]string{"id": "1", "all": "true"}},
		{cmd: "control shards flush-cache", flags: map[string]string{"id": "1", "all": "true"}},
		{cmd: "control shards evacuate", flags: map[string]string{"id": "1", "all": "true"}},
		{cmd: "bearer create", flags: map[string]string{"expire-at": "5", "lifetime": "3"}},
		{cmd: "session create", flags: map[string]string{"expire-at": "5", "lifetime": "3"}},
		{cmd: "session create-v2", flags: map[string]string{"expire-at": "5", "lifetime": "3"}, other: []string{"--subject-nns=alice"}},
		{cmd: "object lock", flags: map[string]string{"expire-at": "5", "lifetime": "3", "expire-at-time": "2030-01-01T00:00:00Z"}},
	} {
		t.Run(tc.cmd, func(t *testing.T) {
			cmd, _, err := rootCmd.Find(strings.Fields(tc.cmd))
			require.NoError(t, err)
			testFlagGroup(t, cmd, tc.flags, tc.other)
		})
	}
}

func testFlagGroup(t *testing.T, cmd *cobra.Command, flags map[string]string, other []string) {
	validate := func(names ...string) error {
		t.Cleanup(func() { resetFlags(cmd) })
		args := append([]string(nil), other...)
		for _, n := range names {
			args = append(args, "--"+n+"="+flags[n])
		}
		require.NoError(t, cmd.ParseFlags(args))
		return cmd.ValidateFlagGroups()
	}

	require.ErrorContains(t, validate(), "at least one of the flags in the group")
	resetFlags(cmd)
	for a := range flags {
		require.NoError(t, validate(a), a)
		resetFlags(cmd)
		for b := range flags {
			if a != b {
				require.ErrorContains(t, validate(a, b), "none of the others can be", a+" + "+b)
				resetFlags(cmd)
			}
		}
	}
}

func resetFlags(cmd *cobra.Command) {
	cmd.Flags().Visit(func(f *pflag.Flag) {
		if sv, ok := f.Value.(pflag.SliceValue); ok {
			_ = sv.Replace(nil)
		} else {
			_ = f.Value.Set(f.DefValue)
		}
		f.Changed = false
	})
}
