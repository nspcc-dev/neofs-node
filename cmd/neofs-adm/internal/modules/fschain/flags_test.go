package fschain

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"github.com/stretchr/testify/require"
)

// TestOneRequiredFlagsAreMutuallyExclusive checks that flag groups where
// exactly one flag must be set reject both a missing and a doubled choice.
func TestOneRequiredFlagsAreMutuallyExclusive(t *testing.T) {
	for _, tc := range []struct {
		cmd   *cobra.Command
		flags map[string]string // flag -> value
	}{
		{cmd: refillGasCmd, flags: map[string]string{
			walletAddressFlag: "NfgHwwTi3wHAS8aFAN243C5vGbkYDpqLHP",
			storageWalletFlag: "wallet.json",
		}},
		{cmd: verifiedNodesDomainSetAccessListCmd, flags: map[string]string{
			neoAddressesFlag: "NfgHwwTi3wHAS8aFAN243C5vGbkYDpqLHP",
			publicKeysFlag:   "02b3622bf4017bdfe317c58aed5f4c753f206b7db896046fa7d774bbc4bf7f8dc2",
		}},
	} {
		t.Run(tc.cmd.Name(), func(t *testing.T) {
			cmd := tc.cmd
			validate := func(names ...string) error {
				t.Cleanup(func() { resetFlags(cmd) })
				var args []string
				for _, n := range names {
					args = append(args, "--"+n+"="+tc.flags[n])
				}
				require.NoError(t, cmd.ParseFlags(args))
				return cmd.ValidateFlagGroups()
			}

			require.ErrorContains(t, validate(), "at least one of the flags in the group")
			resetFlags(cmd)
			for a := range tc.flags {
				require.NoError(t, validate(a), a)
				resetFlags(cmd)
				for b := range tc.flags {
					if a != b {
						require.ErrorContains(t, validate(a, b), "none of the others can be", a+" + "+b)
						resetFlags(cmd)
					}
				}
			}
		})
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
