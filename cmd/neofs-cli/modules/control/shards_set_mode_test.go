package control

import (
	"testing"

	"github.com/mr-tron/base58"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestGetShardIDList(t *testing.T) {
	newCmd := func(t *testing.T, args ...string) *cobra.Command {
		t.Helper()
		cmd := &cobra.Command{}
		cmd.Flags().StringSlice(shardIDFlag, nil, "")
		cmd.Flags().Bool(shardAllFlag, false, "")
		require.NoError(t, cmd.Flags().Parse(args))
		return cmd
	}

	t.Run("empty id without all", func(t *testing.T) {
		cmd := newCmd(t, "--"+shardIDFlag, "")
		_, err := getShardIDList(cmd)
		require.ErrorContains(t, err, "either --id or --all flag must be provided")
	})

	t.Run("empty id with all=false", func(t *testing.T) {
		cmd := newCmd(t, "--"+shardIDFlag, "", "--"+shardAllFlag+"=false")
		_, err := getShardIDList(cmd)
		require.ErrorContains(t, err, "either --id or --all flag must be provided")
	})

	t.Run("unset id without all", func(t *testing.T) {
		cmd := newCmd(t)
		_, err := getShardIDList(cmd)
		require.ErrorContains(t, err, "either --id or --all flag must be provided")
	})

	t.Run("all flag returns nil slice", func(t *testing.T) {
		cmd := newCmd(t, "--"+shardAllFlag)
		res, err := getShardIDList(cmd)
		require.NoError(t, err)
		require.Nil(t, res)
	})

	t.Run("valid id", func(t *testing.T) {
		want := []byte("shard-1")
		cmd := newCmd(t, "--"+shardIDFlag, base58.Encode(want))
		res, err := getShardIDList(cmd)
		require.NoError(t, err)
		require.Equal(t, [][]byte{want}, res)
	})
}
