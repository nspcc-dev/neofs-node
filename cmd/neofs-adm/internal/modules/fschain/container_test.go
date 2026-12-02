package fschain

import (
	"testing"

	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestGetCIDs(t *testing.T) {
	newCmd := func(t *testing.T, args ...string) *cobra.Command {
		t.Helper()
		cmd := &cobra.Command{}
		cmd.Flags().StringSlice(containerIDsFlag, nil, "")
		require.NoError(t, cmd.Flags().Parse(args))
		return cmd
	}

	t.Run("empty cid", func(t *testing.T) {
		cmd := newCmd(t, "--"+containerIDsFlag, "")
		_, err := getCIDs(cmd)
		require.ErrorContains(t, err, "flag --cid must not be empty")
	})

	t.Run("unset cid", func(t *testing.T) {
		cmd := newCmd(t)
		_, err := getCIDs(cmd)
		require.ErrorContains(t, err, "flag --cid must not be empty")
	})

	t.Run("valid cid", func(t *testing.T) {
		id := cidtest.ID()
		cmd := newCmd(t, "--"+containerIDsFlag, id.String())
		res, err := getCIDs(cmd)
		require.NoError(t, err)
		require.Equal(t, map[cid.ID]struct{}{id: {}}, res)
	})
}
