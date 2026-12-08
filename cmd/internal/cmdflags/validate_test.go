package cmdflags_test

import (
	"io"
	"testing"

	"github.com/nspcc-dev/neofs-node/cmd/internal/cmdflags"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

type customSliceValue struct {
	vals []string
}

func (c *customSliceValue) String() string { return "" }
func (c *customSliceValue) Type() string   { return "customSlice" }
func (c *customSliceValue) Set(v string) error {
	if v != "" {
		c.vals = append(c.vals, v)
	}
	return nil
}
func (c *customSliceValue) Append(v string) error    { c.vals = append(c.vals, v); return nil }
func (c *customSliceValue) Replace(v []string) error { c.vals = v; return nil }
func (c *customSliceValue) GetSlice() []string       { return c.vals }

func TestValidateRequiredSliceFlags(t *testing.T) {
	t.Run("required StringSlice", func(t *testing.T) {
		newCmd := func() *cobra.Command {
			cmd := &cobra.Command{Use: "test"}
			cmd.Flags().StringSlice("f", nil, "")
			require.NoError(t, cmd.MarkFlagRequired("f"))
			return cmd
		}

		cmd := newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--f", ""}))
		require.ErrorContains(t, cmdflags.ValidateRequiredSliceFlags(cmd), "flag --f must not be empty")

		cmd = newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--f", ","}))
		require.ErrorContains(t, cmdflags.ValidateRequiredSliceFlags(cmd), "flag --f must not be empty")

		cmd = newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--f", "a"}))
		require.NoError(t, cmdflags.ValidateRequiredSliceFlags(cmd))
	})

	t.Run("required StringArray", func(t *testing.T) {
		newCmd := func() *cobra.Command {
			cmd := &cobra.Command{Use: "test"}
			cmd.Flags().StringArray("f", nil, "")
			require.NoError(t, cmd.MarkFlagRequired("f"))
			return cmd
		}

		cmd := newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--f", ""}))
		require.ErrorContains(t, cmdflags.ValidateRequiredSliceFlags(cmd), "flag --f must not be empty")

		cmd = newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--f", "", "--f", ""}))
		require.ErrorContains(t, cmdflags.ValidateRequiredSliceFlags(cmd), "flag --f must not be empty")

		cmd = newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--f", "", "--f", "a"}))
		require.NoError(t, cmdflags.ValidateRequiredSliceFlags(cmd))

		cmd = newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--f", "a"}))
		require.NoError(t, cmdflags.ValidateRequiredSliceFlags(cmd))
	})

	t.Run("required custom SliceValue", func(t *testing.T) {
		newCmd := func() *cobra.Command {
			cmd := &cobra.Command{Use: "test"}
			cmd.Flags().Var(&customSliceValue{}, "f", "")
			require.NoError(t, cmd.MarkFlagRequired("f"))
			return cmd
		}

		cmd := newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--f", ""}))
		require.ErrorContains(t, cmdflags.ValidateRequiredSliceFlags(cmd), "flag --f must not be empty")

		cmd = newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--f", "a"}))
		require.NoError(t, cmdflags.ValidateRequiredSliceFlags(cmd))
	})

	t.Run("MarkFlagsOneRequired with non-slice sibling", func(t *testing.T) {
		newCmd := func() *cobra.Command {
			cmd := &cobra.Command{Use: "test"}
			cmd.Flags().StringSlice("id", nil, "")
			cmd.Flags().Bool("all", false, "")
			cmd.MarkFlagsOneRequired("id", "all")
			return cmd
		}

		cmd := newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--id", ""}))
		require.ErrorContains(t, cmdflags.ValidateRequiredSliceFlags(cmd), "flag --id must not be empty")

		cmd = newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--all"}))
		require.NoError(t, cmdflags.ValidateRequiredSliceFlags(cmd))

		cmd = newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--id", "", "--all"}))
		require.NoError(t, cmdflags.ValidateRequiredSliceFlags(cmd))

		cmd = newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--id", "a"}))
		require.NoError(t, cmdflags.ValidateRequiredSliceFlags(cmd))
	})

	t.Run("MarkFlagsOneRequired with slice siblings", func(t *testing.T) {
		newCmd := func() *cobra.Command {
			cmd := &cobra.Command{Use: "test"}
			cmd.Flags().StringArray("a", nil, "")
			cmd.Flags().StringArray("b", nil, "")
			cmd.MarkFlagsOneRequired("a", "b")
			return cmd
		}

		cmd := newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--a", "", "--b", ""}))
		require.ErrorContains(t, cmdflags.ValidateRequiredSliceFlags(cmd), "flag --a must not be empty")

		cmd = newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--a", "", "--a", ""}))
		require.ErrorContains(t, cmdflags.ValidateRequiredSliceFlags(cmd), "flag --a must not be empty")

		cmd = newCmd()
		require.NoError(t, cmd.Flags().Parse([]string{"--a", "", "--b", "x"}))
		require.NoError(t, cmdflags.ValidateRequiredSliceFlags(cmd))
	})

	t.Run("optional slice flag allows empty", func(t *testing.T) {
		cmd := &cobra.Command{Use: "test"}
		cmd.Flags().StringSlice("opt-slice", nil, "")
		cmd.Flags().StringArray("opt-array", nil, "")
		require.NoError(t, cmd.Flags().Parse([]string{"--opt-slice", "", "--opt-array", ""}))
		require.NoError(t, cmdflags.ValidateRequiredSliceFlags(cmd))
	})
}

func TestWrapRequiredSliceFlags(t *testing.T) {
	newTree := func(ran *bool) *cobra.Command {
		root := &cobra.Command{Use: "root", SilenceErrors: true, SilenceUsage: true}
		root.SetOut(io.Discard)
		root.SetErr(io.Discard)

		sub := &cobra.Command{
			Use: "sub",
			RunE: func(_ *cobra.Command, _ []string) error {
				*ran = true
				return nil
			},
		}
		sub.Flags().StringSlice("ids", nil, "")
		require.NoError(t, sub.MarkFlagRequired("ids"))

		root.AddCommand(sub)
		cmdflags.WrapRequiredSliceFlags(root)
		return root
	}

	t.Run("rejects empty before RunE", func(t *testing.T) {
		var ran bool
		root := newTree(&ran)
		root.SetArgs([]string{"sub", "--ids", ""})

		err := root.Execute()
		require.ErrorContains(t, err, "flag --ids must not be empty")
		require.False(t, ran)
	})

	t.Run("runs RunE when non-empty", func(t *testing.T) {
		var ran bool
		root := newTree(&ran)
		root.SetArgs([]string{"sub", "--ids", "x"})

		require.NoError(t, root.Execute())
		require.True(t, ran)
	})
}
