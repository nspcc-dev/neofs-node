package main

import (
	"io"
	"testing"

	"github.com/nspcc-dev/neofs-node/cmd/internal/cmdflags/cmdflagstest"
	"github.com/stretchr/testify/require"
)

func TestRequiredSliceFlagsEmpty(t *testing.T) {
	tests := []struct {
		name string
		args []string
	}{
		{
			name: "fstree remove empty addresses",
			args: []string{"fstree", "remove", "--path", "/nonexistent", "--addresses", ""},
		},
		{
			name: "meta remove empty addresses",
			args: []string{"meta", "remove", "--path", "/nonexistent", "--addresses", ""},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(func() {
				cmdflagstest.ResetFlags(command)
				command.SetArgs(nil)
			})
			command.SetOut(io.Discard)
			command.SetErr(io.Discard)
			command.SetArgs(tc.args)

			err := command.Execute()
			require.ErrorContains(t, err, "flag --addresses must not be empty")
		})
	}
}
