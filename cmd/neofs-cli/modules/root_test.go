package cmd

import (
	"io"
	"testing"

	"github.com/nspcc-dev/neofs-node/cmd/internal/cmdflags/cmdflagstest"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/stretchr/testify/require"
)

func TestRequiredSliceFlagsEmpty(t *testing.T) {
	cnr := cidtest.ID().String()

	tests := []struct {
		name string
		args []string
		flag string
	}{
		{
			name: "object lock empty oid",
			args: []string{"object", "lock", "--cid", cnr, "--oid", "", "--lifetime", "100", "-r", "127.0.0.1:1", "-w", "/nonexistent"},
			flag: "oid",
		},
		{
			name: "object delete empty oid",
			args: []string{"object", "delete", "--cid", cnr, "--oid", "", "-r", "127.0.0.1:1", "-w", "/nonexistent"},
			flag: "oid",
		},
		{
			name: "control drop-objects empty objects",
			args: []string{"control", "drop-objects", "--objects", "", "--endpoint", "127.0.0.1:1", "-w", "/nonexistent"},
			flag: "objects",
		},
		{
			name: "control shards set-mode empty id",
			args: []string{"control", "shards", "set-mode", "--id", "", "--mode", "read-only", "--endpoint", "127.0.0.1:1", "-w", "/nonexistent"},
			flag: "id",
		},
		{
			name: "control shards flush-cache empty id",
			args: []string{"control", "shards", "flush-cache", "--id", "", "--endpoint", "127.0.0.1:1", "-w", "/nonexistent"},
			flag: "id",
		},
		{
			name: "control shards evacuate empty id",
			args: []string{"control", "shards", "evacuate", "--id", "", "--endpoint", "127.0.0.1:1", "-w", "/nonexistent"},
			flag: "id",
		},
		{
			name: "session create-v2 empty context",
			args: []string{
				"session", "create-v2",
				"--wallet", "/nonexistent",
				"--out", "/nonexistent/token.json",
				"--rpc-endpoint", "127.0.0.1:1",
				"--lifetime", "100",
				"--subject", "NbUgTSFvPmsRxmGeWpuuGeJUoRoi6PErcM",
				"--context", "",
			},
			flag: "context",
		},
		{
			name: "session create-v2 repeated empty context",
			args: []string{
				"session", "create-v2",
				"--wallet", "/nonexistent",
				"--out", "/nonexistent/token.json",
				"--rpc-endpoint", "127.0.0.1:1",
				"--lifetime", "100",
				"--subject", "NbUgTSFvPmsRxmGeWpuuGeJUoRoi6PErcM",
				"--context", "",
				"--context", "",
			},
			flag: "context",
		},
		{
			name: "session create-v2 empty subject",
			args: []string{
				"session", "create-v2",
				"--wallet", "/nonexistent",
				"--out", "/nonexistent/token.json",
				"--rpc-endpoint", "127.0.0.1:1",
				"--lifetime", "100",
				"--subject", "",
				"--context", "0:CONTAINERPUT",
			},
			flag: "subject",
		},
		{
			name: "session create-v2 repeated empty subject",
			args: []string{
				"session", "create-v2",
				"--wallet", "/nonexistent",
				"--out", "/nonexistent/token.json",
				"--rpc-endpoint", "127.0.0.1:1",
				"--lifetime", "100",
				"--subject", "",
				"--subject", "",
				"--context", "0:CONTAINERPUT",
			},
			flag: "subject",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(func() {
				cmdflagstest.ResetFlags(rootCmd)
				rootCmd.SetArgs(nil)
			})
			rootCmd.SetOut(io.Discard)
			rootCmd.SetErr(io.Discard)
			rootCmd.SetArgs(tc.args)

			err := rootCmd.Execute()
			require.ErrorContains(t, err, "flag --"+tc.flag+" must not be empty")
		})
	}
}

func TestObjectDeleteBinaryMode(t *testing.T) {
	cnr := cidtest.ID().String()

	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "binary with empty oid reaches file check",
			args:    []string{"object", "delete", "--binary", "--oid", "", "-r", "127.0.0.1:1", "-w", "/nonexistent"},
			wantErr: `required flag "file" not set`,
		},
		{
			name:    "binary without cid or oid reads file",
			args:    []string{"object", "delete", "--binary", "--file", "/nonexistent/object.bin", "-r", "127.0.0.1:1", "-w", "/nonexistent"},
			wantErr: "unable to read given file",
		},
		{
			name:    "missing oid without binary rejected by flag group",
			args:    []string{"object", "delete", "--cid", cnr, "-r", "127.0.0.1:1", "-w", "/nonexistent"},
			wantErr: "at least one of the flags in the group [oid binary] is required",
		},
		{
			name:    "explicit binary=false still rejects empty oid",
			args:    []string{"object", "delete", "--binary=false", "--cid", cnr, "--oid", "", "-r", "127.0.0.1:1", "-w", "/nonexistent"},
			wantErr: "provide at least one object via oid flag",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(func() {
				cmdflagstest.ResetFlags(rootCmd)
				rootCmd.SetArgs(nil)
			})
			rootCmd.SetOut(io.Discard)
			rootCmd.SetErr(io.Discard)
			rootCmd.SetArgs(tc.args)

			err := rootCmd.Execute()
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}
