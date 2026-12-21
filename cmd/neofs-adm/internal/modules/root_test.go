package modules

import (
	"bytes"
	"io"
	"testing"

	"github.com/nspcc-dev/neofs-node/cmd/internal/cmdflags/cmdflagstest"
	"github.com/stretchr/testify/require"
)

func TestRequiredSliceFlags(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		wantErr string
	}{
		{
			name:    "dump-containers omitted cid",
			args:    []string{"fschain", "dump-containers", "-r", "http://127.0.0.1:1", "--dump", "/nonexistent/dump.json"},
			wantErr: `required flag(s) "cid" not set`,
		},
		{
			name:    "dump-containers empty cid",
			args:    []string{"fschain", "dump-containers", "-r", "http://127.0.0.1:1", "--dump", "/nonexistent/dump.json", "--cid", ""},
			wantErr: "flag --cid must not be empty",
		},
		{
			name:    "restore-containers omitted cid",
			args:    []string{"fschain", "restore-containers", "-r", "http://127.0.0.1:1", "--alphabet-wallets", "/nonexistent", "--dump", "/nonexistent/dump.json"},
			wantErr: `required flag(s) "cid" not set`,
		},
		{
			name:    "restore-containers empty cid",
			args:    []string{"fschain", "restore-containers", "-r", "http://127.0.0.1:1", "--alphabet-wallets", "/nonexistent", "--dump", "/nonexistent/dump.json", "--cid", ""},
			wantErr: "flag --cid must not be empty",
		},
		{
			name:    "restore-containers malformed cid fails before wallet init",
			args:    []string{"fschain", "restore-containers", "-r", "http://127.0.0.1:1", "--alphabet-wallets", "/nonexistent", "--dump", "/nonexistent/dump.json", "--cid", "not-a-cid"},
			wantErr: "can't parse CID not-a-cid",
		},
		{
			name: "verified-nodes-domain set-access-list empty neo-addresses",
			args: []string{
				"fschain", "verified-nodes-domain", "set-access-list",
				"-w", "/nonexistent",
				"-r", "http://127.0.0.1:1",
				"-d", "nodes.example.neofs",
				"--neo-addresses", "",
			},
			wantErr: "flag --neo-addresses must not be empty",
		},
		{
			name: "verified-nodes-domain set-access-list empty public-keys",
			args: []string{
				"fschain", "verified-nodes-domain", "set-access-list",
				"-w", "/nonexistent",
				"-r", "http://127.0.0.1:1",
				"-d", "nodes.example.neofs",
				"--public-keys", "",
			},
			wantErr: "flag --public-keys must not be empty",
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

func TestNoConfigSubcommand(t *testing.T) {
	for _, cmd := range rootCmd.Commands() {
		require.NotEqual(t, "config", cmd.Name())
	}
}

func TestUpdateContractsRequiresContractsFlag(t *testing.T) {
	t.Cleanup(func() {
		cmdflagstest.ResetFlags(rootCmd)
		rootCmd.SetArgs(nil)
	})
	var out bytes.Buffer
	rootCmd.SetOut(&out)
	rootCmd.SetErr(io.Discard)
	rootCmd.SetArgs([]string{
		"fschain", "update-contracts",
		"-r", "http://127.0.0.1:1",
		"--alphabet-wallets", "/nonexistent",
	})

	err := rootCmd.Execute()
	require.ErrorContains(t, err, `required flag(s) "contracts" not set`)
	require.Contains(t, out.String(), `Command "update-contracts" is deprecated, use 'deploy --update' instead.`)
}
