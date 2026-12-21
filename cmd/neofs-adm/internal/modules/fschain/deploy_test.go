package fschain

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/encoding/address"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"
	"github.com/nspcc-dev/neofs-contract/rpc/nns"
	"github.com/stretchr/testify/require"
)

type stubNNSInvoker struct {
	nns.Invoker
	records map[string]util.Uint160
	calls   []string
}

func (s *stubNNSInvoker) Call(_ util.Uint160, operation string, params ...any) (*result.Invoke, error) {
	if operation == "resolve" && len(params) == 2 {
		domain, _ := params[0].(string)
		s.calls = append(s.calls, domain)
		if h, ok := s.records[domain]; ok {
			return &result.Invoke{
				State: vmstate.Halt.String(),
				Stack: []stackitem.Item{
					stackitem.NewArray([]stackitem.Item{
						stackitem.NewByteArray([]byte(address.Uint160ToString(h))),
					}),
				},
			}, nil
		}
		return &result.Invoke{
			State:          vmstate.Fault.String(),
			FaultException: "token not found",
		}, nil
	}
	return &result.Invoke{State: vmstate.Fault.String(), FaultException: "unexpected call"}, nil
}

func TestProbeContractName(t *testing.T) {
	t.Run("prefixed NEF", func(t *testing.T) {
		for _, tc := range []struct {
			file string
			want string
		}{
			{file: "netmap_contract.nef", want: "netmap"},
			{file: "nns_contract.nef", want: "nns"},
			{file: "NNS_contract.nef", want: "NNS"},
			{file: "alphabet0_contract.nef", want: "alphabet0"},
			{file: "alphabet12_contract.nef", want: "alphabet12"},
		} {
			t.Run(tc.file, func(t *testing.T) {
				dir := t.TempDir()
				require.NoError(t, os.WriteFile(filepath.Join(dir, tc.file), nil, 0o600))

				got, err := probeContractName(dir)
				require.NoError(t, err)
				require.Equal(t, tc.want, got)
			})
		}
	})

	t.Run("plain contract.nef uses directory name", func(t *testing.T) {
		for _, dirName := range []string{"netmap", "nns", "NNS", "alphabet0"} {
			t.Run(dirName, func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), dirName)
				require.NoError(t, os.MkdirAll(dir, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(dir, "contract.nef"), nil, 0o600))

				got, err := probeContractName(dir)
				require.NoError(t, err)
				require.Equal(t, dirName, got)
			})
		}
	})

	t.Run("plain contract.nef with dot path", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "nns")
		require.NoError(t, os.MkdirAll(dir, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "contract.nef"), nil, 0o600))

		t.Chdir(dir)

		got, err := probeContractName(".")
		require.NoError(t, err)
		require.Equal(t, "nns", got)
	})

	t.Run("errors", func(t *testing.T) {
		t.Run("no NEF files", func(t *testing.T) {
			_, err := probeContractName(t.TempDir())
			require.ErrorContains(t, err, "can't find any NEF files")
		})

		t.Run("empty prefix", func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "_contract.nef"), nil, 0o600))

			_, err := probeContractName(dir)
			require.ErrorContains(t, err, "empty contract name")
		})

		t.Run("multiple prefixed NEF files", func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "alphabet0_contract.nef"), nil, 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "alphabet1_contract.nef"), nil, 0o600))

			_, err := probeContractName(dir)
			require.ErrorContains(t, err, "multiple NEF files")
		})

		t.Run("prefixed and plain NEF files together", func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.WriteFile(filepath.Join(dir, "alphabet0_contract.nef"), nil, 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(dir, "contract.nef"), nil, 0o600))

			_, err := probeContractName(dir)
			require.ErrorContains(t, err, "multiple NEF files")
		})

		t.Run("subdirectory named contract.nef is ignored", func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.Mkdir(filepath.Join(dir, "contract.nef"), 0o700))

			_, err := probeContractName(dir)
			require.ErrorContains(t, err, "can't find any NEF files")
		})
	})
}

func TestReadContractWithProbedName(t *testing.T) {
	tests := []struct {
		name         string
		dirName      string
		nefFile      string
		manifestFile string
		wantName     string
	}{
		{
			name:         "legacy prefixed NEF and config.json",
			dirName:      "any",
			nefFile:      "alphabet0_contract.nef",
			manifestFile: "config.json",
			wantName:     "alphabet0",
		},
		{
			name:         "prefixed NEF and manifest.json",
			dirName:      "alphabet",
			nefFile:      "alphabet1_contract.nef",
			manifestFile: "manifest.json",
			wantName:     "alphabet1",
		},
		{
			name:         "plain contract.nef and manifest.json",
			dirName:      "nns",
			nefFile:      "contract.nef",
			manifestFile: "manifest.json",
			wantName:     "nns",
		},
		{
			name:         "plain contract.nef and config.json",
			dirName:      "alphabet2",
			nefFile:      "contract.nef",
			manifestFile: "config.json",
			wantName:     "alphabet2",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), tc.dirName)
			require.NoError(t, os.MkdirAll(dir, 0o700))

			rawNEF, rawManifest := makeTestContractFiles(t, tc.wantName)
			require.NoError(t, os.WriteFile(filepath.Join(dir, tc.nefFile), rawNEF, 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(dir, tc.manifestFile), rawManifest, 0o600))

			ctrName, err := probeContractName(dir)
			require.NoError(t, err)
			require.Equal(t, tc.wantName, ctrName)

			cs, err := readContract(dir, ctrName)
			require.NoError(t, err)
			require.Equal(t, tc.wantName, cs.Manifest.Name)
		})
	}
}

func TestResolveUpdateContractHash(t *testing.T) {
	nnsHash := util.Uint160{1}
	alpha0Hash := util.Uint160{2}
	netmapHash := util.Uint160{3}
	customNNSHash := util.Uint160{4}
	customAlphaHash := util.Uint160{5}

	inv := &stubNNSInvoker{
		records: map[string]util.Uint160{
			"alphabet0.neofs": alpha0Hash,
			"netmap.neofs":    netmapHash,
			"nns.custom":      customNNSHash,
			"alphabet.custom": customAlphaHash,
		},
	}
	reader := nns.NewReader(inv, nnsHash)

	t.Run("nns lowercase uses nnsHash directly", func(t *testing.T) {
		inv.calls = nil
		h, err := resolveUpdateContractHash(nnsHash, reader, "nns", nns.ContractTLD)
		require.NoError(t, err)
		require.Equal(t, nnsHash, h)
		require.Empty(t, inv.calls)
	})

	t.Run("NNS uppercase uses nnsHash directly", func(t *testing.T) {
		inv.calls = nil
		h, err := resolveUpdateContractHash(nnsHash, reader, "NNS", nns.ContractTLD)
		require.NoError(t, err)
		require.Equal(t, nnsHash, h)
		require.Empty(t, inv.calls)
	})

	t.Run("nns in custom domain resolves via NNS", func(t *testing.T) {
		inv.calls = nil
		h, err := resolveUpdateContractHash(nnsHash, reader, "nns", "custom")
		require.NoError(t, err)
		require.Equal(t, customNNSHash, h)
		require.Equal(t, []string{"nns.custom"}, inv.calls)
	})

	t.Run("alphabet without index in neofs domain fails clearly", func(t *testing.T) {
		inv.calls = nil
		_, err := resolveUpdateContractHash(nnsHash, reader, "alphabet", nns.ContractTLD)
		require.ErrorContains(t, err, "alphabet0")
		require.Empty(t, inv.calls)
	})

	t.Run("alphabet in custom domain resolves via NNS", func(t *testing.T) {
		inv.calls = nil
		h, err := resolveUpdateContractHash(nnsHash, reader, "alphabet", "custom")
		require.NoError(t, err)
		require.Equal(t, customAlphaHash, h)
		require.Equal(t, []string{"alphabet.custom"}, inv.calls)
	})

	t.Run("alphabet0 resolves alphabet0.neofs", func(t *testing.T) {
		inv.calls = nil
		h, err := resolveUpdateContractHash(nnsHash, reader, "alphabet0", nns.ContractTLD)
		require.NoError(t, err)
		require.Equal(t, alpha0Hash, h)
		require.Equal(t, []string{"alphabet0.neofs"}, inv.calls)
	})

	t.Run("netmap resolves netmap.neofs", func(t *testing.T) {
		inv.calls = nil
		h, err := resolveUpdateContractHash(nnsHash, reader, "netmap", nns.ContractTLD)
		require.NoError(t, err)
		require.Equal(t, netmapHash, h)
		require.Equal(t, []string{"netmap.neofs"}, inv.calls)
	})
}
