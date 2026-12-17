package fschain

import (
	"archive/tar"
	"compress/gzip"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/smartcontract/manifest"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/nef"
	"github.com/nspcc-dev/neo-go/pkg/vm/opcode"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestSetConfigCompletion(t *testing.T) {
	completions, directive := setConfig.ValidArgsFunction(setConfig, nil, "")

	require.Equal(t, []string{
		"AccessBoxFee=",
		"BasicIncomeRate=",
		"ContainerFee=",
		"ContainerAliasFee=",
		"EigenTrustIterations=",
		"EpochDuration=",
		"MaxObjectSize=",
		"WithdrawFee=",
		"EigenTrustAlpha=",
		"TombstoneLifetime=",
	}, completions)
	require.Equal(t, cobra.ShellCompDirectiveNoSpace, directive)
}

func TestParseConfigPairAccessBoxFee(t *testing.T) {
	k, v, err := parseConfigPair("AccessBoxFee=42", false)
	require.NoError(t, err)
	require.Equal(t, netmapAccessBoxFeeKey, k)
	require.Equal(t, int64(42), v)

	_, _, err = parseConfigPair("AccessBoxFee=notanint", false)
	require.Error(t, err)
}

func TestContractListContainsAccessBox(t *testing.T) {
	require.Contains(t, contractList, accessBoxContract)
}

func TestReadContracts(t *testing.T) {
	names := append([]string{nnsContract, alphabetContract}, contractList...)

	makeContractFiles := func(t testing.TB, name string) ([]byte, []byte) {
		t.Helper()

		nf, err := nef.NewFile([]byte{byte(opcode.RET)})
		require.NoError(t, err)
		rawNEF, err := nf.Bytes()
		require.NoError(t, err)

		rawManifest, err := json.Marshal(manifest.NewManifest(name))
		require.NoError(t, err)

		return rawNEF, rawManifest
	}

	assertContracts := func(t testing.TB, contracts map[string]*contractState) {
		t.Helper()

		require.Len(t, contracts, len(names))
		for _, name := range names {
			cs, ok := contracts[name]
			require.True(t, ok, name)
			require.NotNil(t, cs.NEF, name)
			require.NotNil(t, cs.Manifest, name)
			require.Equal(t, name, cs.Manifest.Name)
		}
	}

	t.Run("dir", func(t *testing.T) {
		dir := t.TempDir()
		for _, name := range names {
			rawNEF, rawManifest := makeContractFiles(t, name)
			ctrDir := filepath.Join(dir, name)
			require.NoError(t, os.MkdirAll(ctrDir, 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(ctrDir, name+"_contract.nef"), rawNEF, 0o600))
			require.NoError(t, os.WriteFile(filepath.Join(ctrDir, "config.json"), rawManifest, 0o600))
		}

		contracts, err := readContracts(dir)
		require.NoError(t, err)
		assertContracts(t, contracts)
	})

	t.Run("tar.gz", func(t *testing.T) {
		archivePath := filepath.Join(t.TempDir(), "contracts.tar.gz")
		f, err := os.Create(archivePath)
		require.NoError(t, err)

		gw := gzip.NewWriter(f)
		tw := tar.NewWriter(gw)
		for _, name := range names {
			rawNEF, rawManifest := makeContractFiles(t, name)
			for _, entry := range []struct {
				path string
				data []byte
			}{
				{path: name + "/" + name + "_contract.nef", data: rawNEF},
				{path: name + "/config.json", data: rawManifest},
			} {
				require.NoError(t, tw.WriteHeader(&tar.Header{
					Name: entry.path,
					Mode: 0o600,
					Size: int64(len(entry.data)),
				}))
				_, err = tw.Write(entry.data)
				require.NoError(t, err)
			}
		}
		require.NoError(t, tw.Close())
		require.NoError(t, gw.Close())
		require.NoError(t, f.Close())

		contracts, err := readContracts(archivePath)
		require.NoError(t, err)
		assertContracts(t, contracts)
	})
}
