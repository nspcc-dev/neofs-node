package metachaincore

import (
	"testing"

	neogoconfig "github.com/nspcc-dev/neo-go/pkg/config"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/stretchr/testify/require"
)

func TestMetadataChainCompatibility(t *testing.T) {
	if neogoconfig.HFLatestStable != neogoconfig.HFHuyao {
		t.Fatalf("new unknown stable hardfork (%s), adapt it", neogoconfig.HFLatestStable)
	}

	hfs := hardforks()
	require.Len(t, hfs, len(neogoconfig.StableHardforks))
	for _, hf := range neogoconfig.StableHardforks {
		require.Contains(t, hfs, hf.String())
	}
}

func TestMagic(t *testing.T) {
	cnr := cid.ID{1, 2, 3}
	// The value is a part of the protocol, it must not be changed.
	require.EqualValues(t, 64587333, Magic(15405, cnr))
	require.NotEqual(t, Magic(15405, cnr), Magic(15406, cnr))
	require.NotEqual(t, Magic(15405, cnr), Magic(15405, cid.ID{1, 2, 4}))
}

func TestProtocolConfiguration(t *testing.T) {
	k, err := keys.NewPrivateKey()
	require.NoError(t, err)
	p := ProtocolParams{Magic: 1, Committee: keys.PublicKeys{k.PublicKey()}}

	cfg := ProtocolConfiguration(p)
	require.NoError(t, cfg.Validate())
	require.EqualValues(t, defaultMaxTraceableBlocks, cfg.MaxTraceableBlocks)
	require.EqualValues(t, defaultMaxTraceableBlocks, cfg.Genesis.MaxTraceableBlocks)
	require.EqualValues(t, defaultMaxValidUntilBlockIncrement, cfg.MaxValidUntilBlockIncrement)
	require.EqualValues(t, defaultMaxValidUntilBlockIncrement, cfg.Genesis.MaxValidUntilBlockIncrement)

	p.MaxTraceableBlocks, p.MaxValidUntilBlockIncrement = 100, 50
	cfg = ProtocolConfiguration(p)
	require.NoError(t, cfg.Validate())
	require.EqualValues(t, 100, cfg.MaxTraceableBlocks)
	require.EqualValues(t, 50, cfg.MaxValidUntilBlockIncrement)
}
