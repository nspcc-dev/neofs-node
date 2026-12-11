package secretsharing

import (
	"crypto/hpke"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/util"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
	"github.com/smartcontractkit/tdh2/go/tdh2/tdh2easy"
	"github.com/stretchr/testify/require"
)

func TestSecretSharingParseCapsule(t *testing.T) {
	committee, pub, _ := newTestCommittee(t)
	id := ID{1}
	capsule, err := MakeCapsule(committee, id, DataKey{1})
	require.NoError(t, err)
	_, err = parseCapsule(committee, id, pub, capsule)
	require.NoError(t, err)
	_, err = parseCapsule(committee, ID{2}, pub, capsule)
	require.ErrorContains(t, err, "capsule label mismatch")
	wrongCommittee := committee
	wrongCommittee.Epoch++
	_, err = parseCapsule(wrongCommittee, id, pub, capsule)
	require.ErrorContains(t, err, "capsule label mismatch")
	_, err = parseCapsule(committee, id, pub, []byte{1})
	require.ErrorContains(t, err, "verify capsule")
}

func TestSecretSharingResponseBinding(t *testing.T) {
	committee, pub, shares := newTestCommittee(t)
	id, requestID := ID{1}, util.Uint256{1}
	capsule, err := MakeCapsule(committee, id, DataKey{1})
	require.NoError(t, err)
	record := contractrpc.ThresholdRecord{Capsule: capsule, Committee: committee.Commitment()}
	key, err := keys.NewPrivateKey()
	require.NoError(t, err)
	priv, err := key.ECDH()
	require.NoError(t, err)
	hpkeKey, err := hpke.NewDHKEMPrivateKey(priv)
	require.NoError(t, err)
	recipient := key.PublicKey()
	genesis, contract := util.Uint256{2}, util.Uint160{3}
	issuer := ShareIssuer{Committee: committee, Share: shares[0]}
	sealed, err := issuer.EncryptResponse(genesis, contract, record, requestID, ShareRequest{Record: id, PublicKey: recipient})
	require.NoError(t, err)
	parsed, err := recordCapsule(record, committee, id, pub)
	require.NoError(t, err)
	info := chainShareContext(genesis, contract, record, requestID, id, recipient)
	require.Len(t, openChainShares([][]byte{sealed, sealed}, hpkeKey, info, committee.Size, pub, parsed), 1)
	for _, tc := range []struct {
		name     string
		genesis  util.Uint256
		contract util.Uint160
		request  util.Uint256
	}{
		{"another request", genesis, contract, util.Uint256{4}},
		{"another chain", util.Uint256{4}, contract, requestID},
		{"another contract", genesis, util.Uint160{4}, requestID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := chainShareContext(tc.genesis, tc.contract, record, tc.request, id, recipient)
			require.Empty(t, openChainShares([][]byte{sealed}, hpkeKey, info, committee.Size, pub, parsed))
		})
	}
}

func newTestCommittee(t *testing.T) (Committee, *tdh2easy.PublicKey, []*tdh2easy.PrivateShare) {
	t.Helper()
	master, pub, shares, err := tdh2easy.GenerateKeys(2, 2)
	require.NoError(t, err)
	master.Clear()
	for _, share := range shares {
		t.Cleanup(share.Clear)
	}
	pubBytes, err := pub.Marshal()
	require.NoError(t, err)
	return Committee{Epoch: 1, Threshold: 2, Size: 2, PublicKey: pubBytes}, pub, shares
}
