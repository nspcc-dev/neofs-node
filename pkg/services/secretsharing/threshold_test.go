package secretsharing

import (
	"crypto/hpke"
	"encoding/json"
	"testing"

	"github.com/drand/kyber/util/random"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/util"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
	"github.com/smartcontractkit/tdh2/go/tdh2/lib/group/nist"
	"github.com/smartcontractkit/tdh2/go/tdh2/tdh2"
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
	require.ErrorContains(t, err, "decode capsule")

	// A well-formed ciphertext with the correct label still needs a valid proof.
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(capsule, &fields))
	var maskedKey []byte
	require.NoError(t, json.Unmarshal(fields["C"], &maskedKey))
	require.Len(t, maskedKey, tdh2.InputSize)
	maskedKey[0] ^= 1
	fields["C"], err = json.Marshal(maskedKey)
	require.NoError(t, err)
	tampered, err := json.Marshal(fields)
	require.NoError(t, err)
	_, err = parseCapsule(committee, id, pub, tampered)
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

func newTestCommittee(t *testing.T) (Committee, *tdh2.PublicKey, []*tdh2.PrivateShare) {
	t.Helper()
	master, pub, shares, err := tdh2.GenerateKeys(nist.NewP256(), nil, 2, 2, random.New())
	require.NoError(t, err)
	master.Clear()
	for _, share := range shares {
		t.Cleanup(share.Clear)
	}
	pubBytes, err := pub.Marshal()
	require.NoError(t, err)
	return Committee{Epoch: 1, Threshold: 2, Size: 2, PublicKey: pubBytes}, pub, shares
}
