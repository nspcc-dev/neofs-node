package innerring

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/drand/kyber/util/random"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neofs-node/pkg/services/secretsharing"
	"github.com/smartcontractkit/tdh2/go/tdh2/lib/group/nist"
	"github.com/smartcontractkit/tdh2/go/tdh2/tdh2"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestSecretSharingResponderConfig(t *testing.T) {
	s := new(Server)
	log := zap.NewNop()
	require.NoError(t, serveSecretSharing(t.Context(), s, log, "", nil))
	require.Empty(t, s.closers, "secret sharing is disabled by default")
	path := filepath.Join(t.TempDir(), "participant.json")
	require.ErrorIs(t, serveSecretSharing(t.Context(), s, log, path, nil), os.ErrNotExist)
	writeTestShareParticipant(t, path, newTestShareParticipant(t))
	require.ErrorContains(t, serveSecretSharing(t.Context(), s, log, path, nil), "missing share response signer")
	require.Empty(t, s.closers, "startup failures leave no running responder")
}

func TestReadShareParticipant(t *testing.T) {
	name := filepath.Join(t.TempDir(), "participant.json")
	_, err := readShareParticipant(name)
	require.ErrorIs(t, err, os.ErrNotExist)

	fixture := newTestShareParticipant(t)
	writeTestShareParticipant(t, name, fixture)
	participant, err := readShareParticipant(name)
	require.NoError(t, err)
	t.Cleanup(participant.Share.Clear)
	require.Equal(t, fixture.contract, participant.contract)
	require.Equal(t, fixture.Share.Index(), participant.Share.Index())
	require.NoError(t, os.Chmod(name, 0644))
	_, err = readShareParticipant(name)
	require.ErrorContains(t, err, "participant file must be private and regular")
}

func newTestShareParticipant(t *testing.T) shareParticipant {
	t.Helper()
	master, public, shares, err := tdh2.GenerateKeys(nist.NewP256(), nil, 2, 3, random.New())
	require.NoError(t, err)
	master.Clear()
	for _, share := range shares {
		t.Cleanup(share.Clear)
	}
	publicBytes, err := public.Marshal()
	require.NoError(t, err)
	return shareParticipant{
		contract: util.Uint160{1},
		ShareIssuer: secretsharing.ShareIssuer{
			Committee: secretsharing.Committee{PublicKey: publicBytes, Epoch: 1, Threshold: 2, Size: 3},
			Share:     shares[1],
		},
	}
}

func writeTestShareParticipant(t *testing.T, path string, participant shareParticipant) {
	t.Helper()
	private, err := participant.Share.Marshal()
	require.NoError(t, err)
	type participantRPC struct {
		Contract util.Uint160
	}
	data, err := json.Marshal(struct {
		RPC       participantRPC
		Committee secretsharing.Committee
		Share     []byte
	}{RPC: participantRPC{Contract: participant.contract}, Committee: participant.Committee, Share: private})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, data, 0600))
}
