package secretsharing

import (
	"math/bits"
	"strconv"
	"testing"

	"github.com/drand/kyber/util/random"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/smartcontractkit/tdh2/go/tdh2/lib/group/nist"
	"github.com/smartcontractkit/tdh2/go/tdh2/tdh2"
	"github.com/stretchr/testify/require"
)

func TestSecretSharingDKGSize(t *testing.T) {
	for _, size := range []int{0, 256} {
		_, err := NewDKG(util.Uint256{1}, util.Uint160{2}, util.Uint256{3}, 0, size)
		require.ErrorContains(t, err, "invalid DKG size")
	}
	committee, _, _ := newTestCommittee(t)
	committee.Threshold = 1
	_, err := committee.key()
	require.ErrorContains(t, err, "invalid committee", "one share is sufficient only in a single-member committee")
}

func TestSecretSharingDKG(t *testing.T) {
	for _, tc := range []struct{ size, threshold int }{{1, 1}, {2, 2}, {3, 3}, {4, 3}, {5, 4}, {7, 5}, {10, 7}} {
		t.Run(strconv.Itoa(tc.size), func(t *testing.T) {
			testDKG(t, tc.size, tc.threshold)
		})
	}
}

func newTestDKG(t *testing.T, size int) ([]*DKG, [][]byte) {
	t.Helper()
	participants := make([]*DKG, size)
	keys := make([][]byte, size)
	for i := range participants {
		p, err := NewDKG(util.Uint256{1}, util.Uint160{2}, util.Uint256{3}, i, size)
		require.NoError(t, err)
		participants[i], keys[i] = p, p.Packet()
	}
	return participants, keys
}

func TestSecretSharingDKGInvalidKeys(t *testing.T) {
	for _, tc := range []struct {
		name string
		key  func([]byte) []byte
		want string
	}{
		{"duplicate", func(own []byte) []byte { return own }, "duplicate DKG public key"},
		{"identity", func([]byte) []byte { return append([]byte{4}, make([]byte, pointSize-1)...) }, "identity point in DKG"},
		{"truncated", func(own []byte) []byte { return own[1:] }, "invalid P-256 point encoding"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peers, keys := newTestDKG(t, 2)
			keys[1] = tc.key(keys[0])
			require.ErrorContains(t, peers[0].Deals(keys), tc.want)
		})
	}
}

func TestSecretSharingDKGInvalidPackets(t *testing.T) {
	prepare := func(t *testing.T) ([]*DKG, [][]byte) {
		t.Helper()
		peers, keys := newTestDKG(t, 2)
		deals := make([][]byte, len(peers))
		for i, p := range peers {
			require.NoError(t, p.Deals(keys))
			deals[i] = p.Packet()
		}
		return peers, deals
	}
	t.Run("truncated deal", func(t *testing.T) {
		peers, deals := prepare(t)
		deals[1] = deals[1][:len(deals[1])-1]
		require.ErrorContains(t, peers[0].Response(deals), "invalid DKG bundle size")
	})
	t.Run("invalid dealer signature", func(t *testing.T) {
		peers, deals := prepare(t)
		deals[1][len(deals[1])-1] ^= 1
		require.ErrorContains(t, peers[0].Response(deals), "dealer 1:")
	})
	t.Run("signed but unreadable deal", func(t *testing.T) {
		peers, deals := prepare(t)
		dealer := peers[1]
		bundle, err := dealer.decodeDeals(1, deals[1])
		require.NoError(t, err)
		// Re-sign after corrupting the tag to exercise deal verification,
		// not just the outer signature check.
		bundle.Deals[0].EncryptedShare[dealSize-1] ^= 1
		sig, err := dealer.cfg.Auth.Sign(dealer.cfg.Longterm, bundle.Hash())
		require.NoError(t, err)
		copy(bundle.Signature, sig)
		require.ErrorContains(t, peers[0].Response(deals), "DKG complaint against dealer 1")
		require.Equal(t, deals[0], peers[0].Packet(), "must not publish a success response")
	})
	t.Run("invalid response signature", func(t *testing.T) {
		peers, deals := prepare(t)
		for _, p := range peers {
			require.NoError(t, p.Response(deals))
		}
		responses := [][]byte{peers[0].Packet(), peers[1].Packet()}
		responses[1][signatureSize-1] ^= 1
		issuer, err := peers[0].Finish(responses)
		require.ErrorContains(t, err, "DKG response 1:")
		require.Nil(t, issuer.Share)
	})
}

func testDKG(t *testing.T, size, threshold int) {
	participants, keys := newTestDKG(t, size)
	deals := make([][]byte, size)
	responses := make([][]byte, size)
	for i, p := range participants {
		require.NoError(t, p.Deals(keys))
		deals[i] = p.Packet()
		require.Len(t, deals[i], threshold*65+(size-1)*113+97)
	}
	other, err := NewDKG(util.Uint256{1}, util.Uint160{2}, util.Uint256{4}, 0, size)
	require.NoError(t, err)
	require.Error(t, other.Deals(keys), "local key must match its slot")
	keys[0] = other.Packet()
	require.NoError(t, other.Deals(keys))
	if size > 1 {
		_, err = other.decodeDeals(1, deals[1])
		require.Error(t, err, "another session must reject the signed bundle")
	}
	for i, p := range participants {
		require.NoError(t, p.Response(deals))
		responses[i] = p.Packet()
		require.Len(t, responses[i], 97)
	}
	issuers := make([]ShareIssuer, size)
	for i, p := range participants {
		issuer, err := p.Finish(responses)
		require.NoError(t, err)
		t.Cleanup(issuer.Share.Clear)
		issuers[i] = issuer
		require.Equal(t, issuers[0].Committee, issuer.Committee)
		require.Equal(t, i, issuer.Share.Index())
	}
	committee := issuers[0].Committee
	require.Equal(t, size, int(committee.Size))
	require.Equal(t, threshold, int(committee.Threshold))
	pub, err := committee.key()
	require.NoError(t, err)
	id := ID{1}
	key, _, err := Encrypt(id, []byte("DKG test"))
	require.NoError(t, err)
	raw, err := MakeCapsule(committee, id, key)
	require.NoError(t, err)
	capsule, err := parseCapsule(committee, id, pub, raw)
	require.NoError(t, err)
	g := nist.NewP256()
	shares := make([]*tdh2.DecryptionShare, size)
	for i, issuer := range issuers {
		shares[i], err = capsule.Decrypt(g, issuer.Share, random.New())
		require.NoError(t, err)
		require.NoError(t, tdh2.VerifyShare(pub, capsule, shares[i]))
	}
	for mask := range 1 << size {
		n := bits.OnesCount(uint(mask))
		if n == 0 || (n != threshold && n != threshold-1) {
			continue
		}
		var subset []*tdh2.DecryptionShare
		for i, s := range shares {
			if mask&(1<<i) != 0 {
				subset = append(subset, s)
			}
		}
		// Interpolate even the undersized subsets instead of testing a length check.
		opened, err := capsule.CombineShares(g, subset, n, size)
		require.NoError(t, err)
		if n == threshold {
			require.Equal(t, key[:], opened, "subset %07b", mask)
		} else {
			require.NotEqual(t, key[:], opened, "subset %07b", mask)
		}
	}
}
