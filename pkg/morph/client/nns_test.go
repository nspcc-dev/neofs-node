package client

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"
	"github.com/nspcc-dev/neo-go/pkg/wallet"
	"github.com/nspcc-dev/neofs-contract/rpc/nns"
	"github.com/stretchr/testify/require"
)

func TestGetUniversalSignerScope(t *testing.T) {
	nnsHash := util.Uint160{1}
	balanceHash := util.Uint160{2}
	cntHash := util.Uint160{3}
	netmapHash := util.Uint160{4}
	statsHash := util.Uint160{5}

	t.Run("without statistics contract", func(t *testing.T) {
		s := GetUniversalSignerScope(nnsHash, balanceHash, cntHash, netmapHash, util.Uint160{})
		require.Equal(t, transaction.CalledByEntry|transaction.Rules, s.Scopes)
		require.Len(t, s.Rules, 4)
	})

	t.Run("with statistics contract", func(t *testing.T) {
		s := GetUniversalSignerScope(nnsHash, balanceHash, cntHash, netmapHash, statsHash)
		require.Equal(t, transaction.CalledByEntry|transaction.Rules, s.Scopes)
		require.Len(t, s.Rules, 5)
		require.Equal(t, transaction.WitnessRule{
			Action: transaction.WitnessAllow,
			Condition: &transaction.ConditionAnd{
				(*transaction.ConditionCalledByContract)(&cntHash),
				(*transaction.ConditionScriptHash)(&statsHash),
			},
		}, s.Rules[4])
	})
}

type fakeNNSInvoker struct {
	call func(contract util.Uint160, operation string, params ...any) (*result.Invoke, error)
}

func (f *fakeNNSInvoker) Call(contract util.Uint160, operation string, params ...any) (*result.Invoke, error) {
	return f.call(contract, operation, params...)
}

func (f *fakeNNSInvoker) CallAndExpandIterator(util.Uint160, string, int, ...any) (*result.Invoke, error) {
	return nil, errors.New("unexpected CallAndExpandIterator")
}

func (f *fakeNNSInvoker) TerminateSession(uuid.UUID) error {
	return nil
}

func (f *fakeNNSInvoker) TraverseIterator(uuid.UUID, *result.Iterator, int) ([]stackitem.Item, error) {
	return nil, errors.New("unexpected TraverseIterator")
}

func TestResolveFSChainScope(t *testing.T) {
	nnsHash := util.Uint160{1}
	balanceHash := util.Uint160{2}
	cntHash := util.Uint160{3}
	netmapHash := util.Uint160{4}
	statsHash := util.Uint160{5}

	resolveRes := func(h util.Uint160) *result.Invoke {
		return &result.Invoke{
			State: vmstate.Halt.String(),
			Stack: []stackitem.Item{
				stackitem.NewArray([]stackitem.Item{
					stackitem.NewByteArray([]byte(h.StringLE())),
				}),
			},
		}
	}

	makeInvoker := func(statsResp func() (*result.Invoke, error)) *fakeNNSInvoker {
		return &fakeNNSInvoker{
			call: func(contract util.Uint160, operation string, params ...any) (*result.Invoke, error) {
				require.Equal(t, nnsHash, contract)
				require.Equal(t, "resolve", operation)
				switch params[0].(string) {
				case nns.NameBalance + "." + nns.ContractTLD:
					return resolveRes(balanceHash), nil
				case nns.NameContainer + "." + nns.ContractTLD:
					return resolveRes(cntHash), nil
				case nns.NameNetmap + "." + nns.ContractTLD:
					return resolveRes(netmapHash), nil
				case nns.NameStatistics + "." + nns.ContractTLD:
					return statsResp()
				default:
					t.Fatalf("unexpected domain %v", params[0])
					return nil, nil
				}
			},
		}
	}

	t.Run("statistics domain not found", func(t *testing.T) {
		inv := makeInvoker(func() (*result.Invoke, error) {
			return &result.Invoke{State: vmstate.Fault.String(), FaultException: "token not found"}, nil
		})
		s, err := resolveFSChainScope(nns.NewReader(inv, nnsHash), nnsHash)
		require.NoError(t, err)
		require.Len(t, s.Rules, 4)
	})

	t.Run("statistics record not found", func(t *testing.T) {
		inv := makeInvoker(func() (*result.Invoke, error) {
			return &result.Invoke{State: vmstate.Halt.String(), Stack: []stackitem.Item{stackitem.NewArray(nil)}}, nil
		})
		s, err := resolveFSChainScope(nns.NewReader(inv, nnsHash), nnsHash)
		require.NoError(t, err)
		require.Len(t, s.Rules, 4)
	})

	t.Run("statistics resolved", func(t *testing.T) {
		inv := makeInvoker(func() (*result.Invoke, error) {
			return resolveRes(statsHash), nil
		})
		s, err := resolveFSChainScope(nns.NewReader(inv, nnsHash), nnsHash)
		require.NoError(t, err)
		require.Len(t, s.Rules, 5)
	})

	t.Run("statistics RPC error propagated", func(t *testing.T) {
		inv := makeInvoker(func() (*result.Invoke, error) {
			return nil, errors.New("rpc down")
		})
		_, err := resolveFSChainScope(nns.NewReader(inv, nnsHash), nnsHash)
		require.ErrorContains(t, err, "rpc down")
	})
}

func TestNotaryCosignersUsesRefreshedSigner(t *testing.T) {
	key, err := keys.NewPrivateKey()
	require.NoError(t, err)

	nnsHash := util.Uint160{1}
	balanceHash := util.Uint160{2}
	cntHash := util.Uint160{3}
	netmapHash := util.Uint160{4}
	statsHash := util.Uint160{5}

	c := &Client{
		acc:    wallet.NewAccountFromPrivateKey(key),
		notary: &notaryInfo{proxy: util.Uint160{6}},
	}
	c.signer.Store(GetUniversalSignerScope(nnsHash, balanceHash, cntHash, netmapHash, util.Uint160{}))

	cosigners, err := c.notaryCosigners(false, keys.PublicKeys{key.PublicKey()}, false)
	require.NoError(t, err)
	require.Len(t, cosigners, 3)
	require.Len(t, cosigners[1].Signer.Rules, 4)
	require.Len(t, cosigners[2].Signer.Rules, 4)

	c.signer.Store(GetUniversalSignerScope(nnsHash, balanceHash, cntHash, netmapHash, statsHash))

	cosigners, err = c.notaryCosigners(false, keys.PublicKeys{key.PublicKey()}, false)
	require.NoError(t, err)
	require.Len(t, cosigners, 3)
	require.Len(t, cosigners[1].Signer.Rules, 5)
	require.Len(t, cosigners[2].Signer.Rules, 5)
}
