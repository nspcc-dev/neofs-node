package meta

import (
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/stretchr/testify/require"
)

type testChain struct {
	magic, height uint32
	notSynced     bool
	txs           []*transaction.Transaction
}

func (c *testChain) Magic() uint32  { return c.magic }
func (c *testChain) Height() uint32 { return c.height }
func (c *testChain) Synced() bool   { return !c.notSynced }
func (c *testChain) AddTx(tx *transaction.Transaction) error {
	c.txs = append(c.txs, tx)
	return nil
}
func (c *testChain) TransactionTestInvocation(*transaction.Transaction) error         { return nil }
func (c *testChain) SubscribeForBlocks(chan *block.Header)                            {}
func (c *testChain) SubscribeForNotifications(chan *state.ContainedNotificationEvent) {}

func TestMeta_Chains(t *testing.T) {
	m := newTestMeta(t, noopNetwork{}, newTestMetabase(t))
	m.chains = make(map[cid.ID]*containerChain)

	ids := cidtest.IDs(3)
	c0, c1 := &testChain{magic: 10, height: 100}, &testChain{magic: 11, height: 200}
	m.AddChain(ids[0], c0)
	m.AddChain(ids[1], c1)
	t.Cleanup(func() { m.RemoveChain(ids[1]) })

	for i, c := range []*testChain{c0, c1} {
		magic, height, err := m.ChainState(ids[i])
		require.NoError(t, err)
		require.Equal(t, c.magic, magic)
		require.Equal(t, c.height, height)
	}

	newTx := func() *transaction.Transaction {
		tx := transaction.New([]byte{1}, 0)
		tx.Signers = []transaction.Signer{{}}
		tx.Scripts = []transaction.Witness{{}}
		return tx
	}
	require.NoError(t, m.SubmitObjectPut(ids[1], newTx(), nil))
	require.Empty(t, c0.txs)
	require.Len(t, c1.txs, 1)

	checkNotReady := func(id cid.ID) {
		_, _, err := m.ChainState(id)
		require.ErrorIs(t, err, ErrChainNotReady)
		require.ErrorIs(t, m.TransactionTestInvocation(id, newTx()), ErrChainNotReady)
		require.ErrorIs(t, m.SubmitObjectPut(id, newTx(), nil), ErrChainNotReady)
	}
	checkNotReady(ids[2])
	c1.notSynced = true
	checkNotReady(ids[1])
	m.RemoveChain(ids[0])
	checkNotReady(ids[0])
	m.RemoveChain(ids[0]) // no-op

	_, _, err := (*Meta)(nil).ChainState(ids[0])
	require.ErrorIs(t, err, ErrDisabled)
}
