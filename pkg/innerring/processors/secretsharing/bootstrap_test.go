package secretsharing

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/config"
	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/core/native/nativehashes"
	"github.com/nspcc-dev/neo-go/pkg/core/native/noderoles"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/neotest"
	"github.com/nspcc-dev/neo-go/pkg/neotest/chain"
	"github.com/nspcc-dev/neo-go/pkg/services/notary"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/wallet"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
	"github.com/nspcc-dev/neofs-node/internal/testutil/secretsharingtest"
	morphclient "github.com/nspcc-dev/neofs-node/pkg/morph/client"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestStartDKGNotary(t *testing.T) {
	t.Run("single", func(t *testing.T) { testStartDKGNotary(t, false) })
	t.Run("committee", func(t *testing.T) { testStartDKGNotary(t, true) })
}

func testStartDKGNotary(t *testing.T, multi bool) {
	path := filepath.Join(t.TempDir(), "notary.json")
	w, err := wallet.NewWallet(path)
	require.NoError(t, err)
	require.NoError(t, w.CreateAccount("notary", ""))
	t.Cleanup(w.Close)
	setup := func(cfg *config.Blockchain) {
		cfg.Hardforks = nil // Enable the native Notary contract from genesis.
		cfg.P2PSigExtensions = true
		cfg.Genesis.TimePerBlock = time.Second
		cfg.Genesis.Roles = map[noderoles.Role]keys.PublicKeys{noderoles.P2PNotary: {w.Accounts[0].PublicKey()}}
	}
	var e *neotest.Executor
	if multi {
		bc, validator, committee := chain.NewMultiWithCustomConfig(t, setup)
		e = neotest.NewExecutor(t, bc, validator, committee)
	} else {
		bc, validator := chain.NewSingleWithCustomConfig(t, setup)
		e = neotest.NewExecutor(t, bc, validator, validator)
	}
	deploy := secretsharingtest.Deployer(t, e)
	proxy := deploy("NeoFS Notary Proxy", nil)
	svc := e.NewInvoker(deploy("NeoFS Secret Sharing", nil))
	gas := e.ValidatorInvoker(nativehashes.GasToken)
	gas.Invoke(t, true, "transfer", e.Validator.ScriptHash(), proxy, int64(100_0000_0000), nil)
	members, err := e.Chain.GetCommittee()
	require.NoError(t, err)
	quorum := smartcontract.GetMajorityHonestNodeCount(len(members))
	for i := range quorum {
		acc := e.Committee.(neotest.MultiSigner).Single(i)
		gas.Invoke(t, true, "transfer", e.Validator.ScriptHash(), nativehashes.Notary, int64(10_0000_0000), []any{acc.ScriptHash(), 10000})
	}
	netSrv, cfg := secretsharingtest.Serve(t, svc)
	log := zap.NewNop()
	n, err := notary.NewNotary(notary.Config{
		Chain: e.Chain, Log: log,
		MainCfg: config.P2PNotary{Enabled: true, UnlockWallet: config.Wallet{Path: path}},
	}, cfg.Network, netSrv.GetNotaryPool(), netSrv.RelayTxn)
	require.NoError(t, err)
	e.Chain.SetNotary(n)
	n.Start()
	t.Cleanup(n.Shutdown)
	require.True(t, n.IsAuthorized())

	endpoint := strings.Replace(cfg.Endpoint, "http://", "ws://", 1) + "/ws"
	newProcessor := func(acc *wallet.Account) *Processor {
		fs, err := morphclient.New(acc.PrivateKey(), morphclient.WithEndpoints([]string{endpoint}), morphclient.WithContext(t.Context()), morphclient.WithLogger(log))
		require.NoError(t, err)
		t.Cleanup(fs.Close)
		require.NoError(t, fs.EnableNotarySupport(morphclient.WithProxyContract(proxy)))
		p, err := New(fs, cfg.Contract, filepath.Join(t.TempDir(), "participant.json"), acc, log)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, p.Close(context.Background())) })
		return p
	}
	outsider, err := wallet.NewAccount()
	require.NoError(t, err)
	require.NoError(t, newProcessor(outsider).syncDKG())
	require.Zero(t, netSrv.GetNotaryPool().Count())

	pool := e.Chain.GetMemPool()
	processors := make([]*Processor, quorum)
	for i := range quorum {
		// Simulate different local tips in the same signing window.
		e.AddBlockCheckHalt(t)
		p := newProcessor(e.Committee.(neotest.MultiSigner).Single(i).Account())
		processors[i] = p
		if !multi {
			// The worker must submit the first attempt at startup, without a header.
			p.Start(t.Context())
		} else {
			require.NoError(t, p.syncDKG())
			require.NoError(t, p.syncDKG())
		}
		if i+1 < quorum {
			require.Equal(t, i+1, netSrv.GetNotaryPool().Count())
			require.Zero(t, pool.Count())
		}
	}
	require.Eventually(t, func() bool { return pool.Count() == 1 }, 5*time.Second, 10*time.Millisecond)
	tx := pool.GetVerifiedTransactions()[0]
	require.Equal(t, e.CommitteeHash, tx.Signers[1].Account)
	e.AddBlockCheckHalt(t, tx)
	p := processors[len(processors)-1]
	s, err := p.reader.GetDKG()
	require.NoError(t, err)
	require.Equal(t, tx.Hash(), s.ID)
	require.Equal(t, int64(contractrpc.DKGPhaseKeys), s.Phase.Int64())
	require.Greater(t, s.Deadline.Uint64(), e.TopBlock(t).Timestamp)
	var anchor *block.Block
	if multi {
		// Slow blocks can exhaust the deadline well before the height window ends.
		addSlowBlock := func() *block.Block {
			b := e.NewUnsignedBlock(t)
			b.Timestamp = e.TopBlock(t).Timestamp + 20_000
			require.NoError(t, e.Chain.AddBlock(e.SignBlock(b)))
			return b
		}
		for e.TopBlock(t).Timestamp < s.Deadline.Uint64() {
			anchor = addSlowBlock()
		}
		for i, p := range processors {
			if i > 0 {
				addSlowBlock()
			}
			require.Less(t, e.TopBlock(t).Index, tx.ValidUntilBlock)
			require.NoError(t, p.syncDKG())
		}
	} else {
		// Also verify rollover into the next height window.
		for e.TopBlock(t).Index < tx.ValidUntilBlock {
			e.AddBlockCheckHalt(t)
		}
		b := e.NewUnsignedBlock(t)
		b.Timestamp = s.Deadline.Uint64()
		require.NoError(t, e.Chain.AddBlock(e.SignBlock(b)))
		// Expiry emits no DKGPhaseChanged event. The new header wakes the worker.
		p.HandleHeader(&b.Header)
	}
	require.Eventually(t, func() bool { return pool.Count() == 1 }, 5*time.Second, 10*time.Millisecond)
	retry := pool.GetVerifiedTransactions()[0]
	require.NotEqual(t, tx.Hash(), retry.Hash())
	if multi {
		require.Equal(t, tx.ValidUntilBlock, retry.ValidUntilBlock)
		require.Equal(t, anchor.Index, retry.Nonce)
	}
	e.AddBlockCheckHalt(t, retry)
	next, err := p.reader.GetDKG()
	require.NoError(t, err)
	require.Equal(t, retry.Hash(), next.ID)
	require.Greater(t, next.Deadline.Uint64(), s.Deadline.Uint64())
	if multi {
		require.Equal(t, anchor.Timestamp+uint64(dkgLifetime.Milliseconds()), next.Deadline.Uint64())
	}
}
