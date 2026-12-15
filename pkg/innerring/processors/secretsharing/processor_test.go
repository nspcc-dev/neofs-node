package secretsharing

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/hpke"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	"github.com/nspcc-dev/neo-go/pkg/neorpc"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/neotest"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/invoker"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
	"github.com/nspcc-dev/neofs-node/internal/testutil/secretsharingtest"
	morphclient "github.com/nspcc-dev/neofs-node/pkg/morph/client"
	"github.com/nspcc-dev/neofs-node/pkg/morph/event"
	sharing "github.com/nspcc-dev/neofs-node/pkg/services/secretsharing"
	"github.com/panjf2000/ants/v2"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestCanSubmit(t *testing.T) {
	mask := new(big.Int)
	require.True(t, canSubmit(mask, 0, 1))
	require.True(t, canSubmit(mask, 254, 255))
	require.False(t, canSubmit(mask, 1, 255))
	mask.SetBit(mask, 254, 1)
	require.True(t, canSubmit(mask, 1, 255))
	for i := 1; i < 254; i++ {
		mask.SetBit(mask, i, 1)
	}
	require.True(t, canSubmit(mask, 0, 255))
	mask.SetBit(mask, 128, 0)
	require.False(t, canSubmit(mask, 0, 255))
}

func TestRetryResponse(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		failures int
		attempts int
	}{
		{"mempool full", neorpc.ErrMempoolCapReached, 1, 2},
		{"GAS limit exceeded", neorpc.GASLimitExceededException, 2, 3},
		{"connection lost", morphclient.ErrConnectionLost, 1, 2},
		{"retry limit", morphclient.ErrConnectionLost, 4, 3},
		{"access denied", sharing.ErrRecordAccessDenied, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var attempts int
			err := retryResponse(t.Context(), func() error {
				attempts++
				if attempts <= tc.failures {
					return fmt.Errorf("respond: %w", tc.err)
				}
				return nil
			}, &backoff.ZeroBackOff{}, nil)
			require.Equal(t, tc.attempts, attempts)
			if tc.failures >= tc.attempts {
				require.ErrorIs(t, err, tc.err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestProcessorClose(t *testing.T) {
	pool, err := ants.NewPool(1)
	require.NoError(t, err)
	stopCtx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	p := &Processor{pool: pool, stopCtx: stopCtx, cancel: cancel, closed: make(chan struct{})}
	p.attempt.phase = contractrpc.DKGPhaseDeals

	// Simulate a DKG RPC that cannot be interrupted by context cancellation.
	blocked, unblock := context.WithCancel(t.Context())
	defer unblock()
	p.wg.Go(func() { <-blocked.Done() })
	waiting := make(chan struct{})
	result := make(chan error, 1)
	require.NoError(t, pool.Submit(func() {
		result <- retryResponse(p.stopCtx, func() error { return neorpc.ErrMempoolCapReached },
			backoff.NewConstantBackOff(time.Hour), func(error, time.Duration) { close(waiting) })
	}))
	<-waiting
	ctx, cancelWait := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancelWait()
	require.ErrorIs(t, p.Close(ctx), context.DeadlineExceeded)
	require.Equal(t, contractrpc.DKGPhaseDeals, p.attempt.phase, "DKG state must outlive the blocked call")
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("close did not interrupt the retry backoff")
	}
	unblock()
	drainCtx, cancelDrain := context.WithTimeout(t.Context(), time.Second)
	defer cancelDrain()
	require.NoError(t, p.Close(drainCtx))
	require.Zero(t, p.attempt)
	require.NoError(t, p.Close(drainCtx))
}

func TestParticipantEncryption(t *testing.T) {
	key, err := hpke.DHKEM(ecdh.P256()).GenerateKey()
	require.NoError(t, err)
	p := &Processor{path: filepath.Join(t.TempDir(), "participant.json"), storageKey: key}
	id := util.Uint256{1}
	dkg, err := sharing.NewDKG(p.genesis, p.hash, id, 0, 1)
	require.NoError(t, err)
	require.NoError(t, dkg.Deals([][]byte{dkg.Packet()}))
	require.NoError(t, dkg.Response([][]byte{dkg.Packet()}))
	issuer, err := dkg.Finish([][]byte{dkg.Packet()})
	require.NoError(t, err)
	t.Cleanup(issuer.Share.Clear)
	require.NoError(t, p.persist(id, issuer))
	raw, err := os.ReadFile(p.path)
	require.NoError(t, err)
	var saved participant
	require.NoError(t, json.Unmarshal(raw, &saved))
	plain, err := issuer.Share.Marshal()
	require.NoError(t, err)
	defer clear(plain)
	require.False(t, bytes.Equal(plain, saved.Share), "participant file contains the plaintext share")

	loaded, err := p.load(id, 0)
	require.NoError(t, err)
	require.NotNil(t, loaded)
	loaded.Share.Clear()
	loaded, err = p.load(util.Uint256{2}, 0)
	require.NoError(t, err)
	require.Nil(t, loaded, "a valid share from a previous ceremony can be replaced")
	other, err := key.KEM().GenerateKey()
	require.NoError(t, err)
	wrong := &Processor{path: p.path, storageKey: other}
	_, err = wrong.load(id, 0)
	require.ErrorContains(t, err, "decrypt participant share")

	t.Run("foreign file blocks DKG key preparation", func(t *testing.T) {
		foreign := &Processor{path: p.path, storageKey: key, genesis: util.Uint256{1}}
		foreign.attempt.id = util.Uint256{2}
		err := foreign.prepare(contractrpc.DKGPhaseKeys, 0, 1)
		require.ErrorContains(t, err, "participant file belongs to a different chain, contract or signer")
		require.Nil(t, foreign.attempt.dkg)
		unchanged, err := os.ReadFile(p.path)
		require.NoError(t, err)
		require.Equal(t, raw, unchanged)
	})

	t.Run("previous ceremony does not block DKG key preparation", func(t *testing.T) {
		p.attempt.id = util.Uint256{2}
		require.NoError(t, p.prepare(contractrpc.DKGPhaseKeys, 0, 1))
		require.NotNil(t, p.attempt.dkg)
	})

	t.Run("missing version", func(t *testing.T) {
		data, err := json.Marshal(struct{ Share []byte }{plain})
		require.NoError(t, err)
		defer clear(data)
		require.NoError(t, os.WriteFile(p.path, data, 0600))
		_, err = p.load(id, 0)
		require.ErrorContains(t, err, "unsupported participant file version 0")
	})

	for _, tc := range []struct {
		name   string
		change func(*participant)
	}{
		{"ciphertext", func(s *participant) { s.Share[0] ^= 1 }},
		{"committee", func(s *participant) { s.Committee.Epoch++ }},
		{"session", func(s *participant) { s.Session[0]++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var altered participant
			require.NoError(t, json.Unmarshal(raw, &altered))
			tc.change(&altered)
			data, err := json.Marshal(altered)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(p.path, data, 0600))
			_, err = p.load(altered.Session, 0)
			require.ErrorContains(t, err, "decrypt participant share")
		})
	}
}

func TestRelayRejected(t *testing.T) {
	for _, err := range []error{neorpc.ErrExpiredTransaction, neorpc.ErrMempoolCapReached, neorpc.ErrInsufficientFunds, morphclient.ErrConnectionLost} {
		require.True(t, relayRejected(fmt.Errorf("send: %w", err)), err.Error())
	}
	for _, err := range []error{neorpc.ErrAlreadyInPool, neorpc.ErrAlreadyExists, context.DeadlineExceeded, neorpc.ErrUnknownTransaction} {
		require.False(t, relayRejected(fmt.Errorf("send: %w", err)), err.Error())
	}
}

type dkgSendChain struct {
	Chain
	send        func(*transaction.Transaction) (util.Uint256, error)
	headerReads int
}

func (c *dkgSendChain) SendRawTransaction(tx *transaction.Transaction) (util.Uint256, error) {
	return c.send(tx)
}

func (c *dkgSendChain) GetBlockHeader(index uint32) (*block.Header, error) {
	c.headerReads++
	return c.Chain.GetBlockHeader(index)
}

type dkgStateInvoker func() *result.Invoke

func (f dkgStateInvoker) Call(util.Uint160, string, ...any) (*result.Invoke, error) {
	return f(), nil
}

func TestStartActiveDKG(t *testing.T) {
	member := util.Uint160{1}
	active := contractrpc.SecretsharingDKGState{
		Phase: big.NewInt(contractrpc.DKGPhaseActive), Members: []util.Uint160{member},
		Deadline: new(big.Int), Submitted: new(big.Int),
	}
	item, err := active.ToStackItem()
	require.NoError(t, err)

	for _, tc := range []struct {
		name   string
		signer util.Uint160
	}{
		{name: "non-member stops", signer: util.Uint160{2}},
		{name: "member retries without repeating warning", signer: member},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := make(chan struct{}, 3)
			inv := dkgStateInvoker(func() *result.Invoke {
				reads <- struct{}{}
				return &result.Invoke{State: vmstate.Halt.String(), Stack: []stackitem.Item{item}}
			})
			core, logs := observer.New(zap.WarnLevel)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			p := &Processor{
				log: zap.New(core), reader: contractrpc.NewReader(inv, util.Uint160{}), signer: tc.signer,
				path: filepath.Join(t.TempDir(), "missing.json"), stopCtx: ctx, headerWake: make(chan struct{}, 1),
			}
			p.Start(ctx)
			done := make(chan struct{})
			go func() {
				p.wg.Wait()
				close(done)
			}()
			waitRead := func() {
				t.Helper()
				select {
				case <-reads:
				case <-ctx.Done():
					t.Fatal("DKG state was not read")
				}
			}
			waitRead()
			if tc.signer != member {
				select {
				case <-done:
				case <-ctx.Done():
					t.Fatal("non-member must stop without waiting for a header")
				}
				require.Zero(t, logs.Len())
				return
			}
			for range 2 {
				p.HandleHeader(new(block.Header))
				waitRead()
			}
			cancel()
			<-done
			require.Len(t, logs.FilterMessage("failed to synchronize secret sharing DKG").All(), 1)
		})
	}
}

func TestPendingDKGTransaction(t *testing.T) {
	_, svc, _, members, chain := secretsharingtest.NewChain(t, "shares.neofs", 1)
	endpoint := strings.Replace(chain.Endpoint, "http://", "ws://", 1) + "/ws"
	acc := members[0].Account()
	fs, err := morphclient.New(acc.PrivateKey(), morphclient.WithEndpoints([]string{endpoint}), morphclient.WithContext(t.Context()), morphclient.WithLogger(zap.NewNop()))
	require.NoError(t, err)
	t.Cleanup(fs.Close)
	var rejected *transaction.Transaction
	var sends int
	client := &dkgSendChain{Chain: fs, send: func(tx *transaction.Transaction) (util.Uint256, error) {
		sends++
		if sends == 1 {
			rejected = tx
			return tx.Hash(), fmt.Errorf("relay: %w", neorpc.ErrMempoolCapReached)
		}
		hash, err := fs.SendRawTransaction(tx)
		if sends == 2 && err == nil {
			// The transaction reached the mempool, but the reply was lost.
			return hash, context.DeadlineExceeded
		}
		return hash, err
	}}
	p, err := New(client, chain.Contract, filepath.Join(t.TempDir(), "participant.json"), acc, zap.NewNop())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, p.Close(context.Background())) })
	start := svc.CommitteeInvoker(svc.Hash).PrepareInvoke(t, "startDKG", svc.TopBlock(t).Timestamp+180_000)
	svc.AddBlockCheckHalt(t, start)
	pool := svc.Chain.GetMemPool()
	pending := func() *transaction.Transaction {
		t.Helper()
		txs := pool.GetVerifiedTransactions()
		require.Len(t, txs, 1)
		return txs[0]
	}
	require.ErrorIs(t, p.syncDKG(), neorpc.ErrMempoolCapReached)
	require.Zero(t, pool.Count())
	require.ErrorIs(t, p.syncDKG(), context.DeadlineExceeded, "retry a rejected transaction without waiting for expiry")
	first := pending()
	require.Equal(t, rejected.Script, first.Script)
	headerReads := client.headerReads
	for svc.TopBlock(t).Index+1 < first.ValidUntilBlock {
		svc.AddBlockCheckHalt(t)
		_, err := p.syncDKGAt(&svc.TopBlock(t).Header)
		require.NoError(t, err)
		require.Equal(t, first.Hash(), pending().Hash())
	}
	require.Equal(t, headerReads, client.headerReads, "header-driven reconciliation must not fetch the tip")
	svc.AddBlockCheckHalt(t)
	require.NoError(t, p.syncDKG())
	require.Equal(t, headerReads+1, client.headerReads, "reconciliation without a header must fetch the tip")
	replacement := pending()
	require.NotEqual(t, first.Hash(), replacement.Hash())
	require.Equal(t, first.Script, replacement.Script, "retry must reuse the DKG contribution")
	require.Equal(t, 3, sends)
	svc.AddBlockCheckHalt(t, replacement)
}

func TestSecretSharingOnChain(t *testing.T) {
	for _, tc := range []struct{ size, threshold int }{{1, 1}, {2, 2}, {3, 3}, {5, 4}, {7, 5}, {29, 20}} {
		t.Run(strconv.Itoa(tc.size), func(t *testing.T) {
			testSecretSharingOnChain(t, tc.size, tc.threshold)
		})
	}
}

func testSecretSharingOnChain(t *testing.T, size, threshold int) {
	const group = "shares.neofs"
	nns, svc, publisher, members, chain := secretsharingtest.NewChain(t, group, size)
	endpoint := strings.Replace(chain.Endpoint, "http://", "ws://", 1) + "/ws"
	rpc, err := rpcclient.NewWS(t.Context(), endpoint, rpcclient.WSOptions{})
	require.NoError(t, err)
	t.Cleanup(rpc.Close)
	require.NoError(t, rpc.Init())
	client, err := sharing.NewRecoveryClient(rpc)
	require.NoError(t, err)
	reader := contractrpc.NewReader(invoker.New(rpc, nil), chain.Contract)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	log := zap.NewNop()
	paths := make([]string, len(members))
	for i := range members {
		paths[i] = filepath.Join(t.TempDir(), "participant.json")
	}
	fs, err := morphclient.New(members[0].Account().PrivateKey(), morphclient.WithEndpoints([]string{endpoint}), morphclient.WithContext(ctx), morphclient.WithLogger(log))
	require.NoError(t, err)
	t.Cleanup(fs.Close)
	newProcessor := func(i int) *Processor {
		t.Helper()
		p, err := New(fs, chain.Contract, paths[i], members[i].Account(), log)
		require.NoError(t, err)
		return p
	}
	processors := make([]*Processor, len(members))
	for i := range processors {
		processors[i] = newProcessor(i)
	}
	t.Cleanup(func() {
		for _, p := range processors {
			if p != nil {
				require.NoError(t, p.Close(context.WithoutCancel(ctx)))
			}
		}
	})
	mempool := svc.Chain.GetMemPool()
	mine := func(count int) []*transaction.Transaction {
		t.Helper()
		require.Eventually(t, func() bool {
			return len(mempool.GetVerifiedTransactions()) == count
		}, 15*time.Second, 10*time.Millisecond)
		txs := mempool.GetVerifiedTransactions()
		svc.AddBlockCheckHalt(t, txs...)
		return txs
	}
	// Drive one participant through the actual event listener. The others
	// explicitly reconcile to exercise missed and duplicate notifications.
	listen := func(p *Processor) (context.CancelFunc, <-chan error) {
		t.Helper()
		listenCtx, stop := context.WithCancel(ctx)
		sub, err := morphclient.New(members[0].Account().PrivateKey(), morphclient.WithEndpoints([]string{endpoint}), morphclient.WithContext(listenCtx), morphclient.WithLogger(log))
		require.NoError(t, err)
		t.Cleanup(sub.Close)
		listener, err := event.NewListener(event.ListenerParams{Logger: log, Client: sub})
		require.NoError(t, err)
		for _, parser := range p.ListenerNotificationParsers() {
			listener.SetNotificationParser(parser)
		}
		for _, handler := range p.ListenerNotificationHandlers() {
			listener.RegisterNotificationHandler(handler)
		}
		listener.RegisterHeaderHandler(p.HandleHeader)
		require.NoError(t, sub.ReceiveExecutionNotifications([]util.Uint160{chain.Contract}))
		require.NoError(t, sub.ReceiveHeaders())
		ch := make(chan error, 1)
		go listener.ListenWithError(listenCtx, ch)
		return stop, ch
	}
	first := processors[size-1]
	stopDKG, _ := listen(first)
	defer stopDKG()
	start := svc.CommitteeInvoker(svc.Hash).PrepareInvoke(t, "startDKG", svc.TopBlock(t).Timestamp+180_000)
	svc.AddBlockCheckHalt(t, start)
	first.Start(ctx)
	for phase := contractrpc.DKGPhaseKeys; phase <= contractrpc.DKGPhaseConfirmations; phase++ {
		s, err := reader.GetDKG()
		require.NoError(t, err)
		require.Equal(t, int64(phase), s.Phase.Int64())
		require.Equal(t, start.Hash(), s.ID)
		if size > 1 && phase != contractrpc.DKGPhaseKeys {
			// Index zero has not prepared this phase yet. A fresh processor
			// cannot resume from public packets without the private DKG state.
			lost := newProcessor(0)
			require.ErrorContains(t, lost.syncDKG(), "missing local DKG state", "phase %d", phase)
			require.NoError(t, lost.Close(ctx))
		}
		if size == 2 && phase == contractrpc.DKGPhaseConfirmations {
			p := processors[0]
			p.path = filepath.Join(t.TempDir(), "missing", "participant.json")
			require.ErrorContains(t, p.syncDKG(), "persist DKG share before confirmation")
			p.path = paths[0]
			// Retry in the same ceremony, without rerunning the final DKG round.
			require.NoError(t, p.syncDKG())
			require.FileExists(t, paths[0])
		}
		// Only the highest index opens a round. Other signers must wait for
		// the descriptor and the full-width submission mask before simulation.
		for _, p := range processors[:size-1] {
			require.NoError(t, p.syncDKG())
		}
		if size > 1 && phase == contractrpc.DKGPhaseConfirmations {
			// Once the share is durable, restart before broadcasting confirmation.
			require.NoError(t, processors[0].Close(ctx))
			processors[0] = newProcessor(0)
		}
		txs := mine(1)
		for i, p := range processors[:size-1] {
			require.NoError(t, p.syncDKG(), "phase %d, member %d", phase, i)
			require.NoError(t, p.syncDKG(), "duplicate notification before inclusion")
			require.Nil(t, p.issuer.Load())
			if phase == contractrpc.DKGPhaseConfirmations {
				info, err := os.Stat(paths[i])
				require.NoError(t, err)
				require.Equal(t, os.FileMode(0600), info.Mode().Perm())
			}
		}
		if size > 2 {
			txs = append(txs, mine(size-2)...)
			require.NoError(t, processors[0].syncDKG())
		}
		if size > 1 {
			txs = append(txs, mine(1)...)
		}
		var size int
		var fees int64
		for _, tx := range txs {
			require.Equal(t, svc.CheckHalt(t, tx.Hash()).GasConsumed, tx.SystemFee, "phase %d", phase)
			size += tx.Size()
			fees += tx.SystemFee + tx.NetworkFee
		}
		t.Logf("DKG phase %d: %d bytes, fees %d GAS units", phase, size, fees)
	}
	stopDKG()
	committee, err := sharing.ReadActiveCommittee(reader)
	require.NoError(t, err)
	require.Equal(t, size, int(committee.Size))
	require.Equal(t, threshold, int(committee.Threshold))
	pin := committee.Commitment()
	for i, p := range processors {
		require.NoError(t, p.syncDKG())
		require.Equal(t, i, p.issuer.Load().Share.Index())
		require.NoError(t, p.Close(ctx))
		processors[i] = nil
	}

	// Restart only a quorum. No participant can depend on the dealer state.
	for i := range int(committee.Threshold) {
		processors[i] = newProcessor(i)
	}
	p := processors[0]
	require.NoError(t, os.Chmod(paths[0], 0644))
	require.ErrorContains(t, p.syncDKG(), "private regular participant file")
	require.NoError(t, os.Chmod(paths[0], 0600))
	_, err = p.load(start.Hash(), 1)
	require.ErrorContains(t, err, "index mismatch")
	stopResponder, listenerErr := listen(p)
	defer stopResponder()
	p.Start(ctx)
	require.Eventually(t, func() bool { return p.issuer.Load() != nil }, time.Second, time.Millisecond)
	for _, peer := range processors[1:committee.Threshold] {
		require.NoError(t, peer.syncDKG())
	}

	nonce, id := sharing.NewRecordID(publisher.ScriptHash())
	secret := []byte("on-chain threshold recovery")
	key, ciphertext, err := sharing.Encrypt(id, secret)
	require.NoError(t, err)
	capsule, err := sharing.MakeCapsule(committee, id, key)
	require.NoError(t, err)
	expires := svc.TopBlock(t).Timestamp + 180_000
	svc.WithSigners(publisher).Invoke(t, nil, "createThreshold", nonce[:], publisher.ScriptHash(), group, expires, ciphertext, capsule, pin[:])
	contractState := svc.Chain.GetContractState(svc.Hash)
	require.NotNil(t, contractState)
	storageKey := append([]byte{1}, id[:]...)
	value := svc.Chain.GetStorageItem(contractState.ID, storageKey)
	require.NotEmpty(t, value)
	require.LessOrEqual(t, len(storageKey)+len(value), 1024)

	recipient := svc.NewAccount(t).(neotest.SingleSigner)
	recipientKey := &recipient.Account().PrivateKey().PrivateKey
	recoverSecret := func(issuer util.Uint160) ([]byte, error) {
		return sharing.RecoverOnChain(ctx, client, chain.Genesis, chain.Contract, committee, id, recipientKey, issuer, group)
	}
	_, err = recoverSecret(publisher.ScriptHash())
	require.ErrorContains(t, err, "recipient is not a member")
	nns.Invoke(t, nil, "addNeoRecord", group, recipient.ScriptHash())
	_, err = recoverSecret(members[0].ScriptHash())
	require.ErrorContains(t, err, "threshold record issuer or group mismatch")

	type recovery struct {
		secret []byte
		err    error
	}
	result := make(chan recovery, 1)
	go func() {
		opened, err := recoverSecret(publisher.ScriptHash())
		result <- recovery{opened, err}
	}()
	request := mine(1)[0]
	resultLog := svc.CheckHalt(t, request.Hash())
	require.Len(t, resultLog.Events, 1)
	notification := state.ContainedNotificationEvent{Container: request.Hash(), NotificationEvent: resultLog.Events[0]}
	parsed, err := parseShareRequested(&notification)
	require.NoError(t, err)
	notification.Container = util.Uint256{}
	_, err = parseShareRequested(&notification)
	require.ErrorContains(t, err, "does not match the transaction hash")
	mine(1)
	require.NoError(t, p.respond(request.Hash()))
	require.Empty(t, mempool.GetVerifiedTransactions(), "a confirmed answer is not sent twice")
	if threshold > 1 {
		for _, peer := range processors[1 : threshold-1] {
			require.NoError(t, peer.respond(request.Hash()))
		}
		if threshold > 2 {
			mine(threshold - 2)
		}
		responses, err := reader.GetShares(request.Hash())
		require.NoError(t, err)
		require.Len(t, responses, threshold-1)
		select {
		case got := <-result:
			t.Fatalf("recovery returned below threshold: %v", got.err)
		default:
		}
		nns.Invoke(t, nil, "deleteNeoRecord", group, recipient.ScriptHash())
		require.ErrorContains(t, processors[threshold-1].respond(request.Hash()), "recipient is not a member")
		require.Empty(t, mempool.GetVerifiedTransactions())
		nns.Invoke(t, nil, "addNeoRecord", group, recipient.ScriptHash())
		processors[threshold-1].handleShareRequested(parsed)
		mine(1)
	}
	select {
	case got := <-result:
		require.NoError(t, got.err)
		require.Equal(t, secret, got.secret)
	case err := <-listenerErr:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	rpc.Close()
	select {
	case <-client.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = recoverSecret(publisher.ScriptHash())
	require.ErrorIs(t, err, sharing.ErrRecoverySubscriptionClosed)
}
