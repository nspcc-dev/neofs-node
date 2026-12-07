package secretsharing

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/drand/kyber/util/random"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	"github.com/nspcc-dev/neo-go/pkg/neorpc"
	"github.com/nspcc-dev/neo-go/pkg/neotest"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neofs-node/internal/testutil/secretsharingtest"
	morphclient "github.com/nspcc-dev/neofs-node/pkg/morph/client"
	"github.com/nspcc-dev/neofs-node/pkg/morph/event"
	sharing "github.com/nspcc-dev/neofs-node/pkg/services/secretsharing"
	"github.com/smartcontractkit/tdh2/go/tdh2/lib/group/nist"
	"github.com/smartcontractkit/tdh2/go/tdh2/tdh2"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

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
			err := retryResponse(func() error {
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

func TestSecretSharingOnChain(t *testing.T) {
	const group = "shares.neofs"
	nns, svc, publisher, chain := secretsharingtest.NewChain(t, group)
	endpoint := strings.Replace(chain.Endpoint, "http://", "ws://", 1) + "/ws"
	rpc, err := rpcclient.NewWS(t.Context(), endpoint, rpcclient.WSOptions{})
	require.NoError(t, err)
	t.Cleanup(rpc.Close)
	require.NoError(t, rpc.Init())
	client, err := sharing.NewRecoveryClient(rpc)
	require.NoError(t, err)
	master, pub, shares, err := tdh2.GenerateKeys(nist.NewP256(), nil, 2, 2, random.New())
	require.NoError(t, err)
	master.Clear()
	for _, share := range shares {
		t.Cleanup(share.Clear)
	}
	publicKey, err := pub.Marshal()
	require.NoError(t, err)
	committee := sharing.Committee{Epoch: 1, Threshold: 2, Size: 2, PublicKey: publicKey}
	pin := committee.Commitment()
	first := svc.NewAccount(t).(neotest.SingleSigner)
	second := svc.NewAccount(t).(neotest.SingleSigner)
	svc.CommitteeInvoker(svc.Hash).Invoke(t, nil, "registerCommittee", pin[:], []any{first.ScriptHash(), second.ScriptHash()})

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
	require.LessOrEqual(t, len(storageKey)+len(value), 1024, "secret record should use at most 1 KiB of logical state")

	recipient := svc.NewAccount(t).(neotest.SingleSigner)
	recipientKey := &recipient.Account().PrivateKey().PrivateKey
	_, err = sharing.RecoverOnChain(t.Context(), client, chain.Genesis, chain.Contract, committee, id, recipientKey, publisher.ScriptHash(), group)
	require.ErrorContains(t, err, "recipient is not a member")
	nns.Invoke(t, nil, "addNeoRecord", group, recipient.ScriptHash())
	_, err = sharing.RecoverOnChain(t.Context(), client, chain.Genesis, chain.Contract, committee, id, recipientKey, first.ScriptHash(), group)
	require.ErrorContains(t, err, "threshold record issuer or group mismatch")

	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	log := zap.NewNop()
	fs, err := morphclient.New(first.Account().PrivateKey(), morphclient.WithEndpoints([]string{endpoint}), morphclient.WithContext(ctx), morphclient.WithLogger(log))
	require.NoError(t, err)
	t.Cleanup(fs.Close)
	t.Run("reject share from another committee", func(t *testing.T) {
		master, _, foreign, err := tdh2.GenerateKeys(nist.NewP256(), nil, 2, 2, random.New())
		require.NoError(t, err)
		master.Clear()
		for _, share := range foreign {
			t.Cleanup(share.Clear)
		}
		p, err := New(fs, chain.Contract, sharing.ShareIssuer{Committee: committee, Share: foreign[0]}, first.Account(), log)
		require.ErrorContains(t, err, "private share does not match committee public key")
		require.Nil(t, p)
	})
	t.Run("reject signer at another share index", func(t *testing.T) {
		p, err := New(fs, chain.Contract, sharing.ShareIssuer{Committee: committee, Share: shares[0]}, second.Account(), log)
		require.ErrorContains(t, err, "not the registered signer at share index 0")
		require.Nil(t, p)
	})
	t.Run("reject unregistered committee", func(t *testing.T) {
		unregistered := committee
		unregistered.Epoch++
		p, err := New(fs, chain.Contract, sharing.ShareIssuer{Committee: unregistered, Share: shares[0]}, first.Account(), log)
		require.ErrorContains(t, err, "committee not registered")
		require.Nil(t, p)
	})
	newProcessor := func(index int, signer neotest.SingleSigner) *Processor {
		t.Helper()
		p, err := New(fs, chain.Contract, sharing.ShareIssuer{Committee: committee, Share: shares[index]}, signer.Account(), log)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, p.Close(context.WithoutCancel(ctx))) })
		return p
	}

	type recovery struct {
		secret []byte
		err    error
	}
	p := newProcessor(0, first)
	listener, err := event.NewListener(event.ListenerParams{Logger: log, Client: fs})
	require.NoError(t, err)
	for _, parser := range p.ListenerNotificationParsers() {
		listener.SetNotificationParser(parser)
	}
	for _, handler := range p.ListenerNotificationHandlers() {
		listener.RegisterNotificationHandler(handler)
	}
	// Subscribe before mining the request so it cannot race the listener's startup.
	require.NoError(t, fs.ReceiveExecutionNotifications([]util.Uint160{chain.Contract}))
	listenerErr := make(chan error, 1)
	go listener.ListenWithError(ctx, listenerErr)

	result := make(chan recovery, 1)
	go func() {
		opened, err := sharing.RecoverOnChain(ctx, client, chain.Genesis, chain.Contract, committee, id, recipientKey, publisher.ScriptHash(), group)
		result <- recovery{opened, err}
	}()

	mempool := svc.Chain.GetMemPool()
	mine := func() *transaction.Transaction {
		t.Helper()
		require.Eventually(t, func() bool {
			return len(mempool.GetVerifiedTransactions()) == 1
		}, 5*time.Second, 10*time.Millisecond)
		txs := mempool.GetVerifiedTransactions()
		svc.AddBlockCheckHalt(t, txs...)
		return txs[0]
	}
	request := mine()
	t.Logf("request: %d bytes, fees %d GAS units", request.Size(), request.SystemFee+request.NetworkFee)

	resultLog := svc.CheckHalt(t, request.Hash())
	require.Len(t, resultLog.Events, 1)
	notification := state.ContainedNotificationEvent{Container: request.Hash(), NotificationEvent: resultLog.Events[0]}
	parsed, err := parseShareRequested(&notification)
	require.NoError(t, err)
	require.Equal(t, request.Hash(), parsed.(shareRequested).RequestID)
	invalid := notification
	invalid.Container = util.Uint256{}
	_, err = parseShareRequested(&invalid)
	require.ErrorContains(t, err, "does not match the transaction hash")

	answer := mine()
	t.Logf("first response: %d bytes, fees %d GAS units", answer.Size(), answer.SystemFee+answer.NetworkFee)
	responses, err := p.reader.GetShares(request.Hash())
	require.NoError(t, err)
	require.Len(t, responses, 1)

	require.NoError(t, p.respond(request.Hash()))
	require.Empty(t, mempool.GetVerifiedTransactions(), "a confirmed answer is not sent twice")
	select {
	case got := <-result:
		t.Fatalf("recovery returned before two shares were submitted: %v", got.err)
	default:
	}

	nns.Invoke(t, nil, "deleteNeoRecord", group, recipient.ScriptHash())
	secondProcessor := newProcessor(1, second)
	require.ErrorContains(t, secondProcessor.respond(request.Hash()), "recipient is not a member")
	require.Empty(t, mempool.GetVerifiedTransactions(), "revocation stops publication, not just contract acceptance")
	nns.Invoke(t, nil, "addNeoRecord", group, recipient.ScriptHash())
	secondProcessor.handleShareRequested(parsed)
	answer = mine()
	t.Logf("second response: %d bytes, fees %d GAS units", answer.Size(), answer.SystemFee+answer.NetworkFee)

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
	_, err = sharing.RecoverOnChain(ctx, client, chain.Genesis, chain.Contract, committee, id, recipientKey, publisher.ScriptHash(), group)
	require.ErrorIs(t, err, sharing.ErrRecoverySubscriptionClosed)
}
