package secretsharing

import (
	"context"
	"crypto/sha256"
	"strings"
	"testing"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/neotest"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/invoker"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
	"github.com/nspcc-dev/neofs-node/internal/testutil/secretsharingtest"
	"github.com/stretchr/testify/require"
)

func TestRecoveryClientHeaders(t *testing.T) {
	_, svc, _, _, chain := secretsharingtest.NewChain(t, "shares.neofs", 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ws, err := rpcclient.NewWS(ctx, strings.Replace(chain.Endpoint, "http://", "ws://", 1)+"/ws", rpcclient.WSOptions{})
	require.NoError(t, err)
	t.Cleanup(ws.Close)
	require.NoError(t, ws.Init())
	client, err := NewRecoveryClient(ws)
	require.NoError(t, err)

	first, _ := client.blockState()
	second, _ := client.blockState()
	svc.AddBlockCheckHalt(t)
	for _, next := range []<-chan struct{}{first, second} {
		select {
		case <-next:
		case <-ctx.Done():
			t.Fatal("new header did not wake all waiters")
		}
	}
	next, timestamp := client.blockState()
	require.Equal(t, svc.TopBlock(t).Timestamp, timestamp)
	select {
	case <-next:
		t.Fatal("the next block has not arrived")
	default:
	}

	ws.Close()
	select {
	case <-client.Done():
	case <-ctx.Done():
		t.Fatal("disconnect did not close the subscription")
	}
}

func TestRecoveryClientUnsubscribe(t *testing.T) {
	_, _, _, _, chain := secretsharingtest.NewChain(t, "shares.neofs", 1)
	for _, tc := range []string{"unsubscribe all", "underlying client unsubscribed before close"} {
		t.Run(tc, func(t *testing.T) {
			ws, err := rpcclient.NewWS(t.Context(), strings.Replace(chain.Endpoint, "http://", "ws://", 1)+"/ws", rpcclient.WSOptions{})
			require.NoError(t, err)
			t.Cleanup(ws.Close)
			require.NoError(t, ws.Init())
			client, err := NewRecoveryClient(ws)
			require.NoError(t, err)
			if tc == "unsubscribe all" {
				require.NoError(t, client.UnsubscribeAll())
			} else {
				require.NoError(t, ws.UnsubscribeAll())
				ws.Close()
			}
			select {
			case <-client.Done():
			case <-time.After(time.Second):
				t.Fatal("header listener did not stop")
			}
		})
	}
}

func TestSecretSharingRPC(t *testing.T) {
	const secretGroup = "secretgroup.neofs"
	nns, svc, issuer, members, chain := secretsharingtest.NewChain(t, secretGroup, 3)
	client, err := rpcclient.New(t.Context(), chain.Endpoint, rpcclient.Options{})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	expires := int64(nns.TopBlock(t).Timestamp) + 60_000
	b := nns.NewAccount(t).(neotest.SingleSigner).Account().PrivateKey()
	nonce, id := NewRecordID(issuer.ScriptHash())
	ciphertext, capsule := []byte{1}, []byte{2}
	// Activate a committee to exercise the contract's access policy.
	tx := svc.CommitteeInvoker(svc.Hash).PrepareInvoke(t, "startDKG", expires)
	svc.AddBlockCheckHalt(t, tx)
	descriptor := []byte("test descriptor")
	committee := sha256.Sum256(descriptor)
	for _, round := range []struct {
		method  string
		payload []byte
	}{
		{"submitDKGKey", append([]byte{4}, make([]byte, pointSize-1)...)},
		{"submitDKGDeals", make([]byte, 3*pointSize+2*dealSize+signatureSize)},
		{"submitDKGResponse", make([]byte, signatureSize)},
		{"confirmDKG", descriptor},
	} {
		for i, m := range members {
			svc.WithSigners(m).Invoke(t, nil, round.method, tx.Hash(), i, round.payload)
		}
	}
	svc.WithSigners(issuer).Invoke(t, nil, "createThreshold", nonce[:], issuer.ScriptHash(), secretGroup, expires, ciphertext, capsule, committee[:])
	reader := contractrpc.NewReader(invoker.New(client, nil), chain.Contract)
	_, err = ReadShareRequest(reader, tx.Hash()) // The DKG transaction is not a share request.
	require.ErrorIs(t, err, ErrRecordAccessDenied)
	require.ErrorContains(t, err, "request not found")
	_, err = reader.GetThresholdRecord(id[:], b.PublicKey())
	require.ErrorContains(t, err, "recipient is not a member")
	nns.Invoke(t, nil, "addNeoRecord", secretGroup, b.GetScriptHash())
	record, err := reader.GetThresholdRecord(id[:], b.PublicKey())
	require.NoError(t, err)
	require.Equal(t, contractrpc.ThresholdRecord{
		Ciphertext: ciphertext, Capsule: capsule, Committee: committee, Issuer: issuer.ScriptHash(), Group: secretGroup,
	}, record)
	require.NoError(t, AuthorizeOnChain(t.Context(), client, chain.Contract, id, b.PublicKey(), issuer.ScriptHash(), secretGroup))
	require.ErrorIs(t, AuthorizeOnChain(t.Context(), client, chain.Contract, id, b.PublicKey(), issuer.ScriptHash(), "wrong.neofs"), ErrRecordAccessDenied)
	require.Empty(t, svc.Chain.GetMemPool().GetVerifiedTransactions(), "authorization alone does not submit a request")

	missingContract := chain.Contract
	missingContract[0] ^= 1
	err = AuthorizeOnChain(t.Context(), client, missingContract, id, b.PublicKey(), issuer.ScriptHash(), secretGroup)
	require.ErrorContains(t, err, "not found")
	require.NotErrorIs(t, err, ErrRecordAccessDenied)

	nns.Invoke(t, nil, "deleteNeoRecord", secretGroup, b.GetScriptHash())
	_, err = reader.GetThresholdRecord(id[:], b.PublicKey())
	require.ErrorContains(t, err, "recipient is not a member")
	require.ErrorIs(t, AuthorizeOnChain(t.Context(), client, chain.Contract, id, b.PublicKey(), issuer.ScriptHash(), secretGroup), ErrRecordAccessDenied)
}
