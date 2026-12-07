package secretsharing

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hpke"
	"errors"
	"fmt"
	"sync"

	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/actor"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/invoker"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/wallet"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
	"github.com/smartcontractkit/tdh2/go/tdh2/lib/group/nist"
	"github.com/smartcontractkit/tdh2/go/tdh2/tdh2"
)

// ErrRecoverySubscriptionClosed means recovery cannot wait for new blocks.
var ErrRecoverySubscriptionClosed = errors.New("FS-chain recovery header subscription closed")

// RecoveryClient shares one header subscription across concurrent recoveries.
// Closing the underlying WS client also stops the subscription.
type RecoveryClient struct {
	*rpcclient.WSClient
	mu        sync.Mutex
	next      chan struct{}
	timestamp uint64
	done      chan struct{}
	stop      context.CancelFunc
}

// NewRecoveryClient subscribes to new blocks using an initialized WS client.
// To unsubscribe without closing the connection, use [RecoveryClient.UnsubscribeAll]
// rather than unsubscribing directly on the underlying WS client.
func NewRecoveryClient(client *rpcclient.WSClient) (*RecoveryClient, error) {
	headers := make(chan *block.Header, 1)
	if _, err := client.ReceiveHeadersOfAddedBlocks(nil, headers); err != nil {
		return nil, fmt.Errorf("subscribe to FS-chain headers: %w", err)
	}
	ctx, stop := context.WithCancel(client.Context())
	c := &RecoveryClient{WSClient: client, next: make(chan struct{}), done: make(chan struct{}), stop: stop}
	go func() {
		defer close(c.done)
		defer stop()
		for {
			select {
			case <-ctx.Done():
				return
			case header, ok := <-headers:
				if !ok {
					return
				}
				c.mu.Lock()
				c.timestamp = header.Timestamp
				close(c.next)
				c.next = make(chan struct{})
				c.mu.Unlock()
			}
		}
	}()
	return c, nil
}

// UnsubscribeAll removes all subscriptions from the shared WS connection and
// stops the recovery listener. neo-go does not close channels on unsubscription.
func (c *RecoveryClient) UnsubscribeAll() error {
	// Keep draining headers until the RPC finishes.
	if err := c.WSClient.UnsubscribeAll(); err != nil {
		return err
	}
	c.stop()
	return nil
}

// Done closes when notifications stop, including on disconnect or missed events.
func (c *RecoveryClient) Done() <-chan struct{} { return c.done }

func (c *RecoveryClient) blockState() (<-chan struct{}, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.next, c.timestamp
}

// RecoverOnChain requests shares on the FS chain and opens them locally using
// the recipient's Neo key. The corresponding account pays for the request.
// The issuer and group must come from an authenticated application reference.
// The caller supplies a subscribed client for the chain identified by genesis.
func RecoverOnChain(ctx context.Context, client *RecoveryClient, genesis util.Uint256, contractHash util.Uint160, c Committee, id ID, key *ecdsa.PrivateKey, issuer util.Uint160, group string) ([]byte, error) {
	if key == nil || key.Curve != elliptic.P256() {
		return nil, errors.New("recipient key is not P-256")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-client.Done():
		return nil, ErrRecoverySubscriptionClosed
	default:
	}
	reader := contractrpc.NewReader(invoker.New(client, nil), contractHash)
	pub := (*keys.PublicKey)(&key.PublicKey)
	record, err := boundRecord(reader, id, pub, issuer, group)
	if err != nil {
		return nil, err
	}
	committeeKey, err := c.key()
	if err != nil {
		return nil, err
	}
	capsule, err := recordCapsule(record, c, id, committeeKey)
	if err != nil {
		return nil, err
	}
	priv, err := key.ECDH()
	if err != nil {
		return nil, err
	}
	hpkeKey, err := hpke.NewDHKEMPrivateKey(priv)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a, err := actor.NewSimple(client, wallet.NewAccountFromPrivateKey(&keys.PrivateKey{PrivateKey: *key}))
	if err != nil {
		return nil, fmt.Errorf("create request signer: %w", err)
	}
	contract := contractrpc.New(a, contractHash)
	requestID, vub, err := contract.RequestShare(id[:], pub.GetScriptHash(), pub)
	if _, err := a.WaitSuccess(ctx, requestID, vub, err); err != nil {
		return nil, fmt.Errorf("confirm share request: %w", err)
	}
	request, err := ReadShareRequest(reader, requestID)
	if err != nil {
		return nil, err
	}
	if request.Record != id || !request.PublicKey.Equal(pub) {
		return nil, errors.New("share request does not match recipient or record")
	}
	info := chainShareContext(genesis, contractHash, record, requestID, id, pub)
	for ctx.Err() == nil {
		// Arm the wait before reading so a block arriving during the RPC call
		// cannot leave recovery waiting for a later block.
		next, timestamp := client.blockState()
		responses, err := reader.GetShares(requestID)
		if err != nil {
			return nil, fmt.Errorf("read encrypted responses: %w", err)
		}
		shares := openChainShares(responses, hpkeKey, info, c.Size, committeeKey, capsule)
		if len(shares) >= int(c.Threshold) {
			dek, err := capsule.CombineShares(nist.NewP256(), shares[:c.Threshold], int(c.Threshold), int(c.Size))
			defer clear(dek)
			if err != nil || len(dek) != len(DataKey{}) {
				return nil, errors.New("invalid reconstructed data key")
			}
			return decrypt(id, (*DataKey)(dek), record.Ciphertext)
		}
		if timestamp >= request.Deadline {
			return nil, fmt.Errorf("share request expired: %d of %d valid shares", len(shares), c.Threshold)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-client.Done():
			return nil, ErrRecoverySubscriptionClosed
		case <-next:
		}
	}
	return nil, ctx.Err()
}

func openChainShares(responses [][]byte, key hpke.PrivateKey, info []byte, size uint8, pub *tdh2.PublicKey, capsule *tdh2.Ciphertext) []*tdh2.DecryptionShare {
	seen := make([]bool, size)
	var shares []*tdh2.DecryptionShare
	for _, response := range responses {
		data, err := hpke.Open(key, hpke.HKDFSHA256(), hpke.AES256GCM(), info, response)
		if err != nil {
			continue
		}
		share := new(tdh2.DecryptionShare)
		if share.Unmarshal(data) != nil || share.Index() < 0 || share.Index() >= int(size) || seen[share.Index()] || tdh2.VerifyShare(pub, capsule, share) != nil {
			continue
		}
		seen[share.Index()] = true
		shares = append(shares, share)
	}
	return shares
}
