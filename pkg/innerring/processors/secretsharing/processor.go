package secretsharing

import (
	"context"
	"crypto/hpke"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/neorpc"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/actor"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/invoker"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/wallet"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
	morphclient "github.com/nspcc-dev/neofs-node/pkg/morph/client"
	"github.com/nspcc-dev/neofs-node/pkg/morph/event"
	sharing "github.com/nspcc-dev/neofs-node/pkg/services/secretsharing"
	"github.com/panjf2000/ants/v2"
	"go.uber.org/zap"
)

const shareRequestedNotification event.Type = "ShareRequested"
const phaseNotification event.Type = "DKGPhaseChanged"

const responseWorkers = 8

// Chain is the shared FS-chain client used to process requests and send responses.
type Chain interface {
	actor.RPCActor
	GetBlockHeader(uint32) (*block.Header, error)
	GetCommittee() (keys.PublicKeys, error)
	NotaryInvokeAsCommittee(util.Uint160, string, uint32, uint32, ...any) error
}

// Processor participates in DKG and answers confirmed share requests on the FS chain.
type Processor struct {
	log         *zap.Logger
	pool        *ants.Pool
	genesis     util.Uint256
	hash        util.Uint160
	issuer      atomic.Pointer[sharing.ShareIssuer]
	client      Chain
	reader      *contractrpc.ContractReader
	contract    *contractrpc.Contract
	signer      util.Uint160
	storageKey  hpke.PrivateKey
	path        string
	wake        chan struct{}
	headerWake  chan struct{}
	dkgHeader   atomic.Pointer[block.Header]
	stopCtx     context.Context
	cancel      context.CancelFunc
	closeOnce   sync.Once
	closed      chan struct{}
	closeErr    error
	wg          sync.WaitGroup
	mu          sync.Mutex
	attempt     attempt
	startWindow uint32
	startVUB    uint32
	startExpiry uint64
}

// New creates a secret sharing processor.
func New(client Chain, contractHash util.Uint160, path string, signer *wallet.Account, log *zap.Logger) (*Processor, error) {
	if signer == nil || !signer.CanSign() {
		return nil, errors.New("missing share response signer")
	}
	if path == "" {
		return nil, errors.New("missing participant path")
	}
	if contractHash == (util.Uint160{}) {
		return nil, errors.New("secret sharing contract hash is required")
	}
	priv, err := signer.PrivateKey().ECDH()
	if err != nil {
		return nil, fmt.Errorf("convert participant key to ECDH: %w", err)
	}
	storageKey, err := hpke.NewDHKEMPrivateKey(priv)
	if err != nil {
		return nil, fmt.Errorf("create participant storage key: %w", err)
	}
	a, err := actor.NewSimple(client, signer)
	if err != nil {
		return nil, fmt.Errorf("create share responder signer: %w", err)
	}
	protocol := a.GetVersion().Protocol
	if protocol.MillisecondsPerBlock <= 0 {
		return nil, errors.New("invalid FS-chain block interval")
	}
	genesis, err := client.GetBlockHeader(0)
	if err != nil {
		return nil, fmt.Errorf("read FS-chain genesis: %w", err)
	}
	reader := contractrpc.NewReader(invoker.New(client, nil), contractHash)
	pool, err := ants.NewPool(responseWorkers, ants.WithNonblocking(true))
	if err != nil {
		return nil, fmt.Errorf("create share response worker pool: %w", err)
	}
	stopCtx, cancel := context.WithCancel(context.Background())
	return &Processor{
		log: log, pool: pool, genesis: genesis.Hash(), hash: contractHash, client: client,
		startWindow: dkgStartWindow(protocol.MillisecondsPerBlock),
		reader:      reader, contract: contractrpc.New(a, contractHash), signer: signer.ScriptHash(),
		storageKey: storageKey, path: path, wake: make(chan struct{}, 1), headerWake: make(chan struct{}, 1),
		stopCtx: stopCtx, cancel: cancel, closed: make(chan struct{}),
	}, nil
}

// Close cancels DKG and response retries. If ctx expires, cleanup continues
// until in-flight RPC calls finish and the private share can be cleared safely.
func (r *Processor) Close(ctx context.Context) error {
	r.closeOnce.Do(func() {
		r.cancel()
		go func() {
			defer close(r.closed)
			// The caller's deadline bounds Close, not the lifetime of the keys.
			r.closeErr = r.pool.ReleaseContext(context.WithoutCancel(ctx))
			r.wg.Wait()
			r.mu.Lock()
			defer r.mu.Unlock()
			if issuer := r.issuer.Swap(nil); issuer != nil {
				issuer.Share.Clear()
			}
			r.attempt.reset(util.Uint256{})
			r.storageKey = nil
		}()
	})
	select {
	case <-r.closed:
		return r.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ListenerNotificationParsers returns request and DKG phase parsers.
func (r *Processor) ListenerNotificationParsers() []event.NotificationParserInfo {
	var p event.NotificationParserInfo
	p.SetType(shareRequestedNotification)
	p.SetScriptHash(r.hash)
	p.SetParser(parseShareRequested)
	var phase event.NotificationParserInfo
	phase.SetType(phaseNotification)
	phase.SetScriptHash(r.hash)
	phase.SetParser(parsePhase)
	return []event.NotificationParserInfo{p, phase}
}

// ListenerNotificationHandlers returns request and DKG phase handlers.
func (r *Processor) ListenerNotificationHandlers() []event.NotificationHandlerInfo {
	var h event.NotificationHandlerInfo
	h.SetType(shareRequestedNotification)
	h.SetScriptHash(r.hash)
	h.SetHandler(r.handleShareRequested)
	var phase event.NotificationHandlerInfo
	phase.SetType(phaseNotification)
	phase.SetScriptHash(r.hash)
	phase.SetHandler(func(event.Event) { r.scheduleDKG() })
	return []event.NotificationHandlerInfo{h, phase}
}

// ListenerNotaryParsers returns no notary event parsers.
func (r *Processor) ListenerNotaryParsers() []event.NotaryParserInfo { return nil }

// ListenerNotaryHandlers returns no notary event handlers.
func (r *Processor) ListenerNotaryHandlers() []event.NotaryHandlerInfo { return nil }

// TimersHandlers returns no timer handlers.
func (r *Processor) TimersHandlers() []event.NotificationHandlerInfo { return nil }

type shareRequested struct {
	contractrpc.ShareRequestedEvent
}

func (shareRequested) MorphEvent() {}

func parseShareRequested(n *state.ContainedNotificationEvent) (event.Event, error) {
	var req shareRequested
	if err := req.FromStackItem(n.Item); err != nil {
		return nil, fmt.Errorf("parse share request notification: %w", err)
	}
	if req.RequestID != n.Container {
		return nil, errors.New("share request ID does not match the transaction hash")
	}
	return req, nil
}

func (r *Processor) handleShareRequested(ev event.Event) {
	id := ev.(shareRequested).RequestID
	if err := r.pool.Submit(func() {
		err := retryResponse(r.stopCtx, func() error { return r.respond(id) }, backoff.NewExponentialBackOff(), func(err error, d time.Duration) {
			r.log.Debug("retrying share response", zap.Stringer("request", id), zap.Error(err), zap.Duration("retry-after", d))
		})
		if err != nil && r.stopCtx.Err() == nil {
			r.log.Warn("failed to answer share request", zap.Stringer("request", id), zap.Error(err))
		}
	}); err != nil && !errors.Is(err, ants.ErrPoolClosed) {
		r.log.Warn("share response worker pool drained", zap.Stringer("request", id), zap.Int("capacity", r.pool.Cap()))
	}
}

func retryResponse(ctx context.Context, respond backoff.Operation, b backoff.BackOff, notify backoff.Notify) error {
	return backoff.RetryNotify(func() error {
		if err := ctx.Err(); err != nil {
			return backoff.Permanent(err)
		}
		err := respond()
		if err == nil || errors.Is(err, neorpc.ErrMempoolCapReached) ||
			errors.Is(err, neorpc.GASLimitExceededException) || errors.Is(err, morphclient.ErrConnectionLost) {
			return err
		}
		return backoff.Permanent(err)
	}, backoff.WithContext(backoff.WithMaxRetries(b, 2), ctx), notify)
}

func chainTip(client Chain) (*block.Header, error) {
	count, err := client.GetBlockCount()
	if err != nil {
		return nil, fmt.Errorf("read FS-chain block count: %w", err)
	}
	if count == 0 {
		return nil, errors.New("empty FS chain")
	}
	header, err := client.GetBlockHeader(count - 1)
	if err != nil {
		return nil, fmt.Errorf("read FS-chain tip: %w", err)
	}
	return header, nil
}

func (r *Processor) respond(id util.Uint256) error {
	issuer := r.issuer.Load()
	if issuer == nil {
		// The first request can race the activation notification.
		if err := r.syncDKG(); err != nil {
			return err
		}
		issuer = r.issuer.Load()
		if issuer == nil {
			return nil
		}
	}
	index := big.NewInt(int64(issuer.Share.Index()))
	exists, err := r.reader.HasShare(id, index)
	if err != nil || exists {
		return err
	}
	request, err := sharing.ReadShareRequest(r.reader, id)
	if err != nil {
		return err
	}
	tip, err := chainTip(r.client)
	if err != nil {
		return err
	}
	if request.Deadline <= tip.Timestamp {
		return nil
	}
	// Verify the current policy before creating transaction arguments; a
	// fault on submission does not keep those arguments private.
	record, err := sharing.ReadAuthorizedRecord(r.reader, request.Record, request.PublicKey)
	if err != nil {
		return err
	}
	if record.Committee != issuer.Committee.Commitment() {
		return nil
	}
	sealed, err := issuer.EncryptResponse(r.genesis, r.hash, record, id, request)
	if err != nil {
		return err
	}
	if err := r.stopCtx.Err(); err != nil {
		return err
	}
	if _, _, err := r.contract.SubmitShare(id, index, sealed); err != nil {
		return fmt.Errorf("submit encrypted share: %w", err)
	}
	return nil
}
