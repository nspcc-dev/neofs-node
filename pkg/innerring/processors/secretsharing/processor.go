package secretsharing

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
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

const responseWorkers = 8

// Chain is the shared FS-chain client used to process requests and send responses.
type Chain interface {
	actor.RPCActor
	GetBlockHeader(uint32) (*block.Header, error)
}

// Processor answers confirmed FS-chain requests using one private share.
type Processor struct {
	log      *zap.Logger
	pool     *ants.Pool
	genesis  util.Uint256
	hash     util.Uint160
	issuer   sharing.ShareIssuer
	client   Chain
	reader   *contractrpc.ContractReader
	contract *contractrpc.Contract
	index    *big.Int
}

// New creates a processor using the IR's existing FS-chain client. The signer
// must be funded and registered at the private share's index.
func New(client Chain, contractHash util.Uint160, issuer sharing.ShareIssuer, signer *wallet.Account, log *zap.Logger) (*Processor, error) {
	if signer == nil || !signer.CanSign() {
		return nil, errors.New("missing share response signer")
	}
	if err := issuer.Validate(); err != nil {
		return nil, err
	}
	if contractHash == (util.Uint160{}) {
		return nil, errors.New("secret sharing contract hash is required")
	}
	a, err := actor.NewSimple(client, signer)
	if err != nil {
		return nil, fmt.Errorf("create share responder signer: %w", err)
	}
	genesis, err := client.GetBlockHeader(0)
	if err != nil {
		return nil, fmt.Errorf("read FS-chain genesis: %w", err)
	}
	reader := contractrpc.NewReader(invoker.New(client, nil), contractHash)
	index := big.NewInt(int64(issuer.Share.Index()))
	commitment := issuer.Committee.Commitment()
	member, err := reader.GetCommitteeMember(commitment[:], index)
	if err != nil {
		return nil, fmt.Errorf("read committee member at share index %d: %w", issuer.Share.Index(), err)
	}
	if signer.ScriptHash() != member {
		return nil, fmt.Errorf("account %s is not the registered signer at share index %d (expected %s)", signer.ScriptHash(), issuer.Share.Index(), member)
	}
	pool, err := ants.NewPool(responseWorkers, ants.WithNonblocking(true))
	if err != nil {
		return nil, fmt.Errorf("create share response worker pool: %w", err)
	}
	return &Processor{
		log: log, pool: pool, genesis: genesis.Hash(), hash: contractHash, issuer: issuer, client: client,
		reader: reader, contract: contractrpc.New(a, contractHash), index: index,
	}, nil
}

// Close stops the processor and waits for its workers or context cancellation.
func (r *Processor) Close(ctx context.Context) error {
	return r.pool.ReleaseContext(ctx)
}

// ListenerNotificationParsers returns the ShareRequested parser.
func (r *Processor) ListenerNotificationParsers() []event.NotificationParserInfo {
	var p event.NotificationParserInfo
	p.SetType(shareRequestedNotification)
	p.SetScriptHash(r.hash)
	p.SetParser(parseShareRequested)
	return []event.NotificationParserInfo{p}
}

// ListenerNotificationHandlers returns the ShareRequested handler.
func (r *Processor) ListenerNotificationHandlers() []event.NotificationHandlerInfo {
	var h event.NotificationHandlerInfo
	h.SetType(shareRequestedNotification)
	h.SetScriptHash(r.hash)
	h.SetHandler(r.handleShareRequested)
	return []event.NotificationHandlerInfo{h}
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
		err := retryResponse(func() error { return r.respond(id) }, backoff.NewExponentialBackOff(), func(err error, d time.Duration) {
			r.log.Debug("retrying share response", zap.Stringer("request", id), zap.Error(err), zap.Duration("retry-after", d))
		})
		if err != nil {
			r.log.Warn("failed to answer share request", zap.Stringer("request", id), zap.Error(err))
		}
	}); err != nil && !errors.Is(err, ants.ErrPoolClosed) {
		r.log.Warn("share response worker pool drained", zap.Stringer("request", id), zap.Int("capacity", r.pool.Cap()))
	}
}

func retryResponse(respond backoff.Operation, b backoff.BackOff, notify backoff.Notify) error {
	return backoff.RetryNotify(func() error {
		err := respond()
		if err == nil || errors.Is(err, neorpc.ErrMempoolCapReached) ||
			errors.Is(err, neorpc.GASLimitExceededException) || errors.Is(err, morphclient.ErrConnectionLost) {
			return err
		}
		return backoff.Permanent(err)
	}, backoff.WithMaxRetries(b, 2), notify)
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
	exists, err := r.reader.HasShare(id, r.index)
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
	if record.Committee != r.issuer.Committee.Commitment() {
		return nil
	}
	sealed, err := r.issuer.EncryptResponse(r.genesis, r.hash, record, id, request)
	if err != nil {
		return err
	}
	if _, _, err := r.contract.SubmitShare(id, r.index, sealed); err != nil {
		return fmt.Errorf("submit encrypted share: %w", err)
	}
	return nil
}
