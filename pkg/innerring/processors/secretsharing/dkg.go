package secretsharing

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/neorpc"
	"github.com/nspcc-dev/neo-go/pkg/util"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
	morphclient "github.com/nspcc-dev/neofs-node/pkg/morph/client"
	"github.com/nspcc-dev/neofs-node/pkg/morph/event"
	sharing "github.com/nspcc-dev/neofs-node/pkg/services/secretsharing"
	"go.uber.org/zap"
)

const dkgLifetime = 10 * time.Minute

type attempt struct {
	id              util.Uint256
	phase           int
	dkg             *sharing.DKG
	descriptor      []byte
	failed          error
	validUntilBlock uint32
	pendingShare    *sharing.ShareIssuer // Finished but not yet durably saved.
}

func (a *attempt) reset(id util.Uint256) {
	if a.pendingShare != nil {
		a.pendingShare.Share.Clear()
	}
	*a = attempt{id: id}
}

type phaseChanged struct {
	contractrpc.DKGPhaseChangedEvent
}

func (phaseChanged) MorphEvent() {}

func parsePhase(n *state.ContainedNotificationEvent) (event.Event, error) {
	var e phaseChanged
	if err := e.FromStackItem(n.Item); err != nil {
		return nil, err
	}
	return e, nil
}

// HandleHeader schedules DKG reconciliation on a new FS-chain block, even
// when no phase change notification was emitted.
func (r *Processor) HandleHeader(header *block.Header) {
	r.dkgHeader.Store(header)
	select {
	case r.headerWake <- struct{}{}:
	default:
	}
}

func (r *Processor) scheduleDKG() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Start reconciles DKG at startup and on chain events until the local share is
// ready, the active committee excludes this node, or the processor stops.
func (r *Processor) Start(ctx context.Context) {
	r.wg.Go(func() {
		var tip *block.Header
		var lastErr string
		for ctx.Err() == nil && r.stopCtx.Err() == nil {
			done, err := r.syncDKGAt(tip)
			if err == nil {
				lastErr = ""
			} else if msg := err.Error(); msg != lastErr && r.stopCtx.Err() == nil {
				r.log.Warn("failed to synchronize secret sharing DKG", zap.Error(err))
				lastErr = msg
			}
			if done {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-r.stopCtx.Done():
				return
			case <-r.wake:
				// Phase notifications can arrive ahead of the matching header.
				tip = nil
			case <-r.headerWake:
				tip = r.dkgHeader.Load()
			}
		}
	})
}

// Size the window for half the ceremony lifetime at the nominal block
// interval, capped at the usual 100-block FS-chain signing window.
func dkgStartWindow(msPerBlock int) uint32 {
	return uint32(min(100, max(2, (dkgLifetime/2).Milliseconds()/int64(msPerBlock))))
}

// startDKG signs the same committee transaction on every IR in a block window.
// Derive the deadline from a shared block, not the local clock or latest tip.
func (r *Processor) startDKG(tip *block.Header) error {
	// The contract rejects the old start after its deadline even if Notary can still relay it.
	if tip.Index == 0 || (tip.Index < r.startVUB && tip.Timestamp < r.startExpiry) {
		return nil
	}
	// Start at block one: the genesis timestamp can predate the network launch.
	first := tip.Index - (tip.Index-1)%r.startWindow
	vub := first + r.startWindow - 1
	if tip.Index >= vub {
		return nil
	}
	committee, err := r.client.GetCommittee()
	if err != nil {
		return fmt.Errorf("read DKG committee: %w", err)
	}
	for _, key := range committee {
		if key.GetScriptHash() != r.signer {
			continue
		}
		anchor, err := r.dkgStartAnchor(first, tip)
		if err != nil {
			return err
		}
		deadline := anchor.Timestamp + uint64(dkgLifetime.Milliseconds())
		if err := r.stopCtx.Err(); err != nil {
			return err
		}
		if err := r.client.NotaryInvokeAsCommittee(r.hash, "startDKG", anchor.Index, vub, deadline); err != nil {
			return fmt.Errorf("submit DKG start to Notary: %w", err)
		}
		r.startVUB = vub
		r.startExpiry = deadline
		r.log.Info("submitted DKG start to Notary", zap.Uint32("valid_until_block", vub), zap.Uint64("deadline", deadline))
		break
	}
	return nil
}

// dkgStartAnchor advances to the first block at or after each expired
// deadline so signers on different tips still use the same anchor.
func (r *Processor) dkgStartAnchor(first uint32, tip *block.Header) (*block.Header, error) {
	for first < tip.Index {
		anchor, err := r.client.GetBlockHeader(first)
		if err != nil {
			return nil, fmt.Errorf("read DKG start block %d: %w", first, err)
		}
		deadline := anchor.Timestamp + uint64(dkgLifetime.Milliseconds())
		if tip.Timestamp < deadline {
			return anchor, nil
		}
		// Header timestamps increase with height and the tip has reached the deadline.
		lo, hi := first+1, tip.Index
		for lo < hi {
			mid := lo + (hi-lo)/2
			header, err := r.client.GetBlockHeader(mid)
			if err != nil {
				return nil, fmt.Errorf("read DKG start block %d: %w", mid, err)
			}
			if header.Timestamp < deadline {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		first = lo
	}
	return tip, nil
}

func (r *Processor) syncDKG() error {
	_, err := r.syncDKGAt(nil)
	return err
}

// syncDKGAt reports whether background reconciliation can stop.
func (r *Processor) syncDKGAt(tip *block.Header) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.stopCtx.Err(); err != nil {
		return false, err
	}
	if r.issuer.Load() != nil {
		return true, nil
	}
	s, err := r.reader.GetDKG()
	if err != nil {
		return false, err
	}
	size := len(s.Members)
	if !s.Phase.IsInt64() || s.Phase.Int64() < contractrpc.DKGPhaseNone || s.Phase.Int64() > contractrpc.DKGPhaseActive ||
		(size == 0 && s.Phase.Int64() != contractrpc.DKGPhaseNone) || size > math.MaxUint8 || !s.Deadline.IsUint64() || s.Submitted.Sign() < 0 || s.Submitted.BitLen() > size {
		return false, errors.New("invalid DKG state")
	}
	phase := int(s.Phase.Int64())
	index := slices.Index(s.Members, r.signer)
	if phase == contractrpc.DKGPhaseActive {
		if index < 0 {
			r.attempt.reset(util.Uint256{})
			return true, nil // The active committee cannot be replaced.
		}
		err := r.activate(s.ID, index)
		return err == nil, err
	}
	if tip == nil {
		tip, err = chainTip(r.client)
		if err != nil {
			return false, err
		}
	}
	if phase == contractrpc.DKGPhaseNone || tip.Timestamp >= s.Deadline.Uint64() {
		if r.attempt.phase != contractrpc.DKGPhaseNone {
			r.log.Warn("DKG attempt expired", zap.Stringer("session", s.ID), zap.Int("phase", phase), zap.String("submitted_mask", s.Submitted.Text(16)))
		}
		r.attempt.reset(util.Uint256{})
		return false, r.startDKG(tip)
	}
	r.startVUB, r.startExpiry = 0, 0
	if r.attempt.id != s.ID {
		r.attempt.reset(s.ID)
	}
	if index < 0 {
		return false, nil
	}
	a := &r.attempt
	if s.Submitted.Bit(index) != 0 || phase < a.phase {
		return false, nil
	}
	if a.failed != nil {
		return false, a.failed
	}
	if a.phase != phase {
		if err := r.prepare(phase, index, size); err != nil {
			return false, err
		}
		a.phase = phase
		a.validUntilBlock = 0
	}
	// Don't sign another transaction while the original can still be included.
	if tip.Index < a.validUntilBlock || !canSubmit(s.Submitted, index, size) {
		return false, nil
	}
	if err := r.stopCtx.Err(); err != nil {
		return false, err
	}
	i := big.NewInt(int64(index))
	switch phase {
	case contractrpc.DKGPhaseKeys:
		_, a.validUntilBlock, err = r.contract.SubmitDKGKey(s.ID, i, a.dkg.Packet())
	case contractrpc.DKGPhaseDeals:
		_, a.validUntilBlock, err = r.contract.SubmitDKGDeals(s.ID, i, a.dkg.Packet())
	case contractrpc.DKGPhaseResponses:
		_, a.validUntilBlock, err = r.contract.SubmitDKGResponse(s.ID, i, a.dkg.Packet())
	case contractrpc.DKGPhaseConfirmations:
		_, a.validUntilBlock, err = r.contract.ConfirmDKG(s.ID, i, a.descriptor)
	}
	// SendCall returns a validity bound even if the relay failed. Keep it on
	// ambiguous failures (e.g. a lost reply) and when the transaction is known.
	if err != nil && relayRejected(err) {
		a.validUntilBlock = 0
	}
	return false, err
}

func relayRejected(err error) bool {
	if errors.Is(err, morphclient.ErrConnectionLost) {
		// The morph client had no connection and did not call SendRawTransaction.
		return true
	}
	rpcErr, ok := errors.AsType[*neorpc.Error](err)
	if !ok {
		return false
	}
	switch rpcErr.Code {
	case neorpc.ErrMempoolCapReachedCode, neorpc.ErrVerificationFailedCode,
		neorpc.ErrInsufficientNetworkFeeCode, neorpc.ErrInsufficientFundsCode,
		neorpc.ErrPolicyFailedCode, neorpc.ErrExpiredTransactionCode,
		neorpc.ErrInvalidScriptCode, neorpc.ErrInvalidAttributeCode, neorpc.ErrInvalidSignatureCode,
		neorpc.ErrInvalidSizeCode, neorpc.ErrInvalidVerificationFunctionCode:
		return true
	default:
		return false
	}
}

// canSubmit reports whether it is the member's turn to submit in the DKG phase.
// The highest index submits first and index zero last so fee estimation
// accounts for the first submission and the phase transition.
func canSubmit(submitted *big.Int, index, size int) bool {
	if index == size-1 {
		return true
	}
	if index != 0 {
		return submitted.Bit(size-1) != 0
	}
	for i := 1; i < size; i++ {
		if submitted.Bit(i) == 0 {
			return false
		}
	}
	return true
}

func (r *Processor) prepare(phase, index, size int) error {
	a := &r.attempt
	if phase == contractrpc.DKGPhaseKeys {
		issuer, err := r.load(a.id, index)
		if err != nil {
			return fmt.Errorf("check participant file %q before DKG: %w", r.path, err)
		}
		if issuer != nil {
			issuer.Share.Clear()
		}
		a.dkg, err = sharing.NewDKG(r.genesis, r.hash, a.id, index, size)
		return err
	}
	if phase == contractrpc.DKGPhaseConfirmations {
		if a.pendingShare != nil {
			return r.saveDKGShare()
		}
		// A crash after the durable write but before confirmation is recoverable.
		issuer, err := r.load(a.id, index)
		if err != nil {
			return err
		}
		if issuer != nil {
			defer issuer.Share.Clear()
			a.descriptor, err = json.Marshal(issuer.Committee)
			return err
		}
	}
	if a.dkg == nil || phase != a.phase+1 {
		return errors.New("missing local DKG state; a new ceremony is required after expiry")
	}
	packets := make([][]byte, size)
	for i := range packets {
		p, err := r.reader.GetDKGPacket(a.id, big.NewInt(int64(phase-1)), big.NewInt(int64(i)))
		if err != nil {
			return fmt.Errorf("read DKG packet %d: %w", i, err)
		}
		packets[i] = p
	}
	// Kyber rounds mutate private state and cannot be replayed. A cryptographic
	// failure is terminal for this session, unlike a transient RPC failure.
	switch phase {
	case contractrpc.DKGPhaseDeals:
		a.failed = a.dkg.Deals(packets)
	case contractrpc.DKGPhaseResponses:
		a.failed = a.dkg.Response(packets)
	case contractrpc.DKGPhaseConfirmations:
		issuer, err := a.dkg.Finish(packets)
		a.dkg = nil
		if err != nil {
			a.failed = err
			return err
		}
		a.pendingShare = &issuer
		return r.saveDKGShare()
	}
	return a.failed
}

func (r *Processor) saveDKGShare() error {
	a := &r.attempt
	// Retry failed writes without rerunning Finish. Never confirm before the share is durable.
	if err := r.persist(a.id, *a.pendingShare); err != nil {
		return fmt.Errorf("persist DKG share before confirmation: %w", err)
	}
	a.descriptor, a.failed = json.Marshal(a.pendingShare.Committee)
	a.pendingShare.Share.Clear()
	a.pendingShare = nil
	return a.failed
}

func (r *Processor) activate(id util.Uint256, index int) error {
	issuer, err := r.load(id, index)
	if err != nil {
		return err
	}
	if issuer == nil {
		return errors.New("missing saved share for active committee")
	}
	committee, err := sharing.ReadActiveCommittee(r.reader)
	if err != nil {
		issuer.Share.Clear()
		return err
	}
	pin := committee.Commitment()
	member, err := r.reader.GetCommitteeMember(pin[:], big.NewInt(int64(index)))
	if err != nil {
		issuer.Share.Clear()
		return err
	}
	if member != r.signer || pin != issuer.Committee.Commitment() {
		issuer.Share.Clear()
		return errors.New("participant does not match active committee")
	}
	r.attempt.reset(util.Uint256{})
	r.issuer.Store(issuer)
	r.log.Info("activated secret sharing participant", zap.Int("share_index", index))
	return nil
}
