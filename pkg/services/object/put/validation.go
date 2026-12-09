package putsvc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"

	netmapcore "github.com/nspcc-dev/neofs-node/pkg/core/netmap"
	objectcore "github.com/nspcc-dev/neofs-node/pkg/core/object"
	"github.com/nspcc-dev/neofs-sdk-go/checksum"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"github.com/nspcc-dev/neofs-sdk-go/object/slicer"
	"github.com/nspcc-dev/neofs-sdk-go/session"
	sessionv2 "github.com/nspcc-dev/neofs-sdk-go/session/v2"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"go.uber.org/zap"
)

// validatingTarget validates object format and content.
type validatingTarget struct {
	l *zap.Logger

	ctx context.Context

	distributedTarget *distributedTarget

	fmt *objectcore.FormatValidator

	unpreparedObject bool

	hash hash.Hash

	checksum []byte

	quotaLimiter    QuotaLimiter
	maxPayloadSz    uint64 // network config
	payloadSz       uint64 // payload size of the streaming object from header
	writtenPayload  uint64 // number of already written payload bytes
	cachedHeader    *object.Object
	cachedCnr       container.Container
	isECPart        bool
	cachedRepNumber uint64
	cachedECRules   []netmap.ECRule

	networkState netmapcore.StateDetailed

	sessionSigner  neofscrypto.Signer
	sessionV2Token *sessionv2.Token
	sessionV1Token *session.Object

	modifySplitLeafHook slicer.ModifyObjectHeaderHook
}

var (
	// ErrExceedingMaxSize is returned when payload size is greater than the limit.
	ErrExceedingMaxSize = errors.New("payload size is greater than the limit")
	// ErrWrongPayloadSize is returned when chunk payload size is greater than the length declared in header.
	ErrWrongPayloadSize = errors.New("wrong payload size")
)

func (t *validatingTarget) WriteHeader(obj *object.Object) error {
	if len(obj.Payload()) > 0 {
		return fmt.Errorf("header with %d bytes payload", len(obj.Payload()))
	}

	t.cachedHeader = obj
	t.payloadSz = obj.PayloadSize()
	p := t.cachedCnr.PlacementPolicy()
	for i := range p.NumberOfReplicas() {
		// simplification: there can be duplicates in complex cases with
		// multiple placement vectors, but considering placement
		// ambiguity, the rarity of complex placement rules, and quotas
		// caching, this is an acceptable prediction
		t.cachedRepNumber += uint64(p.ReplicaNumberByIndex(i))
	}
	t.cachedECRules = p.ECRules()

	if !t.unpreparedObject {
		// check payload size limit
		if t.payloadSz > t.maxPayloadSz {
			return ErrExceedingMaxSize
		}

		cs, csSet := obj.PayloadChecksum()
		if !csSet {
			return errors.New("missing payload checksum")
		}

		switch typ := cs.Type(); typ {
		default:
			return fmt.Errorf("(%T) unknown payload checksum type %v", t, typ)
		case checksum.SHA256:
			t.hash = sha256.New()
		case checksum.TillichZemor:
			return errors.New("object has unsupported Tillich-Zémor checksum")
		}

		t.checksum = cs.Value()
	}

	if err := t.fmt.Validate(t.ctx, obj, t.unpreparedObject, false); err != nil {
		return fmt.Errorf("(%T) could not validate object format: %w", t, err)
	}

	return t.checkQuotaLimits(obj, t.payloadSz)
}

func (t *validatingTarget) checkChunk(chunk []byte) (err error) {
	chunkLn := uint64(len(chunk))
	if chunkLn == 0 {
		return errors.New("empty chunk")
	}

	switch typ := t.cachedHeader.Type(); typ {
	default:
		return fmt.Errorf("unsupported object type %v", typ)
	case object.TypeTombstone, object.TypeLock:
		return newNonEmptyPayloadError(typ)
	case object.TypeRegular:
	case object.TypeLink:
		if t.unpreparedObject && chunkLn > t.maxPayloadSz-t.writtenPayload {
			return wrapBadRequestError(ErrExceedingMaxSize)
		}
	}

	if !t.unpreparedObject {
		// check if new chunk will overflow payload size
		if t.writtenPayload+chunkLn > t.payloadSz {
			return ErrWrongPayloadSize
		}

		_, err = t.hash.Write(chunk)
		if err != nil {
			return
		}
	}

	t.writtenPayload += chunkLn

	err = t.checkQuotaLimits(t.cachedHeader, t.writtenPayload)

	return
}

func (t *validatingTarget) checkFinishedPayload() error {
	if !t.unpreparedObject {
		// check payload size correctness
		if t.payloadSz != t.writtenPayload {
			return ErrWrongPayloadSize
		}

		if !bytes.Equal(t.hash.Sum(nil), t.checksum) {
			return fmt.Errorf("(%T) incorrect payload checksum", t)
		}
	}

	return nil
}

func (t *validatingTarget) checkQuotaLimits(obj *object.Object, written uint64) error {
	// header validation ensured values are non-zero before
	cID := obj.GetContainerID()
	owner := obj.Owner()
	softLeft, hardLeft, err := t.quotaLimiter.AvailableQuotasLeft(cID, owner)
	if err != nil {
		t.l.Warn("failed to check quotas, accept object anyway",
			zap.Stringer("cID", cID),
			zap.Stringer("owner", owner),
			zap.Error(err))
	} else {
		var needed uint64
		if t.isECPart {
			needed = written
		} else {
			needed = written * t.cachedRepNumber

			if t.unpreparedObject {
				for i := range t.cachedECRules {
					dataPartNum := uint64(t.cachedECRules[i].DataPartNum())
					partLen := (written + dataPartNum - 1) / dataPartNum
					needed += (dataPartNum + uint64(t.cachedECRules[i].ParityPartNum())) * partLen
				}
			}
		}

		if needed > softLeft {
			t.l.Warn("soft quota limit has been reached",
				zap.Stringer("cID", cID),
				zap.Stringer("owner", owner),
				zap.Error(apistatus.ErrQuotaExceeded))
		}

		if needed > hardLeft {
			return apistatus.ErrQuotaExceeded
		}
	}

	return nil
}

func verifyUnsealedHeader(hdr object.Object) error {
	if hdr.Signature() != nil {
		return errors.New("signature is already set")
	}
	if !hdr.GetID().IsZero() {
		return errors.New("ID is already set")
	}
	if _, ok := hdr.PayloadChecksum(); ok {
		return errors.New("payload checksum is already set")
	}
	if _, ok := hdr.PayloadHomomorphicHash(); ok { //nolint:staticcheck
		return errors.New("homomorphic payload checksum is set")
	}
	if !hdr.GetParentID().IsZero() {
		return errors.New("parent object ID is set")
	}
	if !hdr.GetPreviousID().IsZero() {
		return errors.New("previous split part ID is set")
	}
	if !hdr.GetFirstID().IsZero() {
		return errors.New("first split part ID is set")
	}
	if hdr.SplitID() != nil {
		return errors.New("split ID is set")
	}
	if len(hdr.Children()) > 0 {
		return errors.New("split children are set")
	}
	if hdr.Parent() != nil {
		return errors.New("parent header and/or signature is set")
	}
	if _, ok := hdr.GetECPartInfo(); ok {
		return errors.New("EC part info is set")
	}
	if len(hdr.ECPartHashes()) > 0 {
		return errors.New("EC part hashes are set")
	}
	return nil
}

func (t *validatingTarget) initUnpreparedObject() {
	if t.cachedHeader.Version() == nil {
		t.cachedHeader.SetVersion(new(version.Current()))
	}
	if t.cachedHeader.CreationEpoch() == 0 {
		t.cachedHeader.SetCreationEpoch(t.networkState.CurrentEpoch())
	}
	if t.sessionV2Token != nil {
		t.cachedHeader.SetOwner(t.sessionV2Token.OriginalIssuer())
		t.cachedHeader.SetSessionTokenV2(t.sessionV2Token)
	} else if t.sessionV1Token != nil {
		t.cachedHeader.SetOwner(t.sessionV1Token.Issuer())
		t.cachedHeader.SetSessionToken(t.sessionV1Token)
	}
}

func (t *validatingTarget) wrapReadChunkFuncWithChecks(fn slicer.ReadNextChunkFunc) slicer.ReadNextChunkFunc {
	return func(ctx context.Context) ([]byte, error) {
		chunk, err := fn(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) {
				if err := t.checkFinishedPayload(); err != nil {
					return nil, err
				}
			}
			return nil, err
		}

		if err := t.checkChunk(chunk); err != nil {
			return nil, err
		}

		return chunk, nil
	}
}

func readAllChunks(ctx context.Context, fn slicer.ReadNextChunkFunc) ([][]byte, error) {
	var chunks [][]byte

	for {
		chunk, err := fn(ctx)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return chunks, nil
			}
			return nil, fmt.Errorf("read next payload chunk: %w", err)
		}

		if len(chunk) == 0 {
			return nil, errors.New("read empty chunk without an error")
		}

		chunks = append(chunks, chunk)
	}
}

func (t *validatingTarget) copyUnsealedRegularObjectPayload(ctx context.Context, readChunkFn slicer.ReadNextChunkFunc) (oid.ID, error) {
	if err := verifyUnsealedHeader(*t.cachedHeader); err != nil {
		return oid.ID{}, wrapBadRequestError(err)
	}

	if t.maxPayloadSz > math.MaxUint32 {
		return oid.ID{}, fmt.Errorf("cannot split object: limit %d overflows uint32", t.maxPayloadSz)
	}

	t.initUnpreparedObject()
	t.cachedHeader.SetPayloadSize(0)

	readCheckedChunkFn := t.wrapReadChunkFuncWithChecks(readChunkFn)

	var opts slicer.SplitChunkSeqOptions
	if t.modifySplitLeafHook != nil {
		opts.SetModifyLeafHeaderHook(t.modifySplitLeafHook)
	}

	return slicer.SplitChunkSeq(ctx, *t.cachedHeader, t.sessionSigner, uint32(t.maxPayloadSz), readCheckedChunkFn, t.distributedTarget.handleObject, opts)
}

func (t *validatingTarget) copyUnsealedTombstoneOrLockObjectPayload(ctx context.Context, typ object.Type, readChunkFn slicer.ReadNextChunkFunc) (oid.ID, error) {
	err := verifyUnsealedHeader(*t.cachedHeader)
	if err != nil {
		return oid.ID{}, wrapBadRequestError(err)
	}

	payloadLen := t.cachedHeader.PayloadSize()
	if payloadLen > 0 && payloadLen != math.MaxUint64 { // API-defined "unknown" value
		return oid.ID{}, newNonEmptyPayloadError(typ)
	}

	if t.cachedHeader.AssociatedObject().IsZero() {
		return oid.ID{}, newBadRequestError(fmt.Sprintf("missing associated object in object of %s type", typ))
	}

	_, err = readChunkFn(ctx)
	if !errors.Is(err, io.EOF) {
		if err != nil {
			return oid.ID{}, fmt.Errorf("read chunk of %s object: %w", typ, err)
		}
		return oid.ID{}, newNonEmptyPayloadError(typ)
	}

	t.initUnpreparedObject()
	t.cachedHeader.SetPayloadSize(0)
	t.cachedHeader.SetPayloadChecksum(checksum.NewSHA256(emptyDataSHA256Hash))

	if err := t.cachedHeader.SetIDWithSignature(t.sessionSigner); err != nil {
		return oid.ID{}, err
	}

	return t.flushCollectedPayloadChunks(ctx, nil)
}

func (t *validatingTarget) copyUnsealedObjectPayload(ctx context.Context, readChunkFn slicer.ReadNextChunkFunc) (oid.ID, error) {
	switch typ := t.cachedHeader.Type(); typ {
	default:
		return oid.ID{}, fmt.Errorf("unsealed objects of %s type are unsupported", typ)
	case object.TypeRegular:
		return t.copyUnsealedRegularObjectPayload(ctx, readChunkFn)
	case object.TypeTombstone, object.TypeLock:
		return t.copyUnsealedTombstoneOrLockObjectPayload(ctx, typ, readChunkFn)
	}
}

func (t *validatingTarget) copyPayload(ctx context.Context, readChunkFn slicer.ReadNextChunkFunc) (oid.ID, error) {
	if t.unpreparedObject {
		return t.copyUnsealedObjectPayload(ctx, readChunkFn)
	}

	readCheckedChunkFn := t.wrapReadChunkFuncWithChecks(readChunkFn)

	chunks, err := readAllChunks(ctx, readCheckedChunkFn)
	if err != nil {
		return oid.ID{}, err
	}

	return t.flushCollectedPayloadChunks(ctx, chunks)
}

func (t *validatingTarget) flushCollectedPayloadChunks(ctx context.Context, chunks [][]byte) (oid.ID, error) {
	err := t.distributedTarget.handleObject(ctx, *t.cachedHeader, chunks)
	if err != nil {
		if errors.Is(err, apistatus.ErrIncomplete) {
			return t.cachedHeader.GetID(), err
		}
		return oid.ID{}, err
	}

	return t.cachedHeader.GetID(), nil
}
