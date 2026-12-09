package putsvc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"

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

	modifySplitLeafFn slicer.ModifyObjectFunc
}

var (
	// ErrExceedingMaxSize is returned when payload size is greater than the limit.
	ErrExceedingMaxSize = errors.New("payload size is greater than the limit")
	// ErrWrongPayloadSize is returned when chunk payload size is greater than the length declared in header.
	ErrWrongPayloadSize = errors.New("wrong payload size")
)

func (t *validatingTarget) WriteHeader(obj *object.Object) error {
	t.cachedHeader = obj
	t.payloadSz = obj.PayloadSize()
	chunkLn := uint64(len(obj.Payload()))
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
		// check chunk size
		if chunkLn > t.payloadSz {
			return ErrWrongPayloadSize
		}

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

	err := t.checkQuotaLimits(obj, t.payloadSz)
	if err != nil {
		return err
	}

	// update written bytes
	//
	// Note: we MUST NOT add obj.PayloadSize() since obj
	// can carry only the chunk of the full payload
	t.writtenPayload += chunkLn

	return nil
}

func (t *validatingTarget) copyPayload(readChunkFn ReadChunkFunc) (oid.ID, error) {
	readCheckedChunkFn := func() ([]byte, error) {
		chunk, err := readChunkFn()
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

	if t.unpreparedObject {
		var opts slicer.CopyOptions
		opts.SetObjectPayloadLimit(t.maxPayloadSz)
		opts.SetCurrentNeoFSEpoch(t.networkState.CurrentEpoch())
		if t.sessionV2Token != nil {
			opts.SetSessionV2(*t.sessionV2Token)
		} else if t.sessionV1Token != nil {
			opts.SetSession(*t.sessionV1Token)
		}
		if t.modifySplitLeafFn != nil {
			opts.SetModifySplitLeafFunc(t.modifySplitLeafFn)
		}

		err := slicer.Copy(t.ctx, *t.cachedHeader, t.sessionSigner, readCheckedChunkFn, t.distributedTarget.handleObject, opts)
		return t.distributedTarget.resultID, err
	}

	var chunks [][]byte

	for {
		chunk, err := readCheckedChunkFn()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return oid.ID{}, fmt.Errorf("read next payload chunk: %w", err)
		}

		if len(chunk) == 0 {
			return oid.ID{}, errors.New("read empty chunk without an error")
		}

		chunks = append(chunks, chunk)
	}

	err := t.distributedTarget.handleObject(*t.cachedHeader, chunks)
	if err != nil {
		if errors.Is(err, apistatus.ErrIncomplete) {
			return t.cachedHeader.GetID(), err
		}
		return oid.ID{}, err
	}

	return t.cachedHeader.GetID(), nil
}

func (t *validatingTarget) checkChunk(chunk []byte) (err error) {
	chunkLn := uint64(len(chunk))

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
