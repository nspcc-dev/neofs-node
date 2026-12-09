package putsvc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	"github.com/nspcc-dev/neofs-sdk-go/checksum"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
)

// ObjectStorage is an object storage interface.
type ObjectStorage interface {
	// Put must save passed object
	// and return any appeared error.
	//
	// Optional objBin parameter carries object encoded in a canonical NeoFS binary
	// format.
	Put(ctx context.Context, obj *object.Object, objBin []byte) error
	// InitPut is a streaming alternative to Put.
	//
	// If object already exists, InitPut returns [ierrors.ErrObjectExists].
	//
	// The object must be of [object.TypeRegular] type.
	InitPut(_ context.Context, hdr object.Object, hdrLen uint64, hdrW io.WriterTo) (blobstor.PutStream, func(), error)
	// IsLocked must clarify object's lock status.
	IsLocked(ctx context.Context, addr oid.Address) (bool, error)
}

func newLocalPutError(cause error) error {
	return fmt.Errorf("could not put object to local storage: %w", cause)
}

// VerifyObjectHeader checks format of given object header.
func (p *Service) VerifyObjectHeader(ctx context.Context, obj object.Object) error {
	cnrID := obj.GetContainerID()
	if cnrID.IsZero() {
		return errors.New("missing container ID")
	}

	cs, csSet := obj.PayloadChecksum()
	if !csSet {
		return errors.New("missing payload checksum")
	}

	csType := cs.Type()
	switch csType {
	default:
		return errors.New("unknown payload checksum type")
	case checksum.TillichZemor:
		return errors.New("object has unsupported Tillich-Zémor checksum")
	case
		checksum.SHA256:
	}

	maxPayloadSz := p.maxSizeSrc.MaxObjectSize()
	if maxPayloadSz == 0 {
		return errors.New("failed to obtain max payload size setting")
	}

	payloadSz := obj.PayloadSize()
	if payloadSz > maxPayloadSz {
		return ErrExceedingMaxSize
	}

	if err := p.fmtValidator.Validate(ctx, &obj, false, true); err != nil {
		return fmt.Errorf("validate object format: %w", err)
	}

	return nil
}

// VerifyObjectPayload makes type-based check of object payload.
func (p *Service) VerifyObjectPayload(ctx context.Context, obj object.Object) error {
	return p.fmtValidator.ValidateContent(ctx, &obj)
}

// ValidateAndStoreObjectLocally checks format of given object and, if it's
// correct, stores it in the underlying local object storage. Serves operation
// similar to local-only [Service.Put] one.
func (p *Service) ValidateAndStoreObjectLocally(ctx context.Context, obj object.Object) error {
	if err := p.VerifyObjectHeader(ctx, obj); err != nil {
		return err
	}

	payload := obj.Payload()
	payloadSz := obj.PayloadSize()
	if payloadSz != uint64(len(payload)) {
		return ErrWrongPayloadSize
	}

	err := p.fmtValidator.ValidateContent(ctx, &obj)
	if err != nil {
		return fmt.Errorf("validate payload content: %w", err)
	}

	// checksum must be only SHA256, this was checked above
	h := sha256.Sum256(payload)
	cs, _ := obj.PayloadChecksum()
	if !bytes.Equal(h[:], cs.Value()) {
		return errors.New("payload SHA-256 checksum mismatch")
	}

	if err := p.localStore.Put(ctx, &obj, nil); err != nil {
		return newLocalPutError(err)
	}

	return nil
}
