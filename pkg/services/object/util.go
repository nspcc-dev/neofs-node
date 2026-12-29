package object

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	igrpc "github.com/nspcc-dev/neofs-node/internal/grpc"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	protoobject "github.com/nspcc-dev/neofs-sdk-go/proto/object"
	iprotobuf "github.com/nspcc-dev/neofs-sdk-go/proto/protobuf"
	"github.com/nspcc-dev/neofs-sdk-go/proto/protobuf/protoscan"
	protorefs "github.com/nspcc-dev/neofs-sdk-go/proto/refs"
	protosession "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"google.golang.org/grpc"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
)

func handleSplitInfoAndRespond(raw bool, respStream grpc.ServerStream, respBuf mem.BufferSlice, buffers iprotobuf.BuffersSlice) (bool, error) {
	err := handleSplitInfo(buffers, !raw)
	if err != nil {
		return false, err
	}

	return true, respStream.SendMsg(respBuf)
}

func handleSplitInfo(buffers iprotobuf.BuffersSlice, compose bool) error {
	var si object.SplitInfo
	var opts protoscan.ScanMessageOptions

	if compose {
		opts.InterceptBytes = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
			if num == protoobject.FieldSplitInfoSplitID {
				id := object.NewSplitIDFromV2(buffers.ReadOnlyData())
				if id == nil {
					return errors.New("invalid split ID")
				}
				si.SetSplitID(id)
			}
			return nil
		}
		opts.InterceptNested = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
			if num != protoobject.FieldSplitInfoLastPart && num != protoobject.FieldSplitInfoLink && num != protoobject.FieldSplitInfoFirstPart {
				return protoscan.ErrContinue
			}

			var opts protoscan.ScanMessageOptions
			opts.InterceptBytes = func(num2 protowire.Number, buffers iprotobuf.BuffersSlice) error {
				if num2 == protorefs.FieldObjectIDValue {
					switch num { //nolint:exhaustive
					case protoobject.FieldSplitInfoLastPart:
						si.SetLastPart(oid.ID(buffers.ReadOnlyData()))
					case protoobject.FieldSplitInfoLink:
						si.SetLink(oid.ID(buffers.ReadOnlyData()))
					case protoobject.FieldSplitInfoFirstPart:
						si.SetFirstPart(oid.ID(buffers.ReadOnlyData()))
					}
				}
				return nil
			}
			return protoscan.ScanMessage(buffers, protoscan.ObjectIDScheme, opts)
		}
	}

	err := protoscan.ScanMessage(buffers, protoscan.ObjectSplitInfoScheme, opts)
	if err != nil {
		return fmt.Errorf("handle split info field: %w", err)
	}

	if compose {
		return object.NewSplitInfoError(&si)
	}

	return nil
}

func (s *Server) sendChunkResponse(respStream grpc.ServerStream, respBuf mem.BufferSlice, chunkBuffers iprotobuf.BuffersSlice,
	respChunkLen, chunkLen int, chunkFldTag byte, readStream, responded *int, shiftFunc func([]byte, int, int) iprotobuf.FieldBounds) (bool, error) {
	remoteSent := respChunkLen == chunkLen
	if !remoteSent {
		if respChunkLen <= igrpc.DefaultChunkSize {
			localRespBuf, _ := getBufferForChunkGetResponse()

			chunkBuffers.CopyTo(localRespBuf.SliceBuffer[maxChunkOffsetInGetResponse:])

			bodyf := shiftFunc(localRespBuf.SliceBuffer, maxChunkOffsetInGetResponse, respChunkLen)

			localRespBuf.SetBounds(bodyf.From, bodyf.To)
			respBuf = mem.BufferSlice{localRespBuf}
		} else {
			// TODO: in this case we could make respBuf = mem.BufferSlice{prefix, chunkBuffers},
			//  but then we'd have to provide mem.Buffer from iprotobuf.BuffersSlice
			bodyFldLen := 1 + protowire.SizeBytes(respChunkLen)
			fullLen := 1 + protowire.SizeBytes(bodyFldLen)

			b := make(mem.SliceBuffer, fullLen)
			b[0] = iprotobuf.TagBytes1 // body field
			off := 1 + binary.PutUvarint(b[1:], uint64(bodyFldLen))
			b[off] = chunkFldTag
			off += 1 + binary.PutUvarint(b[off+1:], uint64(respChunkLen))
			chunkBuffers.CopyTo(b[off:])

			respBuf = mem.BufferSlice{b}
		}
	}

	if err := respStream.SendMsg(respBuf); err != nil {
		return remoteSent, err
	}

	*readStream += chunkLen
	*responded += respChunkLen

	return remoteSent, nil
}

type copyReadError struct {
	error
	written int
}

func (x copyReadError) Unwrap() error {
	return x.error
}

var errWriteStream = errors.New("write stream")

func newBadRequestError(cause string) apistatus.BadRequest {
	var err apistatus.BadRequest
	err.SetMessage(cause)
	return err
}

func calculateRequestMetaHeaderLen(apiVersion version.Version, ttl uint32, validUntil uint64) int {
	return protosession.CalculateRequestMetaHeaderLength(apiVersion.Major(), apiVersion.Minor(), ttl, 0, nil, 0, 0, 0, 0, validUntil)
}

func writeRequestMetaHeaderToRequest(buf []byte, apiVersion version.Version, ttl uint32, validUntil uint64) int {
	return protosession.WriteRequestMetaHeaderToRequest(buf, apiVersion.Major(), apiVersion.Minor(), ttl, 0, nil, nil, 0, nil, 0, nil, 0, 0, nil, validUntil)
}

func validUntilTime(ctx context.Context, v version.Version) uint64 {
	if (v.Major() == 2 && v.Minor() < 28) || v.Major() < 2 {
		// request must have nothing about validity time, it is the same
		// as attaching zero time
		return 0
	}

	const defaultDeadline = 300 // 5 min in seconds

	deadline, ok := ctx.Deadline()
	if !ok {
		return uint64(time.Now().Unix() + defaultDeadline)
	}

	return uint64(deadline.Unix())
}

func newInvalidPutStreamOneOfType(v any) error {
	return fmt.Errorf("invalid object put stream part type %T", v)
}
