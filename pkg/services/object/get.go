package object

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"

	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	igrpc "github.com/nspcc-dev/neofs-node/internal/grpc"
	iobject "github.com/nspcc-dev/neofs-node/internal/object"
	clientcore "github.com/nspcc-dev/neofs-node/pkg/core/client"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/engine"
	getsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/get"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	protoobject "github.com/nspcc-dev/neofs-sdk-go/proto/object"
	iprotobuf "github.com/nspcc-dev/neofs-sdk-go/proto/protobuf"
	"github.com/nspcc-dev/neofs-sdk-go/proto/protobuf/protoscan"
	protostatus "github.com/nspcc-dev/neofs-sdk-go/proto/status"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
)

var (
	getStreamDesc = &grpc.StreamDesc{
		StreamName:    "Get",
		ServerStreams: true,
		ClientStreams: false,
	}
)

type getStreamProgress struct {
	headWas      bool
	splitInfoWas bool
	readPayload  int
}

func callServerStream(ctx context.Context, conn *grpc.ClientConn, method string, streamDesc *grpc.StreamDesc, request any) (grpc.ClientStream, error) {
	stream, err := conn.NewStream(ctx, streamDesc, method,
		grpc.StaticMethod(),
		grpc.ForceCodecV2(iprotobuf.BufferedCodec{}),
	)
	if err != nil {
		return nil, fmt.Errorf("stream opening failed: %w", err)
	}

	if err = stream.SendMsg(request); err != nil {
		return nil, fmt.Errorf("send request: %w", err)
	}

	if err = stream.CloseSend(); err != nil {
		return nil, fmt.Errorf("close send: %w", err)
	}

	return stream, nil
}

func callGet(ctx context.Context, conn *grpc.ClientConn, request any) (grpc.ClientStream, error) {
	return callServerStream(ctx, conn, protoobject.ObjectService_Get_FullMethodName, getStreamDesc, request)
}

// returns:
//   - nil on completed object transmission
//   - [object.SplitInfoError]/nil on split info response and unset/set raw flag in request
//   - [apistatus.ErrObjectNotFound] on 404 status or if the node is under maintenance
//   - nil on other API statuses
//   - any other transport/protocol error otherwise
func (x *getProxyContext) continueWithConn(ctx context.Context, req mem.Buffer, body *protoobject.GetRequest_Body, conn *grpc.ClientConn) error {
	stream, err := callGet(ctx, conn, req)
	if err != nil {
		return err
	}

	var prog getStreamProgress
	for {
		var respBuf mem.BufferSlice
		if err = stream.RecvMsg(&respBuf); err != nil {
			if errors.Is(err, io.EOF) {
				return x.validateEOF(body, prog)
			}
			return fmt.Errorf("reading the response failed: %w", err)
		}

		fin, sent, err := x.handleGetResponse(ctx, body.Raw, &prog, respBuf)
		if !sent {
			respBuf.Free()
		}
		if err != nil {
			return fmt.Errorf("handle next stream message: %w", err)
		}
		if fin {
			return nil
		}
	}
}

func (x *getProxyContext) validateEOF(reqBody *protoobject.GetRequest_Body, prog getStreamProgress) error {
	if prog.splitInfoWas {
		return nil
	}
	if reqRange := reqBody.GetRange(); reqRange != nil && reqRange.GetLength() > 0 {
		if uint64(x.respondedPayload) < reqRange.GetLength() {
			return io.ErrUnexpectedEOF
		}
	} else if x.resolveRange != nil && prog.headWas {
		_, expected, err := x.resolveRange(x.payloadLenCheck)
		if err != nil {
			return err
		}
		if uint64(x.respondedPayload) < expected {
			return io.ErrUnexpectedEOF
		}
	} else if prog.headWas && x.payloadLenCheck > 0 && uint64(x.respondedPayload) < x.payloadLenCheck {
		return io.ErrUnexpectedEOF
	}
	if !reqBody.GetPayloadOnly() && !prog.headWas {
		return io.ErrUnexpectedEOF
	}
	return nil
}

func handleResponseCodeAndBody(respBuf mem.BufferSlice) (uint32, iprotobuf.BuffersSlice, error) {
	var code uint32
	var body iprotobuf.BuffersSlice

	var opts protoscan.ScanMessageOptions
	opts.InterceptNested = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
		switch num {
		default:
			return protoscan.ErrContinue
		case iprotobuf.FieldResponseBody:
			body = buffers
			return nil
		case iprotobuf.FieldResponseMetaHeader:
			var err error
			code, err = getStatusCodeFromResponseMetaHeader(buffers)
			if err != nil {
				return fmt.Errorf("handle meta header: %w", err)
			}
			return nil
		}
	}

	err := protoscan.ScanMessage(iprotobuf.NewBuffersSlice(respBuf), protoscan.ResponseScheme, opts)

	return code, body, err
}

func (x *getProxyContext) handleGetResponse(ctx context.Context, raw bool, streamProg *getStreamProgress, respBuf mem.BufferSlice) (bool, bool, error) {
	code, body, err := handleResponseCodeAndBody(respBuf)
	if err != nil {
		return false, false, err
	}

	if code == protostatus.ObjectNotFound || code == protostatus.NodeUnderMaintenance {
		return false, false, apistatus.ErrObjectNotFound
	}

	if code != protostatus.OK {
		return true, true, x.respStream.base.SendMsg(respBuf)
	}

	// TODO: forbid body if code != OK?

	sent, err := x.handleResponseBody(ctx, raw, streamProg, respBuf, body)
	if err != nil {
		return false, sent, fmt.Errorf("handle body: %w", err)
	}

	return false, sent, nil
}

func handleGetResponseBodyOneof(prog *getStreamProgress, buffers iprotobuf.BuffersSlice) (protowire.Number, iprotobuf.BuffersSlice, error) {
	var oneofNum protowire.Number
	var oneofFld iprotobuf.BuffersSlice

	var opts protoscan.ScanMessageOptions
	opts.InterceptBytes = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
		if num == protoobject.FieldGetResponseBodyChunk {
			if !prog.headWas || prog.splitInfoWas {
				return errors.New("incorrect message sequence")
			}
			if buffers.Len() == 0 {
				return errors.New("empty data chunk")
			}
			oneofNum, oneofFld = num, buffers
		}
		return nil
	}
	opts.InterceptNested = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
		switch num {
		default:
			return protoscan.ErrContinue
		case protoobject.FieldGetResponseBodyInit:
			if prog.headWas || prog.splitInfoWas {
				return errors.New("incorrect message sequence")
			}
			prog.headWas = true
			oneofNum, oneofFld = num, buffers
			return nil
		case protoobject.FieldGetResponseBodySplitInfo:
			prog.splitInfoWas = true
			oneofNum, oneofFld = num, buffers
			return nil
		}
	}

	err := protoscan.ScanMessage(buffers, protoscan.ObjectGetResponseBodyScheme, opts)

	return oneofNum, oneofFld, err
}

func (x *getProxyContext) handleResponseBody(ctx context.Context, raw bool, streamProg *getStreamProgress, respBuf mem.BufferSlice, buffers iprotobuf.BuffersSlice) (bool, error) {
	oneofNum, oneofFld, err := handleGetResponseBodyOneof(streamProg, buffers)
	if err != nil {
		return false, err
	}

	switch oneofNum {
	default:
		return false, errors.New("none of the supported oneof fields are specified")
	case protoobject.FieldGetResponseBodyInit:
		return x.handleInitResponse(ctx, respBuf, oneofFld)
	case protoobject.FieldGetResponseBodyChunk:
		return x.handleChunkResponse(streamProg, respBuf, oneofFld)
	case protoobject.FieldGetResponseBodySplitInfo:
		return handleSplitInfoAndRespond(raw, x.respStream.base, respBuf, oneofFld)
	}
}

func (x *getProxyContext) handleInitResponse(ctx context.Context, respBuf mem.BufferSlice, buffers iprotobuf.BuffersSlice) (bool, error) {
	var hdr iprotobuf.BuffersSlice

	var opts protoscan.ScanMessageOptions
	opts.InterceptNested = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
		if num != protoobject.FieldGetResponseBodyInitHeader {
			return protoscan.ErrContinue
		}

		var opts protoscan.ScanMessageOrderedOptions
		opts.InterceptUint64 = func(num protowire.Number, u uint64) error {
			if num == protoobject.FieldHeaderPayloadLength {
				x.payloadLenCheck = u
			}
			return nil
		}

		hdrOrdered, err := protoscan.ScanMessageOrdered(buffers, protoscan.ObjectHeaderScheme, opts)
		if err != nil {
			return fmt.Errorf("handle header with signature field: %w", err)
		}

		if err = checkHeaderProtobufAgainstID(buffers, x.respStream.reqOID, hdrOrdered); err != nil {
			return err
		}

		hdr = buffers
		return nil
	}

	err := protoscan.ScanMessage(buffers, protoscan.ObjectGetResponseInitScheme, opts)
	if err != nil {
		return false, err
	}

	var sent bool
	x.onceHdr.Do(func() {
		if x.respStream.recheckEACL {
			if err = x.respStream.checkBinaryHeader(ctx, hdr.ReadOnlyData()); err != nil {
				return
			}
		}
		if x.suppressInit {
			return
		}
		err = x.respStream.base.SendMsg(respBuf)
		sent = true
	})

	return sent, err
}

func (x *getProxyContext) handleChunkResponse(streamProg *getStreamProgress, respBuf mem.BufferSlice, chunkBuffers iprotobuf.BuffersSlice) (bool, error) {
	chunkLen := chunkBuffers.Len()

	from, to := chunkBoundsToSend(x.respondedPayload, streamProg.readPayload, chunkLen)
	if from == to {
		streamProg.readPayload += chunkLen
		return false, nil
	}

	_, ok := chunkBuffers.MoveNext(from)
	if !ok {
		return false, fmt.Errorf("seek chunk left bound in response buffers: %w", io.ErrUnexpectedEOF)
	}

	chunkBuffers, ok = chunkBuffers.MoveNext(to - from)
	if !ok {
		return false, fmt.Errorf("seek chunk right bound in response buffers: %w", io.ErrUnexpectedEOF)
	}

	respChunkLen := to - from

	return x.respStream.srv.sendChunkResponse(x.respStream.base, respBuf, chunkBuffers, respChunkLen, chunkLen,
		iprotobuf.TagBytes2, &streamProg.readPayload, &x.respondedPayload, shiftPayloadChunkInGetResponseBuffer)
}

type preparedRangeRequest struct {
	rng            object.Range
	buffer         *[]byte
	rngUnsigned    object.Range
	bufferUnsigned *[]byte
}

type getECTransport struct {
	server           *Server
	requestContainer cid.ID
	requestObject    oid.ID
	responseStream   grpc.ServerStream
	checkHeader      func(context.Context, []byte) error

	getPartRequest                  *[]byte
	getPartRequestRuleIndex         int
	getPartRequestUnsigned          *[]byte
	getPartRequestUnsignedRuleIndex int

	getPartRangeRequestsMtx sync.RWMutex
	getPartRangeRequests    map[iec.PartInfo]*preparedRangeRequest
}

// CopyECParentHeaderAndPayloadFromLocalFirstPart implements [getsvc.GetECRequestTransport].
func (x *getECTransport) CopyECParentHeaderAndPayloadFromLocalFirstPart(ctx context.Context, storage *engine.StorageEngine, ruleIdx int, interceptLens func(gotPartPldLen uint64, gotParentPldLen uint64) error) (bool, uint64, error) {
	partInfo := iec.PartInfo{
		RuleIndex: ruleIdx,
		Index:     0,
	}

	logError := func(msg string, err error) {
		x.server.log.Warn(msg, zap.Stringer("container", x.requestContainer), zap.Stringer("parent", x.requestObject),
			zap.Int("ruleIdx", partInfo.RuleIndex), zap.Int("partIdx", partInfo.Index), zap.Error(err))
	}

	hdrMemBuf, buf := getBufferForHeadResponse()
	defer hdrMemBuf.Free()

	prefixLen, stream, err := storage.ReadECPart(ctx, x.requestContainer, x.requestObject, partInfo, blobstor.PayloadRange{}, buf, nil)
	if err != nil {
		var splitErr *object.SplitInfoError
		if errors.Is(err, apistatus.ErrObjectAlreadyRemoved) || errors.As(err, &splitErr) {
			return false, 0, err
		}
		if !errors.Is(err, apistatus.ErrObjectNotFound) {
			logError("local storage failure (read EC part)", err)
		}
		return false, 0, nil
	}

	defer stream.Close()

	_, _, partHdrf, err := iobject.GetNonPayloadFieldBounds(buf[:prefixLen])
	if err != nil {
		return false, 0, fmt.Errorf("parse first %d bytes of object protobuf: %w", prefixLen, err)
	}

	partHdrBuf := buf[partHdrf.ValueFrom:partHdrf.To]

	typ, err := iobject.GetTypeHeader(partHdrBuf)
	if err != nil {
		logError("invalid local object header (get type)", err)
		return false, 0, nil
	}
	if typ == object.TypeLink {
		return false, 0, getsvc.ErrLinker
	}

	partPldLen, err := iobject.GetPayloadLengthHeader(partHdrBuf)
	if err != nil {
		logError("invalid local object header (get payload length)", err)
		return false, 0, nil
	}

	parentIDf, parentSigf, parentHdrf, err := iobject.GetParentNonPayloadFieldBoundsHeader(partHdrBuf)
	if err != nil {
		logError("invalid local object header (get parent fields)", err)
		return false, 0, nil
	}

	parentPldLen, err := iobject.GetPayloadLengthHeader(partHdrBuf[parentHdrf.ValueFrom:parentHdrf.To])
	if err != nil {
		logError("invalid local object header (get payload length from parent header)", err)
		return false, 0, nil
	}

	if x.checkHeader != nil {
		if err := x.checkHeader(ctx, partHdrBuf[parentHdrf.ValueFrom:parentHdrf.To]); err != nil {
			return false, 0, err
		}
	}

	if interceptLens != nil {
		if err := interceptLens(partPldLen, parentPldLen); err != nil {
			return false, 0, err
		}
	}

	var n int

	if !parentIDf.IsMissing() {
		// ID has same tag in header and split header
		n = copy(buf, partHdrBuf[parentIDf.From:parentIDf.To])
	}

	if !parentSigf.IsMissing() {
		partHdrBuf[parentSigf.From] = iprotobuf.TagBytes2
		n += copy(buf[n:], partHdrBuf[parentSigf.From:parentSigf.To])
	}

	if !partHdrf.IsMissing() {
		partHdrBuf[parentHdrf.From] = iprotobuf.TagBytes3
		n += copy(buf[n:], partHdrBuf[parentHdrf.From:parentHdrf.To])
	}

	err = x.server.copyGetStream(x.responseStream, hdrMemBuf, buf, prefixLen, n, stream, partHdrf.To, true)
	if err != nil {
		e, isReadError := errors.AsType[copyReadError](err)
		if !isReadError {
			return false, 0, err
		}
		logError("local storage stream failure (read EC part)", err)
		return true, uint64(e.written), nil
	}

	return true, partPldLen, nil
}

// CopyLocalECPartRange implements [getsvc.GetECRequestTransport].
func (x *getECTransport) CopyLocalECPartRange(ctx context.Context, storage *engine.StorageEngine, partInfo iec.PartInfo, off, ln uint64, controlCh <-chan bool) (uint64, error) {
	logError := func(msg string, err error) {
		x.server.log.Warn(msg, zap.Stringer("container", x.requestContainer), zap.Stringer("parent", x.requestObject),
			zap.Int("ruleIdx", partInfo.RuleIndex), zap.Int("partIdx", partInfo.Index), zap.Uint64("off", off), zap.Uint64("ln", ln), zap.Error(err))
	}

	hdrMemBuf, buf := getBufferForHeadResponse()
	defer hdrMemBuf.Free()

	stream, err := storage.ReadECPartRange(ctx, x.requestContainer, x.requestObject, partInfo, off, ln, buf, nil)
	if err != nil {
		if errors.Is(err, apistatus.ErrObjectAlreadyRemoved) {
			return 0, err
		}
		if !errors.Is(err, apistatus.ErrObjectNotFound) {
			logError("local storage failure (read EC part range)", err)
		}
		return 0, nil
	}

	if stream == nil {
		return 0, nil
	}

	defer stream.Close()

	if controlCh != nil {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case abort := <-controlCh:
			if abort {
				return 0, getsvc.ErrAborted
			}
		}
	}

	err = x.server.copyRangeStream(x.responseStream, stream, shiftPayloadChunkInGetResponseBuffer)
	if err != nil {
		e, isReadError := errors.AsType[copyReadError](err)
		if !isReadError {
			return 0, err
		}
		logError("local storage stream failure (read EC part range)", err)
		return uint64(e.written), nil
	}

	return ln, nil
}

func (x *getECTransport) initGetPartRequest(needSign bool, remoteServerAPIVersion version.Version, validUntil uint64, ruleIdx int) (*[]byte, error) {
	var reqBufPtr **[]byte
	var reqRuleIdxPtr *int
	if needSign {
		reqRuleIdxPtr = &x.getPartRequestRuleIndex
		reqBufPtr = &x.getPartRequest
	} else {
		reqRuleIdxPtr = &x.getPartRequestUnsignedRuleIndex
		reqBufPtr = &x.getPartRequestUnsigned
	}

	if *reqRuleIdxPtr == ruleIdx && *reqBufPtr != nil {
		return *reqBufPtr, nil
	}

	partInfo := iec.PartInfo{
		RuleIndex: ruleIdx,
		Index:     0,
	}

	var err error
	*reqBufPtr, err = x.server.makeGetECPartRequest(needSign, remoteServerAPIVersion, x.requestContainer, x.requestObject, partInfo, 0, 0, false, validUntil)
	if err != nil {
		return nil, fmt.Errorf("make GET request: %w", err)
	}

	*reqRuleIdxPtr = ruleIdx

	return *reqBufPtr, nil
}

// CopyECParentHeaderAndPayloadFromRemoteFirstPart implements [getsvc.GetECRequestTransport].
func (x *getECTransport) CopyECParentHeaderAndPayloadFromRemoteFirstPart(ctx context.Context, conn clientcore.MultiAddressClient, ruleIdx int, interceptLens func(gotPartPldLen uint64, gotParentPldLen uint64) error) (bool, uint64, error) {
	var copiedHdr bool
	var partPldLen uint64
	var copiedPartPld uint64

	connAPIVersionMsg := conn.APIVersion()
	connAPIVersion := version.New(connAPIVersionMsg.GetMajor(), connAPIVersionMsg.GetMinor())

	needSign := !clientcore.IsMutuallyAuthenticated(conn)

	err := conn.ForAnyGRPCConn(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		requestValidUntil := validUntilTime(ctx, connAPIVersion)
		if !copiedHdr {
			req, err := x.initGetPartRequest(needSign, connAPIVersion, requestValidUntil, ruleIdx)
			if err != nil {
				return err
			}

			copiedHdr, copiedPartPld, err = x.copyRemotePart(ctx, conn, req, func(gotPartPldLen uint64, gotParentPldLen uint64) error {
				if interceptLens != nil {
					if err := interceptLens(gotPartPldLen, gotParentPldLen); err != nil {
						return err
					}
				}
				partPldLen = gotPartPldLen
				return nil
			})
			if err != nil || copiedHdr {
				// A connection retry must not reuse a buffer returned to the pool.
				if needSign {
					x.getPartRequest = nil
				} else {
					x.getPartRequestUnsigned = nil
				}
				defaultGRPCBufferPool.Put(req)
			}
			if err != nil {
				return err
			}
			if copiedHdr && copiedPartPld == partPldLen {
				return nil
			}

			return clientcore.ErrSkipConnection
		}

		partInfo := iec.PartInfo{
			RuleIndex: ruleIdx,
			Index:     0,
		}

		leftPartPld := partPldLen - copiedPartPld

		rngReq, err := x.makeGetECPartRangeRequest(needSign, connAPIVersion, requestValidUntil, partInfo, copiedPartPld, leftPartPld)
		if err != nil {
			return err
		}

		copiedFromNode, err := x.copyRemotePartRangeWithRequest(ctx, conn, rngReq, leftPartPld, nil)
		if err != nil {
			defaultGRPCBufferPool.Put(rngReq)
			return err
		}

		if copiedFromNode > 0 {
			defaultGRPCBufferPool.Put(rngReq)
		}

		copiedPartPld += copiedFromNode
		if copiedPartPld > partPldLen {
			return fmt.Errorf("part payload overflow: full %d bytes, copied %d", partPldLen, copiedPartPld)
		}

		if copiedPartPld == partPldLen {
			return nil
		}

		return clientcore.ErrSkipConnection
	})
	if err != nil && !errors.Is(err, clientcore.ErrAllConnectionsSkipped) {
		return false, 0, err
	}

	return copiedHdr, copiedPartPld, nil
}

func (x *getECTransport) copyRemotePart(ctx context.Context, conn *grpc.ClientConn, req *[]byte, interceptLens func(gotPartPldLen uint64, gotParentPldLen uint64) error) (bool, uint64, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := callGet(ctx, conn, mem.SliceBuffer(*req))
	if err != nil {
		err = igrpc.ConvertContextStatus(err)
		if errors.Is(err, ctx.Err()) {
			return false, 0, err
		}
		// TODO: if error is due to incorrect request, error should be returned. How to catch this?
		x.server.log.Warn("GET object API failure (call)", zap.String("node", conn.Target()), zap.Error(err))
		return false, 0, nil
	}

	var copiedHdr bool
	var parentPldLen uint64
	var partPldLen uint64
	var copiedPartPldLen uint64

	var prog getStreamProgress
	for {
		var respBuf mem.BufferSlice
		if err = stream.RecvMsg(&respBuf); err != nil {
			err = igrpc.ConvertContextStatus(err)
			if errors.Is(err, ctx.Err()) {
				return false, 0, err
			}
			if !errors.Is(err, io.EOF) {
				x.server.log.Warn("GET object API failure (receive message)", zap.String("node", conn.Target()), zap.Error(err))
			}
			break
		}

		code, body, err := handleResponseCodeAndBody(respBuf)
		if err != nil {
			respBuf.Free()
			return false, 0, err
		}

		if code == protostatus.ObjectNotFound || code == protostatus.NodeUnderMaintenance && prog == (getStreamProgress{}) {
			respBuf.Free()
			if prog.headWas {
				return false, 0, errors.New("received object not found status after header")
			}
			if prog.splitInfoWas {
				return false, 0, errors.New("received object not found status after split info")
			}
			return false, 0, nil
		}

		if code != protostatus.OK {
			if err = x.responseStream.SendMsg(respBuf); err != nil {
				return false, 0, fmt.Errorf("%w: %w", getsvc.ErrResponseStreamFailure, err)
			}
			return false, 0, getsvc.ErrResponded
		}

		num, fld, err := handleGetResponseBodyOneof(&prog, body)
		if err != nil {
			respBuf.Free()
			return false, 0, err
		}

		switch num {
		default:
			respBuf.Free()
			return false, 0, errors.New("none of the supported oneof fields are specified")
		case protoobject.FieldGetResponseBodyInit:
			var parentID, parentSig, parentHdr iprotobuf.BuffersSlice
			parentID, parentSig, parentHdr, parentPldLen, partPldLen, err = handleGetECPartResponseInit(fld)
			if err != nil {
				respBuf.Free()
				return false, 0, err
			}

			if x.checkHeader != nil {
				if err := x.checkHeader(ctx, parentHdr.ReadOnlyData()); err != nil {
					respBuf.Free()
					return false, 0, err
				}
			}

			if err := interceptLens(partPldLen, parentPldLen); err != nil {
				respBuf.Free()
				return false, 0, err
			}

			err = x.server.writeInitGetResponseBuffers(x.responseStream, parentID, parentSig, parentHdr)
			respBuf.Free()
			if err != nil {
				return false, 0, err
			}

			copiedHdr = true
		case protoobject.FieldGetResponseBodyChunk:
			copiedPartPldLen += uint64(fld.Len())
			if copiedPartPldLen > partPldLen {
				respBuf.Free()
				return false, 0, fmt.Errorf("part payload overflow: full %d bytes, copied %d", partPldLen, copiedPartPldLen)
			}
			if copiedPartPldLen > parentPldLen {
				respBuf.Free()
				return false, 0, fmt.Errorf("parent payload overflow: full %d bytes, copied %d", parentPldLen, copiedPartPldLen)
			}

			if err = x.responseStream.SendMsg(respBuf); err != nil {
				return false, 0, fmt.Errorf("%w: %w", getsvc.ErrResponseStreamFailure, err)
			}
		case protoobject.FieldGetResponseBodySplitInfo:
			err := handleSplitInfo(fld, true)
			respBuf.Free()
			return false, 0, err
		}
	}

	return copiedHdr, copiedPartPldLen, nil
}

func (x *getECTransport) copyRemotePartRangeWithRequest(ctx context.Context, conn *grpc.ClientConn, request *[]byte, ln uint64, controlCh <-chan bool) (uint64, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := callGet(ctx, conn, mem.SliceBuffer(*request))
	if err != nil {
		err = igrpc.ConvertContextStatus(err)
		if errors.Is(err, ctx.Err()) {
			return 0, err
		}
		// TODO: if error is due to incorrect request, error should be returned. How to catch this?
		x.server.log.Warn("GET object API failure (call)", zap.String("node", conn.Target()), zap.Error(err))
		return 0, nil
	}

	if controlCh != nil {
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case abort := <-controlCh:
			if abort {
				return 0, getsvc.ErrAborted
			}
		}
	}

	var copied uint64

	for {
		var respBuf mem.BufferSlice
		if err = stream.RecvMsg(&respBuf); err != nil {
			err = igrpc.ConvertContextStatus(err)
			if errors.Is(err, ctx.Err()) {
				return 0, err
			}
			fin := errors.Is(err, io.EOF)
			if fin && copied < ln {
				return 0, fmt.Errorf("received less bytes than requested: expected %d, got %d", ln, copied)
			}
			if !fin {
				x.server.log.Warn("GET object API failure (receive message)", zap.String("node", conn.Target()), zap.Error(err))
			}
			break
		}

		code, body, err := handleResponseCodeAndBody(respBuf)
		if err != nil {
			respBuf.Free()
			return 0, err
		}

		if code == protostatus.ObjectNotFound || code == protostatus.NodeUnderMaintenance && copied == 0 {
			respBuf.Free()
			return 0, nil
		}

		if code != protostatus.OK {
			if err = x.responseStream.SendMsg(respBuf); err != nil {
				return 0, fmt.Errorf("%w: %w", getsvc.ErrResponseStreamFailure, err)
			}
			return 0, getsvc.ErrResponded
		}

		chunkLen := -1

		var opts protoscan.ScanMessageOptions
		opts.InterceptBytes = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
			if num == protoobject.FieldGetResponseBodyChunk {
				chunkLen = buffers.Len()
			}
			return nil
		}
		opts.InterceptNested = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
			switch num {
			default:
				return protoscan.ErrContinue
			case protoobject.FieldGetResponseBodyInit:
				return errors.New("received header field in response to range-only EC part GET request")
			case protoobject.FieldGetResponseBodySplitInfo:
				return errors.New("received split info field in response to range-only EC part GET request")
			}
		}

		err = protoscan.ScanMessage(body, protoscan.ObjectGetResponseBodyScheme, opts)
		if err != nil {
			respBuf.Free()
			return 0, err
		}

		if chunkLen < 0 {
			respBuf.Free()
			return 0, errors.New("none of the supported oneof fields are specified")
		}
		if chunkLen == 0 {
			respBuf.Free()
			return 0, errors.New("empty data chunk")
		}

		if copied+uint64(chunkLen) > ln {
			return 0, fmt.Errorf("received more bytes than requested: expected %d, already copied %d, current chunk %d", ln, copied, chunkLen)
		}

		if err = x.responseStream.SendMsg(respBuf); err != nil {
			return 0, fmt.Errorf("%w: %w", getsvc.ErrResponseStreamFailure, err)
		}

		copied += uint64(chunkLen)
		if copied == ln {
			return copied, nil
		}
	}

	return copied, nil
}

func handleGetECPartResponseInit(buffers iprotobuf.BuffersSlice) (iprotobuf.BuffersSlice, iprotobuf.BuffersSlice, iprotobuf.BuffersSlice, uint64, uint64, error) {
	var parentID, parentSig, parentHdr iprotobuf.BuffersSlice
	var parentPldLen uint64
	var partPldLen uint64

	var opts protoscan.ScanMessageOptions
	opts.InterceptNested = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
		if num != protoobject.FieldGetResponseBodyInitHeader {
			return protoscan.ErrContinue
		}

		var opts protoscan.ScanMessageOptions
		opts.InterceptUint64 = func(num protowire.Number, u uint64) error {
			if num == protoobject.FieldHeaderPayloadLength {
				partPldLen = u
			}
			return nil
		}
		opts.InterceptEnum = func(num protowire.Number, e int32) error {
			if num == protoobject.FieldHeaderObjectType && e == int32(protoobject.ObjectType_LINK) {
				return getsvc.ErrLinker
			}
			return nil
		}
		// TODO: consider returning parent header from the server (by specific flag for example).
		//  Now only payload len is used from the part header. It can be calculated from rule and parent len.
		opts.InterceptNested = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
			if num != protoobject.FieldHeaderSplit {
				return protoscan.ErrContinue
			}

			var opts protoscan.ScanMessageOptions
			opts.InterceptNested = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
				switch num { //nolint:exhaustive
				case protoobject.FieldHeaderSplitParentHeader:
					var opts protoscan.ScanMessageOptions
					opts.InterceptUint64 = func(num protowire.Number, u uint64) error {
						if num == protoobject.FieldHeaderPayloadLength {
							parentPldLen = u
						}
						return nil
					}
					if err := protoscan.ScanMessage(buffers, protoscan.ObjectHeaderScheme, opts); err != nil {
						return err
					}
					parentHdr = buffers
					return nil
				case protoobject.FieldHeaderSplitParent:
					parentID = buffers
				case protoobject.FieldHeaderSplitParentSignature:
					parentSig = buffers
				}
				return protoscan.ErrContinue
			}

			return protoscan.ScanMessage(buffers, protoscan.ObjectSplitHeaderScheme, opts)
		}

		return protoscan.ScanMessage(buffers, protoscan.ObjectHeaderScheme, opts)
	}

	err := protoscan.ScanMessage(buffers, protoscan.ObjectGetResponseInitScheme, opts)
	if err != nil {
		return iprotobuf.BuffersSlice{}, iprotobuf.BuffersSlice{}, iprotobuf.BuffersSlice{}, 0, 0, err
	}

	return parentID, parentSig, parentHdr, parentPldLen, partPldLen, nil
}

func (x *getECTransport) CopyRemoteECPartRange(ctx context.Context, conn clientcore.MultiAddressClient, partInfo iec.PartInfo, off uint64, ln uint64, full bool, controlCh <-chan bool) (uint64, error) {
	var copiedPld uint64

	connAPIVersionMsg := conn.APIVersion()
	connAPIVersion := version.New(connAPIVersionMsg.GetMajor(), connAPIVersionMsg.GetMinor())

	needSign := !clientcore.IsMutuallyAuthenticated(conn)

	err := conn.ForAnyGRPCConn(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		var reqLen uint64
		if !full || off > 0 || copiedPld > 0 {
			reqLen = ln - copiedPld
		}

		request, err := x.makeGetECPartRangeRequest(needSign, connAPIVersion, validUntilTime(ctx, connAPIVersion), partInfo, off+copiedPld, reqLen)
		if err != nil {
			return err
		}

		copiedFromNode, err := x.copyRemotePartRangeWithRequest(ctx, conn, request, ln, controlCh)
		if err != nil {
			defaultGRPCBufferPool.Put(request)
			return err
		}

		if copiedFromNode > 0 {
			defaultGRPCBufferPool.Put(request)
		}

		copiedPld += copiedFromNode
		if ln > 0 && copiedPld > ln {
			return fmt.Errorf("received %d bytes while %d requested", copiedPld, ln)
		}

		if copiedPld == ln {
			return nil
		}

		return clientcore.ErrSkipConnection
	})
	if err != nil && !errors.Is(err, clientcore.ErrAllConnectionsSkipped) {
		return 0, err
	}

	return copiedPld, nil
}

func (s *Server) makeGetECPartRequest(needSign bool, remoteServerAPIVersion version.Version, cnr cid.ID, parent oid.ID, partInfo iec.PartInfo, rngOff, rngLen uint64, payloadOnly bool, validUntil uint64) (*[]byte, error) {
	remoteServerAPIVersion = chooseAPIVersionForNewRequest(remoteServerAPIVersion)

	if partInfo.RuleIndex > math.MaxUint32 {
		return nil, fmt.Errorf("rule index overflows uint32: %d", partInfo.RuleIndex)
	}
	if partInfo.Index > math.MaxUint32 {
		return nil, fmt.Errorf("part index overflows uint32: %d", partInfo.Index)
	}
	partIdx := new(uint32(partInfo.Index))
	ecPartIDLen := protoobject.CalculateECPartIDLength(uint32(partInfo.RuleIndex), partIdx)
	writeECPartIDFn := func(buf []byte) int {
		return protoobject.WriteECPartID(buf, uint32(partInfo.RuleIndex), partIdx)
	}

	bodyLen := protoobject.CalculateGetRequestBodyLength(false, rngOff, rngLen, payloadOnly, nil, nil, ecPartIDLen)

	var sigCount int
	if needSign {
		sigCount = calculateSignatureCountForAPIVersion(remoteServerAPIVersion)
	}

	writeBodyFn := func(buf []byte) int {
		return protoobject.WriteGetRequestBody(buf, cnr, parent, false, rngOff, rngLen, payloadOnly, nil, nil, ecPartIDLen, writeECPartIDFn)
	}

	return s.makeLocalRequest(protoobject.ObjectService_Get_FullMethodName, sigCount, remoteServerAPIVersion, bodyLen, writeBodyFn, validUntil)
}

func (x *getECTransport) makeGetECPartRangeRequest(needSign bool, remoteServerAPIVersion version.Version, validUntil uint64, partInfo iec.PartInfo, off, ln uint64) (*[]byte, error) {
	x.getPartRangeRequestsMtx.RLock()
	req := x.getPartRangeRequests[partInfo]
	x.getPartRangeRequestsMtx.RUnlock()

	if req == nil {
		x.getPartRangeRequestsMtx.Lock()

		req = x.getPartRangeRequests[partInfo]
		if req == nil {
			if x.getPartRangeRequests == nil {
				x.getPartRangeRequests = make(map[iec.PartInfo]*preparedRangeRequest, 1)
			}
			req = new(preparedRangeRequest)
			x.getPartRangeRequests[partInfo] = req
		}

		x.getPartRangeRequestsMtx.Unlock()
	}

	var reqBufPtr **[]byte
	var rngPtr *object.Range
	if needSign {
		reqBufPtr = &req.buffer
		rngPtr = &req.rng
	} else {
		reqBufPtr = &req.bufferUnsigned
		rngPtr = &req.rngUnsigned
	}

	rng := *object.NewRange()
	rng.SetOffset(off)
	rng.SetLength(ln)

	if *rngPtr == rng && *reqBufPtr != nil {
		return *reqBufPtr, nil
	}

	var err error
	*reqBufPtr, err = x.server.makeGetECPartRequest(needSign, remoteServerAPIVersion, x.requestContainer, x.requestObject, partInfo, off, ln, true, validUntil)
	if err != nil {
		// stream is closed by context cancellation
		return nil, fmt.Errorf("make request: %w", err)
	}

	*rngPtr = rng

	return *reqBufPtr, nil
}

func (s *Server) writeInitGetResponseBuffers(respStream grpc.ServerStream, id, sig, hdr iprotobuf.BuffersSlice) error {
	idLen := id.Len()
	sigLen := sig.Len()
	hdrLen := hdr.Len()

	initFldLen := calculateInitGetResponseFieldLength(idLen, sigLen, hdrLen)

	bodyLen := 1 + protowire.SizeBytes(initFldLen) // 1 for iprotobuf.TagBytes1

	respLen := 1 + protowire.SizeBytes(bodyLen) // 1 for iprotobuf.TagBytes1

	var respBuf mem.Buffer
	var buf mem.SliceBuffer
	if respLen <= headResponseBufferLen {
		hb, _ := getBufferForHeadResponse()
		respBuf = hb
		buf = hb.SliceBuffer
	} else {
		buf = make(mem.SliceBuffer, respLen)
		respBuf = buf
	}

	// body
	buf[0] = iprotobuf.TagBytes1
	off := 1 + binary.PutUvarint(buf[1:], uint64(bodyLen))
	// init
	buf[off] = iprotobuf.TagBytes1
	off++
	off += binary.PutUvarint(buf[off:], uint64(initFldLen))
	// id
	buf[off] = iprotobuf.TagBytes1
	off++
	off += binary.PutUvarint(buf[off:], uint64(idLen))
	off += id.CopyTo(buf[off:])
	// signature
	buf[off] = iprotobuf.TagBytes2
	off++
	off += binary.PutUvarint(buf[off:], uint64(sigLen))
	off += sig.CopyTo(buf[off:])
	// header
	buf[off] = iprotobuf.TagBytes3
	off++
	off += binary.PutUvarint(buf[off:], uint64(hdrLen))
	off += hdr.CopyTo(buf[off:])

	if respLen <= headResponseBufferLen {
		respBuf.(*iprotobuf.MemBuffer).SetBounds(0, off)
	}

	return respStream.SendMsg(respBuf)
}

func calculateInitGetResponseFieldLength(idLen, sigLen, hdrLen int) int {
	return 1 + protowire.SizeBytes(idLen) + // 1 for iprotobuf.TagBytes1
		1 + protowire.SizeBytes(sigLen) + // 1 for iprotobuf.TagBytes2
		1 + protowire.SizeBytes(hdrLen) // 1 for iprotobuf.TagBytes3
}

func forwardGetRequest(ctx context.Context, req any, respStream grpc.ServerStream, node clientcore.MultiAddressClient) error {
	return forwardServerStreamRequest(ctx, req, respStream, node, callGet)
}
