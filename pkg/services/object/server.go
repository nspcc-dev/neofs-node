package object

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	icrypto "github.com/nspcc-dev/neofs-node/internal/crypto"
	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	ierrors "github.com/nspcc-dev/neofs-node/internal/errors"
	igrpc "github.com/nspcc-dev/neofs-node/internal/grpc"
	inetmap "github.com/nspcc-dev/neofs-node/internal/netmap"
	iobject "github.com/nspcc-dev/neofs-node/internal/object"
	clientcore "github.com/nspcc-dev/neofs-node/pkg/core/client"
	containercore "github.com/nspcc-dev/neofs-node/pkg/core/container"
	netmapcore "github.com/nspcc-dev/neofs-node/pkg/core/netmap"
	objectcore "github.com/nspcc-dev/neofs-node/pkg/core/object"
	timecore "github.com/nspcc-dev/neofs-node/pkg/core/time"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	metasvc "github.com/nspcc-dev/neofs-node/pkg/services/meta"
	aclsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/acl/v2"
	"github.com/nspcc-dev/neofs-node/pkg/services/object/common"
	deletesvc "github.com/nspcc-dev/neofs-node/pkg/services/object/delete"
	getsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/get"
	putsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/put"
	objutil "github.com/nspcc-dev/neofs-node/pkg/services/object/util"
	"github.com/nspcc-dev/neofs-node/pkg/services/util"
	"github.com/nspcc-dev/neofs-sdk-go/bearer"
	"github.com/nspcc-dev/neofs-sdk-go/client"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	"github.com/nspcc-dev/neofs-sdk-go/container/acl"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	neofsecdsa "github.com/nspcc-dev/neofs-sdk-go/crypto/ecdsa"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	protoacl "github.com/nspcc-dev/neofs-sdk-go/proto/acl"
	protoencoding "github.com/nspcc-dev/neofs-sdk-go/proto/encoding"
	protoobject "github.com/nspcc-dev/neofs-sdk-go/proto/object"
	iprotobuf "github.com/nspcc-dev/neofs-sdk-go/proto/protobuf"
	"github.com/nspcc-dev/neofs-sdk-go/proto/protobuf/protoscan"
	"github.com/nspcc-dev/neofs-sdk-go/proto/refs"
	protosession "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	protostatus "github.com/nspcc-dev/neofs-sdk-go/proto/status"
	"github.com/nspcc-dev/neofs-sdk-go/session"
	sessionv2 "github.com/nspcc-dev/neofs-sdk-go/session/v2"
	"github.com/nspcc-dev/neofs-sdk-go/stat"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	encodingproto "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// Handlers represents storage node's internal handler Object service op
// payloads.
type Handlers interface {
	Get(context.Context, getsvc.Prm) error
	Put(context.Context) (*putsvc.Streamer, error)
	Head(context.Context, getsvc.HeadPrm) error
	Delete(context.Context, deletesvc.Prm) error
}

// MetricCollector tracks exec statistics for the following ops:
//   - [stat.MethodObjectPut]
//   - [stat.MethodObjectGet]
//   - [stat.MethodObjectHead]
//   - [stat.MethodObjectDelete]
//   - [stat.MethodObjectSearch]
//   - [stat.MethodObjectRange]
type MetricCollector interface {
	// HandleOpExecResult handles measured execution results of the given op. An
	// op that is answered with a failure status or with the incomplete one, or
	// whose response could not be sent, is not successful. A response of another
	// node that is passed on as it is counts as successful whatever its status.
	HandleOpExecResult(_ stat.Method, success bool, _ time.Duration)

	AddPutPayload(int)
	AddGetPayload(int)
}

// FSChain provides access to the FS chain required to serve NeoFS API Object
// service.
type FSChain interface {
	containercore.Source
	netmapcore.StateDetailed
	icrypto.N3ScriptRunner

	// ForEachContainerNodePublicKey iterates over all nodes matching the
	// referenced container's storage policy at the current NeoFS epoch and passes
	// their public keys into f. Iteration stops without an error when f returns
	// false.
	//
	// Returns [apistatus.ErrContainerNotFound] if referenced container was not
	// found.
	ForEachContainerNodePublicKey(cid.ID, func(pubKey []byte) bool) error

	// ForEachContainerNodePublicKeyInLastTwoEpochs iterates over all nodes matching
	// the referenced container's storage policy at the current and the previous
	// NeoFS epochs, and passes their public keys into f. IterateContainerNodeKeys
	// breaks without an error when f returns false. Keys may be repeated.
	//
	// Returns [apistatus.ErrContainerNotFound] if referenced container was not
	// found.
	ForEachContainerNodePublicKeyInLastTwoEpochs(cid.ID, func(pubKey []byte) bool) error

	// SelectContainerNodes applies referenced container's storage policy to the
	// current network map and returns matching nodes along with the applied rules.
	//
	// Returns [apistatus.ErrContainerNotFound] if referenced container was not
	// found.
	SelectContainerNodes(cnr cid.ID) ([][]netmap.NodeInfo, []uint, []iec.Rule, error)

	// IsOwnPublicKey checks whether given pubKey assigned to Node in the NeoFS
	// network map.
	IsOwnPublicKey(pubKey []byte) bool

	// LocalNodeUnderMaintenance checks whether local node is under maintenance
	// according to the network map from FSChain.
	LocalNodeUnderMaintenance() bool
}

type sessions interface {
	// GetSessionPrivateKey reads private session key by his account.
	// Returns [apistatus.ErrSessionTokenNotFound] if there is no data for the
	// referenced session.
	GetSessionPrivateKey(account user.ID) (ecdsa.PrivateKey, error)

	// GetSessionV2PrivateKey reads private session key by session
	// subject. Returns [apistatus.ErrSessionTokenNotFound] if there is no data
	// for the referenced session.
	GetSessionV2PrivateKey(subject []sessionv2.Target) (ecdsa.PrivateKey, error)
}

// Storage groups ops of the node's storage required to serve NeoFS API Object
// service.
type Storage interface {
	sessions

	// VerifyObjectHeader checks whether given object header has correct format.
	//
	// Requires payload checksum to be of [checksum.SHA256] type.
	VerifyObjectHeader(context.Context, object.Object) error

	// VerifyObjectPayload makes type-based check of object payload. Called only for
	// objects of type different from [object.TypeRegular].
	VerifyObjectPayload(context.Context, object.Object) error

	// StoreObjectLocally saves given in-memory object in the local storage.
	//
	// Returns [apistatus.Busy] error if storage is currently overloaded.
	StoreObjectLocally(ctx context.Context, obj object.Object) error

	// InitLocalObjectWrite initializes object write to the local storage, writes
	// provided header and returns the stream to write payload. Once payload is
	// written, stream is closed. On success, object becomes saved.
	//
	// Resulting function allows to abort operation in case of problems on caller
	// side. It is not called multiple times, after [blobstor.PutStream.Close] or
	// failed [blobstor.PutStream.Write].
	//
	// Returns [ierrors.ErrObjectExists] if object already exists in the storage.
	InitLocalObjectWrite(ctx context.Context, hdr object.Object, hdrLen uint64, hdrW io.WriterTo) (blobstor.PutStream, func(), error)

	// SearchObjects selects up to count container's objects from the given
	// container matching the specified filters.
	SearchObjects(_ context.Context, _ cid.ID, _ []objectcore.SearchFilter, attrs []string, cursor *objectcore.SearchCursor, count uint16) ([]client.SearchResultItem, []byte, error)
}

// ACLInfoExtractor is the interface that allows to fetch data required for ACL
// checks from various types of grpc requests.
type ACLInfoExtractor interface {
	PutRequestToInfo(context.Context, *protoobject.PutRequest, *protoobject.PutRequest_Body_Init, cid.ID, acl.Op, common.RequestTokens) (aclsvc.RequestInfo, user.ID, error)
	DeleteRequestToInfo(context.Context, *protoobject.DeleteRequest, cid.ID, common.RequestTokens) (aclsvc.RequestInfo, error)
	HeadRequestToInfo(context.Context, *protoobject.HeadRequest, cid.ID, common.RequestTokens) (aclsvc.RequestInfo, error)
	GetRequestToInfo(context.Context, *protoobject.GetRequest, cid.ID, common.RequestTokens) (aclsvc.RequestInfo, error)
	SearchV2RequestToInfo(context.Context, *protoobject.SearchV2Request, cid.ID, common.RequestTokens) (aclsvc.RequestInfo, error)
	VerifySessionTokenMessage(*protosession.SessionTokenV2, sessionv2.Verb, cid.ID) (sessionv2.Token, error)
	VerifySessionV1TokenMessage(*protosession.SessionToken, session.ObjectVerb, cid.ID, oid.ID) (session.Object, error)
	VerifyBearerTokenMessage(*protoacl.BearerToken) (bearer.Token, error)
}

// ClientConstructor returns a client for given node.
type ClientConstructor interface {
	Get(context.Context, netmap.NodeInfo) (clientcore.MultiAddressClient, error)
}

const accessDeniedACLReasonFmt = "access to operation %s is denied by basic ACL check"
const accessDeniedEACLReasonFmt = "access to operation %s is denied by extended ACL check: %v"

func basicACLErr(info aclsvc.RequestInfo) error {
	var errAccessDenied apistatus.ObjectAccessDenied
	errAccessDenied.WriteReason(fmt.Sprintf(accessDeniedACLReasonFmt, info.Operation))

	return errAccessDenied
}

func eACLErr(info aclsvc.RequestInfo, err error) error {
	if errors.Is(err, apistatus.ErrServerInternal) {
		return err // the check could not be done, it is not a denial
	}

	var errAccessDenied apistatus.ObjectAccessDenied
	errAccessDenied.WriteReason(fmt.Sprintf(accessDeniedEACLReasonFmt, info.Operation, err))

	return errAccessDenied
}

const (
	maxRespMsgSize       = 4 << 20                            // default gRPC limit
	maxRespDataChunkSize = maxRespMsgSize * 3 / 4             // 25% to meta, 75% to payload
	addrMsgSize          = 72                                 // 32 bytes object ID, 32 bytes container ID, 8 bytes protobuf encoding
	maxObjAddrRespAmount = maxRespDataChunkSize / addrMsgSize // each address is about 72 bytes
)

const (
	verifyObjectFailMessage = "failed to verify object"
)

// Server represents Object Service server that provides object manipulation
// operations including Get, Put, Head, Range, Delete, Search, and Replicate.
// The server enforces access control, verifies requests, and handles data storage
// and retrieval operations.
type Server struct {
	handlers    Handlers
	fsChain     FSChain
	storage     Storage
	meta        *metasvc.Meta
	signer      ecdsa.PrivateKey
	pubKeyBytes []byte
	metrics     MetricCollector
	aclChecker  aclsvc.ACLChecker
	reqInfoProc ACLInfoExtractor
	nodeClients ClientConstructor
	chainTime   timecore.Provider
	log         *zap.Logger
}

// New provides protoobject.ObjectServiceServer for the given parameters.
func New(hs Handlers, fsChain FSChain, st Storage, metaSvc *metasvc.Meta, signer ecdsa.PrivateKey, m MetricCollector, ac aclsvc.ACLChecker, rp ACLInfoExtractor, cs ClientConstructor, chainTime timecore.Provider, log *zap.Logger) *Server {
	pubKeyBytes := (*keys.PublicKey)(&signer.PublicKey).Bytes()
	if len(pubKeyBytes) != compressedECDSAPublicKeyLen {
		panic(fmt.Sprintf("wrong public key len: expected %d, got %d", compressedECDSAPublicKeyLen, len(pubKeyBytes)))
	}

	return &Server{
		handlers:    hs,
		fsChain:     fsChain,
		storage:     st,
		meta:        metaSvc,
		signer:      signer,
		pubKeyBytes: pubKeyBytes,
		metrics:     m,
		aclChecker:  ac,
		reqInfoProc: rp,
		nodeClients: cs,
		chainTime:   chainTime,
		log:         log,
	}
}

func (s *Server) pushOpExecResult(op stat.Method, err error, startedAt time.Time) {
	s.metrics.HandleOpExecResult(op, err == nil, time.Since(startedAt))
}

func (s *Server) makeResponseMetaHeader(st *protostatus.Status, reqM *protosession.RequestMetaHeader) *protosession.ResponseMetaHeader {
	var v *refs.Version
	if util.NeedVersionInResponse(reqM) {
		v = version.Current().ProtoMessage()
	}
	return &protosession.ResponseMetaHeader{
		Version: v,
		Status:  st,
	}
}

func (s *Server) sendPutResponse(stream protoobject.ObjectService_PutServer, resp *protoobject.PutResponse, err error, req *protoobject.PutRequest) error {
	if resp == nil {
		resp = new(protoobject.PutResponse)
	}
	if err != nil {
		resp.MetaHeader = s.makeResponseMetaHeader(util.ToStatus(err), req.GetMetaHeader())
	}

	return stream.SendAndClose(resp)
}

func (s *Server) sendStatusPutResponse(stream protoobject.ObjectService_PutServer, err error, req *protoobject.PutRequest) error {
	return s.sendPutResponse(stream, nil, err, req)
}

type putStream struct {
	server *Server

	ctx        context.Context
	base       *putsvc.Streamer
	grpcStream protoobject.ObjectService_PutServer

	initReq   *protoobject.PutRequest
	chunkReqs []*protoobject.PutRequest

	knownPayloadLength  bool
	expBytes, recvBytes uint64 // payload (undefined if knownPayloadLength is false)

	streamID  uint64
	streamSeq uint64
}

func (x *putStream) sendToRemoteNode(c clientcore.MultiAddressClient) error {
	return c.ForAnyGRPCConn(x.ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		err := putToRemoteNode(ctx, conn, x.initReq, x.chunkReqs)
		if err != nil {
			x.server.log.Debug("failed to put object to remote node", zap.Error(err))
		}
		return err
	})
}

func putToRemoteNode(ctx context.Context, conn *grpc.ClientConn, initReq *protoobject.PutRequest, chunkReqs []*protoobject.PutRequest) error {
	stream, err := protoobject.NewObjectServiceClient(conn).Put(ctx)
	if err != nil {
		return fmt.Errorf("stream opening failed: %w", err)
	}

	err = stream.Send(initReq)
	if err != nil {
		return fmt.Errorf("sending the initial message to stream failed: %w", err)
	}
	for i := range chunkReqs {
		if err := stream.Send(chunkReqs[i]); err != nil {
			return fmt.Errorf("sending the chunk %d failed: %w", i, err)
		}
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		return fmt.Errorf("closing the stream failed: %w", err)
	}

	if err := checkStatus(resp.GetMetaHeader().GetStatus()); err != nil {
		return fmt.Errorf("remote node response: %w", err)
	}
	return nil
}

func streamMustBeOrdered(v *refs.Version) bool {
	const (
		mjr = 2
		mnr = 29
	)
	return v != nil && ((v.Major == mjr && v.Minor >= mnr) || v.Major > mjr)
}

func (x *putStream) handleChunkRequest(req *protoobject.PutRequest, c []byte, sealedObj bool) error {
	if x.streamID != 0 {
		return fmt.Errorf("outdated stream Chunk received, but non-zero stream ID received in Init stream part: %d", x.streamID)
	}

	return x.handleChunk(req, c, sealedObj)
}

func (x *putStream) handlePayloadChunkRequest(req *protoobject.PutRequest, c *protoobject.PutRequest_Body_ChunkData, sealedObj bool) error {
	if x.streamID == 0 {
		return newBadRequestError("ordered payload Chunk received, but the old stream is expected based on Init stream part")
	}
	if x.streamID != c.GetStreamId() {
		return newBadRequestError(fmt.Sprintf("incorrect stream ID: from Init part: %d, from #%d Chunk: %d",
			x.streamID, c.GetSequenceNumber(), c.GetStreamId()))
	}
	chunkSeq := c.GetSequenceNumber()
	if chunkSeq != x.streamSeq {
		return newBadRequestError(fmt.Sprintf(
			"unexpected payload Chunk counter: expected #%d, got #%d", x.streamSeq, chunkSeq))
	}
	x.streamSeq++

	return x.handleChunk(req, c.GetPayload(), sealedObj)
}

func (x *putStream) handleChunk(req *protoobject.PutRequest, c []byte, sealedObj bool) error {
	if len(c) == 0 {
		return newBadRequestError("empty chunk")
	}
	if x.knownPayloadLength {
		if x.recvBytes += uint64(len(c)); x.recvBytes > x.expBytes {
			return putsvc.ErrWrongPayloadSize
		}
	}
	if !sealedObj {
		return nil
	}
	x.chunkReqs = append(x.chunkReqs, req)
	return nil
}

func (x *putStream) copyPayload(sealedObj bool, magicNumber uint64, failOnMaintenance bool) (*protoobject.PutResponse, error) {
	readChunkFn := func(context.Context) ([]byte, error) {
		var reqBuffers mem.BufferSlice

		err := x.grpcStream.RecvMsg(&reqBuffers)
		if err != nil {
			if errors.Is(err, io.EOF) && x.knownPayloadLength && x.recvBytes != x.expBytes {
				return nil, putsvc.ErrWrongPayloadSize
			}
			return nil, err
		}

		defer reqBuffers.Free()

		req := new(protoobject.PutRequest)
		if err = encoding.GetCodecV2(encodingproto.Name).Unmarshal(reqBuffers, req); err != nil {
			return nil, newBadRequestError(fmt.Sprintf("invalid request protobuf: %v", err))
		}

		var verifyHdrBuffers *iprotobuf.BuffersSlice
		var bodyBuffers *iprotobuf.BuffersSlice
		var bodyOrdered bool

		var scanReqOpts protoscan.ScanMessageOptions
		scanReqOpts.InterceptNested = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
			//nolint:exhaustive
			switch num {
			case iprotobuf.FieldRequestBody:
				if bodyBuffers != nil {
					return errors.New("repeated body field")
				}

				var err error
				bodyOrdered, err = protoscan.ScanMessageOrdered(buffers, protoscan.ObjectPutRequestBodyScheme, protoscan.ScanMessageOrderedOptions{})
				if err != nil {
					return fmt.Errorf("invalid body field protobuf: %w", err)
				}
				bodyBuffers = &buffers
				return nil
			case iprotobuf.FieldRequestVerificationHeader:
				if verifyHdrBuffers != nil {
					return errors.New("repeated verification header field")
				}
				verifyHdrBuffers = &buffers
			}
			return protoscan.ErrContinue
		}

		err = protoscan.ScanMessage(iprotobuf.NewBuffersSlice(reqBuffers), protoscan.ObjectPutRequestScheme, scanReqOpts)
		if err != nil {
			return nil, newBadRequestError(fmt.Sprintf("invalid request protobuf: %v", err))
		}

		if bodyBuffers == nil {
			return nil, newBadRequestError(missingRequestBodyMessage)
		}

		err = x.verifyChunkRequest(req, *bodyBuffers, bodyOrdered, verifyHdrBuffers, sealedObj, magicNumber, failOnMaintenance)
		if err != nil {
			return nil, err
		}

		var chunk []byte

		switch v := req.GetBody().GetObjectPart().(type) {
		default:
			// TODO: share error
			return nil, newInvalidPutStreamOneOfType(v)
		case *protoobject.PutRequest_Body_Init_:
			return nil, newBadRequestError(invalidRequestBodyMessage + ": unexpected init message")
		//nolint:staticcheck // we must still support it yet
		case *protoobject.PutRequest_Body_Chunk:
			if err = x.handleChunkRequest(req, v.Chunk, sealedObj); err != nil {
				return nil, err
			}
			chunk = v.Chunk
		case *protoobject.PutRequest_Body_PayloadChunk:
			if err = x.handlePayloadChunkRequest(req, v.PayloadChunk, sealedObj); err != nil {
				return nil, err
			}
			chunk = v.PayloadChunk.GetPayload()
		}

		x.server.metrics.AddPutPayload(len(chunk))

		return chunk, nil
	}

	id, err := x.base.CopyPayload(readChunkFn)
	if err != nil {
		err = fmt.Errorf("close put stream: %w", err)
		if !errors.Is(err, apistatus.ErrIncomplete) || id.IsZero() {
			return nil, err
		}
	}

	return &protoobject.PutResponse{
		Body: &protoobject.PutResponse_Body{
			ObjectId: id.ProtoMessage(),
		},
	}, err
}

func (s *Server) verifyHeadingPutRequest(ctx context.Context, req *protoobject.PutRequest, magicNumber uint64, failOnMaintenance bool) error {
	if err := util.VerifyRequestAPIVersion(req.MetaHeader.GetVersion()); err != nil {
		return err
	}

	if err := util.VerifyRequestValidityTime(s.chainTime.Now(), req.MetaHeader); err != nil {
		return err
	}

	var err error
	if util.NewSignatureSchemeRequest(req.GetMetaHeader()) {
		err = icrypto.VerifyRequestSignature(ctx, req, magicNumber, protoobject.ObjectService_Put_FullMethodName, s.fsChain)
	} else {
		err = icrypto.VerifyRequestSignaturesN3(ctx, req, s.fsChain)
	}
	if err != nil {
		return err
	}

	if s.fsChain.LocalNodeUnderMaintenance() && failOnMaintenance {
		return apistatus.ErrNodeUnderMaintenance
	}

	if req.Body == nil {
		return newBadRequestError(missingRequestBodyMessage)
	}

	return nil
}

func (x *putStream) verifyChunkRequest(req *protoobject.PutRequest, bodyBuffers iprotobuf.BuffersSlice, bodyOrdered bool, verifyHdrBuffers *iprotobuf.BuffersSlice, sealedObj bool, magicNumber uint64, failOnMaintenance bool) error {
	if util.NewSignatureSchemeRequest(x.initReq.MetaHeader) {
		if req.MetaHeader != nil {
			return newBadRequestError("meta header must be empty for chunk messages")
		}
		if !sealedObj {
			var lenBodyFn func() int
			var hashBodyFn func(hash.Hash)
			if bodyOrdered {
				lenBodyFn = bodyBuffers.Len
				hashBodyFn = func(h hash.Hash) {
					_, _ = bodyBuffers.WriteTo(h)
				}
			} else {
				lenBodyFn = req.Body.MarshaledSize
				hashBodyFn = func(h hash.Hash) {
					h.Write(protoencoding.MarshalMessage(req.Body))
				}
			}

			err := icrypto.VerifyBinaryStreamRequestSignatureWithoutMeta(x.ctx, verifyHdrBuffers, x.initReq.MetaHeader, magicNumber, protoobject.ObjectService_Put_FullMethodName, x.server.fsChain, lenBodyFn, hashBodyFn)
			if err != nil {
				return err
			}
		}
	} else {
		if err := util.VerifyRequestAPIVersion(req.MetaHeader.GetVersion()); err != nil {
			return err
		}
		if err := util.VerifyRequestValidityTime(x.server.chainTime.Now(), req.MetaHeader); err != nil {
			return err
		}

		if !sealedObj {
			var err error
			if util.NewSignatureSchemeRequest(req.GetMetaHeader()) {
				err = icrypto.VerifyRequestSignature(x.ctx, req, magicNumber, protoobject.ObjectService_Put_FullMethodName, x.server.fsChain)
			} else {
				err = icrypto.VerifyRequestSignaturesN3(x.ctx, req, x.server.fsChain)
			}
			if err != nil {
				return err
			}
		}
	}

	if x.server.fsChain.LocalNodeUnderMaintenance() && failOnMaintenance {
		return apistatus.ErrNodeUnderMaintenance
	}

	return nil
}

func (s *Server) put(ctx context.Context, stream protoobject.ObjectService_PutServer, initReq *protoobject.PutRequest) (*protoobject.PutResponse, error) {
	magicNumber := s.fsChain.ChainMagicNumber()

	// ready TOMBSTONE and LOCK objects sent for local storage are taken, as on
	// replication: without them the node serves removed objects and removes
	// locked ones
	first := initReq.GetBody().GetInit()
	typ := first.GetHeader().GetObjectType()
	failOnMaintenance := initReq.GetMetaHeader().GetTtl() != 1 || first.GetSignature() == nil ||
		typ != protoobject.ObjectType_TOMBSTONE && typ != protoobject.ObjectType_LOCK

	err := s.verifyHeadingPutRequest(ctx, initReq, magicNumber, failOnMaintenance)
	if err != nil {
		return nil, err
	}

	var initPart *protoobject.PutRequest_Body_Init

	switch v := initReq.GetBody().GetObjectPart().(type) {
	default:
		return nil, newInvalidPutStreamOneOfType(v)
	case *protoobject.PutRequest_Body_Init_:
		if v.Init == nil {
			return nil, newBadRequestError(invalidRequestBodyMessage + ": missing init field")
		}
		initPart = v.Init
	}

	hdr := initPart.Header
	if hdr == nil {
		return nil, newBadRequestError(invalidPutRequestInitFieldMessage + ": missing header field")
	}

	var cnrID cid.ID
	cnrID, err = fetchRequiredContainerID(hdr.ContainerId)
	if err != nil {
		return nil, newBadRequestError(invalidPutRequestInitFieldMessage + ": invalid header field: " + err.Error())
	}

	if v := initReq.GetMetaHeader().GetVersion(); streamMustBeOrdered(v) {
		if initPart.StreamId == 0 {
			return nil, newBadRequestError(invalidPutRequestInitFieldMessage + ": invalid zero stream ID")
		}
	}

	err = s.checkContainerRevision(initPart.GetContainerRevision(), cnrID)
	if err != nil {
		return nil, err
	}

	var objID oid.ID
	objID, err = fetchOptionalObjectID(initPart.ObjectId)
	if err != nil {
		return nil, newBadRequestError(invalidPutRequestInitFieldMessage + ": invalid header field: " + err.Error())
	}

	op, verb, verbV1 := acl.OpObjectPut, sessionv2.VerbObjectPut, session.VerbObjectPut
	tombstone := initPart.GetHeader().GetObjectType() == protoobject.ObjectType_TOMBSTONE
	if tombstone {
		// such objects are specific - saving them is essentially the removal of other
		// objects
		op, verb, verbV1 = acl.OpObjectDelete, sessionv2.VerbObjectDelete, session.VerbObjectDelete
	}

	reqMD, err := s.handleRequestMetaHeader(initReq.MetaHeader, verb, verbV1, cnrID, objID)
	if err != nil {
		return nil, err
	}

	if reqInfo, objOwner, err := s.reqInfoProc.PutRequestToInfo(ctx, initReq, initPart, cnrID, op, reqMD.tokens); err != nil {
		if !errors.Is(err, aclsvc.ErrSkipRequest) {
			if !errors.Is(err, apistatus.Error) {
				err = newBadRequestError(err.Error())
			}
			return nil, err
		}
	} else {
		if !s.aclChecker.CheckBasicACL(reqInfo) || !s.aclChecker.StickyBitCheck(reqInfo, objOwner) {
			return nil, basicACLErr(reqInfo)
		}
		err = s.aclChecker.CheckEACL(ctx, initReq, cnrID, objID, reqInfo)
		if err != nil && !errors.Is(err, aclsvc.ErrNotMatched) { // Not matched -> follow basic ACL.
			return nil, eACLErr(reqInfo, err)
		}
	}

	mo := &protoobject.Object{
		ObjectId:  initPart.ObjectId,
		Signature: initPart.Signature,
		Header:    initPart.Header,
	}
	var obj = new(object.Object)
	err = obj.FromProtoMessage(mo)
	if err != nil {
		return nil, err
	}

	ps := &putStream{
		server:     s,
		ctx:        ctx,
		grpcStream: stream,
		initReq:    initReq,
		streamID:   initPart.StreamId,
	}

	ps.base, err = s.handlers.Put(ctx)
	if err != nil {
		return nil, err
	}

	var p putsvc.PutInitPrm
	p.WithCommonPrm(objutil.CommonPrmFromRequest(reqMD.ttl, reqMD.tokens))
	p.WithObject(obj)
	p.WithRelay(ps.sendToRemoteNode)
	if err = ps.base.Init(&p); err != nil {
		return nil, fmt.Errorf("could not init object put stream: %w", err)
	}

	ln := initPart.Header.GetPayloadLength()

	// Max is a special value defined in the protocol. Zero is also treated as
	// unknown because server never prohibited such requests, but clients often
	// forgot to explicitly set the value.
	ps.knownPayloadLength = ln > 0 && ln != math.MaxUint64
	if ps.knownPayloadLength {
		ps.expBytes = ln
	}

	sealedObj := initPart.Signature != nil
	if !sealedObj {
		return ps.copyPayload(false, magicNumber, failOnMaintenance)
	}

	if ln == math.MaxUint64 {
		return nil, putsvc.ErrExceedingMaxSize
	}

	if m := ps.base.MaxObjectSize(); ps.expBytes > m {
		return nil, putsvc.ErrExceedingMaxSize
	}

	return ps.copyPayload(true, magicNumber, failOnMaintenance)
}

func (s *Server) Put(gStream protoobject.ObjectService_PutServer) error {
	ctx := gStream.Context()
	t := time.Now()
	var err error

	defer func() { s.pushOpExecResult(stat.MethodObjectPut, err, t) }()

	req, err := gStream.Recv()
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = errors.New("empty stream")
		}
		return s.sendStatusPutResponse(gStream, err, nil)
	}

	resp, err := s.put(ctx, gStream, req)

	sendErr := s.sendPutResponse(gStream, resp, err, req)
	if err == nil {
		err = sendErr // defer
	}
	return sendErr
}

func (s *Server) signDeleteResponse(resp *protoobject.DeleteResponse, err error, req *protoobject.DeleteRequest) *protoobject.DeleteResponse {
	if err != nil {
		resp.MetaHeader = s.makeResponseMetaHeader(util.ToStatus(err), req.MetaHeader)
	}
	return resp
}

func (s *Server) makeStatusDeleteResponse(err error, req *protoobject.DeleteRequest) *protoobject.DeleteResponse {
	return s.signDeleteResponse(new(protoobject.DeleteResponse), err, req)
}

type deleteResponseBody protoobject.DeleteResponse_Body

func (x *deleteResponseBody) SetAddress(addr oid.Address) {
	x.Tombstone = addr.ProtoMessage()
}

func (s *Server) Delete(ctx context.Context, req *protoobject.DeleteRequest) (*protoobject.DeleteResponse, error) {
	var (
		err error
		t   = time.Now()
	)
	defer func() { s.pushOpExecResult(stat.MethodObjectDelete, err, t) }()

	if err = util.VerifyRequestAPIVersion(req.MetaHeader.GetVersion()); err != nil {
		return s.makeStatusDeleteResponse(err, req), nil
	}
	if err = util.VerifyRequestValidityTime(s.chainTime.Now(), req.MetaHeader); err != nil {
		return s.makeStatusDeleteResponse(err, req), nil
	}

	if util.NewSignatureSchemeRequest(req.GetMetaHeader()) {
		err = icrypto.VerifyRequestSignature(ctx, req, s.fsChain.ChainMagicNumber(), protoobject.ObjectService_Delete_FullMethodName, s.fsChain)
	} else {
		err = icrypto.VerifyRequestSignaturesN3(ctx, req, s.fsChain)
	}
	if err != nil {
		return s.makeStatusDeleteResponse(err, req), nil
	}

	if s.fsChain.LocalNodeUnderMaintenance() {
		err = apistatus.ErrNodeUnderMaintenance // defer
		return s.makeStatusDeleteResponse(err, req), nil
	}

	body := req.Body
	if body == nil {
		err = newBadRequestError(missingRequestBodyMessage) // defer
		return s.makeStatusDeleteResponse(err, req), nil
	}

	cnrID, objID, err := fetchRequiredObjectAddress(body.Address)
	if err != nil {
		err = newBadRequestError(invalidRequestBodyMessage + ": " + err.Error()) // defer
		return s.makeStatusDeleteResponse(err, req), nil
	}

	err = s.checkContainerRevision(body.GetContainerRevision(), cnrID)
	if err != nil {
		return s.makeStatusDeleteResponse(err, req), nil
	}

	reqMD, err := s.handleRequestMetaHeader(req.MetaHeader, sessionv2.VerbObjectDelete, session.VerbObjectDelete, cnrID, objID)
	if err != nil {
		return s.makeStatusDeleteResponse(err, req), nil
	}

	reqInfo, err := s.reqInfoProc.DeleteRequestToInfo(ctx, req, cnrID, reqMD.tokens)
	if err != nil {
		if !errors.Is(err, apistatus.Error) {
			err = newBadRequestError(err.Error()) // defer
		}
		return s.makeStatusDeleteResponse(err, req), nil
	}
	if !s.aclChecker.CheckBasicACL(reqInfo) {
		err = basicACLErr(reqInfo) // needed for defer
		return s.makeStatusDeleteResponse(err, req), nil
	}
	err = s.aclChecker.CheckEACL(ctx, req, cnrID, objID, reqInfo)
	if err != nil && !errors.Is(err, aclsvc.ErrNotMatched) { // Not matched -> follow basic ACL.
		err = eACLErr(reqInfo, err) // needed for defer
		return s.makeStatusDeleteResponse(err, req), nil
	}

	cp := objutil.CommonPrmFromRequest(reqMD.ttl, reqMD.tokens)

	var rb protoobject.DeleteResponse_Body

	var p deletesvc.Prm
	p.SetCommonParameters(cp)
	p.WithAddress(oid.NewAddress(cnrID, objID))
	p.WithTombstoneAddressTarget((*deleteResponseBody)(&rb))
	err = s.handlers.Delete(ctx, p)
	if err != nil && !errors.Is(err, apistatus.ErrIncomplete) {
		return s.makeStatusDeleteResponse(err, req), nil
	}

	return s.signDeleteResponse(&protoobject.DeleteResponse{Body: &rb}, err, req), nil
}

func (s *Server) makeStatusHeadResponse(req *protoobject.HeadRequest, err error) *protoobject.HeadResponse {
	if splitErr, ok := errors.AsType[*object.SplitInfoError](err); ok {
		return &protoobject.HeadResponse{
			Body: &protoobject.HeadResponse_Body{
				Head: &protoobject.HeadResponse_Body_SplitInfo{
					SplitInfo: splitErr.SplitInfo().ProtoMessage(),
				},
			},
		}
	}
	return &protoobject.HeadResponse{
		MetaHeader: s.makeResponseMetaHeader(util.ToStatus(err), req.MetaHeader),
	}
}

// Head implements [protoobject.ObjectServiceServer] so that generated functions
// don't panic. It must never be called, [Server.HeadBuffered] must be used
// instead.
func (s *Server) Head(context.Context, *protoobject.HeadRequest) (*protoobject.HeadResponse, error) {
	panic("must not be called")
}

// HeadBuffered serves req and returns response as either
// [*protoobject.HeadResponse], [mem.BufferSlice] or [mem.Buffer]. All buffers
// must be freed eventually.
func (s *Server) HeadBuffered(ctx context.Context, req *protoobject.HeadRequest) any {
	var (
		err         error
		recheckEACL bool
		t           = time.Now()
	)
	defer func() { s.pushOpExecResult(stat.MethodObjectHead, err, t) }()

	if err = util.VerifyRequestAPIVersion(req.MetaHeader.GetVersion()); err != nil {
		return s.makeStatusHeadResponse(req, err)
	}
	if err = util.VerifyRequestValidityTime(s.chainTime.Now(), req.MetaHeader); err != nil {
		return s.makeStatusHeadResponse(req, err)
	}

	if util.NewSignatureSchemeRequest(req.GetMetaHeader()) {
		err = icrypto.VerifyRequestSignature(ctx, req, s.fsChain.ChainMagicNumber(), protoobject.ObjectService_Head_FullMethodName, s.fsChain)
	} else {
		err = icrypto.VerifyRequestSignaturesN3(ctx, req, s.fsChain)
	}
	if err != nil {
		return s.makeStatusHeadResponse(req, err)
	}

	if s.fsChain.LocalNodeUnderMaintenance() {
		err = apistatus.ErrNodeUnderMaintenance // defer
		return s.makeStatusHeadResponse(req, err)
	}

	body := req.Body
	if body == nil {
		err = newBadRequestError(missingRequestBodyMessage) // defer
		return s.makeStatusHeadResponse(req, err)
	}

	cnrID, objID, err := fetchRequiredObjectAddress(body.Address)
	if err != nil {
		err = newBadRequestError(invalidRequestBodyMessage + ": " + err.Error()) // defer
		return s.makeStatusHeadResponse(req, err)
	}

	reqMD, err := s.handleRequestMetaHeader(req.MetaHeader, sessionv2.VerbObjectHead, session.VerbObjectHead, cnrID, objID)
	if err != nil {
		return s.makeStatusHeadResponse(req, err)
	}

	reqInfo, err := s.reqInfoProc.HeadRequestToInfo(ctx, req, cnrID, reqMD.tokens)
	if err != nil {
		if !errors.Is(err, apistatus.Error) {
			err = newBadRequestError(err.Error()) // defer
		}
		return s.makeStatusHeadResponse(req, err)
	}
	if !s.aclChecker.CheckBasicACL(reqInfo) {
		err = basicACLErr(reqInfo) // needed for defer
		return s.makeStatusHeadResponse(req, err)
	}
	err = s.aclChecker.CheckEACL(ctx, req, cnrID, objID, reqInfo)
	if err != nil {
		if !errors.Is(err, aclsvc.ErrNotMatched) {
			err = eACLErr(reqInfo, err) // needed for defer
			return s.makeStatusHeadResponse(req, err)
		}
		recheckEACL = true
	}

	var resp protoobject.HeadResponse
	p, err := convertHeadPrm(reqInfo.Container, req, &resp, cnrID, objID, reqMD)
	if err != nil {
		if !errors.Is(err, apistatus.Error) {
			err = newBadRequestError(err.Error()) // defer
		}
		return s.makeStatusHeadResponse(req, err)
	}

	var remoteReqBufs [4]reqAndVersion // index corresponds to signature count
	defer func() {
		for i := range remoteReqBufs {
			if remoteReqBufs[i].req != nil {
				defaultGRPCBufferPool.Put(remoteReqBufs[i].req)
			}
		}
	}()

	p.SetTransportFunc(func(ctx context.Context, c clientcore.MultiAddressClient) (mem.BufferSlice, iprotobuf.BuffersSlice, error) {
		cv := c.APIVersion()
		apiVersion := chooseAPIVersionForNewRequest(version.New(cv.GetMajor(), cv.GetMinor()))

		var sigCount int
		if !clientcore.IsMutuallyAuthenticated(c) {
			sigCount = calculateSignatureCountForAPIVersion(apiVersion)
		}

		if reqBuf := remoteReqBufs[sigCount]; reqBuf.req == nil || reqBuf.v.Compare(apiVersion) != 0 {
			if reqBuf.req != nil {
				defaultGRPCBufferPool.Put(reqBuf.req)
			}

			var err error
			remoteReqBufs[sigCount].req, err = s.makeLocalRequestFromBody(protoobject.ObjectService_Head_FullMethodName, sigCount, apiVersion, validUntilTime(ctx, apiVersion), body)
			if err != nil {
				return nil, iprotobuf.BuffersSlice{}, fmt.Errorf("make request (signature count = %d): %w", sigCount, err)
			}
			remoteReqBufs[sigCount].v = apiVersion
		}

		var respBuf mem.BufferSlice
		var hdr iprotobuf.BuffersSlice
		return respBuf, hdr, c.ForAnyGRPCConn(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
			var err error
			respBuf, hdr, err = getHeaderFromRemoteNode(ctx, conn, mem.SliceBuffer(*remoteReqBufs[sigCount].req), objID)
			if err != nil {
				s.log.Debug("failed to get object header from remote node", zap.Error(err))
			}
			return err
		})
	})

	var forwardResp mem.BufferSlice

	var forwardReqBufItem *[]byte
	defer func() {
		if forwardReqBufItem != nil {
			defaultGRPCBufferPool.Put(forwardReqBufItem)
		}
	}()

	p.SetForwardRequestFunc(func(ctx context.Context, node clientcore.MultiAddressClient) error {
		if forwardReqBufItem == nil {
			forwardReqBufItem = encodeRequestProtobuf(req.Body, req.MetaHeader, req.VerifyHeader)
		}

		var err error
		forwardResp, err = forwardHeadRequest(ctx, mem.SliceBuffer(*forwardReqBufItem), node)
		return err
	})

	respMemBuf, hdrBuf := getBufferForHeadResponse()
	defer respMemBuf.Free()

	hdrLen := -1

	p.WithBuffer(hdrBuf, func(ln int) { hdrLen = ln })

	var proxyRespBuf mem.BufferSlice
	var proxyHdrBuf iprotobuf.BuffersSlice
	p.SetSubmitHeadResponseFunc(func(respBuf mem.BufferSlice, hdrBuf iprotobuf.BuffersSlice) {
		proxyRespBuf, proxyHdrBuf = respBuf, hdrBuf
	})

	err = s.handlers.Head(ctx, p)
	if err != nil {
		return s.makeStatusHeadResponse(req, err)
	}

	if forwardResp != nil {
		return forwardResp
	}

	var buffered bool
	var sigf, hdrf iprotobuf.FieldBounds
	if proxyRespBuf != nil {
		if !recheckEACL || proxyHdrBuf.IsEmpty() {
			return proxyRespBuf
		}
		// TODO: this can be optimized by passing iprotobuf.BuffersSlice into eACL checker
		hdrBuf = proxyHdrBuf.ReadOnlyData()
		hdrf.To = len(hdrBuf)
		buffered = true
	} else if buffered = hdrLen >= 0; buffered {
		_, sigf, hdrf, err = iobject.GetNonPayloadFieldBounds(hdrBuf[:hdrLen])
		if err != nil {
			return s.makeStatusHeadResponse(req, err)
		}
	}

	if recheckEACL { // previous check didn't match, but we have a header now.
		var msg any
		if buffered {
			msg = hdrBuf[hdrf.ValueFrom:hdrf.To]
		} else {
			msg = &resp
		}
		err = s.aclChecker.CheckEACL(ctx, msg, cnrID, objID, reqInfo)
		if err != nil && !errors.Is(err, aclsvc.ErrNotMatched) { // Not matched -> follow basic ACL.
			err = eACLErr(reqInfo, err) // defer
			return s.makeStatusHeadResponse(req, err)
		}

		if proxyRespBuf != nil {
			return proxyRespBuf
		}
	}

	if !buffered {
		return &resp
	}

	bodyf := shiftHeaderInHeadResponseBuffer(respMemBuf.SliceBuffer, hdrBuf, sigf, hdrf)
	metaHdrLen := s.writeMetaHeaderToResponseBuffer(respMemBuf.SliceBuffer[bodyf.To:])

	respMemBuf.SetBounds(bodyf.From, bodyf.To+metaHdrLen)
	respMemBuf.Ref()
	return respMemBuf
}

type reqAndVersion struct {
	req *[]byte
	v   version.Version
}

type headResponse struct {
	dst *protoobject.HeadResponse
}

func (x *headResponse) WriteHeader(hdr *object.Object) error {
	mo := hdr.ProtoMessage()
	x.dst.Body = &protoobject.HeadResponse_Body{
		Head: &protoobject.HeadResponse_Body_Header{
			Header: &protoobject.HeaderWithSignature{
				Header:    mo.GetHeader(),
				Signature: mo.GetSignature(),
			},
		},
	}
	return nil
}

// converts original request into parameters accepted by the internal handler.
// Note that the response is untouched within this call.
func convertHeadPrm(cnr container.Container, req *protoobject.HeadRequest, resp *protoobject.HeadResponse, cnrID cid.ID, objID oid.ID, reqMD requestMetadata) (getsvc.HeadPrm, error) {
	cp := objutil.CommonPrmFromRequest(reqMD.ttl, reqMD.tokens)

	var p getsvc.HeadPrm

	var err error
	p.ECPartSelector, err = convertECPartID(req.Body.EcPartId)
	if err != nil {
		return getsvc.HeadPrm{}, err
	}

	p.SetCommonParameters(cp)
	p.WithAddress(oid.NewAddress(cnrID, objID))
	p.WithContainer(cnr)
	p.WithRawFlag(req.Body.Raw)
	p.SetHeaderWriter(&headResponse{
		dst: resp,
	})
	if cp.LocalOnly() {
		return p, nil
	}

	meta := req.GetMetaHeader()
	if meta == nil {
		return getsvc.HeadPrm{}, errors.New("missing meta header")
	}

	return p, nil
}

// GetRangeHash is deprecated and no longer supported by the node.
func (s *Server) GetRangeHash(_ context.Context, _ *protoobject.GetRangeHashRequest) (*protoobject.GetRangeHashResponse, error) {
	return nil, grpcstatus.Error(grpccodes.Unimplemented, "no longer supported")
}

func (s *Server) sendStatusGetResponse(req *protoobject.GetRequest, stream protoobject.ObjectService_GetServer, err error) error {
	if splitErr, ok := errors.AsType[*object.SplitInfoError](err); ok {
		return stream.Send(&protoobject.GetResponse{
			Body: &protoobject.GetResponse_Body{
				ObjectPart: &protoobject.GetResponse_Body_SplitInfo{
					SplitInfo: splitErr.SplitInfo().ProtoMessage(),
				},
			},
		})
	}
	return stream.Send(&protoobject.GetResponse{
		MetaHeader: s.makeResponseMetaHeader(util.ToStatus(err), req.MetaHeader),
	})
}

type getStream struct {
	base    protoobject.ObjectService_GetServer
	srv     *Server
	reqCID  cid.ID
	reqOID  oid.ID
	reqInfo aclsvc.RequestInfo

	recheckEACL             bool
	payloadOnly             bool
	returnVersionInResponse bool
}

func (s *getStream) ValidateHeader(hdr *object.Object) error {
	if !s.recheckEACL {
		return nil
	}

	err := s.srv.aclChecker.CheckEACL(s.base.Context(), hdr, s.reqCID, s.reqOID, s.reqInfo)
	if err != nil && !errors.Is(err, aclsvc.ErrNotMatched) { // Not matched -> follow basic ACL.
		return eACLErr(s.reqInfo, err)
	}
	return nil
}

func (s *getStream) checkBinaryHeader(ctx context.Context, hdr []byte) error {
	err := s.srv.aclChecker.CheckEACL(ctx, hdr, s.reqCID, s.reqOID, s.reqInfo)
	if err != nil && !errors.Is(err, aclsvc.ErrNotMatched) { // Not matched -> follow basic ACL.
		return eACLErr(s.reqInfo, err)
	}
	return nil
}

func (s *getStream) WriteHeader(hdr *object.Object) error {
	if err := s.ValidateHeader(hdr); err != nil {
		return err
	}

	if s.payloadOnly {
		return nil
	}

	var metaHeader *protosession.ResponseMetaHeader
	if s.returnVersionInResponse {
		metaHeader = &protosession.ResponseMetaHeader{
			Version: version.Current().ProtoMessage(),
		}
	}
	mo := hdr.ProtoMessage()
	resp := &protoobject.GetResponse{
		Body: &protoobject.GetResponse_Body{
			ObjectPart: &protoobject.GetResponse_Body_Init_{Init: &protoobject.GetResponse_Body_Init{
				ObjectId:  mo.ObjectId,
				Signature: mo.Signature,
				Header:    mo.Header,
			}},
		},
		MetaHeader: metaHeader,
	}
	return s.base.Send(resp)
}

func (s *getStream) WriteChunk(chunk []byte) error {
	for buf := bytes.NewBuffer(chunk); buf.Len() > 0; {
		newResp := &protoobject.GetResponse{
			Body: &protoobject.GetResponse_Body{
				ObjectPart: &protoobject.GetResponse_Body_Chunk{
					Chunk: buf.Next(maxRespDataChunkSize),
				},
			},
		}
		if err := s.base.Send(newResp); err != nil {
			return err
		}
	}
	s.srv.metrics.AddGetPayload(len(chunk))
	return nil
}

func (s *Server) Get(req *protoobject.GetRequest, gStream protoobject.ObjectService_GetServer) error {
	ctx := gStream.Context()
	var (
		err         error
		recheckEACL bool
		t           = time.Now()
	)
	defer func() { s.pushOpExecResult(stat.MethodObjectGet, err, t) }()

	if err = util.VerifyRequestAPIVersion(req.MetaHeader.GetVersion()); err != nil {
		return s.sendStatusGetResponse(req, gStream, err)
	}
	if err = util.VerifyRequestValidityTime(s.chainTime.Now(), req.MetaHeader); err != nil {
		return s.sendStatusGetResponse(req, gStream, err)
	}

	if util.NewSignatureSchemeRequest(req.GetMetaHeader()) {
		err = icrypto.VerifyRequestSignature(ctx, req, s.fsChain.ChainMagicNumber(), protoobject.ObjectService_Get_FullMethodName, nil)
	} else {
		err = icrypto.VerifyRequestSignaturesWithContext(ctx, req)
	}
	if err != nil {
		return s.sendStatusGetResponse(req, gStream, err)
	}

	if s.fsChain.LocalNodeUnderMaintenance() {
		err = apistatus.ErrNodeUnderMaintenance // defer
		return s.sendStatusGetResponse(req, gStream, err)
	}

	body := req.Body
	if body == nil {
		err = newBadRequestError(missingRequestBodyMessage) // defer
		return s.sendStatusGetResponse(req, gStream, err)
	}

	cnrID, objID, err := fetchRequiredObjectAddress(body.Address)
	if err != nil {
		err = newBadRequestError(invalidRequestBodyMessage + ": " + err.Error()) // defer
		return s.sendStatusGetResponse(req, gStream, err)
	}

	reqMD, err := s.handleRequestMetaHeader(req.MetaHeader, sessionv2.VerbObjectGet, session.VerbObjectGet, cnrID, objID)
	if err != nil {
		return s.sendStatusGetResponse(req, gStream, err)
	}

	reqInfo, err := s.reqInfoProc.GetRequestToInfo(ctx, req, cnrID, reqMD.tokens)
	if err != nil {
		if !errors.Is(err, apistatus.Error) {
			err = newBadRequestError(err.Error()) // defer
		}
		return s.sendStatusGetResponse(req, gStream, err)
	}
	if !s.aclChecker.CheckBasicACL(reqInfo) {
		err = basicACLErr(reqInfo) // needed for defer
		return s.sendStatusGetResponse(req, gStream, err)
	}
	err = s.aclChecker.CheckEACL(ctx, req, cnrID, objID, reqInfo)
	if err != nil {
		if !errors.Is(err, aclsvc.ErrNotMatched) {
			err = eACLErr(reqInfo, err) // needed for defer
			return s.sendStatusGetResponse(req, gStream, err)
		}
		recheckEACL = true
	}

	respStream := &getStream{
		base:                    gStream,
		srv:                     s,
		reqCID:                  cnrID,
		reqOID:                  objID,
		reqInfo:                 reqInfo,
		recheckEACL:             recheckEACL,
		payloadOnly:             req.GetBody().GetPayloadOnly(),
		returnVersionInResponse: util.NeedVersionInResponse(req.MetaHeader),
	}

	p, err := convertGetPrm(reqInfo.Container, req, respStream, cnrID, objID, reqMD)
	if err != nil {
		if !errors.Is(err, apistatus.Error) {
			err = newBadRequestError(err.Error()) // defer
		}
		return s.sendStatusGetResponse(req, gStream, err)
	}

	proxyCtx := getProxyContext{
		respStream:   respStream,
		suppressInit: body.GetPayloadOnly(),
	}
	if body.GetExtendedRange() != nil {
		proxyCtx.resolveRange = p.ResolveRange
	}

	var remoteReqBufs [4]*[]byte // index corresponds to signature count
	defer func() {
		for i := range remoteReqBufs {
			if remoteReqBufs[i] != nil {
				defaultGRPCBufferPool.Put(remoteReqBufs[i])
			}
		}
	}()

	p.SetTransportFunc(func(ctx context.Context, c clientcore.MultiAddressClient) error {
		cv := c.APIVersion()
		apiVersion := chooseAPIVersionForNewRequest(version.New(cv.GetMajor(), cv.GetMinor()))

		var sigCount int
		if !clientcore.IsMutuallyAuthenticated(c) {
			sigCount = calculateSignatureCountForAPIVersion(apiVersion)
		}

		if remoteReqBufs[sigCount] == nil {
			body := body
			if proxyCtx.suppressInit {
				body = proto.Clone(body).(*protoobject.GetRequest_Body)
				body.PayloadOnly = false
			}

			var err error
			remoteReqBufs[sigCount], err = s.makeLocalRequestFromBody(protoobject.ObjectService_Get_FullMethodName, sigCount, apiVersion, validUntilTime(ctx, apiVersion), body)
			if err != nil {
				return fmt.Errorf("make request (signature count = %d): %w", sigCount, err)
			}
		}

		return c.ForAnyGRPCConn(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
			err := proxyCtx.continueWithConn(ctx, mem.SliceBuffer(*remoteReqBufs[sigCount]), body, conn)
			if err != nil {
				s.log.Debug("failed to get object from remote node", zap.Error(err))
			}
			return err
		})
	})

	var forwardReqBufItem *[]byte
	defer func() {
		if forwardReqBufItem != nil {
			defaultGRPCBufferPool.Put(forwardReqBufItem)
		}
	}()

	p.SetForwardRequestFunc(func(ctx context.Context, node clientcore.MultiAddressClient) error {
		if forwardReqBufItem == nil {
			forwardReqBufItem = encodeRequestProtobuf(req.Body, req.MetaHeader, req.VerifyHeader)
		}

		return forwardGetRequest(ctx, mem.SliceBuffer(*forwardReqBufItem), gStream, node)
	})

	ecTransport := &getECTransport{
		server:           s,
		requestContainer: cnrID,
		requestObject:    objID,
		responseStream:   gStream,
	}
	if recheckEACL {
		ecTransport.checkHeader = respStream.checkBinaryHeader
	}
	p.WithECTransport(ecTransport)

	// TODO: consider optimization
	// We could acquire ~256K buffer (like for chunks) if storage would try to read it full.
	// Then small objects would fit into a single buffer, and for large ones it'd be possible to
	// encode the first chunk response using the heading buffer.
	// TODO: if prm.payloadOnly flag is set and prm.recheckEACL is not, header is
	//  not needed. Currently, header is always read in storage implementation.
	//  Therefore, costs do not appear for the mentioned case. However, this could
	//  theoretically change, in which case the header reading should not be done.
	hdrRespBuf, hdrBuf := getBufferForHeadResponse()
	defer hdrRespBuf.Free()
	// TODO: consider faster hdrRespBuf freeing for payload only

	hdrLen := -1
	var stream io.ReadCloser
	defer func() {
		if stream != nil {
			stream.Close()
		}
	}()

	var checkHeaderBinaryFn func([]byte) error
	if recheckEACL {
		checkHeaderBinaryFn = func(hdr []byte) error {
			recheckEACL = false // check once
			return respStream.checkBinaryHeader(ctx, hdr)
		}
	}

	p.WithBuffer(hdrBuf, checkHeaderBinaryFn, func(ln int, s io.ReadCloser) { hdrLen, stream = ln, s })

	err = s.handlers.Get(ctx, p)
	if err != nil {
		if errors.Is(err, getsvc.ErrResponseStreamFailure) {
			return err
		}
		return s.sendStatusGetResponse(req, gStream, err)
	}

	if hdrLen < 0 {
		return nil
	}

	isPartialRange := p.HasRange() && !p.IsFullRange()
	payloadOnly := p.PayloadOnly()

	var pldFldOff int
	if !isPartialRange || !payloadOnly {
		var idf, sigf, hdrf iprotobuf.FieldBounds
		idf, sigf, hdrf, err = iobject.GetNonPayloadFieldBounds(hdrBuf[:hdrLen])
		if err != nil {
			return s.sendStatusGetResponse(req, gStream, err)
		}

		pldFldOff = max(idf.To, sigf.To, hdrf.To)
	}

	if isPartialRange {
		if !payloadOnly {
			if err = s.copyGetResponseHeader(gStream, hdrRespBuf, hdrBuf, pldFldOff); err != nil {
				return s.sendStatusGetResponse(req, gStream, err)
			}
		}

		err = s.copyRangeStream(gStream, stream, shiftPayloadChunkInGetResponseBuffer)
		if err != nil {
			return s.sendStatusGetResponse(req, gStream, err)
		}
		return nil
	}

	err = s.copyGetStream(gStream, hdrRespBuf, hdrBuf, hdrLen, pldFldOff, stream, pldFldOff, !payloadOnly) // defer
	if err != nil {
		return s.sendStatusGetResponse(req, gStream, err)
	}

	return nil
}

func (s *Server) copyGetResponseHeader(gStream grpc.ServerStream, hdrRespBuf *iprotobuf.MemBuffer, hdrBuf []byte, hdrTo int) error {
	bodyf := shiftHeaderInGetResponseBuffer(hdrRespBuf.SliceBuffer, hdrBuf[:hdrTo])

	hdrRespBuf.SetBounds(bodyf.From, bodyf.To)
	hdrRespBuf.Ref() // because Free() is defered
	// Note that finished SendMsg() does not guarantee that the buffer is free.
	// Moreover, this is not guaranteed even by returning from the current function.
	// Therefore, buffer release has to be delegated to gRPC layer.
	// For the same reason, reusing a single buffer for multiple messages is unsafe.
	if err := gStream.SendMsg(hdrRespBuf); err != nil {
		return fmt.Errorf("%w: %w", getsvc.ErrResponseStreamFailure, err)
	}

	return nil
}

func (s *Server) copyGetStream(gStream grpc.ServerStream, hdrRespBuf *iprotobuf.MemBuffer, hdrBuf []byte,
	prefixLen, hdrTo int, stream io.Reader, pldFldOff int, withHeader bool) error {
	var (
		chunkRespBuf        *iprotobuf.MemBuffer
		chunkBuf            []byte
		bufferedPldLen      int
		bufferedPldTagLen   int
		fullPayloadBuffered bool
	)

	prereadPldLen := prefixLen - pldFldOff
	if prereadPldLen > 0 {
		chunkRespBuf, chunkBuf = getBufferForChunkGetResponse()
		copy(chunkBuf, hdrBuf[pldFldOff:][:prereadPldLen])

		var pldLen uint64
		var err error
		bufferedPldTagLen, pldLen, err = parseObjectPayloadFieldTag(chunkBuf[:prereadPldLen])
		if err == nil {
			bufferedPldLen = prereadPldLen - bufferedPldTagLen
			fullPayloadBuffered = uint64(bufferedPldLen) == pldLen
		}
	}

	var bodyf iprotobuf.FieldBounds

	if withHeader {
		if err := s.copyGetResponseHeader(gStream, hdrRespBuf, hdrBuf, hdrTo); err != nil {
			if chunkRespBuf != nil {
				chunkRespBuf.Free()
			}
			return fmt.Errorf("%w: %w", getsvc.ErrResponseStreamFailure, err)
		}
	}

	if chunkRespBuf == nil {
		chunkRespBuf, chunkBuf = getBufferForChunkGetResponse()
	}

	var sent int
	defer func() {
		if sent > 0 {
			s.metrics.AddGetPayload(sent)
		}
	}()

	if fullPayloadBuffered {
		if bufferedPldLen == 0 {
			chunkRespBuf.Free()
			return nil
		}
		bodyf = shiftPayloadChunkInGetResponseBuffer(chunkRespBuf.SliceBuffer, maxChunkOffsetInGetResponse+bufferedPldTagLen, bufferedPldLen)

		chunkRespBuf.SetBounds(bodyf.From, bodyf.To)
		if err := gStream.SendMsg(chunkRespBuf); err != nil {
			return fmt.Errorf("%w: %w", getsvc.ErrResponseStreamFailure, err)
		}
		sent += bufferedPldLen
		return nil
	}

	for first := true; ; first = false {
		n, err := io.ReadFull(stream, chunkBuf[prereadPldLen:])
		streamDone := errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
		if err != nil && !streamDone {
			chunkRespBuf.Free()
			return copyReadError{
				error:   fmt.Errorf("read payload stream: %w", err),
				written: sent,
			}
		}

		n += prereadPldLen

		payloadOff := maxChunkOffsetInGetResponse
		if first && n > 0 {
			prereadPldLen, _, err = parseObjectPayloadFieldTag(chunkBuf[:n])
			if err != nil {
				chunkRespBuf.Free()
				return fmt.Errorf("parse payload field tag: %w", err)
			}

			n -= prereadPldLen
			payloadOff += prereadPldLen
			prereadPldLen = 0
		}
		if n == 0 {
			chunkRespBuf.Free()
			return nil
		}
		bodyf = shiftPayloadChunkInGetResponseBuffer(chunkRespBuf.SliceBuffer, payloadOff, n)

		chunkRespBuf.SetBounds(bodyf.From, bodyf.To)
		if err = gStream.SendMsg(chunkRespBuf); err != nil {
			return fmt.Errorf("%w: %w", getsvc.ErrResponseStreamFailure, err)
		}
		sent += n
		if streamDone {
			return nil
		}

		chunkRespBuf, chunkBuf = getBufferForChunkGetResponse()
	}
}

// converts original request into parameters accepted by the internal handler.
// Note that the stream is untouched within this call, errors are not reported
// into it.
func convertGetPrm(cnr container.Container, req *protoobject.GetRequest, stream *getStream, cnrID cid.ID, objID oid.ID, reqMD requestMetadata) (getsvc.Prm, error) {
	body := req.GetBody()

	rng := body.GetRange()
	extendedRange := body.GetExtendedRange()
	if rng != nil && extendedRange != nil {
		return getsvc.Prm{}, errors.New("range and extended range are mutually exclusive")
	}
	if rng != nil {
		rln := rng.GetLength()
		if rln == 0 {
			if rng.GetOffset() != 0 {
				return getsvc.Prm{}, errors.New("zero range length")
			}
		} else if rng.GetOffset()+rln <= rng.GetOffset() {
			return getsvc.Prm{}, errors.New("range overflow")
		}
	}
	if extendedRange != nil {
		first, last := extendedRange.FirstPos, extendedRange.LastPos
		if first == nil && last == nil {
			return getsvc.Prm{}, apistatus.ErrObjectOutOfRange
		}
		if first != nil && last != nil && *first > *last {
			return getsvc.Prm{}, apistatus.ErrObjectOutOfRange
		}
	}

	cp := objutil.CommonPrmFromRequest(reqMD.ttl, reqMD.tokens)

	var p getsvc.Prm

	var err error
	p.ECPartSelector, err = convertECPartID(body.EcPartId)
	if err != nil {
		return getsvc.Prm{}, err
	}

	p.SetCommonParameters(cp)
	p.WithAddress(oid.NewAddress(cnrID, objID))
	p.WithContainer(cnr)
	p.WithRawFlag(body.Raw)
	p.SetObjectWriter(stream)
	if rng != nil {
		var objRng object.Range
		objRng.SetOffset(rng.GetOffset())
		objRng.SetLength(rng.GetLength())
		p.SetRange(&objRng)
	}
	if extendedRange != nil {
		switch {
		case extendedRange.FirstPos != nil && extendedRange.LastPos != nil:
			p.SetRangeBounds(*extendedRange.FirstPos, *extendedRange.LastPos)
		case extendedRange.FirstPos != nil:
			p.SetRangeFrom(*extendedRange.FirstPos)
		default:
			p.SetRangeSuffix(*extendedRange.LastPos)
		}
	}
	if body.GetPayloadOnly() {
		p.MarkPayloadOnly()
	}
	if stream.recheckEACL {
		p.RequireEACLRecheck()
	}
	if cp.LocalOnly() {
		return p, nil
	}

	meta := req.GetMetaHeader()
	if meta == nil {
		return getsvc.Prm{}, errors.New("missing meta header")
	}

	return p, nil
}

type getProxyContext struct {
	respStream   *getStream
	suppressInit bool

	onceHdr sync.Once

	payloadLenCheck  uint64
	respondedPayload int
	resolveRange     func(uint64) (uint64, uint64, error)
}

func (s *Server) GetRange(_ *protoobject.GetRangeRequest, _ protoobject.ObjectService_GetRangeServer) error {
	return grpcstatus.Error(grpccodes.Unimplemented, "no longer supported, use Get with range options")
}

func (s *Server) copyRangeStream(gStream grpc.ServerStream, stream io.Reader, shiftFn func([]byte, int, int) iprotobuf.FieldBounds) error {
	var sent int
	for {
		// chunk response buffers for GET completely suitable for RANGE
		respBuf, buf := getBufferForChunkGetResponse()

		n, err := io.ReadFull(stream, buf)
		streamDone := errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
		if err != nil && !streamDone {
			respBuf.Free()
			return copyReadError{
				error:   fmt.Errorf("read payload stream: %w", err),
				written: sent,
			}
		}

		if n == 0 {
			respBuf.Free()
			return nil
		}

		bodyf := shiftFn(respBuf.SliceBuffer, maxChunkOffsetInGetResponse, n)

		respBuf.SetBounds(bodyf.From, bodyf.To)
		if err = gStream.SendMsg(respBuf); err != nil {
			return err
		}

		sent += n

		if streamDone {
			return nil
		}
	}
}

func (s *Server) Search(_ *protoobject.SearchRequest, _ protoobject.ObjectService_SearchServer) error {
	return grpcstatus.Error(grpccodes.Unimplemented, "no longer supported, use SearchV2")
}

func readFirstReplicateV2Request(stream protoobject.ObjectService_ReplicateV2Server) (*protoobject.ReplicateV2Request_Init, *protostatus.Status, error) {
	firstReq, err := stream.Recv()
	if err != nil {
		return nil, nil, err
	}

	reqInit, ok := firstReq.StreamPart.(*protoobject.ReplicateV2Request_Init_)
	if !ok {
		return nil, newBadRequestStatus("first request does not contain init field"), nil
	}

	initPart := reqInit.Init
	if initPart == nil { // not expected to ever happen, but better to keep safe
		return nil, newInternalServerErrorStatus("first request contains nil init field"), nil
	}

	if initPart.Object == nil {
		return nil, newBadRequestStatus("object field is missing"), nil
	}

	if len(initPart.Object.Payload) > 0 {
		return nil, newBadRequestStatus("non-empty object payload in init field"), nil
	}

	return initPart, nil, nil
}

var replicateV2RequestScheme = protoscan.MessageScheme{
	Fields: map[protowire.Number]protoscan.MessageField{
		protoobject.FieldReplicateV2RequestInit:  protoscan.NewMessageField("init", protoscan.FieldTypeNestedMessage),
		protoobject.FieldReplicateV2RequestChunk: protoscan.NewMessageField("chunk", protoscan.FieldTypeBytes),
	},
}

func getChunkFromReplicateV2Request(req mem.BufferSlice) (iprotobuf.BuffersSlice, *protostatus.Status) {
	var chunkBuffers iprotobuf.BuffersSlice

	var opts protoscan.ScanMessageOptions
	opts.InterceptBytes = func(num protowire.Number, buffers iprotobuf.BuffersSlice) error {
		if num != protoobject.FieldReplicateV2RequestChunk {
			return protoscan.ErrContinue
		}
		chunkBuffers = buffers
		return nil
	}
	opts.InterceptNested = func(protowire.Number, iprotobuf.BuffersSlice) error {
		return errors.New("non-chunk subsequent message")
	}

	err := protoscan.ScanMessage(iprotobuf.NewBuffersSlice(req), replicateV2RequestScheme, opts)
	if err != nil {
		return iprotobuf.BuffersSlice{}, newBadRequestStatus(err.Error())
	}

	return chunkBuffers, nil
}

// ReplicateV2 serves neo.fs.v2.object.ObjectService/ReplicateV2 RPC.
//
// ReplicateV2 receives requests of [*protoobject.ReplicateV2Request] or
// [*mem.BufferSlice] type. ReplicateV2 sends response of
// [*protoobject.ReplicateV2Response] type.
func (s *Server) ReplicateV2(stream protoobject.ObjectService_ReplicateV2Server) error {
	initPart, st, err := readFirstReplicateV2Request(stream)
	if err != nil {
		return err
	}
	if st != nil {
		return stream.SendAndClose(&protoobject.ReplicateV2Response{Status: st})
	}

	objSig, st, err := s.replicate(stream.Context(), initPart.Object, initPart.Signature, initPart.SignObject, stream)
	if err != nil {
		return err
	}

	resp := &protoobject.ReplicateV2Response{
		Status:          st,
		ObjectSignature: objSig,
	}
	return stream.SendAndClose(resp)
}

// Replicate serves neo.fs.v2.object.ObjectService/Replicate RPC.
func (s *Server) Replicate(ctx context.Context, req *protoobject.ReplicateRequest) (*protoobject.ReplicateResponse, error) {
	if req.Object == nil {
		return &protoobject.ReplicateResponse{
			Status: newBadRequestStatus("binary object field is missing/empty"),
		}, nil
	}

	objSig, st, err := s.replicate(ctx, req.Object, req.Signature, req.SignObject, nil)
	if err != nil {
		return nil, err
	}

	return &protoobject.ReplicateResponse{
		Status:          st,
		ObjectSignature: objSig,
	}, nil
}

func newWrongReplicatedObjectPayloadLengthStatus() *protostatus.Status {
	return newInternalServerErrorStatus(fmt.Sprintf("%s: %v", verifyObjectFailMessage, putsvc.ErrWrongPayloadSize))
}

func newStoreLocalObjectFailureStatus(cause error) *protostatus.Status {
	if errors.Is(cause, apistatus.Error) {
		return apistatus.FromError(cause)
	}
	return newInternalServerErrorStatus(fmt.Sprintf("failed to store object locally: %v", cause))
}

// Wraps and returns w error along with errWriteStream.
func readReplicatedObjectPayload(payloadLen uint64, stream grpc.ServerStream, w io.Writer) ([]byte, uint64, *protostatus.Status, error) {
	var totalLen uint64
	var bs [][]byte
	h := sha256.New()

	bw, isBW := w.(blobstor.PutStream)

	for {
		var reqBuffers mem.BufferSlice
		err := stream.RecvMsg(&reqBuffers)
		if err != nil {
			if errors.Is(err, io.EOF) {
				return h.Sum(nil), totalLen, nil, nil
			}
			return nil, 0, nil, err
		}

		chunkBuffers, st := getChunkFromReplicateV2Request(reqBuffers)
		if st != nil {
			reqBuffers.Free()
			return nil, 0, st, nil
		}

		chunkLen := chunkBuffers.Len()
		if chunkLen == 0 {
			reqBuffers.Free()
			return nil, 0, newBadRequestStatus("empty payload chunk"), nil
		}

		if totalLen+uint64(chunkLen) > payloadLen {
			reqBuffers.Free()
			return nil, 0, newWrongReplicatedObjectPayloadLengthStatus(), nil
		}

		if bufCount := chunkBuffers.Count(); bufCount > 1 && isBW {
			if len(bs) < bufCount {
				bs = slices.Grow(bs, bufCount-len(bs))[:bufCount]
			}
			n := chunkBuffers.CopyBuffers(bs)
			_, err = bw.WriteBuffers(bs[:n])
		} else {
			_, err = chunkBuffers.WriteTo(w)
		}
		if err != nil {
			reqBuffers.Free()
			return nil, 0, nil, fmt.Errorf("%w: %w", errWriteStream, err)
		}

		_, err = chunkBuffers.WriteTo(h)

		reqBuffers.Free()

		if err != nil { // not expected to ever happen
			return nil, 0, newInternalServerErrorStatus(fmt.Sprintf("write to hash failure: %v", err)), nil
		}

		totalLen += uint64(chunkLen)
	}
}

func (s *Server) replicate(ctx context.Context, objMsg *protoobject.Object, sig *refs.Signature, signObject bool, stream grpc.ServerStream) ([]byte, *protostatus.Status, error) {
	if objMsg.ObjectId == nil || len(objMsg.ObjectId.Value) == 0 {
		return nil, newBadRequestStatus("ID field is missing/empty in the object field"), nil
	}

	if sig == nil {
		return nil, newBadRequestStatus("missing object signature field"), nil
	}

	if len(sig.Key) == 0 {
		return nil, newBadRequestStatus("public key field is missing/empty in the object signature field"), nil
	}

	if len(sig.Sign) == 0 {
		return nil, newBadRequestStatus("signature value is missing/empty in the object signature field"), nil
	}

	switch scheme := sig.Scheme; scheme {
	default:
		return nil, newBadRequestStatus("unsupported scheme in the object signature field"), nil
	case
		refs.SignatureScheme_ECDSA_SHA512,
		refs.SignatureScheme_ECDSA_RFC6979_SHA256,
		refs.SignatureScheme_ECDSA_RFC6979_SHA256_WALLET_CONNECT:
	}

	hdr := objMsg.GetHeader()
	if hdr == nil {
		return nil, newBadRequestStatus("missing header field in the object field"), nil
	}

	gCnrMsg := hdr.GetContainerId()
	if gCnrMsg == nil {
		return nil, newBadRequestStatus("missing container ID field in the object header field"), nil
	}

	var cnr cid.ID
	err := cnr.FromProtoMessage(gCnrMsg)
	if err != nil {
		return nil, newBadRequestStatus(fmt.Sprintf("invalid container ID in the object header field: %v", err)), nil
	}

	var pubKey neofscrypto.PublicKey
	switch sig.Scheme { //nolint:exhaustive
	// other cases already checked above
	case refs.SignatureScheme_ECDSA_SHA512:
		pubKey = new(neofsecdsa.PublicKey)
		err = pubKey.Decode(sig.Key)
		if err != nil {
			return nil, newBadRequestStatus("invalid ECDSA public key in the object signature field"), nil
		}
	case refs.SignatureScheme_ECDSA_RFC6979_SHA256:
		pubKey = new(neofsecdsa.PublicKeyRFC6979)
		err = pubKey.Decode(sig.Key)
		if err != nil {
			return nil, newBadRequestStatus("invalid ECDSA public key in the object signature field"), nil
		}
	case refs.SignatureScheme_ECDSA_RFC6979_SHA256_WALLET_CONNECT:
		pubKey = new(neofsecdsa.PublicKeyWalletConnect)
		err = pubKey.Decode(sig.Key)
		if err != nil {
			return nil, newBadRequestStatus("invalid ECDSA public key in the object signature field"), nil
		}
	}
	if !pubKey.Verify(objMsg.ObjectId.Value, sig.Sign) {
		return nil, newBadRequestStatus("signature mismatch in the object signature field"), nil
	}

	var serverInCnr bool
	err = s.fsChain.ForEachContainerNodePublicKey(cnr, func(pubKey []byte) bool {
		serverInCnr = s.fsChain.IsOwnPublicKey(pubKey)
		return !serverInCnr
	})
	if err != nil {
		if errors.Is(err, apistatus.ErrContainerNotFound) {
			return nil, newContainerNotFoundStatus("failed to check server's compliance to object's storage policy: object's container not found"), nil
		}

		return nil, newInternalServerErrorStatus(fmt.Sprintf("failed to apply object's storage policy: %v", err)), nil
	} else if !serverInCnr {
		return nil, newAccessDeniedStatus("server does not match the object's storage policy"), nil
	}

	var clientInCnr bool
	err = s.fsChain.ForEachContainerNodePublicKeyInLastTwoEpochs(cnr, func(pubKey []byte) bool {
		clientInCnr = bytes.Equal(pubKey, sig.Key)
		return !clientInCnr
	})
	if err != nil {
		if errors.Is(err, apistatus.ErrContainerNotFound) {
			return nil, newContainerNotFoundStatus("failed to check server's compliance to object's storage policy: object's container not found"), nil
		}

		return nil, newInternalServerErrorStatus(fmt.Sprintf("failed to apply object's storage policy: %v", err)), nil
	} else if !clientInCnr {
		return nil, newAccessDeniedStatus("client does not match the object's storage policy"), nil
	}

	obj, err := objectFromMessage(objMsg)
	if err != nil {
		return nil, newBadRequestStatus(fmt.Sprintf("invalid object field: %v", err)), nil
	}

	err = s.storage.VerifyObjectHeader(ctx, *obj)
	if err != nil {
		return nil, newInternalServerErrorStatus(fmt.Sprintf("%s: %v", verifyObjectFailMessage, err)), nil
	}

	makeOKResult := func() ([]byte, *protostatus.Status, error) {
		if !signObject {
			return nil, nil, nil
		}

		objSig, err := s.metaInfoSignature(*obj)
		if err != nil {
			return nil, newInternalServerErrorStatus(fmt.Sprintf("failed to sign object meta information: %v", err)), nil
		}

		// nil status corresponds to OK
		return objSig, nil, nil
	}

	var gotPayloadLen uint64
	var gotHash []byte

	isStorageStream := stream != nil && obj.Type() == object.TypeRegular
	var storageStreamAbortFn func()
	var storagePutStream blobstor.PutStream

	if isStorageStream {
		// TODO: can be optimized from two sides:
		//  1. header structure decoding can be done without unmarshaling (e.g. via protoscan funcs)
		//  2. since header is already serialized in the original request, io.WriterTo can be implemented around it
		storagePutStream, storageStreamAbortFn, err = s.storage.InitLocalObjectWrite(ctx, *obj, uint64(obj.HeaderLen()), iobject.WriterTo(*obj))
		if err != nil {
			if errors.Is(err, ierrors.ErrObjectExists) {
				return makeOKResult()
			}
			return nil, newStoreLocalObjectFailureStatus(fmt.Errorf("init stream: %w", err)), nil
		}

		var st *protostatus.Status
		gotHash, gotPayloadLen, st, err = readReplicatedObjectPayload(obj.PayloadSize(), stream, storagePutStream)
		if err != nil || st != nil {
			if errors.Is(err, errWriteStream) {
				return nil, newStoreLocalObjectFailureStatus(err), nil
			}
			storageStreamAbortFn()
			return nil, st, err
		}
	} else if stream != nil {
		if hdr.PayloadLength < uint64(len(objMsg.Payload)) { // also prevents Grow() panic below
			return nil, newWrongReplicatedObjectPayloadLengthStatus(), nil
		}

		buf := bytes.NewBuffer(objMsg.Payload)
		buf.Grow(int(hdr.PayloadLength) - len(objMsg.Payload))

		var st *protostatus.Status
		gotHash, gotPayloadLen, st, err = readReplicatedObjectPayload(obj.PayloadSize(), stream, buf)
		if err != nil || st != nil {
			return nil, st, err
		}

		obj.SetPayload(buf.Bytes())
	} else { // Replicate(V1)
		gotPayloadLen = uint64(len(obj.Payload()))
		h := sha256.Sum256(obj.Payload())
		gotHash = h[:]
	}

	if obj.PayloadSize() != gotPayloadLen {
		if isStorageStream {
			storageStreamAbortFn()
		}
		return nil, newWrongReplicatedObjectPayloadLengthStatus(), nil
	}

	if obj.Type() != object.TypeRegular {
		err = s.storage.VerifyObjectPayload(ctx, *obj)
		if err != nil {
			return nil, newInternalServerErrorStatus(fmt.Sprintf("%s: %v", verifyObjectFailMessage, err)), nil
		}
	}

	// checksum must be only SHA256, this was checked above
	if !bytes.Equal(gotHash[:], hdr.GetPayloadHash().GetSum()) {
		if isStorageStream {
			storageStreamAbortFn()
		}
		return nil, newInternalServerErrorStatus(verifyObjectFailMessage + ": payload SHA-256 checksum mismatch"), nil
	}

	if isStorageStream {
		err = storagePutStream.Close()
		if err != nil {
			return nil, newStoreLocalObjectFailureStatus(fmt.Errorf("close stream: %w", err)), nil
		}
	} else {
		err = s.storage.StoreObjectLocally(ctx, *obj)
		if err != nil {
			return nil, newStoreLocalObjectFailureStatus(err), nil
		}
	}

	return makeOKResult()
}

func (s *Server) signSearchResponse(body *protoobject.SearchV2Response_Body, err error, req *protoobject.SearchV2Request) *protoobject.SearchV2Response {
	var resp = new(protoobject.SearchV2Response)

	if err != nil {
		resp.MetaHeader = s.makeResponseMetaHeader(apistatus.FromError(err), req.MetaHeader)
	}
	if err == nil || errors.Is(err, apistatus.ErrIncomplete) {
		resp.Body = body
	}
	return resp
}

// SearchV2 implements [protoobject.ObjectServiceServer] so that generated
// functions don't panic. It must never be called, [Server.SearchV2Buffered]
// must be used instead.
func (s *Server) SearchV2(context.Context, *protoobject.SearchV2Request) (*protoobject.SearchV2Response, error) {
	panic("must not be called")
}

// SearchV2Buffered serves req and returns response as either
// [*protoobject.SearchV2Response], [mem.BufferSlice] or [mem.Buffer]. All
// buffers must be freed eventually.
func (s *Server) SearchV2Buffered(ctx context.Context, req *protoobject.SearchV2Request) any {
	var (
		err error
		t   = time.Now()
	)
	defer func() { s.pushOpExecResult(stat.MethodObjectSearchV2, err, t) }()

	if err = util.VerifyRequestAPIVersion(req.MetaHeader.GetVersion()); err != nil {
		return s.signSearchResponse(nil, err, req)
	}
	if err = util.VerifyRequestValidityTime(s.chainTime.Now(), req.MetaHeader); err != nil {
		return s.signSearchResponse(nil, err, req)
	}

	if util.NewSignatureSchemeRequest(req.GetMetaHeader()) {
		err = icrypto.VerifyRequestSignature(ctx, req, s.fsChain.ChainMagicNumber(), protoobject.ObjectService_SearchV2_FullMethodName, s.fsChain)
	} else {
		err = icrypto.VerifyRequestSignaturesN3(ctx, req, s.fsChain)
	}
	if err != nil {
		return s.signSearchResponse(nil, err, req)
	}

	if s.fsChain.LocalNodeUnderMaintenance() {
		err = apistatus.ErrNodeUnderMaintenance // defer
		return s.signSearchResponse(nil, err, req)
	}

	body := req.Body
	if body == nil {
		err = newBadRequestError(missingRequestBodyMessage) // defer
		return s.signSearchResponse(nil, err, req)
	}

	cnrID, err := fetchRequiredContainerID(body.ContainerId)
	if err != nil {
		err = newBadRequestError(invalidRequestBodyMessage + ": " + err.Error()) // defer
		return s.signSearchResponse(nil, err, req)
	}

	err = s.checkContainerRevision(body.GetContainerRevision(), cnrID)
	if err != nil {
		return s.signSearchResponse(nil, err, req)
	}

	reqMD, err := s.handleRequestMetaHeader(req.MetaHeader, sessionv2.VerbObjectSearch, session.VerbObjectSearch, cnrID, oid.ID{})
	if err != nil {
		return s.signSearchResponse(nil, err, req)
	}

	reqInfo, err := s.reqInfoProc.SearchV2RequestToInfo(ctx, req, cnrID, reqMD.tokens)
	if err != nil {
		if !errors.Is(err, apistatus.Error) {
			err = newBadRequestError(err.Error()) // defer
		}
		return s.signSearchResponse(nil, err, req)
	}
	if !s.aclChecker.CheckBasicACL(reqInfo) {
		err = basicACLErr(reqInfo) // needed for defer
		return s.signSearchResponse(nil, err, req)
	}
	err = s.aclChecker.CheckEACL(ctx, req, cnrID, oid.ID{}, reqInfo)
	if err != nil && !errors.Is(err, aclsvc.ErrNotMatched) { // Not matched -> follow basic ACL.
		err = eACLErr(reqInfo, err)
		return s.signSearchResponse(nil, err, req)
	}

	respBody, err := s.processSearchRequest(ctx, req, cnrID)

	if respBufErr, ok := errors.AsType[igrpc.MemBufferSliceError](err); ok {
		err = nil // defer: the response of another node is passed on
		return mem.BufferSlice(respBufErr)
	}

	return s.signSearchResponse(respBody, err, req)
}

func verifySearchFilter(f *protoobject.SearchFilter) error {
	switch f.Key {
	case "":
		return errors.New("missing attribute")
	case object.FilterPayloadHomomorphicHash:
		return fmt.Errorf("%s filter target is prohibited starting from API 2.23", object.FilterPayloadHomomorphicHash)
	case object.FilterContainerID, object.FilterID:
		return fmt.Errorf("prohibited attribute %s", f.Key)
	case object.FilterRoot, object.FilterPhysical:
		if f.MatchType != 0 {
			return fmt.Errorf("non-zero matcher %s for attribute %s", f.MatchType, f.Key)
		}
		if f.Value != "" {
			return fmt.Errorf("value for attribute %s is prohibited", f.Key)
		}
	}
	return nil
}

func (s *Server) processSearchRequest(ctx context.Context, req *protoobject.SearchV2Request, cnrID cid.ID) (*protoobject.SearchV2Response_Body, error) {
	body := req.Body
	if body.Version != 1 {
		return nil, errors.New("unsupported query version")
	}
	if body.Count == 0 {
		return nil, errors.New("zero count")
	} else if body.Count > 1000 {
		return nil, fmt.Errorf("number of attributes %d exceeds the limit 1000", body.Count)
	}
	if len(body.Filters) > 8 {
		return nil, fmt.Errorf("number of filter %d exceeds the limit 8", len(body.Filters))
	}
	if len(body.Attributes) > 8 {
		return nil, fmt.Errorf("number of attributes %d exceeds the limit 8", len(body.Attributes))
	}
	for i := range body.Filters {
		if err := verifySearchFilter(body.Filters[i]); err != nil {
			return nil, fmt.Errorf("invalid filter #%d: %w", i, err)
		}
	}
	for i := range body.Attributes {
		if body.Attributes[i] == "" {
			return nil, fmt.Errorf("empty attribute #%d", i)
		}
		if body.Attributes[i] == object.FilterContainerID || body.Attributes[i] == object.FilterID {
			return nil, fmt.Errorf("prohibited attribute %s", body.Attributes[i])
		}
	}
	if len(body.Attributes) > 0 && (len(body.Filters) == 0 || body.Filters[0].Key != body.Attributes[0]) {
		return nil, errors.New("primary attribute must be filtered 1st")
	}

	ttl := req.MetaHeader.GetTtl()
	if ttl == 0 {
		return nil, errors.New("zero TTL")
	}

	res, newCursor, err := s.ProcessSearch(ctx, req, ttl == 1, true, cnrID)
	if err != nil && !errors.Is(err, apistatus.ErrIncomplete) {
		return nil, err
	}

	resBody := &protoobject.SearchV2Response_Body{
		Result: make([]*protoobject.SearchV2Response_OIDWithMeta, len(res)),
	}
	for i := range res {
		resBody.Result[i] = &protoobject.SearchV2Response_OIDWithMeta{
			Id:         res[i].ID.ProtoMessage(),
			Attributes: res[i].Attributes,
		}
	}
	if newCursor != nil {
		resBody.Cursor = base64.StdEncoding.EncodeToString(newCursor)
	}
	return resBody, err
}

func (s *Server) ProcessSearch(ctx context.Context, req *protoobject.SearchV2Request, localOnly bool, forwardedResponseToError bool, cID cid.ID) ([]client.SearchResultItem, []byte, error) {
	body := req.GetBody()
	var fs object.SearchFilters
	if err := fs.FromProtoMessage(body.Filters); err != nil {
		return nil, nil, fmt.Errorf("invalid filters: %w", err)
	}

	filteredAttributeless := len(body.Attributes) == 0 && len(body.Filters) > 0
	attrs := body.Attributes
	if filteredAttributeless {
		// 1st attribute is required for merge function to provide proper paging. This
		// requires collecting attribute values from other nodes. Therefore, if the
		// attribute is not requested, it is forcefully returned for local queries, and
		// will end up in resulting cursor.
		attrs = []string{body.Filters[0].Key}
	}
	ofs, cursor, err := objectcore.PreprocessSearchQuery(fs, attrs, body.Cursor)
	if err != nil {
		if errors.Is(err, objectcore.ErrUnreachableQuery) {
			return nil, nil, nil
		}
		return nil, nil, newBadRequestError(err.Error())
	}

	cnr, err := s.fsChain.Get(cID)
	if err != nil {
		return nil, nil, fmt.Errorf("fetching container: %w", err)
	}
	var handleWithMetaService bool
	const metaOnChainAttr = "__NEOFS__METAINFO_CONSISTENCY"
	switch cnr.Attribute(metaOnChainAttr) {
	case "optimistic", "strict":
		handleWithMetaService = true
	default:
	}

	var (
		count      = uint16(body.Count) // legit according to the limit
		incomplete error
		newCursor  []byte
		res        []client.SearchResultItem
	)
	switch {
	case localOnly:
		if res, newCursor, err = s.storage.SearchObjects(ctx, cID, ofs, attrs, cursor, count); err != nil {
			return nil, nil, err
		}
	case handleWithMetaService:
		res, newCursor, err = s.meta.Search(cID, ofs, attrs, cursor, count)
		if err != nil {
			return nil, nil, err
		}
	default:
		nodeSets, repRules, ecRules, err := s.fsChain.SelectContainerNodes(cID)
		if err != nil {
			return nil, nil, err
		}

		if forwardedResponseToError && !inetmap.NodeSetsContainPublicKeyFunc(nodeSets, s.fsChain.IsOwnPublicKey) {
			respBuf, err := s.forwardSearchRequest(ctx, req, nodeSets)
			if err != nil {
				return nil, nil, err
			}
			return nil, nil, igrpc.MemBufferSliceError(respBuf)
		}

		type nodeSearchResult struct {
			set  []client.SearchResultItem
			more bool
			err  error
		}
		var (
			mores           []bool
			mProcessedNodes = make(map[string]struct{})
			resCh           = make(chan nodeSearchResult)
			sets            [][]client.SearchResultItem
			expectedRes     int
		)

		localVersion := version.Current()
		validUntil := validUntilTime(ctx, localVersion)

		bodyLen := body.MarshaledSize()
		bodyFldLen := protoencoding.CalculateRequestBodyFieldLength(bodyLen)
		metaHdrLen := calculateLocalSearchRequestMetaHeaderLength(localVersion, validUntil)
		bodyWithMetaLen := bodyFldLen + protoencoding.CalculateRequestMetaHeaderFieldLength(metaHdrLen)
		verifHdrFLdLen := calculateRequestVerificationHeaderFieldLen(localVersion)
		reqLen := bodyWithMetaLen + verifHdrFLdLen

		reqBufItem := defaultGRPCBufferPool.Get(reqLen)
		defer defaultGRPCBufferPool.Put(reqBufItem)
		reqBuf := *reqBufItem

		off := protoencoding.WriteRequestBodyTagAndLength(reqBuf, bodyLen)
		body.MarshalStable(reqBuf[off:])
		bodySlice := reqBuf[off : off+bodyLen]
		off += bodyLen

		writeLocalSearchRequestMetaHeader(reqBuf[off:], localVersion, validUntil)
		metaHdrSlice := reqBuf[bodyWithMetaLen-metaHdrLen : bodyWithMetaLen]

		var onceResign sync.Once
		var signingErr error
		getRequestForConn := func(conn clientcore.MultiAddressClient) ([]byte, error) {
			v := conn.APIVersion()
			ver := version.New(v.GetMajor(), v.GetMinor())

			if ver.Compare(localVersion) >= 0 {
				if clientcore.IsMutuallyAuthenticated(conn) { // unsigned request
					return reqBuf[:bodyWithMetaLen], nil
				}
				// 1 signature
				onceResign.Do(func() {
					signingErr = s.writeRequestSignatures(protoobject.ObjectService_SearchV2_FullMethodName, reqBuf, bodyWithMetaLen, bodySlice, metaHdrSlice, localVersion)
				})
				if signingErr != nil {
					return nil, fmt.Errorf("sign request: %w", signingErr)
				}
				return reqBuf, nil
			}

			valitUntil := validUntilTime(ctx, ver)

			// need to lower API version
			metaHdrLen := calculateLocalSearchRequestMetaHeaderLength(ver, valitUntil)
			bodyWithMetaLen := bodyFldLen + protoencoding.CalculateRequestMetaHeaderFieldLength(metaHdrLen)
			verifHdrFldLen := calculateRequestVerificationHeaderFieldLen(ver)
			reqLen := bodyWithMetaLen + verifHdrFldLen

			buf := make([]byte, reqLen)
			off := copy(buf, reqBuf[:bodyFldLen])
			writeLocalSearchRequestMetaHeader(buf[off:], ver, valitUntil)

			err = s.writeRequestSignatures(protoobject.ObjectService_SearchV2_FullMethodName, buf, bodyWithMetaLen, bodySlice, buf[bodyWithMetaLen-metaHdrLen:bodyWithMetaLen], ver)
			if err != nil {
				return nil, err
			}
			return buf, nil
		}

		var optimizedNodes = (len(body.Filters) != 0) &&
			slices.ContainsFunc(body.Filters, func(filt *protoobject.SearchFilter) bool {
				return !strings.HasPrefix(filt.Key, "$Object:") && !strings.HasPrefix(filt.Key, "__NEOFS__")
			})

		iterateSearchableContainerNodes(nodeSets, repRules, ecRules, !optimizedNodes, func(node netmap.NodeInfo) bool {
			nodePub := node.PublicKey()
			strKey := string(nodePub)
			if _, ok := mProcessedNodes[strKey]; ok {
				return true
			}
			mProcessedNodes[strKey] = struct{}{}
			expectedRes++
			if s.fsChain.IsOwnPublicKey(nodePub) {
				go func() {
					set, crsr, err := s.storage.SearchObjects(ctx, cID, ofs, attrs, cursor, count)
					resCh <- nodeSearchResult{set, crsr != nil, err}
				}()
				return true
			}
			go func() {
				set, more, err := s.searchOnRemoteNode(ctx, node, req.Body, getRequestForConn)
				resCh <- nodeSearchResult{set, more, err}
			}()
			return true
		})
		for range expectedRes { // Always wait for all threads started above.
			searchRes := <-resCh
			if searchRes.err != nil {
				var inc = new(apistatus.Incomplete)
				inc.SetMessage(fmt.Sprintf("last error: %s", searchRes.err.Error()))
				incomplete = inc
				continue
			}
			sets = append(sets, searchRes.set)
			mores = append(mores, searchRes.more)
		}
		close(resCh)
		var (
			firstAttr   string
			firstFilter *object.SearchFilter
		)
		if len(attrs) > 0 {
			firstFilter = &ofs[0].SearchFilter
			// No reason to compare equal values.
			if body.Filters[0].MatchType != protoobject.MatchType_STRING_EQUAL {
				firstAttr = fs[0].Header()
			}
		}
		cmpInt := firstAttr != "" && objectcore.IsIntegerSearchOp(fs[0].Operation())
		var more bool
		if res, more, err = objectcore.MergeSearchResults(count, firstAttr, cmpInt, sets, mores); err != nil {
			return nil, nil, fmt.Errorf("merge results from container nodes: %w", err)
		}
		if more {
			if filteredAttributeless && body.Filters[0].MatchType == protoobject.MatchType_STRING_EQUAL {
				// temporary add the only possible value just to calculate the cursor. Condition below reverts it.
				res[len(res)-1].Attributes = []string{body.Filters[0].Value}
			}
			if newCursor, err = objectcore.CalculateCursor(firstFilter, res[len(res)-1]); err != nil {
				return nil, nil, fmt.Errorf("recalculate cursor: %w", err)
			}
		}
	}

	if filteredAttributeless && (!localOnly || body.Filters[0].MatchType == protoobject.MatchType_STRING_EQUAL) {
		// for K=V queries, V is unambiguous, so there is no need to transmit it in each item
		for i := range res {
			res[i].Attributes = nil
		}
	}

	return res, newCursor, incomplete
}

func (s *Server) searchOnRemoteNode(ctx context.Context, node netmap.NodeInfo, reqBody *protoobject.SearchV2Request_Body, getRequestForConn func(clientcore.MultiAddressClient) ([]byte, error)) ([]client.SearchResultItem, bool, error) {
	c, err := s.nodeClients.Get(ctx, node)
	if err != nil {
		return nil, false, fmt.Errorf("get node client: %w", err)
	}

	req, err := getRequestForConn(c)
	if err != nil {
		return nil, false, err
	}

	var items []client.SearchResultItem
	var more bool
	return items, more, c.ForAnyGRPCConn(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		var err error
		items, more, err = searchOnRemoteAddress(ctx, conn, req, reqBody)
		if err != nil {
			s.log.Error("failed to search objects on remote node", zap.Error(err))
		}
		return err
	})
}

func searchOnRemoteAddress(ctx context.Context, conn *grpc.ClientConn, req []byte, reqBody *protoobject.SearchV2Request_Body) ([]client.SearchResultItem, bool, error) {
	var resp protoobject.SearchV2Response

	err := callUnaryWithCustomResponse(ctx, conn, protoobject.ObjectService_SearchV2_FullMethodName, mem.SliceBuffer(req), &resp)
	if err != nil {
		return nil, false, fmt.Errorf("send request over gRPC: %w", err)
	}

	if err := apistatus.ToError(resp.GetMetaHeader().GetStatus()); err != nil {
		return nil, false, err
	}
	// TODO: copy-pasted from SDK (*) client code, consider sharing
	//  (*) added check that cursor is set only when result has count items
	if resp.Body == nil {
		return nil, false, nil
	}
	n := uint32(len(resp.Body.Result))
	if n == 0 {
		if resp.Body.Cursor != "" {
			return nil, false, errors.New("invalid response body: cursor is set with empty result")
		}
		return nil, false, nil
	}
	if reqCursor := reqBody.Cursor; reqCursor != "" && resp.Body.Cursor == reqCursor {
		return nil, false, errors.New("invalid response body: cursor repeats the initial one")
	}
	if n > reqBody.Count {
		return nil, false, errors.New("invalid response body: more items than requested")
	}
	if resp.Body.Cursor != "" && n < reqBody.Count {
		return nil, false, fmt.Errorf("invalid response body: cursor is set with less items than requested %d < %d", n, reqBody.Count)
	}

	// TODO: we can theoretically do without type conversion, thus avoiding
	//  additional allocation. At the same time, this will require generic code for merging.
	res := make([]client.SearchResultItem, n)
	filteredAttributeless := len(reqBody.Attributes) == 0 && len(reqBody.Filters) > 0
	var firstFilterMatchType protoobject.MatchType
	if filteredAttributeless {
		firstFilterMatchType = reqBody.Filters[0].MatchType
	}
	for i, r := range resp.Body.Result {
		if err := validateSearchResultItem(r, filteredAttributeless, len(reqBody.Attributes), firstFilterMatchType); err != nil {
			return nil, false, fmt.Errorf("invalid response body: invalid element #%d: %w", i, err)
		}
		if err := res[i].ID.FromProtoMessage(r.Id); err != nil {
			return nil, false, fmt.Errorf("invalid response body: invalid element #%d: invalid ID: %w", i, err)
		}
		res[i].Attributes = r.Attributes
	}
	return res, resp.Body.Cursor != "", nil
}

// validateSearchResultItem checks a single SearchV2 result item received from
// a remote node against the request that produced it. reqAttrsLen is
// len(reqBody.Attributes); firstFilterMatchType is read only when
// filteredAttributeless is set.
func validateSearchResultItem(r *protoobject.SearchV2Response_OIDWithMeta, filteredAttributeless bool, reqAttrsLen int, firstFilterMatchType protoobject.MatchType) error {
	switch {
	case r == nil:
		return errors.New("nil element")
	case r.Id == nil:
		return errors.New("missing ID")
	case !filteredAttributeless && len(r.Attributes) != reqAttrsLen:
		return fmt.Errorf("wrong attribute count %d", len(r.Attributes))
	case filteredAttributeless && len(r.Attributes) > 1:
		return fmt.Errorf("wrong attribute count %d", len(r.Attributes))
	case filteredAttributeless && len(r.Attributes) == 0 && firstFilterMatchType != protoobject.MatchType_STRING_EQUAL:
		// MergeSearchResults indexes this attribute to compare and page results.
		// Only STRING_EQUAL queries may omit it, since conforming peers clear a
		// value the caller already knows.
		return errors.New("missing required attribute for non-equality filter")
	}
	return nil
}

func objectFromMessage(gMsg *protoobject.Object) (*object.Object, error) {
	var obj = new(object.Object)
	err := obj.FromProtoMessage(gMsg)
	if err != nil {
		return nil, err
	}

	return obj, nil
}

func (s *Server) metaInfoSignature(o object.Object) ([]byte, error) {
	cnr, err := s.fsChain.Get(o.GetContainerID())
	if err != nil {
		return nil, fmt.Errorf("fetching container info: %w", err)
	}

	firstObj := o.GetFirstID()
	if o.HasParent() && firstObj.IsZero() {
		// object itself is the first one
		firstObj = o.GetID()
	}
	prevObj := o.GetPreviousID()

	var (
		deleted oid.ID
		locked  oid.ID
	)
	typ := o.Type()
	switch typ {
	case object.TypeTombstone:
		deleted = o.AssociatedObject()
	case object.TypeLock:
		locked = o.AssociatedObject()
	default:
	}

	magic, currentBlock, err := s.meta.ChainState(o.GetContainerID())
	if err != nil {
		return nil, err
	}

	var (
		currentEpochDuration = s.fsChain.CurrentEpochDuration()
		firstBlock           = (uint64(currentBlock)/currentEpochDuration + 1) * currentEpochDuration
		secondBlock          = firstBlock + currentEpochDuration
		thirdBlock           = secondBlock + currentEpochDuration

		oID         = o.GetID()
		cID         = o.GetContainerID()
		payloadSize = o.PayloadSize()

		repRulesLen                      = cnr.PlacementPolicy().NumberOfReplicas()
		ecRules                          = cnr.PlacementPolicy().ECRules()
		placementVectorsNum              = repRulesLen + len(ecRules)
		firstMeta, secondMeta, thirdMeta []byte
	)
	if isECPart(o, ecRules) {
		par := o.Parent()
		if par == nil {
			return nil, errors.New("unexpected empty parent in EC part")
		}
		var (
			parentPayloadSize = par.PayloadSize()
			parentID          = par.GetID()
			zeroObj           oid.ID
		)
		_, firstMeta = objectcore.EncodeChainMetaInfo(placementVectorsNum, cID, parentID, zeroObj, zeroObj, parentPayloadSize, typ, zeroObj, zeroObj, firstBlock, magic)
		_, secondMeta = objectcore.EncodeChainMetaInfo(placementVectorsNum, cID, parentID, zeroObj, zeroObj, parentPayloadSize, typ, zeroObj, zeroObj, secondBlock, magic)
		_, thirdMeta = objectcore.EncodeChainMetaInfo(placementVectorsNum, cID, parentID, zeroObj, zeroObj, parentPayloadSize, typ, zeroObj, zeroObj, thirdBlock, magic)
	} else {
		_, firstMeta = objectcore.EncodeChainMetaInfo(placementVectorsNum, cID, oID, firstObj, prevObj, payloadSize, typ, deleted, locked, firstBlock, magic)
		_, secondMeta = objectcore.EncodeChainMetaInfo(placementVectorsNum, cID, oID, firstObj, prevObj, payloadSize, typ, deleted, locked, secondBlock, magic)
		_, thirdMeta = objectcore.EncodeChainMetaInfo(placementVectorsNum, cID, oID, firstObj, prevObj, payloadSize, typ, deleted, locked, thirdBlock, magic)
	}

	var firstSig neofscrypto.Signature
	var secondSig neofscrypto.Signature
	var thirdSig neofscrypto.Signature
	signer := neofsecdsa.SignerRFC6979(s.signer)
	err = firstSig.Calculate(signer, firstMeta)
	if err != nil {
		return nil, fmt.Errorf("signature failure: %w", err)
	}
	err = secondSig.Calculate(signer, secondMeta)
	if err != nil {
		return nil, fmt.Errorf("signature failure: %w", err)
	}
	err = thirdSig.Calculate(signer, thirdMeta)
	if err != nil {
		return nil, fmt.Errorf("signature failure: %w", err)
	}

	firstSigV2 := firstSig.ProtoMessage()
	secondSigV2 := secondSig.ProtoMessage()
	thirdSigV2 := thirdSig.ProtoMessage()

	res := make([]byte, 4+firstSigV2.MarshaledSize()+4+secondSigV2.MarshaledSize()+4+thirdSigV2.MarshaledSize())
	binary.LittleEndian.PutUint32(res, uint32(firstSigV2.MarshaledSize()))
	firstSigV2.MarshalStable(res[4 : 4+firstSigV2.MarshaledSize()])
	binary.LittleEndian.PutUint32(res[4+firstSigV2.MarshaledSize():], uint32(secondSigV2.MarshaledSize()))
	secondSigV2.MarshalStable(res[4+firstSigV2.MarshaledSize()+4 : 4+firstSigV2.MarshaledSize()+4+secondSigV2.MarshaledSize()])
	binary.LittleEndian.PutUint32(res[4+firstSigV2.MarshaledSize()+4+secondSigV2.MarshaledSize():], uint32(thirdSigV2.MarshaledSize()))
	thirdSigV2.MarshalStable(res[4+firstSigV2.MarshaledSize()+4+secondSigV2.MarshaledSize()+4:])

	return res, nil
}

// isECPart checks if EC exception for parent signature instead of
// the object itself is applicable to this object.
func isECPart(o object.Object, ecRules []netmap.ECRule) bool {
	if len(ecRules) == 0 {
		return false
	}

	_, ok := o.GetECPartInfo()
	return ok
}

func checkStatus(st *protostatus.Status) error {
	return apistatus.ToError(st)
}

func chunkBoundsToSend(global, local, chunkLen int) (int, int) {
	if global == local {
		return 0, chunkLen
	}
	if local+chunkLen <= global {
		// chunk has already been sent
		return 0, 0
	}
	return global - local, chunkLen
}

func checkHeaderProtobufAgainstID(buffers iprotobuf.BuffersSlice, id oid.ID, ordered bool) error {
	b := buffers.ReadOnlyData()
	if !ordered {
		// TODO: consider optimization
		// Either require direct order in protocol (for example, current node does this) or use buffer from pool.
		var hdr protoobject.Header
		if err := proto.Unmarshal(buffers.ReadOnlyData(), &hdr); err != nil {
			return fmt.Errorf("unmarshal: %w", err)
		}
		b = make([]byte, hdr.MarshaledSize())
		hdr.MarshalStable(b)
	}

	return checkOrderedHeaderProtobufAgainstID(b, id)
}

func checkOrderedHeaderProtobufAgainstID(b []byte, id oid.ID) error {
	if oid.NewFromObjectHeaderBinary(b) != id {
		return errors.New("received header mismatches ID")
	}

	return nil
}

func convertECPartID(ecPartID *protoobject.ECPartID) (*iec.PartInfo, error) {
	if ecPartID == nil {
		return nil, nil
	}

	partIdx := -1
	if ecPartID.PartIndex != nil {
		if *ecPartID.PartIndex > netmap.MaxTotalECParts {
			return nil, fmt.Errorf("EC part index overflows policy limit: %d > %d", *ecPartID.PartIndex, netmap.MaxTotalECParts)
		}

		partIdx = int(*ecPartID.PartIndex)
	}

	if ecPartID.RuleIndex > netmap.MaxECRules {
		return nil, fmt.Errorf("EC rule index overflows policy limit: %d > %d", ecPartID.RuleIndex, netmap.MaxECRules)
	}

	return &iec.PartInfo{
		RuleIndex: int(ecPartID.RuleIndex),
		Index:     partIdx,
	}, nil
}
