package object_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	. "github.com/nspcc-dev/neofs-node/pkg/services/object"
	v2 "github.com/nspcc-dev/neofs-node/pkg/services/object/acl/v2"
	"github.com/nspcc-dev/neofs-node/pkg/services/object/common"
	deletesvc "github.com/nspcc-dev/neofs-node/pkg/services/object/delete"
	getsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/get"
	putsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/put"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container/acl"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	oidtest "github.com/nspcc-dev/neofs-sdk-go/object/id/test"
	protoobject "github.com/nspcc-dev/neofs-sdk-go/proto/object"
	protosession "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	protostatus "github.com/nspcc-dev/neofs-sdk-go/proto/status"
	"github.com/nspcc-dev/neofs-sdk-go/stat"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

type opExecResult struct {
	op      stat.Method
	success bool
}

type execResultRecorder struct {
	nopMetrics
	results []opExecResult
}

func (x *execResultRecorder) HandleOpExecResult(op stat.Method, success bool, _ time.Duration) {
	x.results = append(x.results, opExecResult{op: op, success: success})
}

// fixedResultHandlers finish GET, HEAD and DELETE with the given error. PUT is
// passed to the given service.
type fixedResultHandlers struct {
	putSvc *putsvc.Service
	err    error
}

func (x fixedResultHandlers) Get(context.Context, getsvc.Prm) error       { return x.err }
func (x fixedResultHandlers) Head(context.Context, getsvc.HeadPrm) error  { return x.err }
func (x fixedResultHandlers) Delete(context.Context, deletesvc.Prm) error { return x.err }
func (x fixedResultHandlers) Put(ctx context.Context) (*putsvc.Streamer, error) {
	return x.putSvc.Put(ctx)
}

type basicACLDenier struct{ nopACLChecker }

func (basicACLDenier) CheckBasicACL(v2.RequestInfo) bool { return false }

type failingReqInfoExtractor struct {
	nopReqInfoExtractor
	err error
}

func (x failingReqInfoExtractor) PutRequestToInfo(context.Context, *protoobject.PutRequest, *protoobject.PutRequest_Body_Init, cid.ID, acl.Op, common.RequestTokens) (v2.RequestInfo, user.ID, error) {
	return v2.RequestInfo{}, user.ID{}, x.err
}
func (x failingReqInfoExtractor) DeleteRequestToInfo(context.Context, *protoobject.DeleteRequest, cid.ID, common.RequestTokens) (v2.RequestInfo, error) {
	return v2.RequestInfo{}, x.err
}
func (x failingReqInfoExtractor) HeadRequestToInfo(context.Context, *protoobject.HeadRequest, cid.ID, common.RequestTokens) (v2.RequestInfo, error) {
	return v2.RequestInfo{}, x.err
}
func (x failingReqInfoExtractor) GetRequestToInfo(context.Context, *protoobject.GetRequest, cid.ID, common.RequestTokens) (v2.RequestInfo, error) {
	return v2.RequestInfo{}, x.err
}

// failingPutServerStream keeps the response and fails to send it.
type failingPutServerStream struct {
	stubPutServerStream
	err error
}

func (x *failingPutServerStream) SendAndClose(resp *protoobject.PutResponse) error {
	x.resp = resp
	return x.err
}

type recordingGetServerStream struct {
	grpc.ServerStream
	ctx   context.Context
	resps []*protoobject.GetResponse
}

func (x *recordingGetServerStream) Context() context.Context { return x.ctx }

func (x *recordingGetServerStream) Send(resp *protoobject.GetResponse) error {
	x.resps = append(x.resps, resp)
	return nil
}

func corruptSignature(vh *protosession.RequestVerificationHeader) {
	vh.RequestSignature.Sign[0] ^= 0xff
}

// TestServer_OpExecResult checks that each request is reported to the metric
// collector once, with its operation and result.
func TestServer_OpExecResult(t *testing.T) {
	signer := usertest.User()
	cnr := cidtest.ID()
	addr := oid.NewAddress(cnr, oidtest.ID())

	newMetaHeader := func(ttl uint32) *protosession.RequestMetaHeader {
		return &protosession.RequestMetaHeader{
			Version:        version.Current().ProtoMessage(),
			Ttl:            ttl,
			ValidUntilTime: uint64(time.Now().Add(5 * time.Minute).Unix()),
		}
	}
	// the two messages of a PUT stream that is served, after the given change
	newPutRequests := func(t *testing.T, change func(initReq, chunkReq *protoobject.PutRequest)) []*protoobject.PutRequest {
		const streamID = 1
		initReq := &protoobject.PutRequest{
			Body: &protoobject.PutRequest_Body{ObjectPart: &protoobject.PutRequest_Body_Init_{
				Init: &protoobject.PutRequest_Body_Init{
					Header: &protoobject.Header{
						Version:     version.Current().ProtoMessage(),
						ContainerId: cnr.ProtoMessage(),
						OwnerId:     signer.UserID().ProtoMessage(),
					},
					StreamId: streamID,
				},
			}},
			MetaHeader: newMetaHeader(1),
		}
		chunkReq := &protoobject.PutRequest{
			Body: &protoobject.PutRequest_Body{ObjectPart: &protoobject.PutRequest_Body_PayloadChunk{
				PayloadChunk: &protoobject.PutRequest_Body_ChunkData{StreamId: streamID, Payload: []byte{1, 2, 3}},
			}},
		}
		if change != nil {
			change(initReq, chunkReq)
		}
		var err error
		initReq.VerifyHeader, err = neofscrypto.SignRequest(signer, initReq, magicNumber, protoobject.ObjectService_Put_FullMethodName, nil)
		require.NoError(t, err)
		chunkReq.VerifyHeader = signPutChunkV229(t, signer, chunkReq)
		return []*protoobject.PutRequest{initReq, chunkReq}
	}
	// Each function sends a request that is served, or the same with a broken
	// signature, and returns the status of the response.
	ops := []struct {
		name   string
		method stat.Method
		call   func(t *testing.T, srv *Server, corruptSig bool) *protostatus.Status
	}{
		{name: "PUT", method: stat.MethodObjectPut, call: func(t *testing.T, srv *Server, corruptSig bool) *protostatus.Status {
			reqs := newPutRequests(t, nil)
			if corruptSig {
				corruptSignature(reqs[0].VerifyHeader)
			}

			stream := &stubPutServerStream{ctx: t.Context(), reqs: reqs}
			require.NoError(t, srv.Put(stream))
			require.NotNil(t, stream.resp)
			return stream.resp.GetMetaHeader().GetStatus()
		}},
		{name: "DELETE", method: stat.MethodObjectDelete, call: func(t *testing.T, srv *Server, corruptSig bool) *protostatus.Status {
			req := &protoobject.DeleteRequest{
				Body:       &protoobject.DeleteRequest_Body{Address: addr.ProtoMessage()},
				MetaHeader: newMetaHeader(1),
			}
			var err error
			req.VerifyHeader, err = neofscrypto.SignRequest(signer, req, magicNumber, protoobject.ObjectService_Delete_FullMethodName, nil)
			require.NoError(t, err)
			if corruptSig {
				corruptSignature(req.VerifyHeader)
			}

			resp, err := srv.Delete(t.Context(), req)
			require.NoError(t, err)
			return resp.GetMetaHeader().GetStatus()
		}},
		{name: "HEAD", method: stat.MethodObjectHead, call: func(t *testing.T, srv *Server, corruptSig bool) *protostatus.Status {
			req := newLocalHeadRequest(t, version.Current(), addr, signer)
			if corruptSig {
				corruptSignature(req.VerifyHeader)
			}

			resp, ok := srv.HeadBuffered(t.Context(), req).(*protoobject.HeadResponse)
			require.True(t, ok)
			return resp.GetMetaHeader().GetStatus()
		}},
		{name: "GET", method: stat.MethodObjectGet, call: func(t *testing.T, srv *Server, corruptSig bool) *protostatus.Status {
			req := newLocalGetRequest(t, version.Current(), addr, signer)
			if corruptSig {
				corruptSignature(req.VerifyHeader)
			}

			stream := &recordingGetServerStream{ctx: t.Context()}
			require.NoError(t, srv.Get(req, stream))
			if len(stream.resps) == 0 { // the handler returned without an error
				return nil
			}
			require.Len(t, stream.resps, 1)
			return stream.resps[0].GetMetaHeader().GetStatus()
		}},
	}

	type config struct {
		fsChain    FSChain
		aclChecker v2.ACLChecker
		reqInfoExt ACLInfoExtractor
		opErr      error // result of the operation itself
		corruptSig bool
	}
	newServer := func(change func(*config)) (*Server, *execResultRecorder, config) {
		cfg := config{
			fsChain:    nopFSChain{},
			aclChecker: nopACLChecker{},
			reqInfoExt: nopReqInfoExtractor{},
		}
		if change != nil {
			change(&cfg)
		}

		putSvc := newTestPutService(&signer.ECDSAPrivateKey, &mockedObjectStorage{err: cfg.opErr})
		mtrc := new(execResultRecorder)
		srv := New(fixedResultHandlers{putSvc: putSvc, err: cfg.opErr}, cfg.fsChain, nil, nil,
			signer.ECDSAPrivateKey, mtrc, cfg.aclChecker, cfg.reqInfoExt, nil, fixedFutureTimeProvider{}, zap.NewNop())
		return srv, mtrc, cfg
	}

	for _, tc := range []struct {
		name   string
		change func(*config)
		code   uint32
		ops    []stat.Method // all if empty
	}{
		{name: "OK"},
		{name: "invalid request signature", code: protostatus.SignatureVerificationFail, change: func(c *config) {
			c.corruptSig = true
		}},
		{name: "request info failure", code: protostatus.BadRequest, change: func(c *config) {
			c.reqInfoExt = failingReqInfoExtractor{err: errors.New("any error")}
		}},
		{name: "request info failure with a status", code: protostatus.ContainerNotFound, change: func(c *config) {
			c.reqInfoExt = failingReqInfoExtractor{err: apistatus.ErrContainerNotFound}
		}},
		{name: "denied by basic ACL", code: protostatus.ObjectAccessDenied, change: func(c *config) {
			c.aclChecker = basicACLDenier{}
		}},
		{name: "denied by eACL", code: protostatus.ObjectAccessDenied, change: func(c *config) {
			c.aclChecker = eACLErrChecker{err: errors.New("any eACL error")}
		}},
		{name: "operation failure", code: protostatus.InternalServerError, change: func(c *config) {
			c.opErr = apistatus.ErrServerInternal
		}},
		{name: "incomplete result", code: protostatus.IncompleteSuccess, change: func(c *config) {
			c.opErr = apistatus.ErrIncomplete
		}, ops: []stat.Method{stat.MethodObjectPut, stat.MethodObjectDelete}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, op := range ops {
				if len(tc.ops) > 0 && !slices.Contains(tc.ops, op.method) {
					continue
				}
				t.Run(op.name, func(t *testing.T) {
					srv, mtrc, cfg := newServer(tc.change)

					st := op.call(t, srv, cfg.corruptSig)
					require.EqualValues(t, tc.code, st.GetCode(), st.GetMessage())
					require.Equal(t, []opExecResult{{op: op.method, success: tc.code == 0}}, mtrc.results)
				})
			}
		})
	}

	t.Run("PUT only", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			cfg    func(*config)
			change func(initReq, chunkReq *protoobject.PutRequest)
			code   uint32
		}{
			{name: "ACL check skipped", cfg: func(c *config) {
				c.reqInfoExt = failingReqInfoExtractor{err: v2.ErrSkipRequest}
				c.aclChecker = basicACLDenier{} // not asked
			}},
			{name: "inconclusive eACL check", cfg: func(c *config) {
				c.aclChecker = eACLErrChecker{err: v2.ErrNotMatched}
			}},
			{name: "outdated API version", code: protostatus.BadRequest, change: func(initReq, _ *protoobject.PutRequest) {
				initReq.MetaHeader.Version = version.New(2, 1).ProtoMessage()
			}},
			{name: "invalid header", code: protostatus.InternalServerError, change: func(initReq, _ *protoobject.PutRequest) {
				initReq.Body.GetInit().Header.OwnerId.Value = []byte{1}
			}},
			{name: "chunk with meta header", code: protostatus.BadRequest, change: func(_, chunkReq *protoobject.PutRequest) {
				chunkReq.MetaHeader = newMetaHeader(1)
			}},
			{name: "chunk without payload part", code: protostatus.InternalServerError, change: func(_, chunkReq *protoobject.PutRequest) {
				chunkReq.Body.ObjectPart = nil
			}},
			{name: "chunk of another stream", code: protostatus.BadRequest, change: func(_, chunkReq *protoobject.PutRequest) {
				chunkReq.Body.GetPayloadChunk().StreamId++
			}},
			{name: "chunk in the format before 2.29", code: protostatus.InternalServerError, change: func(_, chunkReq *protoobject.PutRequest) {
				//nolint:staticcheck // pre-2.29 chunk format
				chunkReq.Body.ObjectPart = &protoobject.PutRequest_Body_Chunk{Chunk: []byte{1, 2, 3}}
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv, mtrc, _ := newServer(tc.cfg)

				stream := &stubPutServerStream{ctx: t.Context(), reqs: newPutRequests(t, tc.change)}
				require.NoError(t, srv.Put(stream))
				require.NotNil(t, stream.resp)
				require.EqualValues(t, tc.code, stream.resp.GetMetaHeader().GetStatus().GetCode())
				if tc.code == 0 {
					require.NotEmpty(t, stream.resp.GetBody().GetObjectId().GetValue())
				}
				require.Equal(t, []opExecResult{{op: stat.MethodObjectPut, success: tc.code == 0}}, mtrc.results)
			})
		}

		t.Run("response is not sent", func(t *testing.T) {
			srv, mtrc, _ := newServer(nil)

			errSend := errors.New("any send error")
			stream := &failingPutServerStream{
				stubPutServerStream: stubPutServerStream{ctx: t.Context(), reqs: newPutRequests(t, nil)},
				err:                 errSend,
			}
			require.ErrorIs(t, srv.Put(stream), errSend)
			// the stream is closed without an error
			require.Nil(t, stream.resp.GetMetaHeader().GetStatus())
			require.NotEmpty(t, stream.resp.GetBody().GetObjectId().GetValue())
			require.Equal(t, []opExecResult{{op: stat.MethodObjectPut, success: false}}, mtrc.results)
		})
	})
}
