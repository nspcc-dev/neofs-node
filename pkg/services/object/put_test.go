package object_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	cryptorand "crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"io"
	"math"
	"math/big"
	"net"
	"slices"
	"testing"
	"time"

	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	"github.com/nspcc-dev/neofs-node/pkg/network/peerauth"
	objectsvc "github.com/nspcc-dev/neofs-node/pkg/services/object"
	putsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/put"
	objutil "github.com/nspcc-dev/neofs-node/pkg/services/object/util"
	sdkclient "github.com/nspcc-dev/neofs-sdk-go/client"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	containertest "github.com/nspcc-dev/neofs-sdk-go/container/test"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	netmaptest "github.com/nspcc-dev/neofs-sdk-go/netmap/test"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	oidtest "github.com/nspcc-dev/neofs-sdk-go/object/id/test"
	protoencoding "github.com/nspcc-dev/neofs-sdk-go/proto/encoding"
	protoobject "github.com/nspcc-dev/neofs-sdk-go/proto/object"
	iprotobuf "github.com/nspcc-dev/neofs-sdk-go/proto/protobuf"
	protorefs "github.com/nspcc-dev/neofs-sdk-go/proto/refs"
	protosession "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	protostatus "github.com/nspcc-dev/neofs-sdk-go/proto/status"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/test/bufconn"
)

type mockedQuota struct{}

func (m mockedQuota) AvailableQuotasLeft(cID cid.ID, owner user.ID) (uint64, uint64, error) {
	return math.MaxUint64, math.MaxUint64, nil
}

type mockedNetworkState struct{}

func (m mockedNetworkState) CurrentEpoch() uint64 {
	return 12345
}

func (m mockedNetworkState) ChainMagicNumber() uint64 {
	panic("do not call me")
}

func (m mockedNetworkState) CurrentBlock() uint32 {
	panic("do not call me")
}

func (m mockedNetworkState) CurrentEpochDuration() uint64 {
	panic("do not call me")
}

func (m mockedNetworkState) Epoch() (uint64, error) {
	panic("do not call me")
}

func (m mockedNetworkState) NetMap() (*netmap.NetMap, error) {
	panic("do not call me")
}

func (m mockedNetworkState) GetEpochBlock(epoch uint64) (uint32, error) {
	panic("do not call me")
}

func (m mockedNetworkState) GetEpochBlockByTime(t uint32) (uint32, error) {
	panic("do not call me")
}

type mockedMaxObjectSize struct{}

func (m mockedMaxObjectSize) MaxObjectSize() uint64 {
	return math.MaxUint32
}

type mockedContainerNodes struct {
	unsortedNodes [][]netmap.NodeInfo
}

func (m mockedContainerNodes) Unsorted() [][]netmap.NodeInfo {
	return m.unsortedNodes
}

func (m mockedContainerNodes) SortForObject(oid.ID) ([][]netmap.NodeInfo, error) {
	return m.unsortedNodes, nil
}

func (m mockedContainerNodes) PrimaryCounts() []uint {
	return []uint{1}
}

func (m mockedContainerNodes) ECRules() []iec.Rule {
	return nil
}

type mockedNetwork struct {
	containerNodes mockedContainerNodes
}

func (m mockedNetwork) GetContainerNodes(id cid.ID) (putsvc.ContainerNodes, error) {
	return m.containerNodes, nil
}

func (m mockedNetwork) IsLocalNodePublicKey(bytes []byte) bool {
	return true
}

func (m mockedNetwork) GetEpochBlock(epoch uint64) (uint32, error) {
	panic("do not call me")
}

func (m mockedNetwork) GetEpochBlockByTime(t uint32) (uint32, error) {
	panic("do not call me")
}

type mockedContainerSource struct {
	cnr container.Container
}

func (m mockedContainerSource) Get(id cid.ID) (container.Container, error) {
	return m.cnr, nil
}

type mockedPayments struct{}

func (m mockedPayments) UnpaidSince(cID cid.ID) (unpaidFromEpoch int64, err error) {
	return -1, nil
}

type objectWriteCloser object.Object

func (o *objectWriteCloser) Write(p []byte) (n int, err error) {
	obj := (*object.Object)(o)
	obj.SetPayload(slices.Concat(obj.Payload(), p))
	return len(p), nil
}

func (o *objectWriteCloser) WriteBuffers(bs [][]byte) (int, error) {
	var n int
	for i := range bs {
		n2, err := o.Write(bs[i])
		n += n2
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

func (o *objectWriteCloser) Close() error { return nil }

type mockedObjectStorage struct {
	lastObj *object.Object
	err     error
}

func (m *mockedObjectStorage) Put(_ context.Context, obj *object.Object, _ []byte) error {
	m.lastObj = obj
	return m.err
}

func (m *mockedObjectStorage) InitPut(_ context.Context, hdr object.Object, hdrLen uint64, hdrW io.WriterTo) (blobstor.PutStream, func(), error) {
	m.lastObj = new(object.Object)
	hdr.CopyTo(m.lastObj)

	if m.err != nil {
		return nil, nil, m.err
	}

	return (*objectWriteCloser)(m.lastObj), nil, nil
}

func (m *mockedObjectStorage) IsLocked(context.Context, oid.Address) (bool, error) {
	return false, nil
}

type nopTombstoneVerifier struct{}

func (nopTombstoneVerifier) VerifyTombStoneWithoutPayload(context.Context, object.Object) error {
	return nil
}

type maintenanceFSChain struct {
	nopFSChain
}

func (maintenanceFSChain) LocalNodeUnderMaintenance() bool { return true }

type noopPutHandler struct {
	noCallObjectService
	putSvc *putsvc.Service
}

func (x noopPutHandler) Put(ctx context.Context) (*putsvc.Streamer, error) {
	return x.putSvc.Put(ctx)
}

type currentTimeProvider struct{}

func (currentTimeProvider) Now() time.Time {
	return time.Now().UTC()
}

type stubPutServerStream struct {
	grpc.ServerStream
	ctx  context.Context
	reqs []*protoobject.PutRequest
	idx  int
	resp *protoobject.PutResponse
}

func (s *stubPutServerStream) Context() context.Context {
	return s.ctx
}

func (s *stubPutServerStream) Recv() (*protoobject.PutRequest, error) {
	if s.idx >= len(s.reqs) {
		return nil, io.EOF
	}
	req := s.reqs[s.idx]
	s.idx++
	return req, nil
}

func (s *stubPutServerStream) SendAndClose(resp *protoobject.PutResponse) error {
	s.resp = resp
	return nil
}

// newTestPutService returns a service that puts objects of a container with
// one node into the given storage.
func newTestPutService(key *ecdsa.PrivateKey, storage putsvc.ObjectStorage) *putsvc.Service {
	var network mockedNetwork
	network.containerNodes = mockedContainerNodes{
		unsortedNodes: [][]netmap.NodeInfo{
			{
				netmaptest.NodeInfo(),
			},
		},
	}

	return putsvc.NewService(network, nil,
		mockedQuota{},
		mockedPayments{},
		putsvc.WithKeyStorage(objutil.NewKeyStorage(key, nil, nil)),
		putsvc.WithContainerSource(mockedContainerSource{cnr: containertest.Container()}),
		putsvc.WithMaxSizeSource(mockedMaxObjectSize{}),
		putsvc.WithNetworkState(mockedNetworkState{}),
		putsvc.WithObjectStorage(storage),
		putsvc.WithTombstoneVerifier(nopTombstoneVerifier{}),
	)
}

func signPutChunkV229(t testing.TB, signer neofscrypto.Signer, req *protoobject.PutRequest) *protosession.RequestVerificationHeader {
	t.Helper()
	rawReq, sz := protoencoding.EncodeRequest(nil, req.GetBody(), req.GetMetaHeader())
	sig, err := neofscrypto.SignRequestData(signer, magicNumber, protoobject.ObjectService_Put_FullMethodName, rawReq[:sz])
	require.NoError(t, err)
	return &protosession.RequestVerificationHeader{
		RequestSignature: &protorefs.Signature{
			Key:    neofscrypto.PublicKeyBytes(signer.Public()),
			Sign:   sig,
			Scheme: protorefs.SignatureScheme(signer.Scheme()),
		},
	}
}

func TestServer_Put(t *testing.T) {
	var (
		signer     = usertest.User()
		cID        = cidtest.ID()
		fsChain    nopFSChain
		mtrc       nopMetrics
		aclChecker nopACLChecker
		reqInfoExt nopReqInfoExtractor
	)

	const streamID = 1324

	storage := &mockedObjectStorage{}

	putSvc := newTestPutService(&signer.ECDSAPrivateKey, storage)

	srv := objectsvc.New(noopPutHandler{putSvc: putSvc}, fsChain, nil, nil, signer.ECDSAPrivateKey, mtrc, aclChecker, reqInfoExt, nil, fixedFutureTimeProvider{}, zap.NewNop())

	newInitReq := func(ver *protorefs.Version, sID uint64, ttl uint32) *protoobject.PutRequest {
		return &protoobject.PutRequest{
			Body: &protoobject.PutRequest_Body{
				ObjectPart: &protoobject.PutRequest_Body_Init_{
					Init: &protoobject.PutRequest_Body_Init{
						Header: &protoobject.Header{
							Version:     version.Current().ProtoMessage(),
							ContainerId: cID.ProtoMessage(),
							OwnerId:     signer.UserID().ProtoMessage(),
						},
						StreamId: sID,
					},
				},
			},
			MetaHeader: &protosession.RequestMetaHeader{
				Version:        ver,
				Ttl:            ttl,
				ValidUntilTime: uint64(time.Now().Add(time.Hour).Unix()),
			},
		}
	}

	t.Run("2.29+ chunk with meta header rejected", func(t *testing.T) {
		stream, err := callPut(t, srv)
		require.NoError(t, err)

		req := newInitReq(version.Current().ProtoMessage(), streamID, 2)
		req.VerifyHeader, err = neofscrypto.SignRequest(signer, req, magicNumber, protoobject.ObjectService_Put_FullMethodName, nil)
		require.NoError(t, err)

		require.NoError(t, stream.Send(req))

		req.Body.ObjectPart = &protoobject.PutRequest_Body_PayloadChunk{
			PayloadChunk: &protoobject.PutRequest_Body_ChunkData{
				SequenceNumber: 0,
				StreamId:       streamID,
				Payload:        []byte{1, 2, 3},
			},
		}
		req.VerifyHeader, err = neofscrypto.SignRequest(signer, req, magicNumber, protoobject.ObjectService_Put_FullMethodName, nil)
		require.NoError(t, err)

		require.NoError(t, stream.Send(req))

		resp, err := stream.CloseAndRecv()
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.NotNil(t, resp.MetaHeader)
		require.NotNil(t, resp.MetaHeader.Status)
		require.EqualValues(t, protostatus.BadRequest, resp.MetaHeader.Status.Code)
		require.Contains(t, resp.MetaHeader.Status.Message, "meta header must be empty for chunk messages")
	})

	t.Run("2.29+ chunk without meta header", func(t *testing.T) {
		storage.lastObj = nil
		stream, err := callPut(t, srv)
		require.NoError(t, err)

		initReq := newInitReq(version.Current().ProtoMessage(), streamID, 2)
		initReq.VerifyHeader, err = neofscrypto.SignRequest(signer, initReq, magicNumber, protoobject.ObjectService_Put_FullMethodName, nil)
		require.NoError(t, err)
		require.NoError(t, stream.Send(initReq))

		payload := []byte{1, 2, 3, 4, 5}
		chunkReq := &protoobject.PutRequest{
			Body: &protoobject.PutRequest_Body{
				ObjectPart: &protoobject.PutRequest_Body_PayloadChunk{
					PayloadChunk: &protoobject.PutRequest_Body_ChunkData{
						SequenceNumber: 0,
						StreamId:       streamID,
						Payload:        payload,
					},
				},
			},
		}
		chunkReq.VerifyHeader = signPutChunkV229(t, signer, chunkReq)
		require.NoError(t, stream.Send(chunkReq))

		resp, err := stream.CloseAndRecv()
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Nil(t, resp.MetaHeader.GetStatus())
		require.NotNil(t, resp.Body)
		require.NotEmpty(t, resp.Body.GetObjectId().GetValue())
		require.NotNil(t, storage.lastObj)
		require.Equal(t, payload, storage.lastObj.Payload())
	})

	t.Run("2.29+ chunk without meta header with invalid signature", func(t *testing.T) {
		stream, err := callPut(t, srv)
		require.NoError(t, err)

		initReq := newInitReq(version.Current().ProtoMessage(), streamID, 2)
		initReq.VerifyHeader, err = neofscrypto.SignRequest(signer, initReq, magicNumber, protoobject.ObjectService_Put_FullMethodName, nil)
		require.NoError(t, err)
		require.NoError(t, stream.Send(initReq))

		chunkReq := &protoobject.PutRequest{
			Body: &protoobject.PutRequest_Body{
				ObjectPart: &protoobject.PutRequest_Body_PayloadChunk{
					PayloadChunk: &protoobject.PutRequest_Body_ChunkData{
						SequenceNumber: 0,
						StreamId:       streamID,
						Payload:        []byte{1, 2, 3},
					},
				},
			},
		}
		chunkReq.VerifyHeader = signPutChunkV229(t, signer, chunkReq)
		chunkReq.Body.GetPayloadChunk().Payload[0] ^= 0xff
		require.NoError(t, stream.Send(chunkReq))

		resp, err := stream.CloseAndRecv()
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.NotNil(t, resp.MetaHeader)
		require.NotNil(t, resp.MetaHeader.Status)
		require.EqualValues(t, protostatus.SignatureVerificationFail, resp.MetaHeader.Status.Code)
	})

	t.Run("chunk of signed object", func(t *testing.T) {
		payload := []byte{1, 2, 3}
		obj := object.New(cID, signer.UserID())
		obj.SetPayload(payload)
		obj.SetPayloadSize(uint64(len(payload)))
		require.NoError(t, obj.SetVerificationFields(signer))
		objMsg := obj.ProtoMessage()
		v228 := version.New(2, 28).ProtoMessage()

		// every chunk message below has an invalid request signature
		for _, tc := range []struct {
			name   string
			pre229 bool
			change func(initReq, chunkReq *protoobject.PutRequest)
			errMsg string // empty if the object is stored
		}{
			{name: "stored"},
			{name: "stored, pre-2.29 client", pre229: true},
			{name: "payload differs from header checksum", change: func(_, chunkReq *protoobject.PutRequest) {
				chunkReq.Body.GetPayloadChunk().Payload = []byte{1, 2, 4}
			}, errMsg: "incorrect payload checksum"},
			{name: "meta header", change: func(_, chunkReq *protoobject.PutRequest) {
				chunkReq.MetaHeader = new(protosession.RequestMetaHeader)
			}, errMsg: "meta header must be empty for chunk messages"},
			{name: "outdated API version, pre-2.29 client", pre229: true, change: func(_, chunkReq *protoobject.PutRequest) {
				chunkReq.MetaHeader.Version = version.New(2, 1).ProtoMessage()
			}, errMsg: "outdated"},
			{name: "repeated init is verified", change: func(initReq, chunkReq *protoobject.PutRequest) {
				chunkReq.Body = initReq.Body
			}, errMsg: "unexpected init message"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				storage.lastObj = nil

				var initReq, chunkReq *protoobject.PutRequest
				var err error
				if tc.pre229 {
					initReq = newInitReq(v228, 0, 2)
					chunkReq = &protoobject.PutRequest{
						//nolint:staticcheck // pre-2.29 chunk format
						Body: &protoobject.PutRequest_Body{ObjectPart: &protoobject.PutRequest_Body_Chunk{Chunk: payload}},
						MetaHeader: &protosession.RequestMetaHeader{
							Version:        v228,
							Ttl:            2,
							ValidUntilTime: uint64(time.Now().Add(time.Hour).Unix()),
						},
					}
				} else {
					initReq = newInitReq(version.Current().ProtoMessage(), streamID, 2)
					chunkReq = &protoobject.PutRequest{
						Body: &protoobject.PutRequest_Body{ObjectPart: &protoobject.PutRequest_Body_PayloadChunk{
							PayloadChunk: &protoobject.PutRequest_Body_ChunkData{StreamId: streamID, Payload: payload},
						}},
					}
				}
				initPart := initReq.Body.GetInit()
				initPart.Header, initPart.ObjectId, initPart.Signature = objMsg.Header, objMsg.ObjectId, objMsg.Signature
				if tc.pre229 {
					initReq.VerifyHeader, err = neofscrypto.SignRequestWithBuffer(signer, initReq, nil)
					require.NoError(t, err)
					chunkReq.VerifyHeader, err = neofscrypto.SignRequestWithBuffer(signer, chunkReq, nil)
					require.NoError(t, err)
				} else {
					initReq.VerifyHeader, err = neofscrypto.SignRequest(signer, initReq, magicNumber, protoobject.ObjectService_Put_FullMethodName, nil)
					require.NoError(t, err)
					chunkReq.VerifyHeader = signPutChunkV229(t, signer, chunkReq)
				}
				chunkReq.VerifyHeader.RequestSignature.Sign[0] ^= 0xff
				if tc.change != nil {
					tc.change(initReq, chunkReq)
				}

				stubStream := &stubPutServerStream{ctx: t.Context(), reqs: []*protoobject.PutRequest{initReq, chunkReq}}
				require.NoError(t, srv.Put(stubStream))
				require.NotNil(t, stubStream.resp)

				if tc.errMsg != "" {
					require.Contains(t, stubStream.resp.MetaHeader.GetStatus().GetMessage(), tc.errMsg)
					require.Nil(t, storage.lastObj)
					return
				}

				require.Nil(t, stubStream.resp.MetaHeader.GetStatus())
				require.NotNil(t, storage.lastObj)
				require.Equal(t, payload, storage.lastObj.Payload())
			})
		}
	})

	t.Run("2.29+ trusted peer unsigned chunk without meta header", func(t *testing.T) {
		storage.lastObj = nil

		key, err := ecdsa.GenerateKey(elliptic.P256(), cryptorand.Reader)
		require.NoError(t, err)
		cert := &x509.Certificate{SerialNumber: big.NewInt(1)}
		der, err := x509.CreateCertificate(cryptorand.Reader, cert, cert, &key.PublicKey, key)
		require.NoError(t, err)
		cert, err = x509.ParseCertificate(der)
		require.NoError(t, err)
		info, err := peerauth.NewAuthInfo(credentials.TLSInfo{State: tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}})
		require.NoError(t, err)
		ctx := peer.NewContext(t.Context(), &peer.Peer{AuthInfo: info})

		payload := []byte{6, 7, 8}
		stubStream := &stubPutServerStream{
			ctx: ctx,
			reqs: []*protoobject.PutRequest{
				newInitReq(version.Current().ProtoMessage(), streamID, 1),
				{
					Body: &protoobject.PutRequest_Body{
						ObjectPart: &protoobject.PutRequest_Body_PayloadChunk{
							PayloadChunk: &protoobject.PutRequest_Body_ChunkData{
								SequenceNumber: 0,
								StreamId:       streamID,
								Payload:        payload,
							},
						},
					},
				},
			},
		}

		require.NoError(t, srv.Put(stubStream))
		require.NotNil(t, stubStream.resp)
		require.Nil(t, stubStream.resp.MetaHeader.GetStatus())
		require.NotNil(t, stubStream.resp.Body)
		require.NotEmpty(t, stubStream.resp.Body.GetObjectId().GetValue())
		require.NotNil(t, storage.lastObj)
		require.Equal(t, payload, storage.lastObj.Payload())

		t.Run("TTL!=1 rejected without signature", func(t *testing.T) {
			initReq := newInitReq(version.Current().ProtoMessage(), streamID, 2)
			initReq.VerifyHeader, err = neofscrypto.SignRequest(signer, initReq, magicNumber, protoobject.ObjectService_Put_FullMethodName, nil)
			require.NoError(t, err)

			stubStream := &stubPutServerStream{
				ctx: peer.NewContext(t.Context(), &peer.Peer{AuthInfo: info}),
				reqs: []*protoobject.PutRequest{
					initReq,
					{
						Body: &protoobject.PutRequest_Body{
							ObjectPart: &protoobject.PutRequest_Body_PayloadChunk{
								PayloadChunk: &protoobject.PutRequest_Body_ChunkData{
									SequenceNumber: 0,
									StreamId:       streamID,
									Payload:        payload,
								},
							},
						},
					},
				},
			}

			require.NoError(t, srv.Put(stubStream))
			require.NotNil(t, stubStream.resp)
			require.NotNil(t, stubStream.resp.MetaHeader)
			require.NotNil(t, stubStream.resp.MetaHeader.Status)
			require.EqualValues(t, protostatus.SignatureVerificationFail, stubStream.resp.MetaHeader.Status.Code)
		})
	})

	t.Run("2.29+ second init without meta header rejected", func(t *testing.T) {
		stream, err := callPut(t, srv)
		require.NoError(t, err)

		initReq := newInitReq(version.Current().ProtoMessage(), streamID, 2)
		initReq.VerifyHeader, err = neofscrypto.SignRequest(signer, initReq, magicNumber, protoobject.ObjectService_Put_FullMethodName, nil)
		require.NoError(t, err)
		require.NoError(t, stream.Send(initReq))

		secondInit := &protoobject.PutRequest{
			Body: initReq.Body,
		}
		secondInit.VerifyHeader = signPutChunkV229(t, signer, secondInit)
		require.NoError(t, stream.Send(secondInit))

		resp, err := stream.CloseAndRecv()
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.NotNil(t, resp.MetaHeader)
		require.NotNil(t, resp.MetaHeader.Status)
		require.EqualValues(t, protostatus.BadRequest, resp.MetaHeader.Status.Code)
		require.Contains(t, resp.MetaHeader.Status.Message, "unexpected init message")
	})

	t.Run("pre-2.29 chunk with meta header", func(t *testing.T) {
		storage.lastObj = nil
		stream, err := callPut(t, srv)
		require.NoError(t, err)

		v228 := version.New(2, 28).ProtoMessage()
		req := newInitReq(v228, 0, 2)
		req.VerifyHeader, err = neofscrypto.SignRequestWithBuffer(signer, req, nil)
		require.NoError(t, err)
		require.NoError(t, stream.Send(req))

		payload := []byte{9, 10, 11}
		chunkReq := &protoobject.PutRequest{
			Body: &protoobject.PutRequest_Body{
				//nolint:staticcheck // pre-2.29 chunk format
				ObjectPart: &protoobject.PutRequest_Body_Chunk{
					Chunk: payload,
				},
			},
			MetaHeader: &protosession.RequestMetaHeader{
				Version:        v228,
				Ttl:            2,
				ValidUntilTime: uint64(time.Now().Add(time.Hour).Unix()),
			},
		}
		chunkReq.VerifyHeader, err = neofscrypto.SignRequestWithBuffer(signer, chunkReq, nil)
		require.NoError(t, err)
		require.NoError(t, stream.Send(chunkReq))

		resp, err := stream.CloseAndRecv()
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Nil(t, resp.MetaHeader.GetStatus())
		require.NotNil(t, resp.Body)
		require.NotEmpty(t, resp.Body.GetObjectId().GetValue())
		require.NotNil(t, storage.lastObj)
		require.Equal(t, payload, storage.lastObj.Payload())
	})

	t.Run("node under maintenance", func(t *testing.T) {
		mntSrv := objectsvc.New(noopPutHandler{putSvc: putSvc}, maintenanceFSChain{}, nil, nil, signer.ECDSAPrivateKey, mtrc, aclChecker, reqInfoExt, nil, fixedFutureTimeProvider{}, zap.NewNop())

		for _, tc := range []struct {
			name      string
			associate func(*object.Object, oid.ID)
			unsigned  bool
			ttl       uint32
			stored    bool
		}{
			{name: "tombstone for local storage", associate: (*object.Object).AssociateDeleted, ttl: 1, stored: true},
			{name: "lock for local storage", associate: (*object.Object).AssociateLocked, ttl: 1, stored: true},
			{name: "regular object for local storage", ttl: 1},
			{name: "tombstone to place", associate: (*object.Object).AssociateDeleted, ttl: 2},
			{name: "tombstone to form", associate: (*object.Object).AssociateDeleted, unsigned: true, ttl: 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				storage.lastObj = nil

				obj := object.New(cID, signer.UserID())
				require.NoError(t, obj.SetExpirationTime(time.Now().Add(time.Hour)))
				if tc.associate != nil {
					tc.associate(obj, oidtest.ID())
				}
				require.NoError(t, obj.SetVerificationFields(signer))
				objMsg := obj.ProtoMessage()

				initReq := newInitReq(version.Current().ProtoMessage(), streamID, tc.ttl)
				initPart := initReq.Body.GetInit()
				initPart.Header = objMsg.Header
				if !tc.unsigned {
					initPart.ObjectId, initPart.Signature = objMsg.ObjectId, objMsg.Signature
				}
				var err error
				initReq.VerifyHeader, err = neofscrypto.SignRequest(signer, initReq, magicNumber, protoobject.ObjectService_Put_FullMethodName, nil)
				require.NoError(t, err)

				stubStream := &stubPutServerStream{ctx: t.Context(), reqs: []*protoobject.PutRequest{initReq}}
				require.NoError(t, mntSrv.Put(stubStream))
				require.NotNil(t, stubStream.resp)

				if !tc.stored {
					require.EqualValues(t, protostatus.NodeUnderMaintenance, stubStream.resp.MetaHeader.GetStatus().GetCode())
					require.Nil(t, storage.lastObj)
					return
				}

				require.Nil(t, stubStream.resp.MetaHeader.GetStatus())
				require.NotNil(t, storage.lastObj)
				require.Equal(t, obj.Type(), storage.lastObj.Type())
			})
		}
	})

	t.Run("SDK client 2.29+ put", func(t *testing.T) {
		sdkSrv := objectsvc.New(noopPutHandler{putSvc: putSvc}, fsChain, nil, nil, signer.ECDSAPrivateKey, mtrc, aclChecker, reqInfoExt, nil, currentTimeProvider{}, zap.NewNop())
		c := newSDKClient(t, sdkSrv)

		var hdr object.Object
		hdr.SetContainerID(cID)
		hdr.SetOwner(signer.UserID())

		t.Run("Write", func(t *testing.T) {
			storage.lastObj = nil
			w, err := c.ObjectPutInit(t.Context(), hdr, signer, sdkclient.PrmObjectPutInit{})
			require.NoError(t, err)

			payload := []byte("sdk write payload")
			n, err := w.Write(payload)
			require.NoError(t, err)
			require.Equal(t, len(payload), n)
			require.NoError(t, w.Close())
			require.NotZero(t, w.GetResult().StoredObjectID())
			require.NotNil(t, storage.lastObj)
			require.Equal(t, payload, storage.lastObj.Payload())
		})

		t.Run("ReadFrom", func(t *testing.T) {
			storage.lastObj = nil
			w, err := c.ObjectPutInit(t.Context(), hdr, signer, sdkclient.PrmObjectPutInit{})
			require.NoError(t, err)

			payload := []byte("sdk readfrom payload")
			n, err := w.ReadFrom(bytes.NewReader(payload))
			require.NoError(t, err)
			require.EqualValues(t, len(payload), n)
			require.NoError(t, w.Close())
			require.NotZero(t, w.GetResult().StoredObjectID())
			require.NotNil(t, storage.lastObj)
			require.Equal(t, payload, storage.lastObj.Payload())
		})
	})
}

func callPut(t *testing.T, srv *objectsvc.Server) (grpc.ClientStreamingClient[protoobject.PutRequest, protoobject.PutResponse], error) {
	// simulating a full gRPC request lifecycle starting from the client
	lis := bufconn.Listen(32 << 10)

	grpcSrv := grpc.NewServer(
		grpc.ForceServerCodecV2(iprotobuf.BufferedCodec{}),
	)
	t.Cleanup(grpcSrv.Stop)

	protoobject.RegisterObjectServiceServer(grpcSrv, srv)

	go func() { _ = grpcSrv.Serve(lis) }()

	c, err := grpc.NewClient("localhost:8080",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()), // error otherwise
	)
	require.NoError(t, err) // lib misuse, not a request error

	return protoobject.NewObjectServiceClient(c).Put(t.Context())
}
