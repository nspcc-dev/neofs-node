package object_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"testing"
	"time"

	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	igrpc "github.com/nspcc-dev/neofs-node/internal/grpc"
	"github.com/nspcc-dev/neofs-node/internal/testutil"
	clientcore "github.com/nspcc-dev/neofs-node/pkg/core/client"
	. "github.com/nspcc-dev/neofs-node/pkg/services/object"
	aclsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/acl"
	aclv2 "github.com/nspcc-dev/neofs-node/pkg/services/object/acl/v2"
	getsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/get"
	"github.com/nspcc-dev/neofs-node/pkg/services/object/util"
	sdkclient "github.com/nspcc-dev/neofs-sdk-go/client"
	"github.com/nspcc-dev/neofs-sdk-go/container/acl"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	"github.com/nspcc-dev/neofs-sdk-go/eacl"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	protonetmap "github.com/nspcc-dev/neofs-sdk-go/proto/netmap"
	protoobject "github.com/nspcc-dev/neofs-sdk-go/proto/object"
	iprotobuf "github.com/nspcc-dev/neofs-sdk-go/proto/protobuf"
	protosession "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	"github.com/nspcc-dev/neofs-sdk-go/proto/status"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestServer_Get_Local(t *testing.T) {
	signer := usertest.User()
	cnr := cidtest.ID()
	var fsChain nopFSChain
	mtrc := new(metricsCollector)
	var aclChecker nopACLChecker
	var reqInfoExt mockReqInfoExtractor

	storage := newSimpleStorage(t, fsChain)

	handlerFSChain := mockHandlerFSChain{
		repRules:  []uint{3},               // any non-empty
		nodeLists: [][]netmap.NodeInfo{{}}, // any non-empty
	}

	handler := getsvc.New(&handlerFSChain,
		getsvc.WithLocalStorageEngine(storage),
	)
	handlers := &getOnlyHandler{svc: handler}

	var policy netmap.PlacementPolicy
	policy.SetReplicas([]netmap.ReplicaDescriptor{{}}) // any non-empty

	reqInfoExt.getRequestInfo.Container.SetPlacementPolicy(policy)

	srv := New(handlers, fsChain, nil, nil, signer.ECDSAPrivateKey, mtrc, aclChecker, reqInfoExt, nil, fixedFutureTimeProvider{}, zap.NewNop())

	var anyAddr oid.Address
	for _, pldLen := range []uint64{
		0, 1,
		4 << 10, 100 << 10, 256 << 10,
		4 << 20, 10 << 20,
	} {
		t.Run("payload_len="+strconv.FormatUint(pldLen, 10), func(t *testing.T) {
			obj := object.New(cnr, signer.ID)
			obj.SetPayloadSize(pldLen)
			obj.SetPayload(testutil.RandByteSlice(pldLen))
			require.NoError(t, obj.SetVerificationFields(signer))

			require.NoError(t, storage.Put(context.Background(), obj, nil))
			anyAddr = obj.Address()

			assertGetOK(t, srv, mtrc, *obj, signer)

			suffixLen := uint64(17)
			fromSuffix := uint64(0)
			if pldLen > suffixLen {
				fromSuffix = pldLen - suffixLen
			}
			type extendedRangeTest struct {
				name     string
				rng      *protoobject.ExtendedRange
				from, to uint64
			}
			ranges := []extendedRangeTest{
				{name: "suffix", rng: &protoobject.ExtendedRange{LastPos: &suffixLen}, from: fromSuffix, to: pldLen},
			}
			if pldLen > 0 && pldLen <= 4<<10 {
				first := pldLen / 3
				last := min(first+16, pldLen-1)
				lastClipped := pldLen + 17
				ranges = append(ranges,
					extendedRangeTest{name: "bounded", rng: &protoobject.ExtendedRange{FirstPos: &first, LastPos: &last}, from: first, to: last + 1},
					extendedRangeTest{name: "bounded clipped", rng: &protoobject.ExtendedRange{FirstPos: &first, LastPos: &lastClipped}, from: first, to: pldLen},
					extendedRangeTest{name: "from", rng: &protoobject.ExtendedRange{FirstPos: &first}, from: first, to: pldLen},
				)
			}

			for _, tc := range ranges {
				t.Run("extended "+tc.name, func(t *testing.T) {
					req := newUnsignedLocalGetRequest(version.Current(), obj.Address())
					req.Body.ExtendedRange = tc.rng
					signGetRequest(t, req, signer)

					expected := *obj
					expected.SetPayload(obj.Payload()[tc.from:tc.to])
					assertGetStreamResponses(t, expected, collectGetResponses(t, srv, req), false)
					mtrc.reset()
				})
			}

			t.Run("cut payload in header", func(t *testing.T) {
				handlers.mockObject = obj.Marshal()

				handlers.mockHeaderLen = len(obj.CutPayload().Marshal())

				t.Run("no payload", func(t *testing.T) {
					assertGetOK(t, srv, mtrc, *obj, signer)
				})

				if pldLen == 0 {
					return
				}

				t.Run("no payload bytes", func(t *testing.T) {
					tagLen := 1 + protowire.SizeVarint(pldLen)
					for range tagLen {
						handlers.mockHeaderLen++
					}
					assertGetOK(t, srv, mtrc, *obj, signer)
				})

				t.Run("full payload", func(t *testing.T) {
					handlers.mockHeaderLen = len(handlers.mockObject)
					assertGetOK(t, srv, mtrc, *obj, signer)
				})

				handlers.mockHeaderLen = len(handlers.mockObject) - 1
				assertGetOK(t, srv, mtrc, *obj, signer)
			})

			handlers.mockObject = nil
		})
	}

	t.Run("invalid extended range", func(t *testing.T) {
		firstZero := uint64(0)
		firstFive := uint64(5)
		lastZero := uint64(0)
		lastFour := uint64(4)
		for _, tc := range []struct {
			name string
			body *protoobject.GetRequest_Body
		}{
			{name: "both range forms", body: &protoobject.GetRequest_Body{
				Range:         &protoobject.Range{Length: 1},
				ExtendedRange: &protoobject.ExtendedRange{FirstPos: &firstZero},
			}},
			{name: "empty", body: &protoobject.GetRequest_Body{ExtendedRange: new(protoobject.ExtendedRange)}},
			{name: "reversed bounds", body: &protoobject.GetRequest_Body{
				ExtendedRange: &protoobject.ExtendedRange{FirstPos: &firstFive, LastPos: &lastFour},
			}},
			{name: "zero suffix", body: &protoobject.GetRequest_Body{
				ExtendedRange: &protoobject.ExtendedRange{LastPos: &lastZero},
			}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tc.body.Address = anyAddr.ProtoMessage()
				req := &protoobject.GetRequest{
					Body: tc.body,
					MetaHeader: &protosession.RequestMetaHeader{
						Version: version.Current().ProtoMessage(),
						Ttl:     1,
					},
				}
				signGetRequest(t, req, signer)

				stream, err := callGet(t, srv, req)
				require.NoError(t, err)
				resp, err := stream.Recv()
				require.NoError(t, err)
				require.NotZero(t, resp.GetMetaHeader().GetStatus().GetCode())
			})
		}
	})

	t.Run("EC part", func(t *testing.T) {
		const anyRuleIdx = 3
		const anyPartIdx = 42

		handlerFSChain.ecRules = make([]iec.Rule, anyRuleIdx+1)
		handlerFSChain.ecRules[anyRuleIdx].DataPartNum = anyPartIdx/2 + 1
		handlerFSChain.ecRules[anyRuleIdx].ParityPartNum = anyPartIdx/2 + 1

		parentHdr := *object.New(cnr, signer.ID)
		require.NoError(t, parentHdr.SetVerificationFields(signer))

		part, err := iec.FormObjectForECPart(signer, parentHdr, testutil.RandByteSlice(4<<10), iec.PartInfo{
			RuleIndex: anyRuleIdx,
			Index:     anyPartIdx,
		}) // any part payload
		require.NoError(t, err)

		require.NoError(t, storage.Put(context.Background(), &part, nil))

		req := newUnsignedLocalGetRequest(version.Current(), parentHdr.Address())
		req.Body.EcPartId = &protoobject.ECPartID{
			RuleIndex: anyRuleIdx,
			PartIndex: new(uint32(anyPartIdx)),
		}
		signGetRequest(t, req, signer)

		assertGetRequest(t, srv, mtrc, req, part, true)

		handlerFSChain.ecRules = nil
	})

	t.Run("empty payload field", func(t *testing.T) {
		obj := object.New(cnr, signer.ID)
		obj.SetCreationEpoch(1)
		obj.SetPayloadSize(0)
		require.NoError(t, obj.SetVerificationFields(signer))

		canonBin := obj.Marshal()
		objBin := protowire.AppendTag(slices.Clone(canonBin), protoobject.FieldObjectPayload, protowire.BytesType)
		objBin = protowire.AppendVarint(objBin, 0)

		require.NoError(t, storage.Put(t.Context(), obj, objBin))

		sdkCli := newSDKClient(t, srv)

		check := func(t *testing.T) {
			t.Run("raw", func(t *testing.T) {
				assertGetOK(t, srv, mtrc, *obj, signer)
			})
			t.Run("sdk", func(t *testing.T) {
				assertSDKGetEmptyOK(t, sdkCli, *obj, signer, false)
			})
			t.Run("sdk payload only", func(t *testing.T) {
				assertSDKGetEmptyOK(t, sdkCli, *obj, signer, true)
			})
		}

		t.Run("stored", check)

		for _, tc := range []struct {
			name      string
			headerLen int
		}{
			{name: "cut before tag", headerLen: len(canonBin)},
			{name: "cut inside tag", headerLen: len(canonBin) + 1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				handlers.mockObject = objBin
				handlers.mockHeaderLen = tc.headerLen
				t.Cleanup(func() { handlers.mockObject = nil })
				check(t)
			})
		}
	})
}

func TestServer_Get_Remote(t *testing.T) {
	signer := usertest.User()
	cnr := cidtest.ID()
	var fsChain nopFSChain
	var mtrc metricsCollector
	var aclChecker nopACLChecker
	var reqInfoExt nopReqInfoExtractor

	const payloadLen = 100 << 10
	obj := object.New(cnr, signer.ID)
	obj.SetAttributes(
		object.NewAttribute("k1", "v1"),
		object.NewAttribute("k2", "v2"),
	)
	obj.SetPayloadSize(payloadLen)
	obj.SetPayload(testutil.RandByteSlice(payloadLen))
	require.NoError(t, obj.SetVerificationFields(signer))

	storage := newSimpleStorage(t, fsChain)

	require.NoError(t, storage.Put(context.Background(), obj, nil))

	keyStorage := util.NewKeyStorage(&signer.ECDSAPrivateKey, nil, nil)

	t.Run("REP forwarded", func(t *testing.T) {
		var handlerFSChain mockHandlerFSChain
		mockConns := newMockConnections()

		nodes := make([]netmap.NodeInfo, 2)
		for i := range nodes {
			nodes[i].SetPublicKey([]byte("pub_" + strconv.Itoa(i)))
			nodes[i].SetNetworkEndpoints("localhost:" + strconv.Itoa(9090+i)) // any
		}

		mockConns.setConn(nodes[0], emptyRemoteNode{})

		handlerFSChain.repRules = []uint{uint(len(nodes))}
		handlerFSChain.nodeLists = [][]netmap.NodeInfo{nodes}

		handler := getsvc.New(&handlerFSChain,
			getsvc.WithLocalStorageEngine(newSimpleStorage(t, fsChain)),
			getsvc.WithClientConstructor(mockConns),
			getsvc.WithKeyStorage(keyStorage),
		)
		handlers := getOnlyHandler{svc: handler}

		srv := New(handlers, fsChain, nil, nil, signer.ECDSAPrivateKey, &mtrc, aclChecker, reqInfoExt, nil, fixedFutureTimeProvider{}, zap.NewNop())

		newChunkedGetResponses := func(obj object.Object) []*protoobject.GetResponse {
			objMsg := obj.ProtoMessage()
			resps := []*protoobject.GetResponse{
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Init_{
							Init: &protoobject.GetResponse_Body_Init{
								ObjectId:  objMsg.ObjectId,
								Signature: objMsg.Signature,
								Header:    objMsg.Header,
							},
						},
					},
					MetaHeader:   nestMetaHeader(newBlankMetaHeader(), 5),
					VerifyHeader: newAnyVerificationHeader(),
				},
			}
			for chunk := range slices.Chunk(obj.Payload(), len(obj.Payload())/9) {
				resps = append(resps, &protoobject.GetResponse{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Chunk{
							Chunk: chunk,
						},
					},
					VerifyHeader: newAnyVerificationHeader(),
				})
			}
			return resps
		}

		t.Run("object", func(t *testing.T) {
			const payloadLen = 100 << 10
			obj := *object.New(cnr, signer.ID)
			require.NoError(t, obj.SetExpirationTime(time.Unix(1<<40, 0)))
			obj.SetAttributes(
				object.NewAttribute("k1", "v1"),
				object.NewAttribute("k2", "v2"),
			)
			obj.SetPayloadSize(payloadLen)
			obj.SetPayload(testutil.RandByteSlice(payloadLen))
			require.NoError(t, obj.SetVerificationFields(signer))

			req := newUnsignedLocalGetRequest(version.Current(), obj.Address())
			req.MetaHeader.Ttl = 2
			signGetRequest(t, req, signer)

			resps := newChunkedGetResponses(obj)

			mockConns.setConn(nodes[1], newFixedGetResponsesConn(t, resps))

			gotResps := collectGetResponses(t, srv, req)
			require.Equal(t, len(resps), len(gotResps))
			require.True(t, slices.EqualFunc(resps, gotResps, func(resp *protoobject.GetResponse, gotResp *protoobject.GetResponse) bool {
				return proto.Equal(resp, gotResp)
			}))

			t.Run("via container node", func(t *testing.T) {
				handlerFSChain.localPub = nodes[0].PublicKey()
				t.Cleanup(func() { handlerFSChain.localPub = nil })
				gotResps := collectGetResponses(t, srv, req)
				require.Equal(t, len(resps), len(gotResps))
				require.True(t, slices.EqualFunc(resps, gotResps, func(resp *protoobject.GetResponse, gotResp *protoobject.GetResponse) bool {
					return proto.Equal(resp, gotResp)
				}))
			})
		})

		t.Run("extended range", func(t *testing.T) {
			const payloadLen = 100 << 10
			obj := *object.New(cnr, signer.ID)
			obj.SetPayloadSize(payloadLen)
			obj.SetPayload(testutil.RandByteSlice(payloadLen))
			require.NoError(t, obj.SetVerificationFields(signer))

			first := uint64(payloadLen - 3)
			last := uint64(payloadLen + 10)
			req := newUnsignedLocalGetRequest(version.Current(), obj.Address())
			req.Body.ExtendedRange = &protoobject.ExtendedRange{FirstPos: &first, LastPos: &last}
			req.MetaHeader.Ttl = 2
			signGetRequest(t, req, signer)

			objMsg := obj.ProtoMessage()
			resps := []*protoobject.GetResponse{
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Init_{
							Init: &protoobject.GetResponse_Body_Init{
								ObjectId:  objMsg.ObjectId,
								Signature: objMsg.Signature,
								Header:    objMsg.Header,
							},
						},
					},
					MetaHeader:   nestMetaHeader(newBlankMetaHeader(), 5),
					VerifyHeader: newAnyVerificationHeader(),
				},
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Chunk{
							Chunk: obj.Payload()[first:],
						},
					},
					VerifyHeader: newAnyVerificationHeader(),
				},
			}

			mockConns.setConn(nodes[1], newCheckedGetResponsesConn(t, func(got *protoobject.GetRequest) error {
				if got.GetBody().GetRange() != nil {
					return errors.New("legacy range is set")
				}
				if !proto.Equal(req.Body.ExtendedRange, got.GetBody().GetExtendedRange()) {
					return fmt.Errorf("unexpected extended range: %v", got.GetBody().GetExtendedRange())
				}
				return nil
			}, resps))

			gotResps := collectGetResponses(t, srv, req)
			require.Equal(t, len(resps), len(gotResps))
			require.True(t, slices.EqualFunc(resps, gotResps, func(resp *protoobject.GetResponse, gotResp *protoobject.GetResponse) bool {
				return proto.Equal(resp, gotResp)
			}))
		})

		t.Run("split info", func(t *testing.T) {
			req := newUnsignedLocalGetRequest(version.Current(), obj.Address())
			req.Body.Raw = true
			req.MetaHeader.Ttl = 2
			signGetRequest(t, req, signer)

			metaHdr := newBlankMetaHeader()
			metaHdr = nestMetaHeader(metaHdr, 5)

			resps := []*protoobject.GetResponse{
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_SplitInfo{
							SplitInfo: newTestSplitInfo(),
						},
					},
					MetaHeader:   metaHdr,
					VerifyHeader: newAnyVerificationHeader(),
				},
			}

			mockConns.setConn(nodes[1], newFixedGetResponsesConn(t, resps))

			gotResps := collectGetResponses(t, srv, req)
			require.Equal(t, len(resps), len(gotResps))
			require.True(t, slices.EqualFunc(resps, gotResps, func(resp *protoobject.GetResponse, gotResp *protoobject.GetResponse) bool {
				return proto.Equal(resp, gotResp)
			}))
		})

		t.Run("empty chunk fallback", func(t *testing.T) {
			repSrv, repNodes, repConns := newREPContainerServer(t, signer.ECDSAPrivateKey, func(svc *getsvc.Service) Handlers {
				return getOnlyHandler{svc: svc}
			})

			emptyObj := *object.New(cnr, signer.ID)
			emptyObj.SetPayloadSize(0)
			require.NoError(t, emptyObj.SetVerificationFields(signer))
			objMsg := emptyObj.ProtoMessage()

			initResp := &protoobject.GetResponse{
				Body: &protoobject.GetResponse_Body{
					ObjectPart: &protoobject.GetResponse_Body_Init_{
						Init: &protoobject.GetResponse_Body_Init{
							ObjectId:  objMsg.ObjectId,
							Signature: objMsg.Signature,
							Header:    objMsg.Header,
						},
					},
				},
				MetaHeader:   newBlankMetaHeader(),
				VerifyHeader: newAnyVerificationHeader(),
			}

			var fallbackCalled bool
			repConns.setConn(repNodes[1], newFixedGetResponsesConn(t, []*protoobject.GetResponse{
				initResp,
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Chunk{},
					},
				},
			}))
			repConns.setConn(repNodes[2], newCheckedGetResponsesConn(t, func(*protoobject.GetRequest) error {
				fallbackCalled = true
				return nil
			}, []*protoobject.GetResponse{initResp}))

			req := newUnsignedLocalGetRequest(version.Current(), emptyObj.Address())
			req.MetaHeader.Ttl = 2
			signGetRequest(t, req, signer)

			gotResps := collectGetResponses(t, repSrv, req)
			require.True(t, fallbackCalled)
			require.Len(t, gotResps, 1)
			require.True(t, proto.Equal(initResp, gotResps[0]))
		})

		t.Run("node under maintenance", func(t *testing.T) {
			repSrv, repNodes, repConns := newREPContainerServer(t, signer.ECDSAPrivateKey, func(svc *getsvc.Service) Handlers {
				return getOnlyHandler{svc: svc}
			})

			maintResp := &protoobject.GetResponse{
				MetaHeader: &protosession.ResponseMetaHeader{
					Status: &status.Status{Code: status.NodeUnderMaintenance},
				},
			}
			repConns.setConn(repNodes[1], newFixedGetResponsesConn(t, []*protoobject.GetResponse{maintResp}))

			req := newUnsignedLocalGetRequest(version.Current(), obj.Address())
			req.MetaHeader.Ttl = 2
			signGetRequest(t, req, signer)

			objResps := newChunkedGetResponses(*obj)
			repConns.setConn(repNodes[2], newFixedGetResponsesConn(t, objResps))

			gotResps := collectGetResponses(t, repSrv, req)
			require.Equal(t, len(objResps), len(gotResps))
			require.True(t, slices.EqualFunc(objResps, gotResps, func(resp *protoobject.GetResponse, gotResp *protoobject.GetResponse) bool {
				return proto.Equal(resp, gotResp)
			}))

			t.Run("via outside node", func(t *testing.T) {
				handlerFSChain.repRules = []uint{1} // nodes[0] is asked first
				mockConns.setConn(nodes[0], newFixedGetResponsesConn(t, []*protoobject.GetResponse{maintResp}))
				mockConns.setConn(nodes[1], newFixedGetResponsesConn(t, objResps))
				t.Cleanup(func() {
					handlerFSChain.repRules = []uint{uint(len(nodes))}
					mockConns.setConn(nodes[0], emptyRemoteNode{})
				})

				gotResps := collectGetResponses(t, srv, req)
				require.Equal(t, len(objResps), len(gotResps))
				require.True(t, slices.EqualFunc(objResps, gotResps, func(resp *protoobject.GetResponse, gotResp *protoobject.GetResponse) bool {
					return proto.Equal(resp, gotResp)
				}))
			})
		})
	})

	t.Run("REP split object, node under maintenance", func(t *testing.T) {
		const childLen = 1 << 10
		parent := object.New(cnr, signer.ID)
		parent.SetPayloadSize(3 * childLen)
		parent.SetPayload(testutil.RandByteSlice(3 * childLen))
		require.NoError(t, parent.SetVerificationFields(signer))

		// three children with payload and an empty one
		children := make([]*object.Object, 4)
		measured := make([]object.MeasuredObject, len(children))
		for i, rem := 0, parent.Payload(); i < len(children); i++ {
			pld := rem[:min(childLen, len(rem))]
			rem = rem[len(pld):]
			children[i] = object.New(cnr, signer.ID)
			children[i].SetPayloadSize(uint64(len(pld)))
			children[i].SetPayload(pld)
			children[i].SetParentID(parent.GetID())
			if i > 0 {
				children[i].SetFirstID(children[0].GetID())
				children[i].SetPreviousID(children[i-1].GetID())
			}
			if i == len(children)-1 {
				children[i].SetParent(parent.CutPayload())
			}
			require.NoError(t, children[i].SetVerificationFields(signer))
			measured[i].SetObjectID(children[i].GetID())
			measured[i].SetObjectSize(uint32(len(pld)))
		}

		var link object.Link
		link.SetObjects(measured)
		linkObj := object.New(cnr, signer.ID)
		linkObj.WriteLink(link)
		linkObj.SetPayloadSize(uint64(len(linkObj.Payload())))
		linkObj.SetFirstID(children[0].GetID())
		linkObj.SetParent(parent.CutPayload())
		require.NoError(t, linkObj.SetVerificationFields(signer))

		nodes := testutil.Nodes(3)

		newSrv := func(nodeIdx int, fsChain FSChain, conns *mockConnections, objs ...*object.Object) *Server {
			storage := newSimpleStorage(t, fsChain)
			for i := range objs {
				require.NoError(t, storage.Put(context.Background(), objs[i], nil))
			}

			handler := getsvc.New(&mockHandlerFSChain{
				repRules:  []uint{uint(len(nodes))},
				nodeLists: [][]netmap.NodeInfo{nodes},
				localPub:  nodes[nodeIdx].PublicKey(),
			},
				getsvc.WithLocalStorageEngine(storage),
				getsvc.WithClientConstructor(conns),
				getsvc.WithKeyStorage(keyStorage),
				getsvc.WithMaxObjectSizeSource(mockedMaxObjectSize{}),
			)

			return New(getOnlyHandler{svc: handler}, fsChain, nil, nil, signer.ECDSAPrivateKey, &mtrc, aclChecker, reqInfoExt, nil, fixedFutureTimeProvider{}, zap.NewNop())
		}

		// the 1st node has the link only, the 2nd one is under maintenance, the 3rd
		// one has the children
		conns := newMockConnections()
		conns.setConn(nodes[1], sdkConn{c: newSDKClient(t, newSrv(1, maintenanceFSChain{}, newMockConnections()))})
		conns.setConn(nodes[2], sdkConn{c: newSDKClient(t, newSrv(2, fsChain, newMockConnections(), children...))})
		srv := newSrv(0, fsChain, conns, linkObj)

		for _, payloadOnly := range []bool{false, true} {
			t.Run("payload only="+strconv.FormatBool(payloadOnly), func(t *testing.T) {
				req := newUnsignedLocalGetRequest(version.Current(), parent.Address())
				req.MetaHeader.Ttl = 2
				req.Body.PayloadOnly = payloadOnly
				signGetRequest(t, req, signer)

				var payload []byte
				for _, resp := range collectGetResponses(t, srv, req) {
					require.Zero(t, resp.GetMetaHeader().GetStatus().GetCode(), resp.GetMetaHeader().GetStatus().GetMessage())
					payload = append(payload, resp.GetBody().GetChunk()...)
				}
				require.Equal(t, parent.Payload(), payload)
			})
		}
	})

	newECServer := func(t *testing.T, dataParts, parityParts uint8, keyPrefix string, basePort int) (*Server, []netmap.NodeInfo, *mockConnections) {
		t.Helper()

		nodes := make([]netmap.NodeInfo, int(dataParts+parityParts))
		for i := range nodes {
			nodes[i].SetPublicKey([]byte(keyPrefix + strconv.Itoa(i)))
			nodes[i].SetNetworkEndpoints("localhost:" + strconv.Itoa(basePort+i))
		}

		mockConns := newMockConnections()
		localIdx := len(nodes) - 1
		mockConns.setConn(nodes[localIdx], emptyRemoteNode{})

		handlerFSChain := mockHandlerFSChain{
			ecRules:   []iec.Rule{{DataPartNum: dataParts, ParityPartNum: parityParts}},
			nodeLists: [][]netmap.NodeInfo{nodes},
			localPub:  nodes[localIdx].PublicKey(),
		}
		handler := getsvc.New(&handlerFSChain,
			getsvc.WithLocalStorageEngine(newSimpleStorage(t, fsChain)),
			getsvc.WithClientConstructor(mockConns),
			getsvc.WithKeyStorage(keyStorage),
		)

		var ecReqInfoExt mockReqInfoExtractor
		var ecPolicy netmap.PlacementPolicy
		ecPolicy.SetECRules([]netmap.ECRule{netmap.NewECRule(uint32(dataParts), uint32(parityParts))})
		ecReqInfoExt.getRequestInfo.Container.SetPlacementPolicy(ecPolicy)

		srv := New(getOnlyHandler{svc: handler}, fsChain, nil, nil, signer.ECDSAPrivateKey, &mtrc, aclChecker, ecReqInfoExt, nil, fixedFutureTimeProvider{}, zap.NewNop())
		return srv, nodes, mockConns
	}

	t.Run("EC remote empty chunk", func(t *testing.T) {
		t.Run("first part", func(t *testing.T) {
			srv, nodes, mockConns := newECServer(t, 1, 1, "ec_pub_", 9190)

			emptyObj := *object.New(cnr, signer.ID)
			emptyObj.SetPayloadSize(0)
			require.NoError(t, emptyObj.SetVerificationFields(signer))

			part, err := iec.FormObjectForECPart(signer, emptyObj, nil, iec.PartInfo{RuleIndex: 0, Index: 0})
			require.NoError(t, err)
			partMsg := part.ProtoMessage()

			mockConns.setConn(nodes[0], newFixedGetResponsesConn(t, []*protoobject.GetResponse{
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Init_{
							Init: &protoobject.GetResponse_Body_Init{
								ObjectId:  partMsg.ObjectId,
								Signature: partMsg.Signature,
								Header:    partMsg.Header,
							},
						},
					},
					MetaHeader:   newBlankMetaHeader(),
					VerifyHeader: newAnyVerificationHeader(),
				},
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Chunk{},
					},
				},
			}))

			req := newUnsignedLocalGetRequest(version.Current(), emptyObj.Address())
			req.MetaHeader.Ttl = 2
			signGetRequest(t, req, signer)

			resps := collectGetResponses(t, srv, req)
			require.Len(t, resps, 2)
			require.NotNil(t, resps[0].GetBody().GetInit())
			require.Nil(t, resps[1].Body)
			require.NotZero(t, resps[1].GetMetaHeader().GetStatus().GetCode())
			require.Contains(t, resps[1].GetMetaHeader().GetStatus().GetMessage(), "empty data chunk")
		})

		t.Run("range part", func(t *testing.T) {
			srv, nodes, mockConns := newECServer(t, 2, 1, "ec_rng_pub_", 9390)

			ecObj := *object.New(cnr, signer.ID)
			ecObj.SetPayload([]byte("part0part1"))
			ecObj.SetPayloadSize(uint64(len(ecObj.Payload())))
			require.NoError(t, ecObj.SetVerificationFields(signer))

			part0, err := iec.FormObjectForECPart(signer, ecObj, []byte("part0"), iec.PartInfo{RuleIndex: 0, Index: 0})
			require.NoError(t, err)
			part0Msg := part0.ProtoMessage()

			mockConns.setConn(nodes[0], newFixedGetResponsesConn(t, []*protoobject.GetResponse{
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Init_{
							Init: &protoobject.GetResponse_Body_Init{
								ObjectId:  part0Msg.ObjectId,
								Signature: part0Msg.Signature,
								Header:    part0Msg.Header,
							},
						},
					},
					MetaHeader:   newBlankMetaHeader(),
					VerifyHeader: newAnyVerificationHeader(),
				},
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Chunk{Chunk: part0.Payload()},
					},
				},
			}))
			mockConns.setConn(nodes[1], newFixedGetResponsesConn(t, []*protoobject.GetResponse{
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Chunk{},
					},
				},
			}))

			req := newUnsignedLocalGetRequest(version.Current(), ecObj.Address())
			req.MetaHeader.Ttl = 2
			signGetRequest(t, req, signer)

			resps := collectGetResponses(t, srv, req)
			require.Len(t, resps, 3)
			require.NotNil(t, resps[0].GetBody().GetInit())
			require.Equal(t, part0.Payload(), resps[1].GetBody().GetChunk())
			require.Nil(t, resps[2].Body)
			require.NotZero(t, resps[2].GetMetaHeader().GetStatus().GetCode())
			require.Contains(t, resps[2].GetMetaHeader().GetStatus().GetMessage(), "empty data chunk")
		})
	})

	t.Run("EC remote node under maintenance", func(t *testing.T) {
		maintResp := &protoobject.GetResponse{
			MetaHeader: &protosession.ResponseMetaHeader{
				Status: &status.Status{Code: status.NodeUnderMaintenance},
			},
		}

		ecObj := *object.New(cnr, signer.ID)
		ecObj.SetPayload([]byte("part0part1"))
		ecObj.SetPayloadSize(uint64(len(ecObj.Payload())))
		require.NoError(t, ecObj.SetVerificationFields(signer))

		req := newUnsignedLocalGetRequest(version.Current(), ecObj.Address())
		req.MetaHeader.Ttl = 2
		signGetRequest(t, req, signer)

		newPartResponses := func(t testing.TB, payload []byte) []*protoobject.GetResponse {
			t.Helper()

			part, err := iec.FormObjectForECPart(signer, ecObj, payload, iec.PartInfo{RuleIndex: 0, Index: 0})
			require.NoError(t, err)
			partMsg := part.ProtoMessage()

			return []*protoobject.GetResponse{
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Init_{
							Init: &protoobject.GetResponse_Body_Init{
								ObjectId:  partMsg.ObjectId,
								Signature: partMsg.Signature,
								Header:    partMsg.Header,
							},
						},
					},
					MetaHeader:   newBlankMetaHeader(),
					VerifyHeader: newAnyVerificationHeader(),
				},
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Chunk{Chunk: payload},
					},
				},
			}
		}

		t.Run("first part", func(t *testing.T) {
			srv, nodes, mockConns := newECServer(t, 1, 2, "ec_mnt_pub_", 9490)

			// nodes[1] follows nodes[0] in the sequence of the part
			mockConns.setConn(nodes[0], newFixedGetResponsesConn(t, []*protoobject.GetResponse{maintResp}))
			mockConns.setConn(nodes[1], newFixedGetResponsesConn(t, newPartResponses(t, ecObj.Payload())))

			resps := collectGetResponses(t, srv, req)
			require.Len(t, resps, 2)
			require.NotNil(t, resps[0].GetBody().GetInit())
			require.Equal(t, ecObj.Payload(), resps[1].GetBody().GetChunk())
		})

		t.Run("range part", func(t *testing.T) {
			srv, nodes, mockConns := newECServer(t, 2, 2, "ec_mnt_rng_pub_", 9590)

			// nodes[2] follows nodes[1] in the sequence of the 2nd part
			mockConns.setConn(nodes[0], newFixedGetResponsesConn(t, newPartResponses(t, []byte("part0"))))
			mockConns.setConn(nodes[1], newFixedGetResponsesConn(t, []*protoobject.GetResponse{maintResp}))
			mockConns.setConn(nodes[2], newFixedGetResponsesConn(t, []*protoobject.GetResponse{
				{
					Body: &protoobject.GetResponse_Body{
						ObjectPart: &protoobject.GetResponse_Body_Chunk{Chunk: []byte("part1")},
					},
				},
			}))

			resps := collectGetResponses(t, srv, req)
			require.Len(t, resps, 3)
			require.NotNil(t, resps[0].GetBody().GetInit())
			require.Equal(t, []byte("part0"), resps[1].GetBody().GetChunk())
			require.Equal(t, []byte("part1"), resps[2].GetBody().GetChunk())
		})
	})

	t.Run("EC transport", func(t *testing.T) {
		rule := iec.Rule{DataPartNum: 4, ParityPartNum: 2}
		nodes := make([]netmap.NodeInfo, rule.DataPartNum+rule.ParityPartNum)
		for i := range nodes {
			nodes[i].SetPublicKey([]byte("ec_pub_" + strconv.Itoa(i)))
			nodes[i].SetNetworkEndpoints("localhost:" + strconv.Itoa(9100+i))
		}

		newECPartConn := func(t *testing.T, partObj object.Object) clientcore.MultiAddressClient {
			t.Helper()
			partMsg := partObj.ProtoMessage()
			return newRawServiceOnlyConn(t, &grpc.ServiceDesc{
				ServiceName: protoobject.ObjectService_ServiceDesc.ServiceName,
				Streams: []grpc.StreamDesc{
					{
						StreamName: "Get",
						Handler: func(_ any, stream grpc.ServerStream) error {
							var req protoobject.GetRequest
							if err := stream.RecvMsg(&req); err != nil {
								return err
							}
							if rng := req.GetBody().GetRange(); rng != nil {
								off := rng.GetOffset()
								ln := rng.GetLength()
								pld := partObj.Payload()
								if ln == 0 {
									pld = pld[off:]
								} else {
									pld = pld[off : off+ln]
								}
								return stream.SendMsg(&protoobject.GetResponse{
									Body: &protoobject.GetResponse_Body{
										ObjectPart: &protoobject.GetResponse_Body_Chunk{
											Chunk: pld,
										},
									},
								})
							}
							if req.GetBody().GetPayloadOnly() {
								return stream.SendMsg(&protoobject.GetResponse{
									Body: &protoobject.GetResponse_Body{
										ObjectPart: &protoobject.GetResponse_Body_Chunk{
											Chunk: partObj.Payload(),
										},
									},
								})
							}
							if err := stream.SendMsg(&protoobject.GetResponse{
								Body: &protoobject.GetResponse_Body{
									ObjectPart: &protoobject.GetResponse_Body_Init_{
										Init: &protoobject.GetResponse_Body_Init{
											ObjectId:  partMsg.ObjectId,
											Signature: partMsg.Signature,
											Header:    partMsg.Header,
										},
									},
								},
							}); err != nil {
								return err
							}
							if len(partObj.Payload()) > 0 {
								return stream.SendMsg(&protoobject.GetResponse{
									Body: &protoobject.GetResponse_Body{
										ObjectPart: &protoobject.GetResponse_Body_Chunk{
											Chunk: partObj.Payload(),
										},
									},
								})
							}
							return nil
						},
					},
				},
			})
		}

		assertECGet := func(t *testing.T, payload []byte, localPart0 bool) {
			t.Helper()

			parentObj := *object.New(cnr, signer.ID)
			parentObj.SetPayloadSize(uint64(len(payload)))
			parentObj.SetPayload(payload)
			require.NoError(t, parentObj.SetVerificationFields(signer))

			parts, _, err := iec.Encode(rule, payload)
			require.NoError(t, err)

			ecStorage := newSimpleStorage(t, fsChain)
			mockConns := newMockConnections()
			for i := range parts {
				partObj, err := iec.FormObjectForECPart(signer, *parentObj.CutPayload(), parts[i], iec.PartInfo{Index: i})
				require.NoError(t, err)
				if localPart0 && i == 0 {
					require.NoError(t, ecStorage.Put(context.Background(), &partObj, nil))
				} else {
					mockConns.setConn(nodes[i], newECPartConn(t, partObj))
				}
			}

			var handlerFSChain mockHandlerFSChain
			handlerFSChain.ecRules = []iec.Rule{rule}
			handlerFSChain.nodeLists = [][]netmap.NodeInfo{nodes}
			if localPart0 {
				handlerFSChain.localPub = nodes[0].PublicKey()
			} else {
				handlerFSChain.localPub = nodes[len(nodes)-1].PublicKey()
			}

			handler := getsvc.New(&handlerFSChain,
				getsvc.WithLocalStorageEngine(ecStorage),
				getsvc.WithClientConstructor(mockConns),
				getsvc.WithKeyStorage(keyStorage),
			)
			srv := New(getOnlyHandler{svc: handler}, fsChain, nil, nil, signer.ECDSAPrivateKey, &mtrc, aclChecker, reqInfoExt, nil, fixedFutureTimeProvider{}, zap.NewNop())

			req := newUnsignedLocalGetRequest(version.Current(), parentObj.Address())
			req.MetaHeader.Ttl = 2
			signGetRequest(t, req, signer)

			resps := collectGetResponses(t, srv, req)
			require.NotEmpty(t, resps)

			in := resps[0].GetBody().GetInit()
			require.NotNil(t, in)
			var restoredHdr object.Object
			require.NoError(t, restoredHdr.FromProtoMessage(&protoobject.Object{
				ObjectId:  in.ObjectId,
				Signature: in.Signature,
				Header:    in.Header,
			}))
			require.Equal(t, *parentObj.CutPayload(), restoredHdr)

			var gotPayload []byte
			for _, resp := range resps[1:] {
				gotPayload = append(gotPayload, resp.GetBody().GetChunk()...)
			}
			require.Equal(t, payload, gotPayload)
		}

		t.Run("remote small padded payload", func(t *testing.T) {
			assertECGet(t, []byte{1, 2, 3, 4, 5}, false)
		})

		t.Run("remote empty payload", func(t *testing.T) {
			assertECGet(t, nil, false)
		})

		t.Run("local part#0 and remote parts", func(t *testing.T) {
			assertECGet(t, []byte{1, 2, 3, 4, 5}, true)
		})

		t.Run("remote invalid part payload length", func(t *testing.T) {
			payload := []byte{1, 2, 3, 4, 5}
			parentObj := *object.New(cnr, signer.ID)
			parentObj.SetPayloadSize(uint64(len(payload)))
			parentObj.SetPayload(payload)
			require.NoError(t, parentObj.SetVerificationFields(signer))

			// Corrupt part#0 payload length: 1 byte instead of ceil(5/4) = 2.
			badPart, err := iec.FormObjectForECPart(signer, *parentObj.CutPayload(), []byte{1}, iec.PartInfo{Index: 0})
			require.NoError(t, err)

			mockConns := newMockConnections()
			mockConns.setConn(nodes[0], newECPartConn(t, badPart))

			var handlerFSChain mockHandlerFSChain
			handlerFSChain.ecRules = []iec.Rule{rule}
			handlerFSChain.nodeLists = [][]netmap.NodeInfo{nodes}
			handlerFSChain.localPub = nodes[len(nodes)-1].PublicKey()

			handler := getsvc.New(&handlerFSChain,
				getsvc.WithLocalStorageEngine(newSimpleStorage(t, fsChain)),
				getsvc.WithClientConstructor(mockConns),
				getsvc.WithKeyStorage(keyStorage),
			)
			srv := New(getOnlyHandler{svc: handler}, fsChain, nil, nil, signer.ECDSAPrivateKey, &mtrc, aclChecker, reqInfoExt, nil, fixedFutureTimeProvider{}, zap.NewNop())

			req := newUnsignedLocalGetRequest(version.Current(), parentObj.Address())
			req.MetaHeader.Ttl = 2
			signGetRequest(t, req, signer)

			stream, err := callGet(t, srv, req)
			require.NoError(t, err)
			resp, err := stream.Recv()
			require.NoError(t, err)
			require.Nil(t, resp.GetBody().GetInit())
			require.NotZero(t, resp.GetMetaHeader().GetStatus().GetCode())
			require.Contains(t, resp.GetMetaHeader().GetStatus().GetMessage(), "invalid part payload length")
		})
	})
}

type ecEACLTable struct{ table eacl.Table }

func (s ecEACLTable) GetEACL(cid.ID) (eacl.Table, error) { return s.table, nil }

type ecEACLHeaderSource struct{ first *object.Object }

func (s ecEACLHeaderSource) Head(_ context.Context, addr oid.Address) (*object.Object, error) {
	if s.first == nil || addr != s.first.Address() {
		return nil, errors.New("unexpected extra HEAD")
	}
	return s.first, nil
}

type ecEACLChecker struct {
	*aclsvc.Checker
	rechecks int
	deferred bool
}

func (c *ecEACLChecker) CheckEACL(ctx context.Context, msg any, cnr cid.ID, obj oid.ID, info aclv2.RequestInfo) error {
	_, binary := msg.([]byte)
	if binary {
		c.rechecks++
	}
	err := c.Checker.CheckEACL(ctx, msg, cnr, obj, info)
	if !binary && errors.Is(err, aclv2.ErrNotMatched) {
		c.deferred = true
	}
	return err
}

func TestServer_Get_ECEACL(t *testing.T) {
	owner, client := usertest.User(), usertest.User()
	for _, remote := range []bool{false, true} {
		t.Run(fmt.Sprintf("remote=%t", remote), func(t *testing.T) {
			for _, tc := range []struct {
				name       string
				filter     eacl.Filter
				deny       bool
				immediate  bool
				whitelist  bool
				middle     bool
				attributes []object.Attribute
			}{
				{name: "attribute deny", filter: eacl.NewObjectPropertyFilter("classified", eacl.MatchStringEqual, "secret"), deny: true},
				{name: "attribute mismatch", filter: eacl.NewObjectPropertyFilter("classified", eacl.MatchStringEqual, "public")},
				{name: "owner deny", filter: eacl.NewFilterObjectOwnerEquals(owner.ID), deny: true},
				{name: "owner mismatch", filter: eacl.NewFilterObjectOwnerEquals(client.ID)},
				{name: "no recheck", immediate: true},
				{name: "forged owner whitelist", filter: eacl.NewFilterObjectOwnerEquals(client.ID), whitelist: true, deny: true,
					attributes: []object.Attribute{object.NewAttribute(eacl.FilterObjectOwnerID, client.ID.String())}},
				{name: "real owner whitelist", filter: eacl.NewFilterObjectOwnerEquals(owner.ID), whitelist: true,
					attributes: []object.Attribute{object.NewAttribute(eacl.FilterObjectOwnerID, client.ID.String())}},
				{name: "forged payload size whitelist", filter: eacl.NewObjectPropertyFilter(eacl.FilterObjectPayloadSize, eacl.MatchNumLE, "1"), whitelist: true, deny: true,
					attributes: []object.Attribute{object.NewAttribute(eacl.FilterObjectPayloadSize, "1")}},
				{name: "unknown system property", filter: eacl.NewObjectPropertyFilter("$Object:foo", eacl.MatchNotPresent, ""), whitelist: true,
					attributes: []object.Attribute{object.NewAttribute("$Object:foo", "forged")}},
				{name: "split middle part attribute deny", filter: eacl.NewObjectPropertyFilter("classified", eacl.MatchStringEqual, "secret"), middle: true, deny: true},
				{name: "split middle part attribute mismatch", filter: eacl.NewObjectPropertyFilter("classified", eacl.MatchStringEqual, "public"), middle: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					cnr := cidtest.ID()
					obj := object.New(cnr, owner.ID)
					attrs := []object.Attribute{object.NewAttribute("classified", "secret")}
					var hdrSrc ecEACLHeaderSource
					if tc.middle {
						parent := object.New(cnr, owner.ID)
						parent.SetAttributes(attrs...)
						hdrSrc.first = object.New(cnr, owner.ID)
						hdrSrc.first.SetParent(parent)
						require.NoError(t, hdrSrc.first.SetVerificationFields(owner))
						obj.SetFirstID(hdrSrc.first.GetID())
						attrs = nil
					}
					obj.SetAttributes(append(attrs, tc.attributes...)...)
					obj.SetPayload([]byte("EC object payload"))
					obj.SetPayloadSize(uint64(len(obj.Payload())))
					require.NoError(t, obj.SetVerificationFields(owner))
					part, err := iec.FormObjectForECPart(owner, *obj, obj.Payload(), iec.PartInfo{RuleIndex: 0, Index: 0})
					require.NoError(t, err)
					var fsChain nopFSChain
					storage := newSimpleStorage(t, fsChain)
					checkerStorage := storage
					if !remote {
						require.NoError(t, storage.Put(t.Context(), &part, nil))
						// Force a deferred initial check while the actual GET can read locally.
						checkerStorage = newSimpleStorage(t, fsChain)
					}
					nodes := make([]netmap.NodeInfo, 2)
					for i := range nodes {
						nodes[i].SetPublicKey([]byte{byte(i + 1)})
						nodes[i].SetNetworkEndpoints(fmt.Sprintf("localhost:%d", 9090+i))
					}
					chain := &mockHandlerFSChain{ecRules: []iec.Rule{{DataPartNum: 1, ParityPartNum: 1}}, nodeLists: [][]netmap.NodeInfo{nodes}, localPub: nodes[0].PublicKey()}
					conns := newMockConnections()
					conns.setConn(nodes[1], emptyRemoteNode{})
					if remote {
						chain.localPub = nodes[1].PublicKey()
						msg := part.ProtoMessage()
						conns.setConn(nodes[0], newFixedGetResponsesConn(t, []*protoobject.GetResponse{
							{Body: &protoobject.GetResponse_Body{ObjectPart: &protoobject.GetResponse_Body_Init_{Init: &protoobject.GetResponse_Body_Init{
								ObjectId: msg.ObjectId, Signature: msg.Signature, Header: msg.Header,
							}}}, MetaHeader: newBlankMetaHeader(), VerifyHeader: newAnyVerificationHeader()},
							{Body: &protoobject.GetResponse_Body{ObjectPart: &protoobject.GetResponse_Body_Chunk{Chunk: part.Payload()}}},
						}))
					}
					record := eacl.ConstructRecord(eacl.ActionDeny, eacl.OperationGet, []eacl.Target{eacl.NewTargetByRole(eacl.RoleOthers)}, tc.filter)
					if tc.immediate {
						record = eacl.ConstructRecord(eacl.ActionAllow, eacl.OperationGet, []eacl.Target{eacl.NewTargetByRole(eacl.RoleOthers)})
					}
					records := []eacl.Record{record}
					if tc.whitelist {
						targets := []eacl.Target{eacl.NewTargetByRole(eacl.RoleOthers)}
						records = []eacl.Record{
							eacl.ConstructRecord(eacl.ActionAllow, eacl.OperationGet, targets, tc.filter),
							eacl.ConstructRecord(eacl.ActionDeny, eacl.OperationGet, targets),
						}
					}
					checker := &ecEACLChecker{Checker: aclsvc.NewChecker(new(aclsvc.CheckerPrm).
						SetLocalStorage(checkerStorage).SetValidator(eacl.NewValidator()).
						SetEACLSource(ecEACLTable{eacl.ConstructTable(records)}).SetHeaderSource(hdrSrc))}
					req := newUnsignedLocalGetRequest(version.Current(), obj.Address())
					req.MetaHeader.Ttl = 2
					signGetRequest(t, req, client)
					var extractor mockReqInfoExtractor
					extractor.getRequestInfo = aclv2.RequestInfo{Operation: acl.OpObjectGet, RequestRole: acl.RoleOthers, SrcRequest: req}
					extractor.getRequestInfo.Container.SetBasicACL(acl.PublicRWExtended)
					var policy netmap.PlacementPolicy
					policy.SetECRules([]netmap.ECRule{netmap.NewECRule(1, 1)})
					extractor.getRequestInfo.Container.SetPlacementPolicy(policy)
					handler := getsvc.New(chain, getsvc.WithLocalStorageEngine(storage), getsvc.WithClientConstructor(conns),
						getsvc.WithKeyStorage(util.NewKeyStorage(&client.ECDSAPrivateKey, nil, nil)))
					srv := New(getOnlyHandler{svc: handler}, fsChain, nil, nil, client.ECDSAPrivateKey,
						nopMetrics{}, checker, extractor, nil, fixedFutureTimeProvider{}, zap.NewNop())
					resps := collectGetResponses(t, srv, req)
					if tc.deny {
						require.Len(t, resps, 1, "no header or payload may precede an eACL denial")
						require.EqualValues(t, status.ObjectAccessDenied, resps[0].GetMetaHeader().GetStatus().GetCode())
						require.Nil(t, resps[0].Body)
					} else {
						require.NotEmpty(t, resps)
						require.True(t, proto.Equal(obj.ProtoMessage().Header, resps[0].GetBody().GetInit().GetHeader()))
						var payload []byte
						for _, resp := range resps {
							require.Zero(t, resp.GetMetaHeader().GetStatus().GetCode())
							payload = append(payload, resp.GetBody().GetChunk()...)
						}
						require.Equal(t, obj.Payload(), payload)
					}
					require.Equal(t, !tc.immediate, checker.deferred)
					if tc.immediate {
						require.Zero(t, checker.rechecks)
					} else {
						require.Equal(t, 1, checker.rechecks)
					}
				})
			}
		})
	}
}

type getOnlyHandler struct {
	noCallObjectService
	svc *getsvc.Service

	mockObject    []byte
	mockHeaderLen int
}

func (x getOnlyHandler) Get(ctx context.Context, prm getsvc.Prm) error {
	if hdrBuf, submitStreamFn := prm.GetBuffer(); hdrBuf != nil && x.mockObject != nil {
		hdrLen := min(x.mockHeaderLen, len(hdrBuf))
		copy(hdrBuf, x.mockObject[:hdrLen])
		submitStreamFn(hdrLen, io.NopCloser(bytes.NewReader(x.mockObject[hdrLen:])))
		return nil
	}

	return x.svc.Get(ctx, prm)
}

func newLocalGetRequest(t *testing.T, ver version.Version, addr oid.Address, signer neofscrypto.Signer) *protoobject.GetRequest {
	req := newUnsignedLocalGetRequest(ver, addr)
	signGetRequest(t, req, signer)
	return req
}

func newUnsignedLocalGetRequest(ver version.Version, addr oid.Address) *protoobject.GetRequest {
	return &protoobject.GetRequest{
		Body: &protoobject.GetRequest_Body{
			Address: addr.ProtoMessage(),
		},
		MetaHeader: &protosession.RequestMetaHeader{
			Version:        ver.ProtoMessage(),
			Ttl:            1,
			ValidUntilTime: uint64(time.Now().Add(5 * time.Minute).UTC().Unix()),
		},
	}
}

func signGetRequest(t *testing.T, req *protoobject.GetRequest, signer neofscrypto.Signer) {
	var err error
	req.VerifyHeader, err = neofscrypto.SignRequest(signer, req, magicNumber, protoobject.ObjectService_Get_FullMethodName, nil)
	require.NoError(t, err)
}

func callGet(t *testing.T, srv *Server, req *protoobject.GetRequest) (grpc.ServerStreamingClient[protoobject.GetResponse], error) {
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

	return protoobject.NewObjectServiceClient(c).Get(context.Background(), req)
}

type stubNetmapServer struct {
	protonetmap.UnimplementedNetmapServiceServer
}

func (stubNetmapServer) LocalNodeInfo(context.Context, *protonetmap.LocalNodeInfoRequest) (*protonetmap.LocalNodeInfoResponse, error) {
	var ni netmap.NodeInfo
	ni.SetPublicKey(make([]byte, 33))
	ni.SetNetworkEndpoints("localhost:8080")
	return &protonetmap.LocalNodeInfoResponse{
		Body: &protonetmap.LocalNodeInfoResponse_Body{
			Version:  version.Current().ProtoMessage(),
			NodeInfo: ni.ProtoMessage(),
		},
	}, nil
}

func (stubNetmapServer) NetworkInfo(context.Context, *protonetmap.NetworkInfoRequest) (*protonetmap.NetworkInfoResponse, error) {
	var ni netmap.NetworkInfo
	ni.SetMagicNumber(magicNumber)
	ni.SetMaxObjectSize(1)
	return &protonetmap.NetworkInfoResponse{
		Body: &protonetmap.NetworkInfoResponse_Body{
			NetworkInfo: ni.ProtoMessage(),
		},
	}, nil
}

func newSDKClient(t testing.TB, srv *Server) *sdkclient.Client {
	t.Helper()

	lis := bufconn.Listen(32 << 10)
	grpcSrv := grpc.NewServer(
		grpc.ForceServerCodecV2(iprotobuf.BufferedCodec{}),
	)
	t.Cleanup(grpcSrv.Stop)

	protoobject.RegisterObjectServiceServer(grpcSrv, srv)
	protonetmap.RegisterNetmapServiceServer(grpcSrv, stubNetmapServer{})

	go func() { _ = grpcSrv.Serve(lis) }()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	c, err := sdkclient.NewGRPC(t.Context(), conn, nil, 0)
	require.NoError(t, err)

	return c
}

// sdkConn serves requests which the node makes through the API client.
type sdkConn struct {
	unimplementedConn
	c *sdkclient.Client
}

func (x sdkConn) ObjectGetInit(ctx context.Context, cnr cid.ID, id oid.ID, signer user.Signer, prm sdkclient.PrmObjectGet) (object.Object, *sdkclient.PayloadReader, error) {
	return x.c.ObjectGetInit(ctx, cnr, id, signer, prm)
}

func assertSDKGetEmptyOK(t testing.TB, c *sdkclient.Client, obj object.Object, signer user.Signer, payloadOnly bool) {
	t.Helper()

	var prm sdkclient.PrmObjectGet
	prm.MarkLocal()
	if payloadOnly {
		prm.MarkPayloadOnly()
	}

	hdr, rdr, err := c.ObjectGetInit(t.Context(), obj.GetContainerID(), obj.GetID(), signer, prm)
	require.NoError(t, err)
	if !payloadOnly {
		require.Equal(t, *obj.CutPayload(), hdr)
	}

	pld, err := io.ReadAll(rdr)
	require.NoError(t, err)
	require.Empty(t, pld)
	require.NoError(t, rdr.Close())
}

func assertGetOK(t *testing.T, srv *Server, mtrc *metricsCollector, obj object.Object, signer neofscrypto.Signer) {
	resps := assertGetOKVersioned(t, srv, mtrc, obj, signer, version.Current())
	require.False(t, slices.ContainsFunc(resps, func(resp *protoobject.GetResponse) bool { return resp.VerifyHeader != nil }))
}

func assertGetOKVersioned(t *testing.T, srv *Server, mtrc *metricsCollector, obj object.Object, signer neofscrypto.Signer, ver version.Version) []*protoobject.GetResponse {
	req := newLocalGetRequest(t, ver, obj.Address(), signer)
	return assertGetRequest(t, srv, mtrc, req, obj, false)
}

func assertGetRequest(t *testing.T, srv *Server, mtrc *metricsCollector, req *protoobject.GetRequest, obj object.Object, unsignedObject bool) []*protoobject.GetResponse {
	resps := collectGetResponses(t, srv, req)

	assertGetStreamResponses(t, obj, resps, unsignedObject)

	require.EqualValues(t, obj.PayloadSize(), mtrc.getPayloadLen())
	mtrc.reset()

	return resps
}

func collectGetResponses(t *testing.T, srv *Server, req *protoobject.GetRequest) []*protoobject.GetResponse {
	stream, err := callGet(t, srv, req)
	require.NoError(t, err)

	var resps []*protoobject.GetResponse
	for {
		resp, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			require.NoError(t, err)
		}

		resps = append(resps, resp)
	}

	return resps
}

func assertGetStreamResponses(t *testing.T, obj object.Object, resps []*protoobject.GetResponse, unsignedObject bool) {
	require.NotEmpty(t, resps)

	headResp := resps[0]
	require.NotNil(t, headResp)
	require.Nil(t, headResp.MetaHeader)
	require.NotNil(t, headResp.Body)
	require.IsType(t, (*protoobject.GetResponse_Body_Init_)(nil), headResp.Body.ObjectPart)
	in := headResp.Body.ObjectPart.(*protoobject.GetResponse_Body_Init_)
	require.NotNil(t, in)
	require.NotNil(t, in.Init)
	require.NotNil(t, in.Init.ObjectId)
	if unsignedObject {
		require.Nil(t, in.Init.Signature)
	} else {
		require.NotNil(t, in.Init.Signature)
	}
	require.NotNil(t, in.Init.Header)

	var restoredHdr object.Object
	require.NoError(t, restoredHdr.FromProtoMessage(&protoobject.Object{
		ObjectId:  in.Init.ObjectId,
		Signature: in.Init.Signature,
		Header:    in.Init.Header,
	}))
	require.Equal(t, *obj.CutPayload(), restoredHdr)

	var chunks [][]byte
	for _, chunkResp := range resps[1:] {
		require.NotNil(t, chunkResp)
		require.Nil(t, chunkResp.MetaHeader)
		require.NotNil(t, chunkResp.Body)
		require.IsType(t, (*protoobject.GetResponse_Body_Chunk)(nil), chunkResp.Body.ObjectPart)
		chunks = append(chunks, chunkResp.Body.ObjectPart.(*protoobject.GetResponse_Body_Chunk).Chunk)
	}

	payloadLen := len(obj.Payload())
	if payloadLen == 0 {
		require.Empty(t, chunks)
		return
	}

	for i := range chunks[:len(chunks)-1] {
		if i == 0 {
			require.EqualValues(t, igrpc.DefaultChunkSize-1-protowire.SizeVarint(uint64(payloadLen)), len(chunks[i]))
		} else {
			require.EqualValues(t, igrpc.DefaultChunkSize, len(chunks[i]))
		}
	}
	require.LessOrEqual(t, len(chunks[len(chunks)-1]), igrpc.DefaultChunkSize)

	gotPayload := slices.Concat(chunks...)
	// bytes.Equal checks len equality, but it's more convenient to distinguish this case
	require.EqualValues(t, len(obj.Payload()), len(gotPayload))
	require.True(t, bytes.Equal(obj.Payload(), gotPayload))
}

func newFixedGetResponsesConn(t *testing.T, resps []*protoobject.GetResponse) clientcore.MultiAddressClient {
	return newCheckedGetResponsesConn(t, nil, resps)
}

func newCheckedGetResponsesConn(t *testing.T, check func(*protoobject.GetRequest) error, resps []*protoobject.GetResponse) clientcore.MultiAddressClient {
	return newRawServiceOnlyConn(t, &grpc.ServiceDesc{
		ServiceName: protoobject.ObjectService_ServiceDesc.ServiceName,
		Streams: []grpc.StreamDesc{
			{
				StreamName: "Get",
				Handler: func(srv any, stream grpc.ServerStream) error {
					if check != nil {
						var req protoobject.GetRequest
						if err := stream.RecvMsg(&req); err != nil {
							return fmt.Errorf("receive request: %w", err)
						}
						if err := check(&req); err != nil {
							return fmt.Errorf("check request: %w", err)
						}
					}
					for i := range resps {
						if err := stream.SendMsg(resps[i]); err != nil {
							return fmt.Errorf("send message #%d: %w", i, err)
						}
					}
					return nil
				},
			},
		},
	})
}
