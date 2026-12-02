package container_test

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/trigger"
	neoutil "github.com/nspcc-dev/neo-go/pkg/util"
	containerSvc "github.com/nspcc-dev/neofs-node/pkg/services/container"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	neofsecdsa "github.com/nspcc-dev/neofs-sdk-go/crypto/ecdsa"
	neofscryptotest "github.com/nspcc-dev/neofs-sdk-go/crypto/test"
	"github.com/nspcc-dev/neofs-sdk-go/eacl"
	eacltest "github.com/nspcc-dev/neofs-sdk-go/eacl/test"
	protoacl "github.com/nspcc-dev/neofs-sdk-go/proto/acl"
	protocontainer "github.com/nspcc-dev/neofs-sdk-go/proto/container"
	protoencoding "github.com/nspcc-dev/neofs-sdk-go/proto/encoding"
	protonetmap "github.com/nspcc-dev/neofs-sdk-go/proto/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/proto/refs"
	protosession "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	protostatus "github.com/nspcc-dev/neofs-sdk-go/proto/status"
	"github.com/nspcc-dev/neofs-sdk-go/session"
	sessionv2 "github.com/nspcc-dev/neofs-sdk-go/session/v2"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

const magicNumber = 82756

type unimplementedFSChain struct{}

func (c unimplementedFSChain) MsPerBlock() (int64, error) {
	panic("unimplemented")
}

func (unimplementedFSChain) InvokeContainedScript(*transaction.Transaction, *block.Header, *trigger.Type, *bool) (*result.Invoke, error) {
	panic("unimplemented")
}

func (unimplementedFSChain) HasUserInNNS(string, neoutil.Uint160) (bool, error) {
	panic("unimplemented")
}

type unimplementedContainerContract struct{}

func (unimplementedContainerContract) Put(context.Context, container.Container, []byte, []byte, []byte, *eacl.Table, []byte, []byte, []byte) (cid.ID, error) {
	panic("implement me")
}

func (unimplementedContainerContract) Get(cid.ID) (container.Container, error) {
	panic("unimplemented")
}

func (unimplementedContainerContract) List(user.ID) ([]cid.ID, error) {
	panic("unimplemented")
}

func (unimplementedContainerContract) PutEACL(context.Context, eacl.Table, []byte, []byte, []byte, []byte) error {
	panic("unimplemented")
}

func (unimplementedContainerContract) GetEACL(cid.ID) (eacl.Table, error) {
	panic("unimplemented")
}

func (unimplementedContainerContract) Delete(context.Context, cid.ID, []byte, []byte, []byte, []byte) error {
	panic("unimplemented")
}

func (unimplementedContainerContract) SetAttribute(context.Context, cid.ID, string, string, uint64, []byte, []byte, []byte, []byte) error {
	panic("unimplemented")
}

func (unimplementedContainerContract) RemoveAttribute(context.Context, cid.ID, string, uint64, []byte, []byte, []byte, []byte) error {
	panic("unimplemented")
}

type unimplementedNetmapContract struct{}

func (unimplementedNetmapContract) GetEpochBlock(uint64) (uint32, error) {
	panic("unimplemented")
}

func (unimplementedNetmapContract) GetEpochBlockByTime(uint32) (uint32, error) {
	panic("unimplemented")
}

type testNodeState struct {
	epoch         uint64
	currBlock     uint32
	epochDuration uint64
}

func (x testNodeState) ChainMagicNumber() uint64 {
	return magicNumber
}

func (x testNodeState) CurrentBlock() uint32 {
	return x.currBlock
}

func (x testNodeState) CurrentEpochDuration() uint64 {
	return x.epochDuration
}

func (x testNodeState) CurrentEpoch() uint64 { return x.epoch }

type testTimeProvider struct{}

func (testTimeProvider) Now() time.Time {
	return time.Now()
}

type testFSChain struct {
	testNodeState
	getErr   error
	cnrs     map[cid.ID]container.Container
	eacls    map[cid.ID]eacl.Table
	nnsUsers map[string]neoutil.Uint160

	contractCalled contractPutCall
}

type contractPutCall struct {
	cnr                           container.Container
	pub, sig                      []byte
	sessionToken                  []byte
	eACL                          *eacl.Table
	eaclPub, eaclSig, origRequest []byte
}

func (x *testFSChain) checkPutCall(cnr container.Container, pub, sig []byte, sessionToken []byte, eACL *eacl.Table, eaclPub, eaclSig []byte, origRequest []byte) error {
	if !bytes.Equal(x.contractCalled.cnr.Marshal(), cnr.Marshal()) {
		return errors.New("[test] containers are not equal")
	}
	if !bytes.Equal(x.contractCalled.pub, pub) {
		return errors.New("[test] container signature pub keys are not equal")
	}
	if !bytes.Equal(x.contractCalled.sig, sig) {
		return errors.New("[test] container signatures are not equal")
	}
	if !bytes.Equal(x.contractCalled.sessionToken, sessionToken) {
		return errors.New("[test] session tokens are not equal")
	}
	if !bytes.Equal(x.contractCalled.eACL.Marshal(), eACL.Marshal()) {
		return errors.New("[test] tables are not equal")
	}
	if !bytes.Equal(x.contractCalled.eaclPub, eaclPub) {
		return errors.New("[test] eACL signature keys are not equal")
	}
	if !bytes.Equal(x.contractCalled.eaclSig, eaclSig) {
		return errors.New("[test] eACL signatures are not equal")
	}
	if !bytes.Equal(x.contractCalled.origRequest, origRequest) {
		return errors.New("[test] original requests are not equal")
	}

	return nil
}

func (x *testFSChain) Put(_ context.Context, cnr container.Container, pub, sig []byte, sessionToken []byte, eACL *eacl.Table, eaclPub, eaclSig []byte, origRequest []byte) (cid.ID, error) {
	x.contractCalled = contractPutCall{
		cnr:          cnr,
		pub:          pub,
		sig:          sig,
		sessionToken: sessionToken,
		eACL:         eACL,
		eaclPub:      eaclPub,
		eaclSig:      eaclSig,
		origRequest:  origRequest,
	}

	return cid.NewFromMarshalledContainer(cnr.Marshal()), nil
}

func (x *testFSChain) Get(id cid.ID) (container.Container, error) {
	if x.getErr != nil {
		return container.Container{}, x.getErr
	}
	cnr, ok := x.cnrs[id]
	if !ok {
		return container.Container{}, apistatus.ErrContainerNotFound
	}
	return cnr, nil
}

func (x *testFSChain) List(user.ID) ([]cid.ID, error) {
	return slices.Collect(maps.Keys(x.cnrs)), nil
}

func (x *testFSChain) PutEACL(context.Context, eacl.Table, []byte, []byte, []byte, []byte) error {
	return nil
}

func (x *testFSChain) GetEACL(id cid.ID) (eacl.Table, error) {
	table, ok := x.eacls[id]
	if !ok {
		return eacl.Table{}, apistatus.ErrContainerNotFound
	}
	return table, nil
}

func (x *testFSChain) Delete(context.Context, cid.ID, []byte, []byte, []byte, []byte) error {
	return nil
}

func (x *testFSChain) GetEpochBlock(uint64) (uint32, error) { panic("unimplemented") }

func (x *testFSChain) GetEpochBlockByTime(uint32) (uint32, error) {
	panic("unimplemented")
}

func (x *testFSChain) InvokeContainedScript(*transaction.Transaction, *block.Header, *trigger.Type, *bool) (*result.Invoke, error) {
	panic("unimplemented")
}

func (x testFSChain) HasUserInNNS(name string, addr neoutil.Uint160) (bool, error) {
	if x.nnsUsers == nil {
		return false, nil
	}
	storedAddr, exists := x.nnsUsers[name]
	if !exists {
		return false, nil
	}
	return storedAddr.Equals(addr), nil
}

func (x *testFSChain) MsPerBlock() (int64, error) {
	return 0, nil
}

func (x *testFSChain) SetAttribute(context.Context, cid.ID, string, string, uint64, []byte, []byte, []byte, []byte) error {
	return errors.New("unimplemented")
}

func (x *testFSChain) RemoveAttribute(context.Context, cid.ID, string, uint64, []byte, []byte, []byte, []byte) error {
	return errors.New("unimplemented")
}

func makeDeleteRequestWithSession(t testing.TB, usr usertest.UserSigner, cnr cid.ID, st interface {
	ProtoMessage() *protosession.SessionToken
}) *protocontainer.DeleteRequest {
	return makeDeleteRequestWithSessionMessage(t, usr, cnr, st.ProtoMessage())
}

func makeDeleteRequestWithSessionMessage(t testing.TB, usr usertest.UserSigner, cnr cid.ID, st *protosession.SessionToken) *protocontainer.DeleteRequest {
	var err error

	req := &protocontainer.DeleteRequest{
		Body: &protocontainer.DeleteRequest_Body{
			ContainerId: cnr.ProtoMessage(),
			Signature:   new(refs.SignatureRFC6979),
		},
		MetaHeader: &protosession.RequestMetaHeader{
			Version:        version.Current().ProtoMessage(),
			SessionToken:   st,
			ValidUntilTime: uint64(time.Now().Add(5 * time.Minute).UTC().Unix()),
		},
	}

	req.VerifyHeader, err = neofscrypto.SignRequest(neofsecdsa.Signer(usr.ECDSAPrivateKey), req, magicNumber, protocontainer.ContainerService_Delete_FullMethodName, nil)
	require.NoError(t, err)

	return req
}

func TestServer_Delete(t *testing.T) {
	ctx := context.Background()
	usr := usertest.User()
	id := cidtest.ID()

	const anyEpoch = 10
	var cnr container.Container
	cnr.SetOwner(usr.ID)

	m := &testFSChain{
		cnrs: map[cid.ID]container.Container{
			id: cnr,
		},
	}
	m.epoch = anyEpoch
	svc := containerSvc.New(&usr.ECDSAPrivateKey, m, m, m, m, new(testTimeProvider))

	t.Run("session", func(t *testing.T) {
		t.Run("failure", func(t *testing.T) {
			t.Run("non-container", func(t *testing.T) {
				var st session.Object
				st.SetIssuer(usr.ID)
				st.SetID(uuid.New())
				st.SetAuthKey(neofscryptotest.Signer().Public())
				st.SetIat(anyEpoch)
				st.SetNbf(anyEpoch)
				st.SetExp(anyEpoch)
				require.NoError(t, st.Sign(usr))

				req := makeDeleteRequestWithSession(t, usr, cidtest.ID(), st)
				resp, err := svc.Delete(ctx, req)
				require.NoError(t, err)
				require.NotNil(t, resp)
				require.Nil(t, resp.Body)

				require.NotNil(t, resp.MetaHeader)
				require.NotNil(t, resp.MetaHeader.Status)
				sts := resp.MetaHeader.Status
				require.EqualValues(t, 1024, sts.Code, st)
				require.Equal(t, "missing container context", sts.Message)
				require.Zero(t, sts.Details)
			})
			t.Run("wrong verb", func(t *testing.T) {
				var st session.Container
				st.SetIssuer(usr.ID)
				st.SetID(uuid.New())
				st.SetAuthKey(neofscryptotest.Signer().Public())
				st.SetIat(anyEpoch)
				st.SetNbf(anyEpoch)
				st.SetExp(anyEpoch)

				st.ForVerb(session.VerbContainerPut)

				require.NoError(t, st.Sign(usr))

				req := makeDeleteRequestWithSession(t, usr, cidtest.ID(), st)
				resp, err := svc.Delete(ctx, req)
				require.NoError(t, err)
				require.NotNil(t, resp)
				require.Nil(t, resp.Body)

				require.NotNil(t, resp.MetaHeader)
				require.NotNil(t, resp.MetaHeader.Status)
				sts := resp.MetaHeader.Status
				require.EqualValues(t, 1024, sts.Code, st)
				require.Equal(t, "wrong container session operation", sts.Message)
				require.Zero(t, sts.Details)
			})
			t.Run("container ID mismatch", func(t *testing.T) {
				var st session.Container
				st.SetIssuer(usr.ID)
				st.SetID(uuid.New())
				st.SetAuthKey(neofscryptotest.Signer().Public())
				st.SetIat(anyEpoch)
				st.SetNbf(anyEpoch)
				st.SetExp(anyEpoch)
				st.ForVerb(session.VerbContainerDelete)

				reqCnr := cidtest.ID()
				st.ApplyOnlyTo(cidtest.OtherID(reqCnr))

				require.NoError(t, st.Sign(usr))

				req := makeDeleteRequestWithSession(t, usr, reqCnr, st)
				resp, err := svc.Delete(ctx, req)
				require.NoError(t, err)
				require.NotNil(t, resp)
				require.Nil(t, resp.Body)

				require.NotNil(t, resp.MetaHeader)
				require.NotNil(t, resp.MetaHeader.Status)
				sts := resp.MetaHeader.Status
				require.EqualValues(t, 1024, sts.Code, st)
				require.Equal(t, "session is not applied to requested container", sts.Message)
				require.Zero(t, sts.Details)
			})
			t.Run("non-owner issuer", func(t *testing.T) {
				var st session.Container
				st.SetID(uuid.New())
				st.SetAuthKey(neofscryptotest.Signer().Public())
				st.SetIat(anyEpoch)
				st.SetNbf(anyEpoch)
				st.SetExp(anyEpoch)
				st.ForVerb(session.VerbContainerDelete)

				otherUsr := usertest.User()
				require.NoError(t, st.Sign(otherUsr))

				req := makeDeleteRequestWithSession(t, usr, id, st)
				resp, err := svc.Delete(ctx, req)
				require.NoError(t, err)
				require.NotNil(t, resp)
				require.Nil(t, resp.Body)

				require.NotNil(t, resp.MetaHeader)
				require.NotNil(t, resp.MetaHeader.Status)
				sts := resp.MetaHeader.Status
				require.EqualValues(t, 1024, sts.Code, st)
				require.Equal(t, "session was not issued by the container owner", sts.Message)
				require.Zero(t, sts.Details)
			})
			t.Run("incorrect signature", func(t *testing.T) {
				var st session.Container
				st.SetID(uuid.New())
				st.SetAuthKey(neofscryptotest.Signer().Public())
				st.SetIat(anyEpoch)
				st.SetNbf(anyEpoch)
				st.SetExp(anyEpoch)
				st.ForVerb(session.VerbContainerDelete)
				require.NoError(t, st.Sign(usr))

				mst := st.ProtoMessage()
				require.NotEmpty(t, mst.Signature.Sign)
				mst.Signature.Sign[0]++

				req := makeDeleteRequestWithSessionMessage(t, usr, cidtest.ID(), mst)
				resp, err := svc.Delete(ctx, req)
				require.NoError(t, err)
				require.NotNil(t, resp)
				require.Nil(t, resp.Body)

				require.NotNil(t, resp.MetaHeader)
				require.NotNil(t, resp.MetaHeader.Status)
				sts := resp.MetaHeader.Status
				require.EqualValues(t, 1024, sts.Code, st)
				require.Equal(t, "signature mismatch", sts.Message)
				require.Zero(t, sts.Details)
			})
			t.Run("token lifetime", func(t *testing.T) {
				for _, tc := range []struct {
					name               string
					iat, nbf, exp, cur uint64
					code               uint32
					msg                string
				}{
					{name: "iat future", iat: 11, nbf: 10, exp: 10, cur: 10, code: 1024,
						msg: "token should not be issued yet: IAt: 11, current epoch: 10"},
					{name: "nbf future", iat: 10, nbf: 11, exp: 10, cur: 10, code: 1024,
						msg: "token is not valid yet: NBf: 11, current epoch: 10"},
					{name: "expired", iat: 10, nbf: 10, exp: 9, cur: 10, code: 4097,
						msg: "expired session token"},
				} {
					var st session.Container
					st.SetIssuer(usr.ID)
					st.SetID(uuid.New())
					st.SetAuthKey(neofscryptotest.Signer().Public())
					st.ForVerb(session.VerbContainerDelete)

					m.epoch = tc.cur
					st.SetIat(tc.iat)
					st.SetNbf(tc.nbf)
					st.SetExp(tc.exp)

					require.NoError(t, st.Sign(usr))

					req := makeDeleteRequestWithSession(t, usr, cidtest.ID(), st)
					resp, err := svc.Delete(ctx, req)
					require.NoError(t, err)
					require.NotNil(t, resp)
					require.Nil(t, resp.Body)

					require.NotNil(t, resp.MetaHeader)
					require.NotNil(t, resp.MetaHeader.Status)
					sts := resp.MetaHeader.Status
					require.EqualValues(t, tc.code, sts.Code, st)
					require.Equal(t, tc.msg, sts.Message)
					require.Zero(t, sts.Details)
				}
			})
		})
	})
}

func TestSessionVerb(t *testing.T) {
	var err error
	owner := usertest.User()
	cnrID := cidtest.ID()

	var cnr container.Container
	cnr.SetOwner(owner.ID)

	var fsChain = new(testFSChain)
	fsChain.cnrs = map[cid.ID]container.Container{
		cnrID: cnr,
	}

	s := containerSvc.New(&owner.ECDSAPrivateKey, fsChain, fsChain, fsChain, fsChain, new(testTimeProvider))

	var st session.Container
	st.SetID(uuid.New())
	st.SetExp(fsChain.epoch + 1)
	st.SetAuthKey(neofscryptotest.Signer().Public())
	st.ForVerb(session.VerbContainerDelete)
	require.NoError(t, st.Sign(owner))

	t.Run("other op", func(t *testing.T) {
		eACL := eacltest.Table()
		eACLSig, err := owner.RFC6979.Sign(eACL.SignedData())
		require.NoError(t, err)

		setEACLReq := &protocontainer.SetExtendedACLRequest{
			Body: &protocontainer.SetExtendedACLRequest_Body{
				Eacl: eACL.ProtoMessage(),
				Signature: &refs.SignatureRFC6979{
					Key:  owner.PublicKeyBytes,
					Sign: eACLSig,
				},
			},
			MetaHeader: &protosession.RequestMetaHeader{
				Version:      &refs.Version{Major: 2, Minor: 26}, // before revisions
				SessionToken: st.ProtoMessage(),
			},
		}
		setEACLReq.VerifyHeader, err = neofscrypto.SignRequestWithBuffer(owner, setEACLReq, nil)
		require.NoError(t, err)

		setEAClResp, err := s.SetExtendedACL(context.Background(), setEACLReq)
		require.NoError(t, err)
		require.NotNil(t, setEAClResp)
		require.Nil(t, setEAClResp.VerifyHeader)
		require.Nil(t, setEAClResp.Body)
		require.NotNil(t, setEAClResp.MetaHeader)
		require.NotZero(t, setEAClResp.MetaHeader.Status)
		require.EqualValues(t, 1024, setEAClResp.MetaHeader.Status.Code)
		require.Equal(t, "wrong container session operation", setEAClResp.MetaHeader.Status.Message)
	})

	cidSig, err := owner.RFC6979.Sign(cnrID[:])
	require.NoError(t, err)

	delReq := &protocontainer.DeleteRequest{
		Body: &protocontainer.DeleteRequest_Body{
			ContainerId: cnrID.ProtoMessage(),
			Signature: &refs.SignatureRFC6979{
				Key:  owner.PublicKeyBytes,
				Sign: cidSig,
			},
		},
		MetaHeader: &protosession.RequestMetaHeader{
			Version:        version.Current().ProtoMessage(),
			SessionToken:   st.ProtoMessage(),
			ValidUntilTime: uint64(time.Now().Add(30 * time.Second).UTC().Unix()),
		},
	}
	delReq.VerifyHeader, err = neofscrypto.SignRequest(owner, delReq, magicNumber, protocontainer.ContainerService_Delete_FullMethodName, nil)
	require.NoError(t, err)

	delResp, err := s.Delete(context.Background(), delReq)
	require.NoError(t, err)
	require.NotNil(t, delResp)
	require.Nil(t, delResp.Body)
	require.Nil(t, delResp.VerifyHeader)
	require.NotNil(t, delResp.MetaHeader)
	require.Zero(t, delResp.MetaHeader.Status)
}

func TestServer_Put(t *testing.T) {
	const currentEpoch = 10
	var (
		ctx   = context.Background()
		usr   = usertest.User()
		state = &testNodeState{
			epoch: currentEpoch,
		}

		fsChain      = new(testFSChain)
		cnrContract  = fsChain
		nmContract   unimplementedNetmapContract
		timeProvider testTimeProvider

		svc = containerSvc.New(&usr.ECDSAPrivateKey, state, fsChain, cnrContract, nmContract, timeProvider)

		nonce = uuid.New()
		mCnr  = &protocontainer.Container{
			Version: version.Current().ProtoMessage(),
			OwnerId: usr.ID.ProtoMessage(),
			Nonce:   nonce[:],
			PlacementPolicy: &protonetmap.PlacementPolicy{
				Replicas: []*protonetmap.Replica{{Count: 1}},
			},
		}
	)

	t.Run("missing eACL signature", func(t *testing.T) {
		var (
			cnr       container.Container
			eaclTable = eacltest.Table()
		)
		require.NoError(t, cnr.FromProtoMessage(mCnr))
		cID := cid.NewFromMarshalledContainer(cnr.Marshal())
		eaclTable.SetCID(cID)

		req := &protocontainer.PutRequest{
			Body: &protocontainer.PutRequest_Body{
				Container: mCnr,
				Signature: &refs.SignatureRFC6979{
					Key:  usr.PublicKeyBytes,
					Sign: []byte("any signature"),
				},
				Eacl: eaclTable.ProtoMessage(),
				// EaclSignature deliberately omitted.
			},
			MetaHeader: &protosession.RequestMetaHeader{
				Version:        &refs.Version{Major: version.Current().Major(), Minor: 28},
				ValidUntilTime: uint64(time.Now().Add(30 * time.Second).UTC().Unix()),
			},
		}

		// missing signature message

		var err error
		req.VerifyHeader, err = neofscrypto.SignRequestWithBuffer(usr, req, nil)
		require.NoError(t, err)

		resp, err := svc.Put(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		require.EqualValues(t, 1024, resp.MetaHeader.Status.Code)
		require.Equal(t, "missing signature message for optional eACL table", resp.MetaHeader.Status.Message)

		// missing signature

		req.Body.EaclSignature = &refs.SignatureRFC6979{}
		req.VerifyHeader, err = neofscrypto.SignRequestWithBuffer(usr, req, nil)
		require.NoError(t, err)

		resp, err = svc.Put(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		require.EqualValues(t, 1024, resp.MetaHeader.Status.Code)
		require.Equal(t, "missing signature for optional eACL table", resp.MetaHeader.Status.Message)

		// missing signature key

		req.Body.EaclSignature = &refs.SignatureRFC6979{Sign: []byte("any signature")}
		req.VerifyHeader, err = neofscrypto.SignRequestWithBuffer(usr, req, nil)
		require.NoError(t, err)

		resp, err = svc.Put(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		require.EqualValues(t, 1024, resp.MetaHeader.Status.Code)
		require.Equal(t, "missing signature key for optional eACL table", resp.MetaHeader.Status.Message)

		// 2.29+ requests

		req.MetaHeader.Version = version.Current().ProtoMessage()
		req.Body.Signature = nil
		req.Body.EaclSignature = nil
		req.VerifyHeader, err = neofscrypto.SignRequest(usr, req, magicNumber, protocontainer.ContainerService_Put_FullMethodName, nil)
		require.NoError(t, err)

		cnrRaw := make([]byte, req.Body.Container.MarshaledSize())
		req.Body.Container.MarshalStable(cnrRaw)

		var rawRequest = marshalRequest(req.GetBody(), req.GetMetaHeader(), req.GetVerifyHeader())
		resp, err = svc.Put(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Equal(t, cID[:], resp.GetBody().ContainerId.Value)
		require.NoError(t, cnrContract.checkPutCall(cnr, usr.PublicKeyBytes, req.GetVerifyHeader().GetRequestSignature().GetSign(), nil, &eaclTable, nil, nil, rawRequest))
	})
}

func marshalRequest[B protoencoding.Message](reqBody B, reqMetaHeader *protosession.RequestMetaHeader, vHeader *protosession.RequestVerificationHeader) []byte {
	var (
		bLen = reqBody.MarshaledSize()
		mLen = reqMetaHeader.MarshaledSize()
		vLen = vHeader.MarshaledSize()
	)

	ln := protoencoding.CalculateRequestBodyFieldLength(bLen)
	ln += protoencoding.CalculateRequestMetaHeaderFieldLength(mLen)
	ln += protoencoding.CalculateRequestVerificationHeaderFieldLength(vLen)

	buf := make([]byte, ln)

	off := protoencoding.WriteRequestBodyMessage(buf, reqBody)
	off += protoencoding.WriteRequestMetaHeaderMessage(buf[off:], reqMetaHeader)
	protoencoding.WriteRequestVerificationHeaderMessage(buf[off:], vHeader)

	return buf
}

func TestServer_SetExtendedACL_InvalidRequest(t *testing.T) {
	ctx := context.Background()
	usr := usertest.User()
	const currentEpoch = 10

	state := &testNodeState{
		epoch: currentEpoch,
	}
	var fsChain unimplementedFSChain
	var cnrContract unimplementedContainerContract
	var nmContract unimplementedNetmapContract
	var timeProvider testTimeProvider

	svc := containerSvc.New(&usr.ECDSAPrivateKey, state, fsChain, cnrContract, nmContract, timeProvider)

	t.Run("eACL without container ID", func(t *testing.T) {
		req := &protocontainer.SetExtendedACLRequest{
			Body: &protocontainer.SetExtendedACLRequest_Body{
				Eacl: &protoacl.EACLTable{
					ContainerId: nil,
				},
				Signature: &refs.SignatureRFC6979{},
			},
			MetaHeader: &protosession.RequestMetaHeader{
				Version: &refs.Version{Major: 2, Minor: 26}, // before revisions
			},
		}

		var err error
		req.VerifyHeader, err = neofscrypto.SignRequest(usr, req, magicNumber, protocontainer.ContainerService_SetExtendedACL_FullMethodName, nil)
		require.NoError(t, err)

		resp, err := svc.SetExtendedACL(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Nil(t, resp.VerifyHeader)

		require.True(t, proto.Equal(resp, &protocontainer.SetExtendedACLResponse{
			MetaHeader: &protosession.ResponseMetaHeader{
				Status: &protostatus.Status{
					Code:    1024,
					Message: "missing container ID in eACL table",
				},
			},
		}))
	})
}

func TestServerRequestsWithoutSignature(t *testing.T) {
	ctx := t.Context()
	usr := usertest.User()
	const currentEpoch = 10

	state := &testNodeState{
		epoch: currentEpoch,
	}
	var fsChain unimplementedFSChain
	var cnrContract = new(testFSChain)
	var nmContract unimplementedNetmapContract
	var timeProvider testTimeProvider

	svc := containerSvc.New(&usr.ECDSAPrivateKey, state, fsChain, cnrContract, nmContract, timeProvider)

	t.Run("Get", func(t *testing.T) {
		req := &protocontainer.GetRequest{
			Body: &protocontainer.GetRequest_Body{
				ContainerId: cidtest.ID().ProtoMessage(),
			},
			MetaHeader: &protosession.RequestMetaHeader{
				ValidUntilTime: uint64(time.Now().Add(time.Minute).Unix()),
				Version:        version.Current().ProtoMessage(),
			},
			VerifyHeader: nil, // no signatures at all
		}

		resp, err := svc.Get(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		require.True(t, proto.Equal(resp, &protocontainer.GetResponse{
			MetaHeader: &protosession.ResponseMetaHeader{
				Status: &protostatus.Status{
					Code:    3072,
					Message: "container not found",
				},
			},
		}))
	})
	t.Run("List", func(t *testing.T) {
		req := &protocontainer.ListRequest{
			Body: &protocontainer.ListRequest_Body{
				OwnerId: usertest.ID().ProtoMessage(),
			},
			MetaHeader: &protosession.RequestMetaHeader{
				ValidUntilTime: uint64(time.Now().Add(time.Minute).Unix()),
				Version:        version.Current().ProtoMessage(),
			},
			VerifyHeader: nil, // no signatures at all
		}

		resp, err := svc.List(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		require.True(t, proto.Equal(resp, &protocontainer.ListResponse{
			// empty list response as OK
			MetaHeader: &protosession.ResponseMetaHeader{},
		}))
	})
	t.Run("GetExtendedACL", func(t *testing.T) {
		req := &protocontainer.GetExtendedACLRequest{
			Body: &protocontainer.GetExtendedACLRequest_Body{
				ContainerId: cidtest.ID().ProtoMessage(),
			},
			MetaHeader: &protosession.RequestMetaHeader{
				ValidUntilTime: uint64(time.Now().Add(time.Minute).Unix()),
				Version:        version.Current().ProtoMessage(),
			},
			VerifyHeader: nil, // no signatures at all
		}

		resp, err := svc.GetExtendedACL(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		require.True(t, proto.Equal(resp, &protocontainer.GetExtendedACLResponse{
			MetaHeader: &protosession.ResponseMetaHeader{
				Status: &protostatus.Status{
					Code:    3072,
					Message: "container not found",
				},
			},
		}))
	})
}

func TestService_SetExtendedACL_SessionIssuer(t *testing.T) {
	ctx := context.Background()
	const currentEpoch = 10

	owner := usertest.User()
	id := cidtest.ID()
	var cnr container.Container
	cnr.SetOwner(owner.ID)

	otherID := cidtest.OtherID(id)
	var otherCnr container.Container
	otherCnr.SetOwner(usertest.OtherID(owner.ID))

	var fsChain testFSChain
	fsChain.epoch = currentEpoch
	fsChain.cnrs = map[cid.ID]container.Container{
		id:      cnr,
		otherID: otherCnr,
	}

	s := containerSvc.New(&owner.ECDSAPrivateKey, &fsChain, &fsChain, &fsChain, &fsChain, new(testTimeProvider))

	eACL := eacltest.Table()

	var st session.Container
	st.SetID(uuid.New())
	st.SetExp(fsChain.epoch + 1)
	st.SetAuthKey(neofscryptotest.Signer().Public())
	st.ForVerb(session.VerbContainerSetEACL)
	require.NoError(t, st.Sign(owner))

	req := &protocontainer.SetExtendedACLRequest{
		Body: &protocontainer.SetExtendedACLRequest_Body{
			Signature: &refs.SignatureRFC6979{},
		},
		MetaHeader: &protosession.RequestMetaHeader{
			Version:      &refs.Version{Major: 2, Minor: 26}, // before revisions
			SessionToken: st.ProtoMessage(),
		},
	}

	call := func(t *testing.T, id cid.ID, signer usertest.UserSigner) *protocontainer.SetExtendedACLResponse {
		eACL.SetCID(id)
		req.Body.Eacl = eACL.ProtoMessage()

		var err error
		req.VerifyHeader, err = neofscrypto.SignRequestWithBuffer(owner, req, nil)
		require.NoError(t, err)

		resp, err := s.SetExtendedACL(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Nil(t, resp.VerifyHeader)

		return resp
	}

	assertResp := func(t *testing.T, resp *protocontainer.SetExtendedACLResponse, st *protostatus.Status) {
		require.True(t, proto.Equal(resp, &protocontainer.SetExtendedACLResponse{
			MetaHeader: &protosession.ResponseMetaHeader{
				Status: st,
			},
		}), resp.GetMetaHeader().GetStatus())
	}

	assertOK := func(t *testing.T) {
		resp := call(t, id, owner)
		assertResp(t, resp, nil)
	}

	t.Run("unavailable container", func(t *testing.T) {
		someError := errors.New("some error")
		fsChain.getErr = someError

		resp := call(t, id, owner)

		assertResp(t, resp, &protostatus.Status{
			Code:    1024,
			Message: someError.Error(),
		})

		fsChain.getErr = nil
	})

	assertOK(t)

	t.Run("not a container owner", func(t *testing.T) {
		resp := call(t, otherID, owner)

		assertResp(t, resp, &protostatus.Status{
			Code:    1024,
			Message: "session was not issued by the container owner",
		})
	})

	assertOK(t)
}

func TestService_Delete_SessionIssuer(t *testing.T) {
	ctx := context.Background()
	const currentEpoch = 10

	owner := usertest.User()
	id := cidtest.ID()
	var cnr container.Container
	cnr.SetOwner(owner.ID)

	otherID := cidtest.OtherID(id)
	var otherCnr container.Container
	otherCnr.SetOwner(usertest.OtherID(owner.ID))

	var fsChain testFSChain
	fsChain.epoch = currentEpoch
	fsChain.cnrs = map[cid.ID]container.Container{
		id:      cnr,
		otherID: otherCnr,
	}

	s := containerSvc.New(&owner.ECDSAPrivateKey, &fsChain, &fsChain, &fsChain, &fsChain, new(testTimeProvider))

	eACL := eacltest.Table()

	var st session.Container
	st.SetID(uuid.New())
	st.SetExp(fsChain.epoch + 1)
	st.SetAuthKey(neofscryptotest.Signer().Public())
	st.ForVerb(session.VerbContainerDelete)
	require.NoError(t, st.Sign(owner))

	call := func(t *testing.T, id cid.ID, signer usertest.UserSigner) *protocontainer.DeleteResponse {
		eACL.SetCID(id)

		req := makeDeleteRequestWithSession(t, owner, id, st)

		resp, err := s.Delete(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Nil(t, resp.VerifyHeader)

		return resp
	}

	assertResp := func(t *testing.T, resp *protocontainer.DeleteResponse, st *protostatus.Status) {
		require.True(t, proto.Equal(resp, &protocontainer.DeleteResponse{
			MetaHeader: &protosession.ResponseMetaHeader{
				Status: st,
			},
		}), resp.GetMetaHeader().GetStatus())
	}

	assertOK := func(t *testing.T) {
		resp := call(t, id, owner)
		assertResp(t, resp, nil)
	}

	t.Run("unavailable container", func(t *testing.T) {
		someError := errors.New("some error")
		fsChain.getErr = someError

		resp := call(t, id, owner)

		assertResp(t, resp, &protostatus.Status{
			Code:    1024,
			Message: someError.Error(),
		})

		fsChain.getErr = nil
	})

	assertOK(t)

	t.Run("not a container owner", func(t *testing.T) {
		resp := call(t, otherID, owner)

		assertResp(t, resp, &protostatus.Status{
			Code:    1024,
			Message: "session was not issued by the container owner",
		})
	})

	assertOK(t)
}

func TestService_TokenV2(t *testing.T) {
	ctx := context.Background()
	owner := usertest.User()
	other := usertest.User()
	id := cidtest.ID()

	var cnr container.Container
	cnr.SetOwner(owner.ID)

	ownerAddr := owner.ID.ScriptHash()
	ownerNNS := "storage.neofs"

	var fsChain testFSChain
	fsChain.epoch = 10
	fsChain.cnrs = map[cid.ID]container.Container{
		id: cnr,
	}
	fsChain.nnsUsers = map[string]neoutil.Uint160{
		ownerNNS: ownerAddr,
	}

	svc := containerSvc.New(&owner.ECDSAPrivateKey, &fsChain, &fsChain, &fsChain, &fsChain, new(testTimeProvider))

	buildToken := func(t *testing.T, signer usertest.UserSigner) sessionv2.Token {
		t.Helper()
		var tok sessionv2.Token
		tok.SetVersion(sessionv2.TokenCurrentVersion)

		now := time.Now()
		tok.SetIat(now)
		tok.SetNbf(now)
		tok.SetExp(now.Add(10 * time.Minute))

		ctxS, err := sessionv2.NewContext(id, []sessionv2.Verb{sessionv2.VerbContainerDelete})
		require.NoError(t, err)
		require.NoError(t, tok.SetContexts([]sessionv2.Context{ctxS}))

		require.NoError(t, tok.AddSubject(sessionv2.NewTargetNamed("storage.neofs")))

		require.NoError(t, tok.Sign(signer))
		return tok
	}

	makeDelete := func(t *testing.T, tok sessionv2.Token) *protocontainer.DeleteRequest {
		t.Helper()
		cidSig, err := owner.RFC6979.Sign(id[:])
		require.NoError(t, err)

		delReq := &protocontainer.DeleteRequest{
			Body: &protocontainer.DeleteRequest_Body{
				ContainerId: id.ProtoMessage(),
				Signature: &refs.SignatureRFC6979{
					Key:  owner.PublicKeyBytes,
					Sign: cidSig,
				},
			},
			MetaHeader: &protosession.RequestMetaHeader{
				Version:        version.Current().ProtoMessage(),
				SessionTokenV2: tok.ProtoMessage(),
				ValidUntilTime: uint64(time.Now().Add(30 * time.Second).UTC().Unix()),
			},
		}

		delReq.VerifyHeader, err = neofscrypto.SignRequest(owner, delReq, magicNumber, protocontainer.ContainerService_Delete_FullMethodName, nil)
		require.NoError(t, err)
		return delReq
	}

	t.Run("ok", func(t *testing.T) {
		tok := buildToken(t, owner)

		req := makeDelete(t, tok)
		resp, err := svc.Delete(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Nil(t, resp.VerifyHeader)

		require.NotNil(t, resp.MetaHeader)
		require.Nil(t, resp.MetaHeader.Status)
	})

	t.Run("not a container owner", func(t *testing.T) {
		tok := buildToken(t, other)

		req := makeDelete(t, tok)
		resp, err := svc.Delete(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Nil(t, resp.VerifyHeader)

		sts := resp.GetMetaHeader().GetStatus()
		require.NotNil(t, sts)
		require.EqualValues(t, 1024, sts.Code)
		require.Equal(t, "session was not issued by the container owner", sts.Message)
	})

	t.Run("legacy standalone", func(t *testing.T) {
		tok := buildToken(t, owner)
		tok.SetVersion(0)
		require.NoError(t, tok.Sign(owner))
		resp, err := svc.Delete(ctx, makeDelete(t, tok))
		require.NoError(t, err)
		require.Nil(t, resp.GetMetaHeader().GetStatus())
	})

	for _, tc := range []struct {
		name string
		err  string
	}{
		{name: "valid chain"},
		{name: "swapped origin", err: "origin hash mismatch"},
		{name: "legacy chain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origin := buildToken(t, owner)
			require.NoError(t, origin.SetSubjects([]sessionv2.Target{sessionv2.NewTargetUser(other.ID)}))
			if tc.name == "legacy chain" {
				origin.SetVersion(0)
			}
			require.NoError(t, origin.Sign(owner))
			tok := buildToken(t, other)
			tok.Lifetime = origin.Lifetime
			if tc.name == "swapped origin" {
				var otherOrigin sessionv2.Token
				origin.CopyTo(&otherOrigin)
				require.NoError(t, otherOrigin.Sign(usertest.User()))
				tok.SetOrigin(&otherOrigin)
			} else {
				tok.SetOrigin(&origin)
			}
			require.NoError(t, tok.Sign(other))
			if tc.name == "swapped origin" || tc.name == "legacy chain" {
				m := tok.ProtoMessage()
				m.Origin = origin.ProtoMessage()
				if tc.name == "legacy chain" {
					m.Body.Version = 0
					m.Body.OriginHash = nil
				}
				require.NoError(t, tok.FromProtoMessage(m))
				if tc.name == "legacy chain" {
					require.NoError(t, tok.Sign(other))
				}
			}
			require.True(t, tok.VerifySignature())
			for range 2 {
				resp, err := svc.Delete(ctx, makeDelete(t, tok))
				require.NoError(t, err)
				sts := resp.GetMetaHeader().GetStatus()
				if tc.err == "" {
					require.Nil(t, sts)
				} else {
					require.NotNil(t, sts)
					require.EqualValues(t, 1024, sts.Code)
					require.Contains(t, sts.Message, tc.err)
				}
			}
		})
	}

	t.Run("forged origin issuer", func(t *testing.T) {
		var origin sessionv2.Token
		origin.SetVersion(sessionv2.TokenCurrentVersion)

		now := time.Now()
		origin.SetIat(now)
		origin.SetNbf(now)
		origin.SetExp(now.Add(10 * time.Minute))

		ctxS, err := sessionv2.NewContext(id, []sessionv2.Verb{sessionv2.VerbContainerDelete})
		require.NoError(t, err)
		require.NoError(t, origin.SetContexts([]sessionv2.Context{ctxS}))
		require.NoError(t, origin.AddSubject(sessionv2.NewTargetUser(other.ID)))
		origin.SetIssuer(owner.ID)

		forgedOriginSig, err := other.RFC6979.Sign(origin.SignedData())
		require.NoError(t, err)
		origin.AttachSignature(neofscrypto.NewSignatureFromRawKey(
			neofscrypto.ECDSA_DETERMINISTIC_SHA256,
			other.PublicKeyBytes,
			forgedOriginSig,
		))

		tok := buildToken(t, other)
		tok.Lifetime = origin.Lifetime
		tok.SetOrigin(&origin)
		require.NoError(t, tok.Sign(other))

		req := makeDelete(t, tok)
		resp, err := svc.Delete(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)
		require.Nil(t, resp.VerifyHeader)

		sts := resp.GetMetaHeader().GetStatus()
		require.NotNil(t, sts, "forged origin token must be rejected")
		require.EqualValues(t, 1024, sts.Code)
		require.Equal(t, "issuer mismatches signature", sts.Message)
	})
}
