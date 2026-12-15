package getsvc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/iotest"

	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	"github.com/nspcc-dev/neofs-node/internal/testutil"
	clientcore "github.com/nspcc-dev/neofs-node/pkg/core/client"
	sdkclient "github.com/nspcc-dev/neofs-sdk-go/client"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	neofscryptotest "github.com/nspcc-dev/neofs-sdk-go/crypto/test"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	oidtest "github.com/nspcc-dev/neofs-sdk-go/object/id/test"
	protonetmap "github.com/nspcc-dev/neofs-sdk-go/proto/netmap"
	protoobject "github.com/nspcc-dev/neofs-sdk-go/proto/object"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// testGetServer responds to any GET with fixed messages.
type testGetServer struct {
	protoobject.UnimplementedObjectServiceServer
	protonetmap.UnimplementedNetmapServiceServer

	resps []*protoobject.GetResponse
}

func (x *testGetServer) Get(_ *protoobject.GetRequest, stream protoobject.ObjectService_GetServer) error {
	for i := range x.resps {
		if err := stream.Send(x.resps[i]); err != nil {
			return err
		}
	}
	return nil
}

func (*testGetServer) LocalNodeInfo(context.Context, *protonetmap.LocalNodeInfoRequest) (*protonetmap.LocalNodeInfoResponse, error) {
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

func (*testGetServer) NetworkInfo(context.Context, *protonetmap.NetworkInfoRequest) (*protonetmap.NetworkInfoResponse, error) {
	var ni netmap.NetworkInfo
	ni.SetMaxObjectSize(1)
	return &protonetmap.NetworkInfoResponse{
		Body: &protonetmap.NetworkInfoResponse_Body{
			NetworkInfo: ni.ProtoMessage(),
		},
	}, nil
}

type testSDKConn struct {
	clientcore.MultiAddressClient
	c *sdkclient.Client
}

func (x testSDKConn) ObjectGetInit(ctx context.Context, cnr cid.ID, id oid.ID, signer user.Signer, prm sdkclient.PrmObjectGet) (object.Object, *sdkclient.PayloadReader, error) {
	return x.c.ObjectGetInit(ctx, cnr, id, signer, prm)
}

func newTestGetConn(t testing.TB, resps ...*protoobject.GetResponse) clientWrapper {
	t.Helper()

	lis := bufconn.Listen(32 << 10)
	srv := grpc.NewServer()
	t.Cleanup(srv.Stop)

	handler := &testGetServer{resps: resps}
	protoobject.RegisterObjectServiceServer(srv, handler)
	protonetmap.RegisterNetmapServiceServer(srv, handler)

	go func() { _ = srv.Serve(lis) }()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	c, err := sdkclient.NewGRPC(t.Context(), conn, nil, 0)
	require.NoError(t, err)

	return clientWrapper{client: testSDKConn{c: c}}
}

type testConnConstructor struct {
	conn clientcore.MultiAddressClient
}

func (x testConnConstructor) Get(context.Context, netmap.NodeInfo) (clientcore.MultiAddressClient, error) {
	return x.conn, nil
}

func TestClientCacheWrapper_InitGetObjectStream(t *testing.T) {
	payload := testutil.RandByteSlice(1 << 10)
	conns := &clientCacheWrapper{cache: testConnConstructor{conn: newTestGetConn(t,
		&protoobject.GetResponse{Body: &protoobject.GetResponse_Body{ObjectPart: &protoobject.GetResponse_Body_Chunk{Chunk: payload[:100]}}},
		&protoobject.GetResponse{Body: &protoobject.GetResponse_Body{ObjectPart: &protoobject.GetResponse_Body_Chunk{Chunk: payload[100:]}}},
	).client}}

	var rng object.Range
	rng.SetLength(uint64(len(payload)))

	_, rc, err := conns.InitGetObjectStream(t.Context(), netmap.NodeInfo{}, neofscryptotest.ECDSAPrivateKey(),
		cidtest.ID(), oidtest.ID(), true, false, &rng, iec.PartInfo{})
	require.NoError(t, err)

	// the byte read ahead does not make a chunk of its own
	var rec chunkLenRecorder
	require.NoError(t, copyPayloadStream(&rec, rc))
	require.Equal(t, []int{len(payload)}, rec.lens)
	require.NoError(t, rc.Close())
}

func TestPeekedReadCloser(t *testing.T) {
	payload := testutil.RandByteSlice(1 << 10)

	newReader := func(rest io.Reader) io.Reader {
		return &peekedReadCloser{ReadCloser: io.NopCloser(rest), peeked: payload[:1]}
	}

	require.NoError(t, iotest.TestReader(newReader(bytes.NewReader(payload[1:])), payload))
	require.NoError(t, iotest.TestReader(newReader(iotest.DataErrReader(bytes.NewReader(payload[1:]))), payload))

	// the byte comes with what the stream returns next, be it an error
	b := make([]byte, len(payload))
	n, err := newReader(bytes.NewReader(payload[1:])).Read(b)
	require.NoError(t, err)
	require.Equal(t, payload, b[:n])

	errStream := errors.New("stream failure")
	r := newReader(iotest.ErrReader(errStream))
	n, err = r.Read(b)
	require.ErrorIs(t, err, errStream)
	require.Equal(t, payload[:1], b[:n])
	n, err = r.Read(b)
	require.ErrorIs(t, err, errStream)
	require.Zero(t, n)
}
