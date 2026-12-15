package object

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	igrpc "github.com/nspcc-dev/neofs-node/internal/grpc"
	clientcore "github.com/nspcc-dev/neofs-node/pkg/core/client"
	getsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/get"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	oidtest "github.com/nspcc-dev/neofs-sdk-go/object/id/test"
	protoobject "github.com/nspcc-dev/neofs-sdk-go/proto/object"
	iprotobuf "github.com/nspcc-dev/neofs-sdk-go/proto/protobuf"
	"github.com/nspcc-dev/neofs-sdk-go/proto/refs"
	protosession "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	protostatus "github.com/nspcc-dev/neofs-sdk-go/proto/status"
	"github.com/nspcc-dev/neofs-sdk-go/stat"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/test/bufconn"
)

type putResponseStream struct {
	protoobject.ObjectService_PutServer
	responses []*protoobject.PutResponse
}

func (s *putResponseStream) SendAndClose(resp *protoobject.PutResponse) error {
	s.responses = append(s.responses, resp)
	return nil
}

func TestSendPutResponse(t *testing.T) {
	serverVersion := version.Current().ProtoMessage()
	closeErr := errors.New("stream not initialized")
	for _, tc := range []struct {
		name        string
		req         *protoobject.PutRequest
		wantVersion *refs.Version
	}{
		{name: "missing request", wantVersion: serverVersion},
		{name: "missing request metadata", req: new(protoobject.PutRequest), wantVersion: serverVersion},
		{name: "current request version", req: &protoobject.PutRequest{
			MetaHeader: &protosession.RequestMetaHeader{Version: serverVersion},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s Server
			var stream putResponseStream
			require.NoError(t, s.sendPutResponse(&stream, nil, closeErr, tc.req))
			require.Len(t, stream.responses, 1)
			resp := stream.responses[0]
			require.Nil(t, resp.GetBody())
			meta := resp.GetMetaHeader()
			require.Equal(t, tc.wantVersion, meta.GetVersion())
			require.EqualValues(t, protostatus.InternalServerError, meta.GetStatus().GetCode())
			require.Equal(t, closeErr.Error(), meta.GetStatus().GetMessage())
		})
	}
}

func TestIterateSearchableContainerNodes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		nodeSets [][]netmap.NodeInfo
		repRules []uint
		ecRules  []iec.Rule
		allNodes bool
		expected int
	}{
		{
			name:     "EC with candidate buffer",
			nodeSets: [][]netmap.NodeInfo{make([]netmap.NodeInfo, 7)},
			ecRules:  []iec.Rule{{DataPartNum: 3, ParityPartNum: 1}},
			expected: 5,
		},
		{
			name:     "EC with smaller candidate buffer",
			nodeSets: [][]netmap.NodeInfo{make([]netmap.NodeInfo, 6)},
			ecRules:  []iec.Rule{{DataPartNum: 3, ParityPartNum: 1}},
			expected: 4,
		},
		{
			name:     "EC without candidate buffer",
			nodeSets: [][]netmap.NodeInfo{make([]netmap.NodeInfo, 4)},
			ecRules:  []iec.Rule{{DataPartNum: 3, ParityPartNum: 1}},
			expected: 2,
		},
		{
			name:     "EC candidate set smaller than required",
			nodeSets: [][]netmap.NodeInfo{make([]netmap.NodeInfo, 1)},
			ecRules:  []iec.Rule{{DataPartNum: 3, ParityPartNum: 1}},
			expected: 1,
		},
		{
			name:     "all EC nodes requested",
			nodeSets: [][]netmap.NodeInfo{make([]netmap.NodeInfo, 7)},
			ecRules:  []iec.Rule{{DataPartNum: 3, ParityPartNum: 1}},
			allNodes: true,
			expected: 7,
		},
		{
			name: "replica nodes are not reduced",
			nodeSets: [][]netmap.NodeInfo{
				make([]netmap.NodeInfo, 7),
				make([]netmap.NodeInfo, 7),
			},
			repRules: []uint{2},
			ecRules:  []iec.Rule{{DataPartNum: 3, ParityPartNum: 1}},
			expected: 12,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got int
			iterateSearchableContainerNodes(tc.nodeSets, tc.repRules, tc.ecRules, tc.allNodes, func(netmap.NodeInfo) bool {
				got++
				return true
			})
			require.Equal(t, tc.expected, got)
		})
	}

	t.Run("stops when callback returns false", func(t *testing.T) {
		var got int
		iterateSearchableContainerNodes(
			[][]netmap.NodeInfo{make([]netmap.NodeInfo, 7)}, nil,
			[]iec.Rule{{DataPartNum: 3, ParityPartNum: 1}}, false,
			func(netmap.NodeInfo) bool {
				got++
				return got < 3
			},
		)
		require.Equal(t, 3, got)
	})
}

// An attribute-less query whose first filter is not STRING_EQUAL requires the
// single synthesized attribute: MergeSearchResults indexes Attributes[0] of
// such items without checking it is there. Only STRING_EQUAL queries may omit
// it, since conforming peers deliberately clear a value the caller knows.
func TestValidateSearchResultItem(t *testing.T) {
	id := &refs.ObjectID{Value: make([]byte, 32)}

	t.Run("nil element", func(t *testing.T) {
		require.ErrorContains(t, validateSearchResultItem(nil, false, 0, 0), "nil element")
	})

	t.Run("missing ID", func(t *testing.T) {
		r := &protoobject.SearchV2Response_OIDWithMeta{}
		require.ErrorContains(t, validateSearchResultItem(r, false, 1, 0), "missing ID")
	})

	t.Run("attributed query: attribute count must match exactly", func(t *testing.T) {
		r := &protoobject.SearchV2Response_OIDWithMeta{Id: id, Attributes: []string{"a"}}
		require.NoError(t, validateSearchResultItem(r, false, 1, 0))

		r.Attributes = nil
		require.ErrorContains(t, validateSearchResultItem(r, false, 1, 0), "wrong attribute count")

		r.Attributes = []string{"a", "b"}
		require.ErrorContains(t, validateSearchResultItem(r, false, 1, 0), "wrong attribute count")
	})

	t.Run("attribute-less query, STRING_EQUAL filter: zero or one attribute both accepted", func(t *testing.T) {
		r := &protoobject.SearchV2Response_OIDWithMeta{Id: id}
		require.NoError(t, validateSearchResultItem(r, true, 0, protoobject.MatchType_STRING_EQUAL))

		r.Attributes = []string{"v"}
		require.NoError(t, validateSearchResultItem(r, true, 0, protoobject.MatchType_STRING_EQUAL))

		r.Attributes = []string{"v", "extra"}
		require.ErrorContains(t, validateSearchResultItem(r, true, 0, protoobject.MatchType_STRING_EQUAL), "wrong attribute count")
	})

	t.Run("attribute-less query, non-equality filter: exactly one attribute required", func(t *testing.T) {
		r := &protoobject.SearchV2Response_OIDWithMeta{Id: id, Attributes: []string{"v"}}
		require.NoError(t, validateSearchResultItem(r, true, 0, protoobject.MatchType_NUM_GT))

		r.Attributes = nil
		require.ErrorContains(t, validateSearchResultItem(r, true, 0, protoobject.MatchType_NUM_GT), "missing required attribute")

		r.Attributes = []string{"v", "extra"}
		require.ErrorContains(t, validateSearchResultItem(r, true, 0, protoobject.MatchType_NUM_GT), "wrong attribute count")
	})
}

// searchV2OnlyConn serves resp to any SearchV2 call.
func searchV2OnlyConn(t *testing.T, resp *protoobject.SearchV2Response) *grpc.ClientConn {
	lis := bufconn.Listen(32 << 10)

	grpcSrv := grpc.NewServer(grpc.ForceServerCodecV2(iprotobuf.BufferedCodec{}))
	t.Cleanup(grpcSrv.Stop)

	grpcSrv.RegisterService(&grpc.ServiceDesc{
		ServiceName: protoobject.ObjectService_ServiceDesc.ServiceName,
		Methods: []grpc.MethodDesc{
			{
				MethodName: "SearchV2",
				Handler: func(_ any, _ context.Context, _ func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
					return resp, nil
				},
			},
		},
	}, nil)

	go func() { _ = grpcSrv.Serve(lis) }()

	c, err := grpc.NewClient("passthrough:///bufnet", // dialer ignores it; skips DNS
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()), // error otherwise
	)
	require.NoError(t, err) // lib misuse or internal error
	t.Cleanup(func() { _ = c.Close() })

	return c
}

// The validation must be reachable from the caller: an item accepted here
// reaches MergeSearchResults, which indexes Attributes[0] of it.
func TestSearchOnRemoteAddress_AttributelessItem(t *testing.T) {
	reqBody := func(mt protoobject.MatchType) *protoobject.SearchV2Request_Body {
		return &protoobject.SearchV2Request_Body{
			Count:   1,
			Filters: []*protoobject.SearchFilter{{MatchType: mt, Key: "someAttribute"}},
		}
	}
	resp := &protoobject.SearchV2Response{
		Body: &protoobject.SearchV2Response_Body{
			Result: []*protoobject.SearchV2Response_OIDWithMeta{
				{Id: oidtest.ID().ProtoMessage()},
			},
		},
	}

	t.Run("non-equality filter", func(t *testing.T) {
		_, _, err := searchOnRemoteAddress(context.Background(), searchV2OnlyConn(t, resp), nil, reqBody(protoobject.MatchType_NUM_GT))
		require.ErrorContains(t, err, "missing required attribute")
	})

	t.Run("STRING_EQUAL filter", func(t *testing.T) {
		res, more, err := searchOnRemoteAddress(context.Background(), searchV2OnlyConn(t, resp), nil, reqBody(protoobject.MatchType_STRING_EQUAL))
		require.NoError(t, err)
		require.False(t, more)
		require.Len(t, res, 1)
	})
}

type firstPartTestClient struct {
	clientcore.MultiAddressClient
	conn     *grpc.ClientConn
	needSign bool
}

func (c firstPartTestClient) ForAnyGRPCConn(ctx context.Context, f func(context.Context, *grpc.ClientConn) error) error {
	return f(ctx, c.conn)
}

func (firstPartTestClient) APIVersion() *refs.Version { return nil }

func (c firstPartTestClient) IsMutuallyAuthenticated() bool { return !c.needSign }

func TestFirstPartRequestCacheOnCancellation(t *testing.T) {
	conn, err := grpc.NewClient("passthrough:///unused",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStreamInterceptor(func(ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ grpc.Streamer, _ ...grpc.CallOption) (grpc.ClientStream, error) {
			return nil, ctx.Err()
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	for _, tc := range []struct {
		name     string
		needSign bool
	}{
		{name: "signed", needSign: true},
		{name: "unsigned", needSign: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			signed := defaultGRPCBufferPool.Get(128)
			unsigned := defaultGRPCBufferPool.Get(128)
			x := getECTransport{getPartRequest: signed, getPartRequestUnsigned: unsigned}

			preserved, released := &x.getPartRequestUnsigned, &x.getPartRequest
			if !tc.needSign {
				preserved, released = released, preserved
			}
			wantPreserved := *preserved
			defer defaultGRPCBufferPool.Put(wantPreserved)

			_, _, _, _, err := x.CopyECParentHeaderAndPayloadFromRemoteFirstPart(ctx, firstPartTestClient{conn: conn, needSign: tc.needSign}, 0)
			require.ErrorIs(t, err, context.Canceled)
			require.Nil(t, *released)
			require.Same(t, wantPreserved, *preserved)
		})
	}
}

type getStreamTestMetrics struct {
	getPayload atomic.Int64
}

func (*getStreamTestMetrics) HandleOpExecResult(stat.Method, bool, time.Duration) {}
func (*getStreamTestMetrics) AddPutPayload(int)                                   {}
func (m *getStreamTestMetrics) AddGetPayload(n int) {
	m.getPayload.Add(int64(n))
}

type getStreamFuncServer struct {
	protoobject.UnimplementedObjectServiceServer
	handler func(protoobject.ObjectService_GetServer) error
}

func (s getStreamFuncServer) Get(_ *protoobject.GetRequest, stream protoobject.ObjectService_GetServer) error {
	return s.handler(stream)
}

type failingSendGetServer struct {
	protoobject.ObjectService_GetServer
	failAfter int
	sent      int
	err       error
}

func (s *failingSendGetServer) SendMsg(m any) error {
	if s.sent >= s.failAfter {
		if buf, ok := m.(*iprotobuf.MemBuffer); ok {
			buf.Free()
		}
		return s.err
	}
	s.sent++
	return s.ObjectService_GetServer.SendMsg(m)
}

type shortReader struct {
	data    []byte
	maxRead int
}

func (r *shortReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	n := min(len(p), r.maxRead, len(r.data))
	copy(p, r.data[:n])
	r.data = r.data[n:]
	return n, nil
}

type truncatedReader struct {
	data []byte
	err  error
}

func (r *truncatedReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, r.err
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	return n, nil
}

func testPayloadPattern(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31 + 7)
	}
	return b
}

func newBufconnGetClient(t testing.TB, bufSize int, handler func(protoobject.ObjectService_GetServer) error) *grpc.ClientConn {
	t.Helper()

	lis := bufconn.Listen(bufSize)
	grpcSrv := grpc.NewServer(grpc.ForceServerCodecV2(iprotobuf.BufferedCodec{}))
	t.Cleanup(grpcSrv.Stop)

	protoobject.RegisterObjectServiceServer(grpcSrv, getStreamFuncServer{handler: handler})
	go func() { _ = grpcSrv.Serve(lis) }()

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	return conn
}

func runGetStreamRoundTrip(t testing.TB, handler func(protoobject.ObjectService_GetServer, *getStreamTestMetrics) error) ([][]byte, int64, error) {
	t.Helper()

	var metrics getStreamTestMetrics
	handlerErrCh := make(chan error, 1)

	conn := newBufconnGetClient(t, 1<<20, func(stream protoobject.ObjectService_GetServer) error {
		handlerErrCh <- handler(stream, &metrics)
		return nil
	})

	stream, err := protoobject.NewObjectServiceClient(conn).Get(t.Context(), &protoobject.GetRequest{})
	require.NoError(t, err)

	var chunks [][]byte
	for {
		resp, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		require.NoError(t, recvErr)
		chunks = append(chunks, resp.GetBody().GetChunk())
	}

	return chunks, metrics.getPayload.Load(), <-handlerErrCh
}

func TestGetStreamWriteChunkStream(t *testing.T) {
	var _ getsvc.ChunkStreamWriter = (*getStream)(nil)

	t.Run("multi-chunk payload", func(t *testing.T) {
		payload := testPayloadPattern(2*igrpc.DefaultChunkSize + 123)
		var written uint64

		chunks, metricBytes, err := runGetStreamRoundTrip(t, func(stream protoobject.ObjectService_GetServer, m *getStreamTestMetrics) error {
			gs := &getStream{base: stream, srv: &Server{metrics: m}}
			var writeErr error
			written, writeErr = gs.WriteChunkStream(bytes.NewReader(payload))
			return writeErr
		})

		require.NoError(t, err)
		require.EqualValues(t, len(payload), written)
		require.EqualValues(t, len(payload), metricBytes)
		require.Len(t, chunks, 3)
		require.Len(t, chunks[0], igrpc.DefaultChunkSize)
		require.Len(t, chunks[1], igrpc.DefaultChunkSize)
		require.Len(t, chunks[2], 123)
		require.Equal(t, payload, bytes.Join(chunks, nil))
	})

	t.Run("empty input suppressed", func(t *testing.T) {
		var written uint64

		chunks, metricBytes, err := runGetStreamRoundTrip(t, func(stream protoobject.ObjectService_GetServer, m *getStreamTestMetrics) error {
			gs := &getStream{base: stream, srv: &Server{metrics: m}}
			var writeErr error
			written, writeErr = gs.WriteChunkStream(bytes.NewReader(nil))
			return writeErr
		})

		require.NoError(t, err)
		require.Zero(t, written)
		require.Zero(t, metricBytes)
		require.Empty(t, chunks)
	})

	t.Run("coalesces short reads including 1-byte probe", func(t *testing.T) {
		payload := testPayloadPattern(igrpc.DefaultChunkSize + 500)
		var written uint64

		chunks, metricBytes, err := runGetStreamRoundTrip(t, func(stream protoobject.ObjectService_GetServer, m *getStreamTestMetrics) error {
			gs := &getStream{base: stream, srv: &Server{metrics: m}}
			r := io.MultiReader(
				bytes.NewReader(payload[:1]),
				&shortReader{data: payload[1:], maxRead: 7000},
			)
			var writeErr error
			written, writeErr = gs.WriteChunkStream(r)
			return writeErr
		})

		require.NoError(t, err)
		require.EqualValues(t, len(payload), written)
		require.EqualValues(t, len(payload), metricBytes)
		require.Len(t, chunks, 2)
		require.Len(t, chunks[0], igrpc.DefaultChunkSize)
		require.Len(t, chunks[1], 500)
		require.Equal(t, payload, bytes.Join(chunks, nil))
	})

	t.Run("rejects truncated reader io.ErrUnexpectedEOF as read error", func(t *testing.T) {
		payload := testPayloadPattern(igrpc.DefaultChunkSize + 100)
		var written uint64

		chunks, metricBytes, err := runGetStreamRoundTrip(t, func(stream protoobject.ObjectService_GetServer, m *getStreamTestMetrics) error {
			gs := &getStream{base: stream, srv: &Server{metrics: m}}
			var writeErr error
			written, writeErr = gs.WriteChunkStream(&truncatedReader{
				data: payload,
				err:  io.ErrUnexpectedEOF,
			})
			return writeErr
		})

		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.NotErrorIs(t, err, getsvc.ErrResponseStreamFailure)
		require.EqualValues(t, igrpc.DefaultChunkSize, written)
		require.EqualValues(t, igrpc.DefaultChunkSize, metricBytes)
		require.Len(t, chunks, 1)
		require.Equal(t, payload[:igrpc.DefaultChunkSize], chunks[0])
	})

	t.Run("wraps SendMsg error with ErrResponseStreamFailure and accounts partial send", func(t *testing.T) {
		payload := testPayloadPattern(2*igrpc.DefaultChunkSize + 10)
		sendErr := errors.New("transport write failed")
		var written uint64

		chunks, metricBytes, err := runGetStreamRoundTrip(t, func(stream protoobject.ObjectService_GetServer, m *getStreamTestMetrics) error {
			gs := &getStream{
				base: &failingSendGetServer{
					ObjectService_GetServer: stream,
					failAfter:               1,
					err:                     sendErr,
				},
				srv: &Server{metrics: m},
			}
			var writeErr error
			written, writeErr = gs.WriteChunkStream(bytes.NewReader(payload))
			return writeErr
		})

		require.ErrorIs(t, err, getsvc.ErrResponseStreamFailure)
		require.ErrorIs(t, err, sendErr)
		require.EqualValues(t, igrpc.DefaultChunkSize, written)
		require.EqualValues(t, igrpc.DefaultChunkSize, metricBytes)
		require.Len(t, chunks, 1)
		require.Equal(t, payload[:igrpc.DefaultChunkSize], chunks[0])
	})

	t.Run("SendMsg error on first chunk accounts zero bytes", func(t *testing.T) {
		payload := testPayloadPattern(100)
		sendErr := errors.New("broken stream")
		var written uint64

		chunks, metricBytes, err := runGetStreamRoundTrip(t, func(stream protoobject.ObjectService_GetServer, m *getStreamTestMetrics) error {
			gs := &getStream{
				base: &failingSendGetServer{
					ObjectService_GetServer: stream,
					failAfter:               0,
					err:                     sendErr,
				},
				srv: &Server{metrics: m},
			}
			var writeErr error
			written, writeErr = gs.WriteChunkStream(bytes.NewReader(payload))
			return writeErr
		})

		require.ErrorIs(t, err, getsvc.ErrResponseStreamFailure)
		require.ErrorIs(t, err, sendErr)
		require.Zero(t, written)
		require.Zero(t, metricBytes)
		require.Empty(t, chunks)
	})
}

func TestGetStreamWriteChunk(t *testing.T) {
	t.Run("multi-chunk payload splits at DefaultChunkSize", func(t *testing.T) {
		payload := testPayloadPattern(2*igrpc.DefaultChunkSize + 123)

		chunks, metricBytes, err := runGetStreamRoundTrip(t, func(stream protoobject.ObjectService_GetServer, m *getStreamTestMetrics) error {
			gs := &getStream{base: stream, srv: &Server{metrics: m}}
			return gs.WriteChunk(payload)
		})

		require.NoError(t, err)
		require.EqualValues(t, len(payload), metricBytes)
		require.Len(t, chunks, 3)
		require.Len(t, chunks[0], igrpc.DefaultChunkSize)
		require.Len(t, chunks[1], igrpc.DefaultChunkSize)
		require.Len(t, chunks[2], 123)
		require.Equal(t, payload, bytes.Join(chunks, nil))
	})

	t.Run("empty chunk suppressed", func(t *testing.T) {
		chunks, metricBytes, err := runGetStreamRoundTrip(t, func(stream protoobject.ObjectService_GetServer, m *getStreamTestMetrics) error {
			gs := &getStream{base: stream, srv: &Server{metrics: m}}
			if err := gs.WriteChunk(nil); err != nil {
				return err
			}
			return gs.WriteChunk([]byte{})
		})

		require.NoError(t, err)
		require.Zero(t, metricBytes)
		require.Empty(t, chunks)
	})

	t.Run("partial send error accounts only sent bytes", func(t *testing.T) {
		payload := testPayloadPattern(2 * igrpc.DefaultChunkSize)
		sendErr := errors.New("stream closed")

		chunks, metricBytes, err := runGetStreamRoundTrip(t, func(stream protoobject.ObjectService_GetServer, m *getStreamTestMetrics) error {
			gs := &getStream{
				base: &failingSendGetServer{
					ObjectService_GetServer: stream,
					failAfter:               1,
					err:                     sendErr,
				},
				srv: &Server{metrics: m},
			}
			return gs.WriteChunk(payload)
		})

		require.ErrorIs(t, err, sendErr)
		require.EqualValues(t, igrpc.DefaultChunkSize, metricBytes)
		require.Len(t, chunks, 1)
		require.Equal(t, payload[:igrpc.DefaultChunkSize], chunks[0])
	})
}

func TestCopyRangeStream(t *testing.T) {
	t.Run("coalesces short reads until EOF", func(t *testing.T) {
		payload := testPayloadPattern(igrpc.DefaultChunkSize + 300)

		chunks, _, err := runGetStreamRoundTrip(t, func(stream protoobject.ObjectService_GetServer, _ *getStreamTestMetrics) error {
			var s Server
			return s.copyRangeStream(stream, &shortReader{data: payload, maxRead: 8192}, shiftPayloadChunkInGetResponseBuffer)
		})

		require.NoError(t, err)
		require.Len(t, chunks, 2)
		require.Len(t, chunks[0], igrpc.DefaultChunkSize)
		require.Len(t, chunks[1], 300)
		require.Equal(t, payload, bytes.Join(chunks, nil))
	})

	t.Run("returns copyReadError on io.ErrUnexpectedEOF", func(t *testing.T) {
		payload := testPayloadPattern(igrpc.DefaultChunkSize + 50)

		chunks, _, err := runGetStreamRoundTrip(t, func(stream protoobject.ObjectService_GetServer, _ *getStreamTestMetrics) error {
			var s Server
			return s.copyRangeStream(stream, &truncatedReader{data: payload, err: io.ErrUnexpectedEOF}, shiftPayloadChunkInGetResponseBuffer)
		})

		readErr, ok := errors.AsType[copyReadError](err)
		require.True(t, ok)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.Equal(t, igrpc.DefaultChunkSize, readErr.written)
		require.Len(t, chunks, 1)
	})

	t.Run("returns raw send error", func(t *testing.T) {
		payload := testPayloadPattern(100)
		sendErr := errors.New("send failed")

		_, _, err := runGetStreamRoundTrip(t, func(stream protoobject.ObjectService_GetServer, _ *getStreamTestMetrics) error {
			var s Server
			return s.copyRangeStream(&failingSendGetServer{
				ObjectService_GetServer: stream,
				failAfter:               0,
				err:                     sendErr,
			}, bytes.NewReader(payload), shiftPayloadChunkInGetResponseBuffer)
		})

		require.ErrorIs(t, err, sendErr)
		require.NotErrorIs(t, err, getsvc.ErrResponseStreamFailure)
		_, isReadErr := errors.AsType[copyReadError](err)
		require.False(t, isReadErr)
	})
}

func benchmarkGetStream(b *testing.B, writeFn func(*getStream, []byte) error) {
	payload := testPayloadPattern(16 * igrpc.DefaultChunkSize)

	streamCh := make(chan protoobject.ObjectService_GetServer, 1)
	doneCh := make(chan struct{})

	conn := newBufconnGetClient(b, 4<<20, func(stream protoobject.ObjectService_GetServer) error {
		streamCh <- stream
		<-doneCh
		return nil
	})

	clientStream, err := callGet(b.Context(), conn, &protoobject.GetRequest{})
	require.NoError(b, err)

	recvErrCh := make(chan error, 1)
	go func() {
		for {
			var resp mem.BufferSlice
			recvErr := clientStream.RecvMsg(&resp)
			if errors.Is(recvErr, io.EOF) {
				recvErrCh <- nil
				return
			}
			if recvErr != nil {
				recvErrCh <- recvErr
				return
			}
			resp.Free()
		}
	}()

	srvStream := <-streamCh
	gs := &getStream{base: srvStream, srv: &Server{metrics: &getStreamTestMetrics{}}}

	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := writeFn(gs, payload); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()

	close(doneCh)
	require.NoError(b, <-recvErrCh)
}

func BenchmarkGetStreamWriteChunkStream(b *testing.B) {
	var r bytes.Reader
	benchmarkGetStream(b, func(gs *getStream, payload []byte) error {
		r.Reset(payload)
		_, err := gs.WriteChunkStream(&r)
		return err
	})
}

func BenchmarkGetStreamWriteChunk(b *testing.B) {
	benchmarkGetStream(b, func(gs *getStream, payload []byte) error {
		return gs.WriteChunk(payload)
	})
}
