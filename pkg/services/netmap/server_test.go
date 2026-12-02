package netmap

import (
	"testing"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	netmaptest "github.com/nspcc-dev/neofs-sdk-go/netmap/test"
	protonetmap "github.com/nspcc-dev/neofs-sdk-go/proto/netmap"
	protosession "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

type mockTimeProvider struct{}

func (mockTimeProvider) Now() time.Time {
	return time.Now()
}

type testContract struct {
	nodeInfo    netmap.NodeInfo
	networkInfo netmap.NetworkInfo
	netmap      netmap.NetMap
}

func (t testContract) CurrentEpoch() uint64 {
	panic("implement me")
}

func (t testContract) LocalNodeInfo() (netmap.NodeInfo, error) {
	return t.nodeInfo, nil
}

func (t testContract) GetNetworkInfo() (netmap.NetworkInfo, error) {
	return t.networkInfo, nil
}

func (t testContract) GetNetworkMap() (netmap.NetMap, error) {
	return t.netmap, nil
}

func TestServerRequestsWithoutSignature(t *testing.T) {
	const (
		magicNumber          = 4827
		currEpoch            = 2938
		currentNetmapVersion = 3267
	)
	var (
		ctx          = t.Context()
		contractImpl = testContract{
			nodeInfo:    netmaptest.NodeInfo(),
			networkInfo: netmaptest.NetworkInfo(),
		}
	)
	contractImpl.netmap.SetEpoch(currEpoch)
	contractImpl.netmap.SetVersion(currentNetmapVersion)

	nodeKey, err := keys.NewPrivateKey()
	require.NoError(t, err)

	svc := New(&nodeKey.PrivateKey, magicNumber, contractImpl, mockTimeProvider{})

	t.Run("LocalNodeInfo", func(t *testing.T) {
		req := &protonetmap.LocalNodeInfoRequest{
			Body: &protonetmap.LocalNodeInfoRequest_Body{},
			MetaHeader: &protosession.RequestMetaHeader{
				ValidUntilTime: uint64(time.Now().Add(time.Minute).Unix()),
				Version:        version.Current().ProtoMessage(),
			},
			VerifyHeader: nil, // no signatures at all
		}

		resp, err := svc.LocalNodeInfo(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		require.True(t, proto.Equal(resp, &protonetmap.LocalNodeInfoResponse{
			Body: &protonetmap.LocalNodeInfoResponse_Body{
				Version:  version.Current().ProtoMessage(),
				NodeInfo: contractImpl.nodeInfo.ProtoMessage(),
			},
			MetaHeader: &protosession.ResponseMetaHeader{},
		}))
	})
	t.Run("NetworkInfo", func(t *testing.T) {
		var req = &protonetmap.NetworkInfoRequest{
			Body: &protonetmap.NetworkInfoRequest_Body{},
			MetaHeader: &protosession.RequestMetaHeader{
				ValidUntilTime: uint64(time.Now().Add(time.Minute).Unix()),
				Version:        version.Current().ProtoMessage(),
			},
			VerifyHeader: nil, // no signatures at all
		}
		resp, err := svc.NetworkInfo(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		require.True(t, proto.Equal(resp, &protonetmap.NetworkInfoResponse{
			Body: &protonetmap.NetworkInfoResponse_Body{
				NetworkInfo: contractImpl.networkInfo.ProtoMessage(),
			},
			MetaHeader: &protosession.ResponseMetaHeader{},
		}))
	})
	t.Run("NetmapSnapshot", func(t *testing.T) {
		var req = &protonetmap.NetmapSnapshotRequest{
			Body: &protonetmap.NetmapSnapshotRequest_Body{},
			MetaHeader: &protosession.RequestMetaHeader{
				ValidUntilTime: uint64(time.Now().Add(time.Minute).Unix()),
				Version:        version.Current().ProtoMessage(),
			},
			VerifyHeader: nil, // no signatures at all
		}
		resp, err := svc.NetmapSnapshot(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		require.True(t, proto.Equal(resp, &protonetmap.NetmapSnapshotResponse{
			Body: &protonetmap.NetmapSnapshotResponse_Body{
				Netmap: contractImpl.netmap.ProtoMessage(),
			},
			MetaHeader: &protosession.ResponseMetaHeader{},
		}))
	})
}
