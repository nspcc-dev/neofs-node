package main

import (
	"encoding/binary"
	"testing"

	netmapClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/netmap"
	"github.com/nspcc-dev/neofs-node/pkg/services/control"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestBuildNetworkInfo(t *testing.T) {
	for _, tc := range []struct {
		name         string
		accessBoxFee uint64
	}{
		{name: "zero AccessBoxFee", accessBoxFee: 0},
		{name: "non-zero AccessBoxFee", accessBoxFee: 42},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := netmapClient.NetworkConfiguration{
				MaxObjectSize:        64 << 20,
				StoragePrice:         0,
				EpochDuration:        240,
				ContainerFee:         1000,
				ContainerAliasFee:    500,
				AccessBoxFee:         tc.accessBoxFee,
				EigenTrustIterations: 4,
				EigenTrustAlpha:      0.1,
				WithdrawalFee:        0,
				Raw: []netmapClient.RawNetworkParameter{
					{Name: "EmptyRaw", Value: nil},
					{Name: "NonEmptyRaw", Value: []byte("v")},
				},
			}

			ni := buildNetworkInfo(2, 10, 15405, 1000, cfg)

			var decoded netmap.NetworkInfo
			require.NoError(t, decoded.FromProtoMessage(ni.ProtoMessage()))
			require.Equal(t, binary.LittleEndian.AppendUint64(nil, tc.accessBoxFee),
				decoded.RawNetworkParameter(netmapClient.AccessBoxFeeConfig))
			require.Nil(t, decoded.RawNetworkParameter("EmptyRaw"))
			require.Equal(t, []byte("v"), decoded.RawNetworkParameter("NonEmptyRaw"))
		})
	}
}

func TestLocalNodeInfoState(t *testing.T) {
	for _, tc := range []struct {
		status control.NetmapStatus
		check  func(netmap.NodeInfo) bool
	}{
		{status: control.NetmapStatus_STATUS_UNDEFINED, check: netmap.NodeInfo.IsOffline},
		{status: control.NetmapStatus_OFFLINE, check: netmap.NodeInfo.IsOffline},
		{status: control.NetmapStatus_ONLINE, check: netmap.NodeInfo.IsOnline},
		{status: control.NetmapStatus_MAINTENANCE, check: netmap.NodeInfo.IsMaintenance},
	} {
		t.Run(tc.status.String(), func(t *testing.T) {
			var c cfg
			c.cfgNetmap.state = newNetworkState(zap.NewNop(), 0)
			// as built at start
			c.cfgNodeInfo.localInfo.SetOffline()

			c.cfgNetmap.state.setControlNetmapStatus(tc.status)

			ni, err := c.LocalNodeInfo()
			require.NoError(t, err)
			require.True(t, tc.check(ni))
			require.True(t, c.cfgNodeInfo.localInfo.IsOffline(), "stored info must stay as it is")
		})
	}
}
