package main

import (
	"encoding/binary"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neofs-node/pkg/morph/client"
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

func TestSetNetmapStatus_FailedOnlineAfterOffline(t *testing.T) {
	key, err := keys.NewPrivateKey()
	require.NoError(t, err)

	nCli, err := netmapClient.NewFromMorph(&client.Client{}, [20]byte{})
	require.NoError(t, err)

	c := new(cfg)
	c.log = zap.NewNop()
	c.key = key
	c.nCli = nCli
	c.cfgNetmap.needBootstrap = true
	c.cfgNetmap.state = newNetworkState(c.log, 0)
	c.cfgNetmap.state.setControlNetmapStatus(control.NetmapStatus_OFFLINE)
	c.cfgNetmap.reBoostrapTurnedOff.Store(true)

	err = c.SetNetmapStatus(control.NetmapStatus_ONLINE)
	require.ErrorIs(t, err, client.ErrConnectionLost)
	require.True(t, c.cfgNetmap.reBoostrapTurnedOff.Load())
}

func TestLocalNodeInfoState(t *testing.T) {
	var online, maintenance netmap.NodeInfo
	online.SetOnline()
	maintenance.SetMaintenance()

	for _, tc := range []struct {
		name string
		// states of the node in the network map, in turn; nil is "not in it"
		inNetmap []*netmap.NodeInfo
		// maintenance was set on the node, the network map does not show it yet
		localMaintenance bool
		check            func(netmap.NodeInfo) bool
	}{
		{name: "never in the network map", check: netmap.NodeInfo.IsOffline},
		{name: "online", inNetmap: []*netmap.NodeInfo{&online}, check: netmap.NodeInfo.IsOnline},
		{name: "maintenance", inNetmap: []*netmap.NodeInfo{&maintenance}, check: netmap.NodeInfo.IsMaintenance},
		{name: "left the network map", inNetmap: []*netmap.NodeInfo{&online, nil}, check: netmap.NodeInfo.IsOffline},
		{name: "maintenance set, not in the network map yet", inNetmap: []*netmap.NodeInfo{&online}, localMaintenance: true, check: netmap.NodeInfo.IsOnline},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c cfg
			c.cfgNetmap.state = newNetworkState(zap.NewNop(), 0)
			// as built at start
			c.cfgNodeInfo.localInfo.SetOffline()
			c.cfgNodeInfo.localInfo.SetCapacity(42)

			for _, ni := range tc.inNetmap {
				c.cfgNetmap.state.setNodeInfo(ni)
			}
			if tc.localMaintenance {
				c.cfgNetmap.state.setControlNetmapStatus(control.NetmapStatus_MAINTENANCE)
			}

			ni, err := c.LocalNodeInfo()
			require.NoError(t, err)
			require.True(t, tc.check(ni))
			require.EqualValues(t, 42, ni.Capacity(), "the rest is the local info")
			require.True(t, c.cfgNodeInfo.localInfo.IsOffline(), "stored info must stay as it is")
		})
	}
}
