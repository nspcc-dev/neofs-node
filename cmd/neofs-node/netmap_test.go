package main

import (
	"encoding/binary"
	"testing"

	"github.com/nspcc-dev/neofs-node/pkg/metrics"
	netmapClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/netmap"
	"github.com/nspcc-dev/neofs-node/pkg/services/control"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/prometheus/client_golang/prometheus"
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

func TestNetmapStatusMetric(t *testing.T) {
	s := newNetworkState(zap.NewNop(), 0)
	s.metrics = metrics.NewNodeMetrics("any_version")

	get := func() float64 {
		mfs, err := prometheus.DefaultGatherer.Gather()
		require.NoError(t, err)
		for _, mf := range mfs {
			if mf.GetName() == "neofs_node_state_netmap_status" {
				require.Len(t, mf.GetMetric(), 1)
				return mf.GetMetric()[0].GetGauge().GetValue()
			}
		}
		require.FailNow(t, "netmap status metric is not registered")
		return 0
	}

	var ni netmap.NodeInfo

	ni.SetOnline()
	s.setNodeInfo(&ni)
	require.EqualValues(t, control.NetmapStatus_ONLINE, get())

	ni.SetMaintenance()
	s.setNodeInfo(&ni)
	require.EqualValues(t, control.NetmapStatus_MAINTENANCE, get())

	s.setNodeInfo(nil)
	require.EqualValues(t, control.NetmapStatus_OFFLINE, get())

	s.setControlNetmapStatus(control.NetmapStatus_MAINTENANCE)
	require.EqualValues(t, control.NetmapStatus_MAINTENANCE, get())
}
