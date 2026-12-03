package main

import (
	"encoding/binary"
	"maps"
	"sync"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neofs-node/pkg/metrics"
	"github.com/nspcc-dev/neofs-node/pkg/morph/client"
	netmapClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/netmap"
	"github.com/nspcc-dev/neofs-node/pkg/services/control"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestBuildNetworkInfo(t *testing.T) {
	t.Run("zero", func(t *testing.T) {
		var (
			zeroCfg netmapClient.NetworkConfiguration
			ni      = buildNetworkInfo(2, 10, 15405, 1000, zeroCfg)
		)

		var decoded netmap.NetworkInfo
		require.NoError(t, decoded.FromProtoMessage(ni.ProtoMessage()))

		// known config values
		require.Zero(t, decoded.MaxObjectSize())
		require.Zero(t, decoded.StoragePrice())
		require.Zero(t, decoded.EpochDuration())
		require.Zero(t, decoded.ContainerFee())
		require.Zero(t, decoded.NamedContainerFee())
		require.Zero(t, decoded.NumberOfEigenTrustIterations())
		require.Zero(t, decoded.EigenTrustAlpha())
		require.Zero(t, decoded.WithdrawalFee())
		require.Zero(t, decoded.TombstoneLifetime())

		// raw config values (predefined)
		require.Len(t, maps.Collect(decoded.RawNetworkParameters()), 1)
		require.EqualValues(t, binary.LittleEndian.AppendUint64(nil, 0), decoded.RawNetworkParameter(netmapClient.AccessBoxFeeConfig))
	})

	t.Run("non-zero", func(t *testing.T) {
		const (
			maxObjectSize        = 64 << 20
			storagePrice         = 0
			epochDuration        = 240
			containerFee         = 1000
			containerAliasFee    = 500
			accessBoxFee         = 42
			eigenTrustIterations = 4
			eigenTrustAlpha      = 0.1
			withdrawalFee        = 0
			tombstoneLifetime    = 98786

			raw1K = "EmptyRaw"
			raw2K = "NonEmptyRaw"
			raw2V = "v"
		)

		var (
			cfg = netmapClient.NetworkConfiguration{
				MaxObjectSize:        maxObjectSize,
				StoragePrice:         storagePrice,
				EpochDuration:        epochDuration,
				ContainerFee:         containerFee,
				ContainerAliasFee:    containerAliasFee,
				AccessBoxFee:         accessBoxFee,
				EigenTrustIterations: eigenTrustIterations,
				EigenTrustAlpha:      eigenTrustAlpha,
				WithdrawalFee:        withdrawalFee,
				TombstoneLifetime:    tombstoneLifetime,
				Raw: []netmapClient.RawNetworkParameter{
					{Name: raw1K, Value: nil},
					{Name: raw2K, Value: []byte(raw2V)},
				},
			}

			ni = buildNetworkInfo(2, 10, 15405, 1000, cfg)
		)

		var decoded netmap.NetworkInfo
		require.NoError(t, decoded.FromProtoMessage(ni.ProtoMessage()))

		// known config values
		require.EqualValues(t, maxObjectSize, decoded.MaxObjectSize())
		require.EqualValues(t, storagePrice, decoded.StoragePrice())
		require.EqualValues(t, epochDuration, decoded.EpochDuration())
		require.EqualValues(t, containerFee, decoded.ContainerFee())
		require.EqualValues(t, containerAliasFee, decoded.NamedContainerFee())
		require.EqualValues(t, eigenTrustIterations, decoded.NumberOfEigenTrustIterations())
		require.EqualValues(t, eigenTrustAlpha, decoded.EigenTrustAlpha())
		require.EqualValues(t, withdrawalFee, decoded.WithdrawalFee())
		require.EqualValues(t, tombstoneLifetime, decoded.TombstoneLifetime())

		// raw config values (predefined)
		require.Len(t, maps.Collect(decoded.RawNetworkParameters()), 2)
		require.EqualValues(t, binary.LittleEndian.AppendUint64(nil, accessBoxFee), decoded.RawNetworkParameter(netmapClient.AccessBoxFeeConfig))
		require.Nil(t, decoded.RawNetworkParameter(raw1K))
		require.EqualValues(t, []byte(raw2V), decoded.RawNetworkParameter(raw2K))
	})
}

// newTestCfgWithoutChain returns a node with the given status in the network
// map, the heartbeat turned off and no connection to the chain: its requests
// fail with [client.ErrConnectionLost].
func newTestCfgWithoutChain(t *testing.T, inNetmap control.NetmapStatus) *cfg {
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
	c.cfgNetmap.state.setControlNetmapStatus(inNetmap)
	c.cfgNetmap.reBoostrapTurnedOff.Store(true)
	return c
}

func TestSetNetmapStatus_FailedOnlineAfterOffline(t *testing.T) {
	c := newTestCfgWithoutChain(t, control.NetmapStatus_OFFLINE)
	c.isMaintenance.Store(true)

	err := c.SetNetmapStatus(control.NetmapStatus_ONLINE)
	require.ErrorIs(t, err, client.ErrConnectionLost)
	require.True(t, c.cfgNetmap.reBoostrapTurnedOff.Load())
	require.True(t, c.isMaintenance.Load())
}

func TestSetNetmapStatus_NetmapBehind(t *testing.T) {
	for _, tc := range []struct {
		name string
		// what the network map has for the node, and what the node does
		inNetmap    control.NetmapStatus
		maintenance bool
		set         control.NetmapStatus
	}{
		{name: "online", inNetmap: control.NetmapStatus_ONLINE, maintenance: true, set: control.NetmapStatus_ONLINE},
		{name: "maintenance", inNetmap: control.NetmapStatus_MAINTENANCE, set: control.NetmapStatus_MAINTENANCE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCfgWithoutChain(t, tc.inNetmap)
			c.isMaintenance.Store(tc.maintenance)

			// the command is not taken for done; the request cannot be sent here
			err := c.SetNetmapStatus(tc.set)
			require.ErrorIs(t, err, client.ErrConnectionLost)
			if tc.set == control.NetmapStatus_ONLINE {
				// and a failed one changes nothing
				require.True(t, c.isMaintenance.Load())
				require.True(t, c.cfgNetmap.reBoostrapTurnedOff.Load())
			}
		})
	}
}

func TestStopMaintenance(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)

	var c cfg
	c.log = zap.New(core)
	c.cfgNetmap.state = newNetworkState(c.log, 0)

	c.stopMaintenance()
	require.Zero(t, logs.Len(), "the node was not in maintenance")

	c.startMaintenance()
	logs.TakeAll()

	c.stopMaintenance()
	require.False(t, c.isMaintenance.Load())
	require.Equal(t, 1, logs.Len())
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

func TestNetmapStatusMetric(t *testing.T) {
	reg := prometheus.NewRegistry()
	defaultReg := prometheus.DefaultRegisterer
	prometheus.DefaultRegisterer = reg
	t.Cleanup(func() { prometheus.DefaultRegisterer = defaultReg })

	s := newNetworkState(zap.NewNop(), 0)
	_ = metrics.NewNodeMetrics("any_version", func() int32 {
		return int32(s.controlNetmapStatus())
	})

	get := func() float64 {
		mfs, err := reg.Gather()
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

	require.EqualValues(t, control.NetmapStatus_STATUS_UNDEFINED, get())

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

// Node metrics can be registered once per process.
var testNodeMetrics = sync.OnceValue(func() *metrics.NodeMetrics {
	return metrics.NewNodeMetrics("", func() int32 { return 0 })
})

func TestSetInitialNetworkState_Maintenance(t *testing.T) {
	var online, maintenance netmap.NodeInfo
	online.SetOnline()
	maintenance.SetMaintenance()

	for _, tc := range []struct {
		name        string
		ni          *netmap.NodeInfo
		candidate   *netmap.NodeInfo
		relay       bool
		maintenance bool
	}{
		{name: "not in the network map"},
		{name: "online", ni: &online, candidate: &online},
		{name: "maintenance", ni: &maintenance, candidate: &maintenance, maintenance: true},
		{name: "online, no candidate record", ni: &online},
		{name: "maintenance, no candidate record", ni: &maintenance, maintenance: true},
		{name: "maintenance set, the network map is behind", ni: &online, candidate: &maintenance, maintenance: true},
		{name: "set online, the network map is behind", ni: &maintenance, candidate: &online},
		{name: "maintenance, relay mode", ni: &maintenance, candidate: &maintenance, relay: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := newNetworkState(zap.NewNop(), 0)
			state.metrics = testNodeMetrics()
			c := &cfg{
				internals: internals{log: zap.NewNop()},
				cfgNetmap: cfgNetmap{state: state, needBootstrap: !tc.relay},
			}

			setInitialNetworkState(c, 1, tc.ni, tc.candidate)
			require.Equal(t, tc.maintenance, c.isMaintenance.Load())
		})
	}
}

func TestNetmapStatus(t *testing.T) {
	for _, tc := range []struct {
		name        string
		inNetmap    control.NetmapStatus
		maintenance bool
		relay       bool
		exp         control.NetmapStatus
	}{
		{name: "undefined", exp: control.NetmapStatus_STATUS_UNDEFINED},
		{name: "online", inNetmap: control.NetmapStatus_ONLINE, exp: control.NetmapStatus_ONLINE},
		{name: "maintenance", inNetmap: control.NetmapStatus_MAINTENANCE, maintenance: true, exp: control.NetmapStatus_MAINTENANCE},
		{name: "set online, the network map is behind", inNetmap: control.NetmapStatus_MAINTENANCE, exp: control.NetmapStatus_ONLINE},
		{name: "maintenance set, the network map is behind", inNetmap: control.NetmapStatus_ONLINE, maintenance: true, exp: control.NetmapStatus_MAINTENANCE},
		{name: "not in the network map", inNetmap: control.NetmapStatus_OFFLINE, exp: control.NetmapStatus_OFFLINE},
		{name: "set offline from maintenance", inNetmap: control.NetmapStatus_OFFLINE, maintenance: true, exp: control.NetmapStatus_OFFLINE},
		{name: "relay mode", inNetmap: control.NetmapStatus_MAINTENANCE, relay: true, exp: control.NetmapStatus_MAINTENANCE},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var c cfg
			c.cfgNetmap.needBootstrap = !tc.relay
			c.cfgNetmap.state = newNetworkState(zap.NewNop(), 0)
			c.cfgNetmap.state.setControlNetmapStatus(tc.inNetmap)
			c.isMaintenance.Store(tc.maintenance)

			require.Equal(t, tc.exp, c.NetmapStatus())
		})
	}
}
