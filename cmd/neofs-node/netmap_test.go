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
