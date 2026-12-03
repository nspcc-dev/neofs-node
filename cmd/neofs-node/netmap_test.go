package main

import (
	"sync"
	"testing"

	"github.com/nspcc-dev/neofs-node/pkg/metrics"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// Node metrics can be registered once per process.
var testNodeMetrics = sync.OnceValue(func() *metrics.NodeMetrics { return metrics.NewNodeMetrics("") })

func TestSetInitialNetworkState_Maintenance(t *testing.T) {
	for _, tc := range []struct {
		name        string
		set         func(*netmap.NodeInfo)
		maintenance bool
	}{
		{name: "online", set: (*netmap.NodeInfo).SetOnline},
		{name: "maintenance", set: (*netmap.NodeInfo).SetMaintenance, maintenance: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := newNetworkState(zap.NewNop(), 0)
			state.metrics = testNodeMetrics()
			c := &cfg{
				internals: internals{log: zap.NewNop()},
				cfgNetmap: cfgNetmap{state: state},
			}

			var ni netmap.NodeInfo
			tc.set(&ni)

			setInitialNetworkState(c, 1, &ni)
			require.Equal(t, tc.maintenance, c.isMaintenance.Load())
		})
	}
}
