package main

import (
	"net"

	"github.com/nspcc-dev/neofs-node/pkg/services/control"
	controlSvc "github.com/nspcc-dev/neofs-node/pkg/services/control/server"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

func initControlService(c *cfg) {
	endpoint := c.appCfg.Control.GRPC.Endpoint
	if endpoint == "" {
		return
	}

	pubs := c.appCfg.Control.AuthorizedKeys
	rawPubs := make([][]byte, 0, len(pubs)+1) // +1 for node key

	rawPubs = append(rawPubs, c.key.PublicKey().Bytes())

	for i := range pubs {
		rawPubs = append(rawPubs, pubs[i].Bytes())
	}

	c.control = controlSvc.New(&c.key.PrivateKey, rawPubs, c, c.log)

	lis, err := net.Listen("tcp", endpoint)
	if err != nil {
		c.log.Error("can't listen gRPC endpoint (control)", zap.Error(err))
		return
	}

	c.cfgControlService.server = grpc.NewServer()

	control.RegisterControlServiceServer(c.cfgControlService.server, c.control)
	c.wg.Go(func() {
		runAndLog(c, "control", false, func(c *cfg) {
			fatalOnErr(c.cfgControlService.server.Serve(lis))
		})
	})
}

func (c *cfg) stopControlGRPC() {
	if srv := c.cfgControlService.server; srv != nil {
		stopGRPC("NeoFS Control API", srv, c.log)
	}
}

// NetmapStatus returns the status of the node in the network map. The network
// map can be behind the last command, so whether a node that is in it is under
// maintenance or online is told by the node's own state.
func (c *cfg) NetmapStatus() control.NetmapStatus {
	switch st := c.cfgNetmap.state.controlNetmapStatus(); {
	case !c.needBootstrap() || st != control.NetmapStatus_MAINTENANCE && st != control.NetmapStatus_ONLINE:
		return st
	case c.isMaintenance.Load():
		return control.NetmapStatus_MAINTENANCE
	default:
		return control.NetmapStatus_ONLINE
	}
}

func (c *cfg) setHealthStatus(st control.HealthStatus) {
	c.healthStatus.Store(int32(st))

	c.metricsCollector.SetHealth(int32(st))
}

func (c *cfg) HealthStatus() control.HealthStatus {
	return control.HealthStatus(c.healthStatus.Load())
}

func (c *cfg) SetPolicerConsistency(consistent bool) {
	c.metricsCollector.SetPolicerConsistencyState(consistent)
}

func (c *cfg) SetPolicerOptimalPlacement(optimal bool) {
	c.metricsCollector.SetPolicerOptimalPlacementState(optimal)
}

func (c *cfg) IncPolicerCycleCount() {
	c.metricsCollector.IncPolicerCycleCount()
}

func (c *cfg) IncPolicerObjectProcessed(isEC bool) {
	c.metricsCollector.IncPolicerObjectProcessed(isEC)
}

func (c *cfg) IncPolicerObjectReplicated(isEC bool) {
	c.metricsCollector.IncPolicerObjectReplicated(isEC)
}

func (c *cfg) IncPolicerObjectDeleted(isEC bool) {
	c.metricsCollector.IncPolicerObjectDeleted(isEC)
}

func (c *cfg) IncPolicerObjectRelocated() {
	c.metricsCollector.IncPolicerObjectRelocated()
}
