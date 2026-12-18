package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient"
	netmaprpc "github.com/nspcc-dev/neofs-contract/rpc/netmap"
	"github.com/nspcc-dev/neofs-node/pkg/metrics"
	netmapClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/netmap"
	"github.com/nspcc-dev/neofs-node/pkg/morph/event"
	netmapEvent "github.com/nspcc-dev/neofs-node/pkg/morph/event/netmap"
	"github.com/nspcc-dev/neofs-node/pkg/network"
	"github.com/nspcc-dev/neofs-node/pkg/network/cache"
	"github.com/nspcc-dev/neofs-node/pkg/services/control"
	netmapService "github.com/nspcc-dev/neofs-node/pkg/services/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	protonetmap "github.com/nspcc-dev/neofs-sdk-go/proto/netmap"
	"go.uber.org/zap"
	"google.golang.org/grpc"
)

// defaultEpochDuration is a default epoch duration to replace zero from FS chain.
const defaultEpochDuration = 240

// primary solution of local network state dump.
type networkState struct {
	l *zap.Logger

	epoch         atomic.Uint64
	block         atomic.Uint32
	epochDuration atomic.Uint64
	magicNumber   uint64

	controlNetStatus atomic.Value // control.NetmapStatus

	nodeInfo atomic.Value // *netmap.NodeInfo

	metrics *metrics.NodeMetrics
}

func newNetworkState(l *zap.Logger, magicNumber uint64) *networkState {
	var nmStatus atomic.Value
	nmStatus.Store(control.NetmapStatus_STATUS_UNDEFINED)

	return &networkState{
		l:                l,
		controlNetStatus: nmStatus,
		magicNumber:      magicNumber,
	}
}

func (s *networkState) ChainMagicNumber() uint64 {
	return s.magicNumber
}

func (s *networkState) CurrentEpoch() uint64 {
	return s.epoch.Load()
}

func (s *networkState) CurrentBlock() uint32 {
	return s.block.Load()
}

func (s *networkState) CurrentEpochDuration() uint64 {
	return s.epochDuration.Load()
}

func (s *networkState) setCurrentEpoch(v uint64) {
	s.epoch.Store(v)

	s.metrics.SetEpoch(v)
}

func (s *networkState) updateEpochDuration(v uint64) {
	if v != 0 {
		s.epochDuration.Store(v)
		return
	}

	s.l.Warn("zero epoch duration received, fallback to default value", zap.Uint64("applied default value", defaultEpochDuration))
	s.epochDuration.Store(defaultEpochDuration)
}

func (s *networkState) setNodeInfo(ni *netmap.NodeInfo) {
	ctrlNetSt := control.NetmapStatus_STATUS_UNDEFINED

	if ni != nil {
		s.nodeInfo.Store(*ni)

		switch {
		case ni.IsOnline():
			ctrlNetSt = control.NetmapStatus_ONLINE
		case ni.IsOffline():
			ctrlNetSt = control.NetmapStatus_OFFLINE
		case ni.IsMaintenance():
			ctrlNetSt = control.NetmapStatus_MAINTENANCE
		}
	} else {
		ctrlNetSt = control.NetmapStatus_OFFLINE

		niRaw := s.nodeInfo.Load()
		if niRaw != nil {
			niOld := niRaw.(netmap.NodeInfo)

			// nil ni means that the node is not included
			// in the netmap
			niOld.SetOffline()

			s.nodeInfo.Store(niOld)
		}
	}

	s.setControlNetmapStatus(ctrlNetSt)
}

// sets the current node state to the given value. Subsequent cfg.bootstrap
// calls will process this value to decide what status node should set in the
// network.
func (s *networkState) setControlNetmapStatus(st control.NetmapStatus) {
	s.controlNetStatus.Store(st)
}

func (s *networkState) controlNetmapStatus() (res control.NetmapStatus) {
	return s.controlNetStatus.Load().(control.NetmapStatus)
}

func (s *networkState) getNodeInfo() (res netmap.NodeInfo, ok bool) {
	v := s.nodeInfo.Load()
	if v != nil {
		res, ok = v.(netmap.NodeInfo)
		if !ok {
			panic(fmt.Sprintf("unexpected value in atomic node info state: %T", v))
		}
	}

	return
}

func initNetmapService(c *cfg) {
	c.cfgNodeInfo.localInfoLock.Lock()

	network.WriteToNodeInfo(c.localAddr, &c.cfgNodeInfo.localInfo)
	c.cfgNodeInfo.localInfo.SetPublicKey(c.key.PublicKey().Bytes())
	fatalOnErr(parseAttributes(c))
	c.cfgNodeInfo.localInfo.SetOffline()

	c.cfgNodeInfo.localInfoLock.Unlock()

	if c.cfgMorph.client == nil {
		initMorphComponents(c)
	}

	initNetmapState(c)

	server := netmapService.New(&c.key.PrivateKey, c.networkState.magicNumber, c, &c.chainTime)

	c.cfgGRPC.registerService(func(srv *grpc.Server) {
		protonetmap.RegisterNetmapServiceServer(srv, server)
	})

	addNewEpochNotificationHandler(c, func(ev event.Event) {
		c.cfgNetmap.state.setCurrentEpoch(ev.(netmapEvent.NewEpoch).EpochNumber())
	})

	addNetmapChangedNotificationHandler(c, func(ev event.Event) {
		v := ev.(netmapEvent.NetmapChanged).NetmapVersion()
		if v <= 0 {
			c.log.Warn("netmap change event with non-positive version, skip", zap.Int("version", v))
			return
		}

		var (
			epoch   uint64
			ni      *netmap.NodeInfo
			err     error
			retries uint64
		)

		expBackoff := backoff.NewExponentialBackOff()

		err = backoff.RetryNotify(
			func() error {
				retries++

				if epoch == 0 {
					epoch, err = c.nCli.Epoch()
					if err != nil {
						if errors.Is(err, rpcclient.ErrWSConnLost) {
							return backoff.Permanent(err)
						}
						return fmt.Errorf("fetching actual epoch number: %w", err)
					}
				}

				ni, err = c.netmapLocalNodeState(uint64(v), epoch)
				if errors.Is(err, rpcclient.ErrWSConnLost) {
					return backoff.Permanent(err)
				}
				return err
			},
			expBackoff,
			func(err error, d time.Duration) {
				c.log.Info("retrying due to error", zap.Int("netmapVersion", v), zap.Error(err), zap.Duration("retry-after", d))
			})
		if err != nil {
			c.log.Error("could not update node state on netmap change after retries",
				zap.Int("version", v),
				zap.Uint64("retries", retries),
				zap.Error(err),
			)

			return
		}

		c.handleLocalNodeInfoFromNetwork(ni)
	})

	addNewEpochAsyncNotificationHandler(c, func(ev event.Event) {
		if !c.needBootstrap() || c.cfgNetmap.reBoostrapTurnedOff.Load() { // fixes #470
			return
		}

		err := c.heartbeat()
		if err != nil {
			c.log.Warn("can't send heartbeat tx", zap.Error(err))
			if errors.Is(err, errIncorrectStatus) {
				err = c.bootstrapOnline()
				if err != nil {
					c.log.Warn("can't send bootstrap tx", zap.Error(err))
				}
			}
		}
	})

	addNewEpochAsyncNotificationHandler(c, func(ev event.Event) {
		err := makeNotaryDeposit(c)
		if err != nil {
			c.log.Error("could not make notary deposit",
				zap.Error(err),
			)
		}
	})

	addNetmapChangedNotificationHandler(c, func(ev event.Event) {
		version := ev.(netmapEvent.NetmapChanged).NetmapVersion()
		l := c.log.With(zap.Int("netmapVersion", version))
		l.Info("new network map event, requesting it to sync SN connection caches...")

		nm, err := c.netMapSource.NetMap()
		if err != nil {
			l.Info("failed to get network map to sync SN connection cache", zap.Error(err))
			return
		}

		nodes := nm.Nodes()
		local := slices.IndexFunc(nodes, func(node netmap.NodeInfo) bool { return c.IsLocalKey(node.PublicKey()) })
		var wg sync.WaitGroup
		l.Info("syncing SN connection caches with the new network map...")
		for _, cl := range []*cache.Clients{c.clientCache, c.putClientCache, c.bgClientCache} {
			wg.Go(func() {
				cl.SyncWithNewNetmap(c.ctx, nodes, local)
			})
		}
		wg.Wait()
		l.Info("finished syncing SN connection caches with the new network map")
	})
}

// bootstrapNode adds current node to the Network map.
// Must be called after initNetmapService.
func bootstrapNode(c *cfg) {
	if c.needBootstrap() {
		var netInfo, inMap = c.cfgNetmap.state.getNodeInfo()

		c.cfgNodeInfo.localInfoLock.RLock()
		var (
			localAddresses = slices.Collect(c.cfgNodeInfo.localInfo.NetworkEndpoints())
			localAttrs     = c.cfgNodeInfo.localInfo.GetAttributes()
		)
		c.cfgNodeInfo.localInfoLock.RUnlock()

		var (
			sameAttrs     = nodeAttrsEqual(localAttrs, netInfo.GetAttributes())
			sameAddresses = slices.Equal(localAddresses, slices.Collect(netInfo.NetworkEndpoints()))
			isOffline     = c.cfgNetmap.state.controlNetmapStatus() == control.NetmapStatus_OFFLINE
		)
		if isOffline || !inMap || !sameAttrs || !sameAddresses {
			c.log.Info("bootstrapping node", zap.Bool("offline", isOffline), zap.Bool("inMap", inMap), zap.Bool("sameAttributes", sameAttrs), zap.Bool("sameAddresses", sameAddresses))
			err := c.bootstrapOnline()
			fatalOnErrDetails("bootstrap error", err)
		} else {
			c.log.Info("network map contains this node, sending heartbeat")
			err := c.heartbeat()
			if err != nil {
				// Not as critical as the one above, will be
				// updated the next epoch.
				c.log.Warn("heartbeat error", zap.Error(err))
			}
		}
	}
}

func addNetmapNotificationHandler(c *cfg, sTyp string, h event.Handler) {
	typ := event.TypeFromString(sTyp)

	if c.cfgNetmap.subscribers == nil {
		c.cfgNetmap.subscribers = make(map[event.Type][]event.Handler, 1)
	}

	c.cfgNetmap.subscribers[typ] = append(c.cfgNetmap.subscribers[typ], h)
}

func setNetmapNotificationParser(c *cfg, sTyp string, p event.NotificationParser) {
	typ := event.TypeFromString(sTyp)

	if c.cfgNetmap.parsers == nil {
		c.cfgNetmap.parsers = make(map[event.Type]event.NotificationParser, 1)
	}

	c.cfgNetmap.parsers[typ] = p
}

// initNetmapState inits current Network map state.
// Must be called after Morph components initialization.
func initNetmapState(c *cfg) {
	epoch, ni, err := getNetworkState(c)
	fatalOnErrDetails("getting network state", err)

	stateWord := "undefined"

	if ni != nil {
		switch {
		case ni.IsOnline():
			stateWord = "online"
		case ni.IsOffline():
			stateWord = "offline"
		case ni.IsMaintenance():
			stateWord = "maintenance"
		}
	}

	c.log.Info("initial network state",
		zap.Uint64("epoch", epoch),
		zap.String("state", stateWord),
	)

	updateLocalState(c, epoch, ni)
	c.restoreMaintenance(ni, c.localCandidate)
}

// localCandidate returns the candidate record of the node if any. Its state
// can be ahead of the network map.
func (c *cfg) localCandidate() (*netmap.NodeInfo, error) {
	candidates, err := c.nCli.GetCandidates()
	if err != nil {
		return nil, err
	}

	for i := range candidates {
		if bytes.Equal(candidates[i].PublicKey(), c.binPublicKey) {
			return &candidates[i], nil
		}
	}

	return nil, nil
}

// restoreMaintenance starts the maintenance of a node that is in the network
// map if its candidate record says so, or its network map entry if there is
// no record or it cannot be read. For the start only: a later network map
// must not override a status command.
func (c *cfg) restoreMaintenance(ni *netmap.NodeInfo, candidate func() (*netmap.NodeInfo, error)) {
	if !c.needBootstrap() || ni == nil {
		return
	}

	cand, err := candidate()
	if err != nil {
		c.log.Warn("could not get candidate record of the node, going by its network map entry", zap.Error(err))
	} else if cand != nil {
		ni = cand
	}

	if ni.IsMaintenance() {
		c.startMaintenance()
	}
}

func getNetworkState(c *cfg) (uint64, *netmap.NodeInfo, error) {
	epoch, err := c.nCli.Epoch()
	if err != nil {
		return 0, nil, fmt.Errorf("could not get current epoch number: %w", err)
	}

	v, err := c.nCli.NetmapVersion()
	if err != nil {
		return 0, nil, fmt.Errorf("could not get current netmap version: %w", err)
	}

	ni, err := c.netmapLocalNodeState(v, epoch)
	if err != nil {
		return 0, nil, fmt.Errorf("could not init network state: %w", err)
	}

	return epoch, ni, nil
}

func updateLocalState(c *cfg, epoch uint64, ni *netmap.NodeInfo) {
	c.cfgNetmap.state.setCurrentEpoch(epoch)
	c.cfgNetmap.startEpoch = epoch
	c.handleLocalNodeInfoFromNetwork(ni)
}

func (c *cfg) netmapLocalNodeState(version, epoch uint64) (*netmap.NodeInfo, error) {
	// calculate current network state
	nm, err := c.nCli.NetmapByVersion(version)
	if err != nil {
		return nil, err
	}

	nm.SetEpoch(epoch)
	nm.SetVersion(version)
	c.netMap.Store(*nm)

	nmNodes := nm.Nodes()
	for i := range nmNodes {
		if bytes.Equal(nmNodes[i].PublicKey(), c.binPublicKey) {
			return &nmNodes[i], nil
		}
	}

	return nil, nil
}

// addNewEpochNotificationHandler adds handler that will be executed synchronously.
func addNewEpochNotificationHandler(c *cfg, h event.Handler) {
	addNetmapNotificationHandler(c, newEpochNotification, h)
}

// addNewEpochAsyncNotificationHandler adds handler that will be executed asynchronously via netmap workerPool.
func addNewEpochAsyncNotificationHandler(c *cfg, h event.Handler) {
	addNetmapNotificationHandler(
		c,
		newEpochNotification,
		event.WorkerPoolHandler(
			c.cfgNetmap.workerPool,
			h,
			c.log,
		),
	)
}

func addNetmapChangedNotificationHandler(c *cfg, h event.Handler) {
	addNetmapNotificationHandler(c, newNetmapVersionNotification, h)
}

var errRelayBootstrap = errors.New("setting netmap status is forbidden in relay mode")

func (c *cfg) SetNetmapStatus(st control.NetmapStatus) error {
	if !c.needBootstrap() {
		return errRelayBootstrap
	}

	var currentStatus = c.cfgNetmap.state.controlNetmapStatus()

	// the kept status can be behind the previous command. After `offline` it is
	// the old one until the node is out of the network map: `online` is not a
	// repetition then
	if currentStatus == st && c.statusToAnnounce() == st &&
		(st != control.NetmapStatus_ONLINE || !c.cfgNetmap.reBoostrapTurnedOff.Load()) {
		return nil // no-op
	}

	if currentStatus == control.NetmapStatus_OFFLINE {
		if st != control.NetmapStatus_ONLINE {
			return errors.New("can't add non-online node to map")
		}
		err := c.bootstrapOnline()
		if err == nil {
			c.cfgNetmap.reBoostrapTurnedOff.Store(false)
		}
		return err
	}

	switch st {
	case control.NetmapStatus_OFFLINE:
		c.cfgNetmap.reBoostrapTurnedOff.Store(true)
		return c.updateNetMapState(nil)
	case control.NetmapStatus_MAINTENANCE:
		c.cfgNetmap.reBoostrapTurnedOff.Store(false)
		return c.setMaintenanceStatus()
	case control.NetmapStatus_ONLINE:
		leaving := c.cfgNetmap.reBoostrapTurnedOff.Swap(false)
		c.stopMaintenance()
		if leaving {
			// the offline request removes the candidate record, which a state
			// update needs
			return c.registerOnline()
		}
		return c.updateNetMapState(netmaprpc.NodeStateOnline)
	default:
		return fmt.Errorf("unsupported status %v", st)
	}
}

func (c *cfg) setMaintenanceStatus() error {
	c.startMaintenance()

	err := c.updateNetMapState(netmaprpc.NodeStateMaintenance)
	if err != nil {
		return fmt.Errorf("local maintenance is started, but state is not updated in the network: %w", err)
	}

	return nil
}

// calls UpdatePeerState operation of Netmap contract's client for the local node.
// State setter is used to specify node state to switch to.
func (c *cfg) updateNetMapState(state *big.Int) error {
	return c.nCli.UpdatePeerState(c.key.PublicKey().Bytes(), state)
}

func (c *cfg) GetNetworkInfo() (netmap.NetworkInfo, error) {
	magic, err := c.cfgMorph.client.MagicNumber()
	if err != nil {
		return netmap.NetworkInfo{}, err
	}

	msPerBlock, err := c.cfgMorph.client.MsPerBlock()
	if err != nil {
		return netmap.NetworkInfo{}, fmt.Errorf("ms per block: %w", err)
	}

	netInfoMorph, err := c.nCli.ReadNetworkConfiguration()
	if err != nil {
		return netmap.NetworkInfo{}, fmt.Errorf("read network configuration using netmap contract client: %w", err)
	}

	netmapVersion, err := c.nCli.NetmapVersion()
	if err != nil {
		return netmap.NetworkInfo{}, fmt.Errorf("get netmap version: %w", err)
	}

	return buildNetworkInfo(netmapVersion, c.networkState.CurrentEpoch(), uint64(magic), msPerBlock, netInfoMorph), nil
}

func buildNetworkInfo(netmapVersion, currentEpoch, magic uint64, msPerBlock int64, netInfoMorph netmapClient.NetworkConfiguration) netmap.NetworkInfo {
	var ni netmap.NetworkInfo
	ni.SetNetmapVersion(netmapVersion)
	ni.SetCurrentEpoch(currentEpoch)
	ni.SetMagicNumber(magic)
	ni.SetMsPerBlock(msPerBlock)
	ni.SetMaxObjectSize(netInfoMorph.MaxObjectSize)
	ni.SetStoragePrice(netInfoMorph.StoragePrice)
	ni.SetEpochDuration(netInfoMorph.EpochDuration)
	ni.SetContainerFee(netInfoMorph.ContainerFee)
	ni.SetNamedContainerFee(netInfoMorph.ContainerAliasFee)
	ni.SetNumberOfEigenTrustIterations(netInfoMorph.EigenTrustIterations)
	ni.SetEigenTrustAlpha(netInfoMorph.EigenTrustAlpha)
	ni.SetWithdrawalFee(netInfoMorph.WithdrawalFee)
	ni.SetTombstoneLifetime(netInfoMorph.TombstoneLifetime)
	ni.SetRawNetworkParameter(netmapClient.AccessBoxFeeConfig, binary.LittleEndian.AppendUint64(nil, netInfoMorph.AccessBoxFee))

	for i := range netInfoMorph.Raw {
		if len(netInfoMorph.Raw[i].Value) > 0 {
			ni.SetRawNetworkParameter(netInfoMorph.Raw[i].Name, netInfoMorph.Raw[i].Value)
		}
	}

	return ni
}

func (c *cfg) reloadNodeAttributes() error {
	c.cfgNodeInfo.localInfoLock.Lock()

	oldAttrs := c.cfgNodeInfo.localInfo.GetAttributes()

	c.cfgNodeInfo.localInfo.SetAttributes(nil)

	err := writeSystemAttributes(c)
	if err == nil {
		err = parseAttributes(c)
	}
	if err != nil {
		c.cfgNodeInfo.localInfo.SetAttributes(oldAttrs)
		c.cfgNodeInfo.localInfoLock.Unlock()
		return err
	}

	newAttrs := c.cfgNodeInfo.localInfo.GetAttributes()

	c.cfgNodeInfo.localInfoLock.Unlock()

	if nodeAttrsEqual(oldAttrs, newAttrs) {
		return nil
	}

	return c.bootstrapOnline()
}
