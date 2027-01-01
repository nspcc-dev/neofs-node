package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	blobstorconfig "github.com/nspcc-dev/neofs-node/cmd/neofs-node/config/engine/shard/blobstor"
	containercore "github.com/nspcc-dev/neofs-node/pkg/core/container"
	metachaincore "github.com/nspcc-dev/neofs-node/pkg/core/metachain"
	netmapcore "github.com/nspcc-dev/neofs-node/pkg/core/netmap"
	cntClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/container"
	"github.com/nspcc-dev/neofs-node/pkg/morph/event"
	"github.com/nspcc-dev/neofs-node/pkg/network"
	"github.com/nspcc-dev/neofs-node/pkg/services/meta"
	getsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/get"
	"github.com/nspcc-dev/neofs-node/pkg/services/sidechain"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

type neofsNetwork struct {
	key []byte

	cnrClient  *cntClient.Client
	containers containercore.Source
	network    netmapcore.Source
	header     *getsvc.Service

	m          sync.RWMutex
	prevCnrs   []cid.ID
	prevNetMap *netmap.NetMap
	prevRes    map[cid.ID]struct{}
}

func (c *neofsNetwork) Epoch() (uint64, error) {
	return c.network.Epoch()
}

func (c *neofsNetwork) Head(ctx context.Context, cID cid.ID, oID oid.ID) (object.Object, error) {
	var hw headerWriter
	var hPrm getsvc.HeadPrm
	hPrm.SetHeaderWriter(&hw)
	hPrm.WithAddress(oid.NewAddress(cID, oID))

	err := c.header.Head(ctx, hPrm)
	if err != nil {
		return object.Object{}, err
	}

	return *hw.h, nil
}

func (c *neofsNetwork) IsMineWithMeta(id cid.ID, _ []byte) (bool, error) {
	curEpoch, err := c.network.Epoch()
	if err != nil {
		return false, fmt.Errorf("read current NeoFS epoch: %w", err)
	}
	networkMap, err := c.network.GetNetMapByEpoch(curEpoch)
	if err != nil {
		return false, fmt.Errorf("read network map at the current epoch #%d: %w", curEpoch, err)
	}
	cnr, err := c.containers.Get(id)
	if err != nil {
		return false, fmt.Errorf("get container: %w", err)
	}
	return c.isMineWithMeta(id, cnr, networkMap), nil
}

func (c *neofsNetwork) isMineWithMeta(id cid.ID, cnr container.Container, networkMap *netmap.NetMap) bool {
	const metaOnChainAttr = "__NEOFS__METAINFO_CONSISTENCY"
	switch cnr.Attribute(metaOnChainAttr) {
	case "optimistic", "strict":
	default:
		return false
	}

	return isContainerMine(id, cnr, networkMap, c.key)
}

func isContainerMine(id cid.ID, cnr container.Container, networkMap *netmap.NetMap, myKey []byte) bool {
	nodeSets, err := networkMap.ContainerNodes(cnr.PlacementPolicy(), id)
	if err != nil {
		return false
	}

	for _, nodeSet := range nodeSets {
		for _, node := range nodeSet {
			if bytes.Equal(node.PublicKey(), myKey) {
				return true
			}
		}
	}

	return false
}

// listCurrent returns containers with enabled metadata which the node belongs to
// at the current epoch.
func (c *neofsNetwork) listCurrent() (map[cid.ID]struct{}, error) {
	e, err := c.network.Epoch()
	if err != nil {
		return nil, fmt.Errorf("read current NeoFS epoch: %w", err)
	}
	return c.List(e)
}

// isContainerRemoved checks container presence in the FS chain bypassing caches.
func (c *neofsNetwork) isContainerRemoved(id cid.ID) (bool, error) {
	_, err := c.cnrClient.Get(id[:])
	if errors.Is(err, apistatus.ErrContainerNotFound) {
		return true, nil
	}
	return false, err
}

func (c *neofsNetwork) List(e uint64) (map[cid.ID]struct{}, error) {
	actualContainers, err := c.cnrClient.List(nil)
	if err != nil {
		return nil, fmt.Errorf("read containers: %w", err)
	}
	networkMap, err := c.network.GetNetMapByEpoch(e)
	if err != nil {
		return nil, fmt.Errorf("read network map at the epoch #%d: %w", e, err)
	}

	c.m.RLock()
	if c.prevNetMap != nil && c.prevCnrs != nil && slices.Equal(c.prevCnrs, actualContainers) {
		netmapSame := slices.EqualFunc(c.prevNetMap.Nodes(), networkMap.Nodes(), func(n1 netmap.NodeInfo, n2 netmap.NodeInfo) bool {
			return bytes.Equal(n1.PublicKey(), n2.PublicKey())
		})
		if netmapSame {
			c.m.RUnlock()
			return c.prevRes, nil
		}
	}
	c.m.RUnlock()

	var locM sync.Mutex
	res := make(map[cid.ID]struct{})
	var incomplete atomic.Bool
	var wg errgroup.Group
	wg.SetLimit(100)
	for _, cID := range actualContainers {
		wg.Go(func() error {
			cnr, err := c.containers.Get(cID)
			if err != nil {
				if errors.Is(err, apistatus.ErrContainerNotFound) {
					// either removed after listing or not in the cache yet
					incomplete.Store(true)
					return nil
				}
				return fmt.Errorf("get container %s: %w", cID, err)
			}

			if c.isMineWithMeta(cID, cnr, networkMap) {
				locM.Lock()
				res[cID] = struct{}{}
				locM.Unlock()
			}

			return nil
		})
	}

	err = wg.Wait()
	if err != nil {
		return nil, err
	}

	if incomplete.Load() {
		return res, nil
	}

	c.m.Lock()
	c.prevCnrs = actualContainers
	c.prevNetMap = networkMap
	c.prevRes = res
	c.m.Unlock()

	return res, nil
}

func initMeta(c *cfg) {
	if c.appCfg.Meta.Path == "" {
		c.log.Info("consistent metadata turned off")
		return
	}

	v, err := c.cfgMorph.client.GetVersion()
	fatalOnErr(err)

	fsChainProtocol := v.Protocol
	seedList := fsChainProtocol.SeedList
	if c.appCfg.Meta.SeedPort != 0 {
		seedList, err = network.ChangePort(seedList, c.appCfg.Meta.SeedPort)
		if err != nil {
			fatalOnErr(fmt.Errorf("cannot apply new metadata chain seed ports to the FS chain ones: %w", err))
		}
	}

	var batchFlushInterval = blobstorconfig.DefaultFlushInterval
	if c.appCfg.Storage.Default.Blobstor.FlushInterval > 0 {
		batchFlushInterval = c.appCfg.Storage.Default.Blobstor.FlushInterval
	}
	neofsNet := &neofsNetwork{
		key:        c.binPublicKey,
		cnrClient:  c.cCli,
		containers: c.cnrSrc,
		network:    c.netMapSource,
		header:     c.cfgObject.getSvc,
	}
	c.metaService, err = meta.New(meta.Parameters{
		Logger:             c.log.With(zap.String("component", "metadata service")),
		Path:               c.appCfg.Meta.Path,
		Network:            neofsNet,
		FlushBatchInterval: batchFlushInterval,
	})
	fatalOnErr(err)

	c.metaChains, err = sidechain.NewManager(sidechain.ManagerParams{
		Logger:       c.log.With(zap.String("component", "metadata chain (SN)")),
		Path:         c.appCfg.Meta.Path,
		Address:      c.appCfg.Meta.Address,
		FSChainMagic: uint32(fsChainProtocol.Network),
		Protocol: metachaincore.ProtocolParams{
			Committee:                   fsChainProtocol.StandbyCommittee,
			Seeds:                       seedList,
			MaxTraceableBlocks:          fsChainProtocol.MaxTraceableBlocks,
			MaxValidUntilBlockIncrement: fsChainProtocol.MaxValidUntilBlockIncrement,
		},
		Containers:       neofsNet.listCurrent,
		ContainerRemoved: neofsNet.isContainerRemoved,
		OnStart:          func(id cid.ID, ch *sidechain.SideChain) { c.metaService.AddChain(id, ch) },
		OnStop:           c.metaService.RemoveChain,
		OnRemove:         c.metaService.DeleteContainer,
	})
	fatalOnErr(err)

	update := func(event.Event) { c.metaChains.Update() }
	addNewEpochAsyncNotificationHandler(c, update)
	addNetmapChangedNotificationHandler(c, update)
	subscribeToContainerCreation(c, func(cid.ID, user.ID) { c.metaChains.Update() })
	subscribeToContainerRemoval(c, func(cid.ID, user.ID) { c.metaChains.Update() })

	// The service reads subscriptions of the chains, so the chains must stop
	// delivering before the service stops reading them. Hence the service runs
	// until the closer below stops it, rather than until the node's context is
	// done like every other worker.
	metaCtx, stopMeta := context.WithCancel(context.Background())
	c.workers = append(c.workers, newWorkerFromFunc(func(context.Context) {
		c.metaChains.Start()
		if err := c.metaService.Run(metaCtx); err != nil {
			c.internalErr <- fmt.Errorf("meta data service error: %w", err)
		}
	}))
	c.closers = append(c.closers, func() {
		c.metaChains.Stop()
		stopMeta()
	})
}
