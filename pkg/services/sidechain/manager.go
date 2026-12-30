package sidechain

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/config"
	"github.com/nspcc-dev/neo-go/pkg/core/storage/dbconfig"
	"github.com/nspcc-dev/neo-go/pkg/encoding/fixedn"
	"github.com/nspcc-dev/neo-go/pkg/network"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	metachaincore "github.com/nspcc-dev/neofs-node/pkg/core/metachain"
	"github.com/nspcc-dev/neofs-node/pkg/core/metachain/gas"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"go.uber.org/zap"
)

const (
	chainDBName = "chain.bolt"

	// defaultSyncInterval is a period of forced comparison of the running
	// chains with the required ones. It retries failures and covers missed
	// events.
	defaultSyncInterval = time.Minute
)

// ErrChainNotFound is returned when there is no running chain for the container.
var ErrChainNotFound = errors.New("metadata chain is not running for the container")

// ManagerParams groups parameters of [Manager]. All the fields are required
// unless otherwise stated.
type ManagerParams struct {
	Logger *zap.Logger
	// Directory for the chains, every chain has its own subdirectory.
	Path string
	// The only address to accept P2P connections of all the chains, in the
	// "[host]:[port][:announcedPort]" format.
	Address string
	// Magic of the FS chain.
	FSChainMagic uint32
	// Parameters common for all the chains, magic is ignored.
	Protocol metachaincore.ProtocolParams

	// Containers returns all the containers the chains must be running for.
	Containers func() (map[cid.ID]struct{}, error)
	// ContainerRemoved checks whether the container does not exist any more.
	ContainerRemoved func(cid.ID) (bool, error)

	// OnStart is called for every chain before it gets any new block.
	OnStart func(cid.ID, *SideChain)
	// OnStop is called for every chain after it is stopped.
	OnStop func(cid.ID)
	// OnRemove is called when container is removed, before its chain data is
	// deleted. It is called again later in case of error.
	OnRemove func(cid.ID) error

	// Optional, 1 minute by default.
	SyncInterval time.Duration
}

// ChainInfo describes state of the running chain.
type ChainInfo struct {
	Container cid.ID
	Magic     uint32
	Height    uint32
	Peers     int
	Synced    bool
}

// Manager runs a separate [SideChain] for every container. All the chains
// share a single network address.
type Manager struct {
	prm ManagerParams
	mux *network.Mux

	trigger chan struct{}
	cancel  context.CancelFunc
	ctx     context.Context
	wg      sync.WaitGroup

	mtx    sync.RWMutex
	chains map[cid.ID]*SideChain
}

// NewManager creates [Manager] and starts listening to the network address. It
// must be stopped with [Manager.Stop].
func NewManager(prm ManagerParams) (*Manager, error) {
	if prm.SyncInterval == 0 {
		prm.SyncInterval = defaultSyncInterval
	}

	appCfg := config.ApplicationConfiguration{P2P: config.P2P{Addresses: []string{prm.Address}}}
	addrs, err := appCfg.GetAddresses()
	if err != nil {
		return nil, fmt.Errorf("invalid P2P address: %w", err)
	}
	mux, err := network.NewMux(addrs, prm.Logger.With(zap.String("subcomponent", "P2P listener")))
	if err != nil {
		return nil, fmt.Errorf("init P2P listener: %w", err)
	}

	m := &Manager{
		prm:     prm,
		mux:     mux,
		trigger: make(chan struct{}, 1),
		chains:  make(map[cid.ID]*SideChain),
	}
	m.ctx, m.cancel = context.WithCancel(context.Background())
	return m, nil
}

// Start starts running chains in background. It must be called at most once
// and before [Manager.Stop].
func (m *Manager) Start() {
	m.wg.Go(func() {
		t := time.NewTicker(m.prm.SyncInterval)
		defer t.Stop()
		for {
			m.sync()
			select {
			case <-m.ctx.Done():
				return
			case <-m.trigger:
			case <-t.C:
			}
		}
	})
}

// Stop stops all the chains.
func (m *Manager) Stop() {
	m.cancel()
	m.wg.Wait()

	m.mtx.RLock()
	ids := make([]cid.ID, 0, len(m.chains))
	for id := range m.chains {
		ids = append(ids, id)
	}
	m.mtx.RUnlock()

	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Go(func() { m.stopChain(id) })
	}
	wg.Wait()
	m.mux.Close()
}

// Update makes [Manager] check the list of containers. It does not block.
func (m *Manager) Update() {
	select {
	case m.trigger <- struct{}{}:
	default:
	}
}

// List returns state of all the running chains sorted by container.
func (m *Manager) List() []ChainInfo {
	m.mtx.RLock()
	defer m.mtx.RUnlock()

	res := make([]ChainInfo, 0, len(m.chains))
	for id, c := range m.chains {
		res = append(res, ChainInfo{
			Container: id,
			Magic:     c.Magic(),
			Height:    c.Height(),
			Peers:     c.Peers(),
			Synced:    c.Synced(),
		})
	}
	slices.SortFunc(res, func(a, b ChainInfo) int { return bytes.Compare(a.Container[:], b.Container[:]) })
	return res
}

// CallRPC calls [SideChain.CallRPC] of the container's chain. Returns
// [ErrChainNotFound] if it is not running.
func (m *Manager) CallRPC(ctx context.Context, id cid.ID, method string, params []byte) ([]byte, error) {
	m.mtx.RLock()
	c := m.chains[id]
	m.mtx.RUnlock()
	if c == nil {
		return nil, ErrChainNotFound
	}
	return c.CallRPC(ctx, method, params)
}

// sync makes the set of running chains equal to the required one.
func (m *Manager) sync() {
	required, err := m.prm.Containers()
	if err != nil {
		m.prm.Logger.Error("failed to list containers with metadata chains", zap.Error(err))
		return
	}

	var stop, start []cid.ID
	m.mtx.RLock()
	for id := range m.chains {
		if _, ok := required[id]; !ok {
			stop = append(stop, id)
		}
	}
	for id := range required {
		if m.chains[id] == nil {
			start = append(start, id)
		}
	}
	m.mtx.RUnlock()

	for _, id := range stop {
		m.stopChain(id)
		m.prm.Logger.Info("metadata chain stopped, node does not serve its container", zap.Stringer("cid", id))
	}
	for _, id := range start {
		if m.ctx.Err() != nil {
			return
		}
		if err := m.startChain(id); err != nil {
			m.prm.Logger.Error("failed to start metadata chain", zap.Stringer("cid", id), zap.Error(err))
			continue
		}
		m.prm.Logger.Info("metadata chain started", zap.Stringer("cid", id))
	}

	m.cleanUp(required)
}

func (m *Manager) startChain(id cid.ID) error {
	p := m.prm.Protocol
	p.Magic = metachaincore.Magic(m.prm.FSChainMagic, id)

	m.mtx.RLock()
	for other, c := range m.chains {
		if c.Magic() == p.Magic {
			m.mtx.RUnlock()
			return fmt.Errorf("magic %d is already used by the chain of %s container", p.Magic, other)
		}
	}
	m.mtx.RUnlock()

	c, err := New(m.chainConfig(id, p), m.mux, m.prm.Logger.With(zap.Stringer("cid", id)))
	if err != nil {
		return err
	}
	c.Start(func() { m.prm.OnStart(id, c) })

	m.mtx.Lock()
	m.chains[id] = c
	m.mtx.Unlock()
	return nil
}

func (m *Manager) stopChain(id cid.ID) {
	m.mtx.Lock()
	c := m.chains[id]
	delete(m.chains, id)
	m.mtx.Unlock()

	c.Stop()
	m.prm.OnStop(id)
}

// cleanUp drops data of the removed containers. Data of the containers that
// were just left by the node is kept.
func (m *Manager) cleanUp(required map[cid.ID]struct{}) {
	entries, err := os.ReadDir(m.prm.Path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			m.prm.Logger.Warn("failed to list data of metadata chains", zap.Error(err))
		}
		return
	}

	for _, e := range entries {
		var id cid.ID
		if !e.IsDir() || id.DecodeString(e.Name()) != nil {
			continue
		}
		if _, ok := required[id]; ok {
			continue
		}

		l := m.prm.Logger.With(zap.Stringer("cid", id))
		removed, err := m.prm.ContainerRemoved(id)
		if err != nil {
			l.Warn("failed to check container presence", zap.Error(err))
			continue
		}
		if !removed {
			continue
		}
		if err = m.prm.OnRemove(id); err == nil {
			err = os.RemoveAll(filepath.Join(m.prm.Path, e.Name()))
		}
		if err != nil {
			l.Error("failed to delete metadata of the removed container", zap.Error(err))
			continue
		}
		l.Info("metadata of the removed container deleted")
	}
}

func (m *Manager) chainConfig(id cid.ID, p metachaincore.ProtocolParams) config.Config {
	var minPeers int
	if len(p.Seeds) > 0 {
		// single unavailable seed must not prevent synchronization
		minPeers = smartcontract.GetDefaultHonestNodeCount(len(p.Seeds))
	}

	return config.Config{
		ProtocolConfiguration: metachaincore.ProtocolConfiguration(p),
		ApplicationConfiguration: config.ApplicationConfiguration{
			DBConfiguration: dbconfig.DBConfiguration{
				Type: dbconfig.BoltDB,
				BoltDBOptions: dbconfig.BoltDBOptions{
					FilePath: filepath.Join(m.prm.Path, id.EncodeToString(), chainDBName),
				},
			},
			Relay: true,
			P2P: config.P2P{
				MinPeers:               minPeers,
				AttemptConnPeers:       minPeers + 10,
				MaxPeers:               100,
				DialTimeout:            time.Minute,
				ProtoTickInterval:      2 * time.Second,
				BroadcastTxsBatchDelay: 5 * time.Millisecond,
				PingInterval:           30 * time.Second,
				PingTimeout:            time.Minute,
			},
			RPC: config.RPC{
				MaxGasInvoke: fixedn.Fixed8(gas.DefaultBalance),
			},
		},
	}
}
