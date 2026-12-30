package sidechain

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"

	"github.com/nspcc-dev/neo-go/pkg/config"
	"github.com/nspcc-dev/neo-go/pkg/core"
	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/core/storage"
	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	"github.com/nspcc-dev/neo-go/pkg/neorpc"
	"github.com/nspcc-dev/neo-go/pkg/network"
	"github.com/nspcc-dev/neo-go/pkg/services/rpcsrv"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/callflag"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/trigger"
	metachaincore "github.com/nspcc-dev/neofs-node/pkg/core/metachain"
	"github.com/nspcc-dev/neofs-node/pkg/core/metachain/gas"
	"go.uber.org/zap"
)

// ErrStopped is returned from operations with the stopped [SideChain].
var ErrStopped = errors.New("metadata chain is stopped")

// SideChain defines side chain that runs independently but with redefined
// native contracts, see [metachain.NewCustomNatives] for details. It must
// be created with [New].
type SideChain struct {
	core      *core.Blockchain
	netServer *network.Server
	rpcServer *rpcsrv.Server

	magicNumber uint32

	// protects chain from being used after stop
	stopMtx sync.RWMutex
	stopped bool
}

// New creates [SideChain]. If mux is set, it is used for incoming P2P
// connections instead of the addresses from cfg. RPC server never listens to
// the network, see [SideChain.CallRPC].
func New(cfg config.Config, mux *network.Mux, log *zap.Logger) (*SideChain, error) {
	cfg.ApplicationConfiguration.RPC.BasicService = config.BasicService{Enabled: true}
	cfg.ApplicationConfiguration.RPC.TLSConfig = config.TLS{}

	cfgServer, err := network.NewServerConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("compose NeoGo server config from the base one: %w", err)
	}
	cfgServer.Mux = mux

	store, err := storage.NewStore(cfg.ApplicationConfiguration.DBConfiguration)
	if err != nil {
		return nil, fmt.Errorf("could not initialize storage: %w", err)
	}

	chain, err := core.NewBlockchain(store, cfg.Blockchain(), log.With(zap.String("subcomponent", "core chain")), metachaincore.NewCustomNatives)
	if err != nil {
		return nil, closeOnError(store, fmt.Errorf("initializing meta block chain: %w", err))
	}

	netServer, err := network.NewServer(cfgServer, chain, chain.GetStateSyncModule(), log.With(zap.String("subcomponent", "network server")))
	if err != nil {
		return nil, closeOnError(store, fmt.Errorf("init NeoGo network server: %w", err))
	}

	// error channel is for listeners only, and there are none of them
	rpcServer := rpcsrv.New(chain, cfg.ApplicationConfiguration.RPC, netServer, nil, log.With(zap.String("subcomponent", "rpc server")), nil)
	netServer.AddService(rpcServer)

	return &SideChain{
		core:        chain,
		netServer:   netServer,
		rpcServer:   rpcServer,
		magicNumber: uint32(cfg.ProtocolConfiguration.Magic),
	}, nil
}

func closeOnError(store storage.Store, err error) error {
	if closeErr := store.Close(); closeErr != nil {
		return fmt.Errorf("%w; also failed to close blockchain storage: %w", err, closeErr)
	}
	return err
}

// Start starts [SideChain] and does not wait for its synchronization, see
// [SideChain.Synced]. Optional subscribe is called when subscriptions are
// already possible but no new block can be accepted yet. Started chain must be
// stopped with [SideChain.Stop].
func (s *SideChain) Start(subscribe func()) {
	go s.core.Run()
	if subscribe != nil {
		subscribe()
	}
	s.netServer.Start()
}

// Stop stops the side chain. Must be called only once and only after
// [SideChain.Start]. Subscribers must read their channels until Stop returns.
func (s *SideChain) Stop() {
	s.stopMtx.Lock()
	s.stopped = true
	s.stopMtx.Unlock()

	s.netServer.Shutdown()
	s.core.Close()
}

// Synced checks whether the chain has been synchronized with the network since
// its start.
func (s *SideChain) Synced() bool {
	return s.netServer.IsInSync()
}

// Peers returns number of connected peers.
func (s *SideChain) Peers() int {
	return s.netServer.HandshakedPeersCount()
}

// Height returns the last known current height network is operating with.
func (s *SideChain) Height() uint32 {
	return s.core.HeaderHeight()
}

// AddTx adds transaction to node's transaction pools. Non-nil return
// value _does not mean_ transaction is included, use
// [SideChain.SubscribeForNotifications] or [SideChain.SubscribeForBlocks]
// to be notified about accepted chain changes.
func (s *SideChain) AddTx(tx *transaction.Transaction) error {
	s.stopMtx.RLock()
	defer s.stopMtx.RUnlock()
	if s.stopped {
		return ErrStopped
	}
	return s.netServer.RelayTxnDirectly(tx)
}

// Magic returns chain's magic number.
func (s *SideChain) Magic() uint32 {
	return s.magicNumber
}

// SubscribeForNotifications subscribes for chain notifications. Channel must
// be read to prevent deadlock.
func (s *SideChain) SubscribeForNotifications(ch chan *state.ContainedNotificationEvent) {
	s.core.SubscribeForNotifications(ch)
}

// SubscribeForBlocks subscribes for chain block headers. Channel must
// be read to prevent deadlock.
func (s *SideChain) SubscribeForBlocks(ch chan *block.Header) {
	s.core.SubscribeForHeadersOfAddedBlocks(ch)
}

// TransactionTestInvocation runs a test with transaction's script without
// persisting it, and returns consumed GAS by the system. Returned value is
// actual for the moment of SystemFee call, sending the transaction later may
// lead to an increased (or decreased) GAS comsumption due to possible chain
// state differences.
func (s *SideChain) TransactionTestInvocation(tx *transaction.Transaction) error {
	s.stopMtx.RLock()
	defer s.stopMtx.RUnlock()
	if s.stopped {
		return ErrStopped
	}

	ic, err := s.core.GetTestVM(trigger.Application, tx, nil)
	if err != nil {
		return fmt.Errorf("get test vm: %w", err)
	}
	ic.VM.SetGasLimit(gas.DefaultBalance)
	ic.VM.LoadScriptWithFlags(tx.Script, callflag.All)
	defer ic.Finalize()

	err = ic.VM.Run()
	if err != nil {
		return fmt.Errorf("run transaction script (state: %s): %w", ic.VM.State(), err)
	}

	return nil
}

// CallRPC performs Neo JSON-RPC call without network. Params must be either
// empty or a JSON array. Errors of the call itself are returned as a part of
// the JSON response. Subscriptions are not supported.
func (s *SideChain) CallRPC(ctx context.Context, method string, params []byte) ([]byte, error) {
	if method == "subscribe" || method == "unsubscribe" {
		return nil, fmt.Errorf("method %q is not supported", method)
	}

	req := neorpc.Request{JSONRPC: neorpc.JSONRPCVersion, Method: method, ID: 1}
	if len(params) > 0 {
		var raw []json.RawMessage
		if err := json.Unmarshal(params, &raw); err != nil {
			return nil, fmt.Errorf("params are not a JSON array: %w", err)
		}
		for i := range raw {
			req.Params = append(req.Params, raw[i])
		}
	}

	s.stopMtx.RLock()
	defer s.stopMtx.RUnlock()
	if s.stopped {
		return nil, ErrStopped
	}

	ctx, cancel := context.WithCancel(ctx)
	events := make(chan neorpc.Notification)
	call := s.rpcServer.RegisterLocal(ctx, events)
	defer func() {
		cancel()
		for range events { // closed by server
		}
	}()

	resp, err := call(&req)
	if err != nil {
		return nil, err
	}
	return json.Marshal(resp)
}
