package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io/fs"
	"math/big"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	neogoutil "github.com/nspcc-dev/neo-go/pkg/util"
	netmaprpc "github.com/nspcc-dev/neofs-contract/rpc/netmap"
	"github.com/nspcc-dev/neofs-node/cmd/neofs-node/config"
	"github.com/nspcc-dev/neofs-node/internal/chaintime"
	"github.com/nspcc-dev/neofs-node/internal/sdnotify"
	"github.com/nspcc-dev/neofs-node/misc"
	containercore "github.com/nspcc-dev/neofs-node/pkg/core/container"
	netmapcore "github.com/nspcc-dev/neofs-node/pkg/core/netmap"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/engine"
	"github.com/nspcc-dev/neofs-node/pkg/metrics"
	"github.com/nspcc-dev/neofs-node/pkg/morph/client"
	balanceClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/balance"
	cntClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/container"
	nmClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/netmap"
	"github.com/nspcc-dev/neofs-node/pkg/morph/event"
	"github.com/nspcc-dev/neofs-node/pkg/network"
	"github.com/nspcc-dev/neofs-node/pkg/network/cache"
	"github.com/nspcc-dev/neofs-node/pkg/services/control"
	controlSvc "github.com/nspcc-dev/neofs-node/pkg/services/control/server"
	"github.com/nspcc-dev/neofs-node/pkg/services/meta"
	getsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/get"
	"github.com/nspcc-dev/neofs-node/pkg/services/object/placement"
	"github.com/nspcc-dev/neofs-node/pkg/services/policer"
	"github.com/nspcc-dev/neofs-node/pkg/services/replicator"
	trustcontroller "github.com/nspcc-dev/neofs-node/pkg/services/reputation/local/controller"
	truststorage "github.com/nspcc-dev/neofs-node/pkg/services/reputation/local/storage"
	"github.com/nspcc-dev/neofs-node/pkg/services/sidechain"
	"github.com/nspcc-dev/neofs-node/pkg/timers"
	"github.com/nspcc-dev/neofs-node/pkg/util"
	"github.com/nspcc-dev/neofs-node/pkg/util/state"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	neofsecdsa "github.com/nspcc-dev/neofs-sdk-go/crypto/ecdsa"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/panjf2000/ants/v2"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"golang.org/x/term"
	"google.golang.org/grpc"
)

const maxMsgSize = 4 << 20 // transport msg limit 4 MiB

// capacity of the pools of the morph notification handlers
// for each contract listener.
const notificationHandlerPoolSize = 10

const (
	metricName   = "prometheus"
	profilerName = "pprof"
)

// errIncorrectStatus is returned from heartbeat when it can't be performed
// because of incorrect (likely offline) status.
var errIncorrectStatus = errors.New("incorrect current network map status")

// internals contains application-specific internals that are created
// on application startup and are shared b/w the components during
// the application life cycle.
// It should not contain any read configuration values, component-specific
// helpers and fields.
type internals struct {
	ctx         context.Context
	ctxCancel   func()
	internalErr chan error // channel for internal application errors at runtime

	logLevel zap.AtomicLevel
	log      *zap.Logger

	wg      *sync.WaitGroup
	workers []worker
	closers []func()
	// services that are useful for debug (e.g. when a regular closer does not
	// close), must be close at the very end of application life cycle
	veryLastClosersLock sync.RWMutex
	veryLastClosers     map[string]func()

	apiVersion   version.Version
	healthStatus atomic.Int32
	// is node under maintenance
	isMaintenance atomic.Bool
}

// starts node's maintenance.
func (c *cfg) startMaintenance() {
	c.isMaintenance.Store(true)
	c.cfgNetmap.state.setControlNetmapStatus(control.NetmapStatus_MAINTENANCE)
	c.log.Info("started local node's maintenance")
}

// stops node's maintenance if any.
func (c *internals) stopMaintenance() {
	if c.isMaintenance.Swap(false) {
		c.log.Info("stopped local node's maintenance")
	}
}

type basics struct {
	networkState *networkState

	key          *keys.PrivateKey
	binPublicKey []byte

	cli      *client.Client
	nCli     *nmClient.Client
	cCli     *cntClient.Client
	bCli     *balanceClient.Client
	statsSrc *statisticsSource

	// all caches are non-nil iff caching is enabled in config
	containerCache     *ttlContainerStorage
	eaclCache          *ttlEACLStorage
	containerListCache *ttlContainerLister
	netmapCache        *lruNetmapSource

	balanceSH    neogoutil.Uint160
	containerSH  neogoutil.Uint160
	netmapSH     neogoutil.Uint160
	reputationSH neogoutil.Uint160
	proxySH      neogoutil.Uint160

	// either cached or not
	cnrSrc containercore.Source
	cnrLst interface {
		List(*user.ID) ([]cid.ID, error)
	}
	eaclSrc      containercore.EACLSource
	netMapSource netmapcore.Source
}

// shared contains component-specific structs/helpers that should
// be shared during initialization of the application.
type shared struct {
	// shared b/w logical components but does not
	// depend on them, should be inited first
	basics

	privateTokenStore sessionStorage
	persistate        *state.PersistentStorage

	clientCache    *cache.Clients
	bgClientCache  *cache.Clients
	putClientCache *cache.Clients
	localAddr      network.AddressGroup

	selfSignedTLSCert *tls.Certificate

	ownerIDFromKey user.ID // user ID calculated from key

	// current network map
	netMap atomic.Value // type netmap.NetMap

	// whether the local node is in the netMap
	localNodeInNetmap atomic.Bool

	policer *policer.Policer

	replicator *replicator.Replicator

	metricsCollector *metrics.NodeMetrics

	control *controlSvc.Server

	metaService *meta.Meta
	sidechain   *sidechain.SideChain

	containerPayments *paymentChecker
}

func (s *shared) resetCaches() {
	if s.containerCache != nil {
		s.containerCache.reset()
	}
	if s.eaclCache != nil {
		s.eaclCache.reset()
	}
	if s.containerListCache != nil {
		s.containerListCache.reset()
	}
}

type cfg struct {
	internals
	shared

	appCfg *config.Config

	// configuration of the internal
	// services
	cfgGRPC           cfgGRPC
	cfgMorph          cfgMorph
	cfgBalance        cfgBalance
	cfgContainer      cfgContainer
	cfgNodeInfo       cfgNodeInfo
	cfgNetmap         cfgNetmap
	cfgControlService cfgControlService
	cfgReputation     cfgReputation
	cfgObject         cfgObject

	// chainTime is a global chain time provider updated from FS headers.
	chainTime chaintime.AtomicChainTimeProvider
}

// GetNetworkMap reads network map which has been cached at the latest epoch.
// Returns an error if value has not been cached yet.
//
// Provides interface for NetmapService server.
func (c *cfg) GetNetworkMap() (netmap.NetMap, error) {
	val := c.netMap.Load()
	if val == nil {
		return netmap.NetMap{}, errors.New("missing local network map")
	}

	return val.(netmap.NetMap), nil
}

// CurrentEpoch returns the latest cached epoch.
func (c *cfg) CurrentEpoch() uint64 { return c.networkState.CurrentEpoch() }

// cfgGRPCServer is a running gRPC server along with the listener it serves on
// and the config snapshot it was built from.
type cfgGRPCServer struct {
	snap grpcServerSnapshot
	srv  *grpc.Server
	lis  net.Listener
}

type cfgGRPC struct {
	mu sync.Mutex

	stopping bool
	servers  []cfgGRPCServer

	// serviceRegistrators stores functions that register gRPC service
	// implementations into a gRPC server.
	serviceRegistrators []func(*grpc.Server)
}

// registerService saves the registrator function and immediately applies it to
// all currently running gRPC servers.
func (g *cfgGRPC) registerService(f func(*grpc.Server)) {
	g.mu.Lock()
	defer g.mu.Unlock()

	g.serviceRegistrators = append(g.serviceRegistrators, f)
	for _, entry := range g.servers {
		f(entry.srv)
	}
}

type cfgMorph struct {
	client *client.Client

	epochTimers      *timers.EpochTimers
	eigenTrustTicker *eigenTrustTickers // timers for EigenTrust iterations

	proxyScriptHash neogoutil.Uint160
}

type cfgBalance struct {
	parsers     map[event.Type]event.NotificationParser
	subscribers map[event.Type][]event.Handler
}

type cfgContainer struct {
	parsers     map[event.Type]event.NotificationParser
	subscribers map[event.Type][]event.Handler
	workerPool  util.WorkerPool // pool for asynchronous handlers
}

type cfgNetmap struct {
	parsers map[event.Type]event.NotificationParser

	subscribers map[event.Type][]event.Handler
	workerPool  util.WorkerPool // pool for asynchronous handlers

	state *networkState

	needBootstrap       bool
	reBoostrapTurnedOff atomic.Bool // managed by control service in runtime
	startEpoch          uint64      // epoch number when application is started
}

type cfgNodeInfo struct {
	// values from config; NOT MODIFY AFTER APP INITIALIZATION OR CONFIG RELOAD
	localInfoLock sync.RWMutex
	localInfo     netmap.NodeInfo
}

type cfgObject struct {
	getSvc *getsvc.Service

	cfgLocalStorage cfgLocalStorage

	quotasTTL time.Duration
	placement *placement.Service
}

type cfgLocalStorage struct {
	localStorage *engine.StorageEngine
}

type cfgControlService struct {
	server *grpc.Server
}

type cfgReputation struct {
	workerPool util.WorkerPool // pool for EigenTrust algorithm's iterations

	localTrustStorage *truststorage.Storage

	localTrustCtrl *trustcontroller.Controller
}

var (
	persistateFSChainLastBlockKey             = []byte("fs_chain_last_processed_block")
	persistateDeprecatedSidechainLastBlockKey = []byte("side_chain_last_processed_block")
)

func initCfg(appCfg *config.Config) *cfg {
	c := &cfg{}
	ctx, ctxCancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)

	c.appCfg = appCfg

	c.cfgNodeInfo.localInfoLock.Lock()
	// filling system attributes; do not move it anywhere
	// below applying the other attributes since a user
	// should be able to overwrite it.
	err := writeSystemAttributes(c)
	c.cfgNodeInfo.localInfoLock.Unlock()
	fatalOnErr(err)

	key := appCfg.Node.PrivateKey()

	var netAddr network.AddressGroup

	relayOnly := appCfg.Node.Relay
	if !relayOnly {
		netAddr = appCfg.Node.BootstrapAddresses()
	}

	containerWorkerPool, err := ants.NewPool(notificationHandlerPoolSize)
	fatalOnErr(err)

	netmapWorkerPool, err := ants.NewPool(notificationHandlerPoolSize)
	fatalOnErr(err)

	reputationWorkerPool, err := ants.NewPool(notificationHandlerPoolSize)
	fatalOnErr(err)

	c.internals = internals{
		ctx:         ctx,
		ctxCancel:   ctxCancel,
		internalErr: make(chan error, 10), // We only need one error, but we can have multiple senders.
		wg:          new(sync.WaitGroup),
		apiVersion:  version.Current(),
	}
	c.healthStatus.Store(int32(control.HealthStatus_HEALTH_STATUS_UNDEFINED))

	c.logLevel, err = zap.ParseAtomicLevel(c.appCfg.Logger.Level)
	fatalOnErr(err)

	logCfg := zap.NewProductionConfig()
	logCfg.Level = c.logLevel
	logCfg.Encoding = c.appCfg.Logger.Encoding
	if !c.appCfg.Logger.Sampling.Enabled {
		logCfg.Sampling = nil
	}

	if (term.IsTerminal(int(os.Stdout.Fd())) && !c.appCfg.IsSet("logger.timestamp")) || c.appCfg.Logger.Timestamp {
		logCfg.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	} else {
		logCfg.EncoderConfig.EncodeTime = func(_ time.Time, _ zapcore.PrimitiveArrayEncoder) {}
	}

	c.log, err = logCfg.Build(
		zap.AddStacktrace(zap.NewAtomicLevelAt(zap.FatalLevel)),
	)
	fatalOnErr(err)

	var buffers sync.Pool
	buffers.New = func() any {
		b := make([]byte, cache.DefaultBufferSize)
		return &b
	}

	persistate, err := state.NewPersistentStorage(appCfg.Node.PersistentState.Path, true,
		state.WithLogger(c.log),
		state.WithTimeout(time.Second),
		state.WithEncryptionKey(&key.PrivateKey),
	)
	fatalOnErr(err)

	basicSharedConfig := initBasics(c, key, persistate)
	streamTimeout := appCfg.APIClient.StreamTimeout
	minConnTimeout := appCfg.APIClient.MinConnectionTime
	pingInterval := appCfg.APIClient.PingInterval
	pingTimeout := appCfg.APIClient.PingTimeout
	var selfSignedTLSCert *tls.Certificate
	if usesSelfSignedTLS(appCfg.GRPC) {
		selfSignedTLSCert, err = selfSignedTLSCertificate(&key.PrivateKey, appCfg.GRPC)
		fatalOnErrDetails("generate self-signed TLS certificate", err)
		c.log.Info("using self-signed TLS certificate")
	}
	getClientCertificate := clientCertificateProvider(appCfg.GRPC, &key.PrivateKey, selfSignedTLSCert)
	// Validate the certificate before serving requests so that it is trusted by peer SNs.
	if getClientCertificate != nil {
		_, err = getClientCertificate(nil)
		fatalOnErr(err)
	}
	newClientCache := func(scope string) *cache.Clients {
		return cache.NewClients(c.log.With(zap.String("scope", scope)), &buffers, streamTimeout,
			minConnTimeout, pingInterval, pingTimeout, neofsecdsa.Signer(key.PrivateKey), getClientCertificate)
	}
	c.shared = shared{
		basics:            basicSharedConfig,
		localAddr:         netAddr,
		clientCache:       newClientCache("read"),
		bgClientCache:     newClientCache("background"),
		putClientCache:    newClientCache("put"),
		persistate:        persistate,
		privateTokenStore: persistate,
		selfSignedTLSCert: selfSignedTLSCert,
	}
	c.cfgBalance = cfgBalance{
		parsers:     make(map[event.Type]event.NotificationParser),
		subscribers: make(map[event.Type][]event.Handler),
	}
	c.cfgContainer = cfgContainer{
		workerPool: containerWorkerPool,
	}
	c.cfgNetmap = cfgNetmap{
		state:         c.networkState,
		workerPool:    netmapWorkerPool,
		needBootstrap: !relayOnly,
	}
	c.cfgMorph = cfgMorph{
		proxyScriptHash: c.proxySH,
	}
	c.cfgObject = cfgObject{
		quotasTTL: c.appCfg.FSChain.QuotaCacheTTL,
	}
	c.cfgReputation = cfgReputation{
		workerPool: reputationWorkerPool,
	}

	c.cfgNetmap.reBoostrapTurnedOff.Store(relayOnly)

	c.ownerIDFromKey = user.NewFromECDSAPublicKey(key.PrivateKey.PublicKey)

	c.metricsCollector = metrics.NewNodeMetrics(misc.Version, func() int32 {
		return int32(c.networkState.controlNetmapStatus())
	})
	c.networkState.metrics = c.metricsCollector

	c.veryLastClosers = make(map[string]func())

	c.onShutdown(c.clientCache.CloseAll)    // clean up connections
	c.onShutdown(c.bgClientCache.CloseAll)  // clean up connections
	c.onShutdown(c.putClientCache.CloseAll) // clean up connections
	c.onShutdown(func() { _ = c.persistate.Close() })

	initPaymentChecker(c)

	return c
}

func initBasics(c *cfg, key *keys.PrivateKey, stateStorage *state.PersistentStorage) basics {
	b := basics{}

	addresses := c.appCfg.FSChain.Endpoints

	fromDeprectedSidechanBlock, err := stateStorage.UInt32(persistateDeprecatedSidechainLastBlockKey)
	if err != nil {
		fromDeprectedSidechanBlock = 0
	}
	fromFSChainBlock, err := stateStorage.UInt32(persistateFSChainLastBlockKey)
	if err != nil {
		fromFSChainBlock = 0
		c.log.Warn("can't get last processed FS chain block number", zap.Error(err))
	}

	// migration for deprecated DB key
	if fromFSChainBlock == 0 && fromDeprectedSidechanBlock != fromFSChainBlock {
		fromFSChainBlock = fromDeprectedSidechanBlock
		err = stateStorage.SetUInt32(persistateFSChainLastBlockKey, fromFSChainBlock)
		if err != nil {
			c.log.Warn("can't update persistent state",
				zap.String("chain", "FS"),
				zap.Uint32("block_index", fromFSChainBlock))
		}

		err = stateStorage.Delete(persistateDeprecatedSidechainLastBlockKey)
		if err != nil {
			c.log.Warn("can't delete deprecated persistent state", zap.Error(err))
		}
	}

	cli, err := client.New(key,
		client.WithContext(c.ctx),
		client.WithDialTimeout(c.appCfg.FSChain.DialTimeout),
		client.WithLogger(c.log),
		client.WithAutoFSChainScope(),
		client.WithEndpoints(addresses),
		client.WithReconnectionRetries(c.appCfg.FSChain.ReconnectionsNumber),
		client.WithReconnectionsDelay(c.appCfg.FSChain.ReconnectionsDelay),
		client.WithConnSwitchCallback(func() {
			err = c.restartMorph()
			if err != nil {
				c.internalErr <- fmt.Errorf("restarting after morph connection was lost: %w", err)
			}
		}),
		client.WithMinRequiredBlockHeight(fromFSChainBlock),
	)
	if err != nil {
		c.log.Info("failed to create neo RPC client",
			zap.Any("endpoints", addresses),
			zap.Error(err),
		)

		fatalOnErr(err)
	}

	lookupScriptHashesInNNS(cli, &b)

	magic, err := cli.MagicNumber()
	fatalOnErr(err)

	nState := newNetworkState(c.log, uint64(magic))
	currBlock, err := cli.BlockCount()
	fatalOnErr(err)
	// Seed chain time before storage initialization starts GC. BlockCount
	// includes genesis, so the latest header index is one less than the count.
	header, err := cli.GetBlockHeader(currBlock - 1)
	fatalOnErr(err)
	c.chainTime.Set(header.Timestamp)
	nState.block.Store(currBlock)

	b.bCli, err = balanceClient.NewFromMorph(cli, b.balanceSH)
	fatalOnErr(err)

	b.cCli, err = cntClient.NewFromMorph(cli, b.containerSH)
	fatalOnErr(err)

	b.statsSrc = newMorphStatisticsSource(c.log, cli, b.cCli)
	b.statsSrc.refresh()

	b.nCli, err = nmClient.NewFromMorph(cli, b.netmapSH)
	fatalOnErr(err)

	eDuration, err := b.nCli.EpochDuration()
	fatalOnErr(err)
	nState.updateEpochDuration(eDuration)

	ttl := c.appCfg.FSChain.CacheTTL

	b.netMapSource = b.nCli
	b.cnrSrc = cntClient.AsContainerSource(b.cCli)
	b.eaclSrc = b.cCli
	b.cnrLst = b.cCli
	if ttl >= 0 {
		b.netmapCache = newCachedNetmapStorage(nState, b.netMapSource)
		b.netMapSource = b.netmapCache
		b.containerCache = newCachedContainerStorage(b.cnrSrc, ttl)
		b.cnrSrc = b.containerCache
		b.eaclCache = newCachedEACLStorage(b.eaclSrc, ttl)
		b.eaclSrc = b.eaclCache
		b.containerListCache = newCachedContainerLister(b.cCli, ttl)
		b.cnrLst = b.containerListCache
	}

	b.networkState = nState
	b.key = key
	b.binPublicKey = key.PublicKey().Bytes()
	b.cli = cli

	return b
}

func (c *cfg) policerOpts() []policer.Option {
	pCfg := c.appCfg.Policer

	return []policer.Option{
		policer.WithHeadTimeout(pCfg.HeadTimeout),
		policer.WithReplicationCooldown(pCfg.ReplicationCooldown),
		policer.WithObjectBatchSize(pCfg.ObjectBatchSize),
		policer.WithBoostMultiplier(pCfg.BoostMultiplier),
	}
}

func (c *cfg) LocalNodeInfo() (netmap.NodeInfo, error) {
	c.cfgNodeInfo.localInfoLock.RLock()
	defer c.cfgNodeInfo.localInfoLock.RUnlock()

	ni := c.cfgNodeInfo.localInfo
	// local info is built as offline, the status is the network map's
	if nmInfo, ok := c.cfgNetmap.state.getNodeInfo(); ok {
		switch {
		case nmInfo.IsOnline():
			ni.SetOnline()
		case nmInfo.IsMaintenance():
			ni.SetMaintenance()
		}
	}

	return ni, nil
}

// handleLocalNodeInfoFromNetwork rewrites cached node info from the NeoFS network map.
// Called with nil when storage node is outside the NeoFS network map
// (before entering the network and after leaving it).
func (c *cfg) handleLocalNodeInfoFromNetwork(ni *netmap.NodeInfo) {
	c.cfgNetmap.state.setNodeInfo(ni)
	c.localNodeInNetmap.Store(ni != nil)
}

// bootstrapOnline puts node into the map with online state. Node's
// maintenance, if any, stops with it.
func (c *cfg) bootstrapOnline() error {
	err := c.registerOnline()
	if err == nil {
		c.stopMaintenance()
	}
	return err
}

// registerOnline sends the request that puts node into the map with online
// state.
func (c *cfg) registerOnline() error {
	c.log.Info("bootstrapping with online state")
	c.cfgNodeInfo.localInfoLock.RLock()
	ni := c.cfgNodeInfo.localInfo
	c.cfgNodeInfo.localInfoLock.RUnlock()
	ni.SetOnline()

	return c.nCli.AddPeer(ni, c.key.PublicKey())
}

// heartbeat sends UpdatePeer transaction with the current
// node state which can be "maintenance" or "online".
func (c *cfg) heartbeat() error {
	var (
		currentStatus = c.statusToAnnounce()
		st            *big.Int
	)
	switch currentStatus {
	case control.NetmapStatus_MAINTENANCE:
		st = netmaprpc.NodeStateMaintenance
	case control.NetmapStatus_ONLINE:
		st = netmaprpc.NodeStateOnline
	default:
		return fmt.Errorf("%w: %v", errIncorrectStatus, currentStatus)
	}
	return c.updateNetMapState(st)
}

// statusToAnnounce tells maintenance from online by the node's own state: the
// status kept from the network map can be behind a status command. Any other
// kept status is returned as it is.
func (c *cfg) statusToAnnounce() control.NetmapStatus {
	st := c.cfgNetmap.state.controlNetmapStatus()
	if st != control.NetmapStatus_ONLINE && st != control.NetmapStatus_MAINTENANCE {
		return st
	}
	if c.isMaintenance.Load() {
		return control.NetmapStatus_MAINTENANCE
	}
	return control.NetmapStatus_ONLINE
}

// needBootstrap checks if local node should be registered in network on bootup.
func (c *cfg) needBootstrap() bool {
	return c.cfgNetmap.needBootstrap
}

func (c *cfg) configWatcher(ctx context.Context) {
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGHUP)

	for {
		select {
		case <-ch:
			c.log.Info("SIGHUP has been received, rereading configuration...")

			if err := sdnotify.Send(sdnotify.Reloading); err != nil {
				c.log.Warn("failed to notify systemd about reloading", zap.Error(err))
			}

			if err := c.reloadConfig(); err != nil {
				c.internalErr <- fmt.Errorf("configuration reload: %w", err)
				return
			}

			c.log.Info("configuration has been reloaded successfully")

			if err := sdnotify.Send(sdnotify.Ready); err != nil {
				c.log.Warn("failed to notify systemd about readiness after reload", zap.Error(err))
			}
		case <-ctx.Done():
			return
		}
	}
}

//nolint:contextcheck // Reloading HTTP services does not receive a request context.
func (c *cfg) reloadConfig() error {
	oldCfg := c.appCfg
	oldMetrics := writeMetricConfig(oldCfg)
	oldProfiler := writeProfilerConfig(oldCfg)
	oldGRPC := writeGRPCConfig(oldCfg)

	newCfg, err := config.New(config.WithConfigFile(oldCfg.Path()))
	if err != nil {
		return fmt.Errorf("read configuration: %w", err)
	}
	if err := validateConfig(newCfg); err != nil {
		return fmt.Errorf("validate configuration: %w", err)
	}
	if blobstorLayoutChanged(oldCfg, newCfg) {
		return errors.New("changing blobstor depth requires node restart")
	}
	c.appCfg = newCfg

	// Prometheus and pprof

	c.reloadMetricsAndPprof(oldMetrics, oldProfiler)

	// Logger

	if err := c.logLevel.UnmarshalText([]byte(c.appCfg.Logger.Level)); err != nil {
		return fmt.Errorf("set logger level: %w", err)
	}

	// Policer

	c.policer.Reload(c.policerOpts()...)

	// Storage Engine

	var rcfg engine.ReConfiguration
	for _, optsWithID := range c.shardOpts() {
		rcfg.AddShard(optsWithID.configID, optsWithID.shOpts)
	}

	if err := c.cfgObject.cfgLocalStorage.localStorage.Reload(rcfg); err != nil {
		return fmt.Errorf("update storage engine configuration: %w", err)
	}

	// Morph

	c.cli.Reload(client.WithEndpoints(c.appCfg.FSChain.Endpoints))

	// Node

	if err := c.reloadNodeAttributes(); err != nil {
		return fmt.Errorf("update node attributes: %w", err)
	}

	// gRPC

	if err := reloadGRPC(c, oldGRPC); err != nil {
		return fmt.Errorf("reload gRPC configuration: %w", err)
	}

	return nil
}

func blobstorLayoutChanged(oldCfg, newCfg *config.Config) bool {
	oldShards := make(map[string]uint64, len(oldCfg.Storage.ShardList))
	for i := range oldCfg.Storage.ShardList {
		shard := oldCfg.Storage.ShardList[i]
		oldShards[shard.ID()] = shard.Blobstor.Depth
	}
	for i := range newCfg.Storage.ShardList {
		shard := newCfg.Storage.ShardList[i]
		oldDepth, ok := oldShards[shard.ID()]
		if ok && oldDepth != shard.Blobstor.Depth {
			return true
		}
	}
	return false
}

// writeSystemAttributes writes app version as defined at compilation
// step to the node's attributes and an aggregated disk capacity
// according to the all space on the all configured disks.
func writeSystemAttributes(c *cfg) error {
	// `Version` attribute

	c.cfgNodeInfo.localInfo.SetVersion(misc.Version)

	// `Capacity` attribute

	var paths []string
	for _, sh := range c.appCfg.Storage.ShardList {
		path, err := getInitPath(sh.Blobstor.Path)
		if err != nil {
			return err
		}

		paths = append(paths, path)
	}

	total, err := totalBytes(paths)
	if err != nil {
		return fmt.Errorf("calculating capacity on every shard: %w", err)
	}

	c.cfgNodeInfo.localInfo.SetCapacity(total / (1 << 30))

	return nil
}

func getInitPath(path string) (string, error) {
	for len(path) > 1 { // Dir returns / or . if nothing else left.
		fi, err := os.Stat(path)
		if err == nil && fi.IsDir() {
			break
		}
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return "", fmt.Errorf("accessing %q: %w", path, err)
		}
		path = filepath.Dir(path)
	}

	return path, nil
}

func (c *cfg) reloadMetricsAndPprof(oldMetrics metricConfig, oldProfiler profilerConfig) {
	c.veryLastClosersLock.Lock()
	defer c.veryLastClosersLock.Unlock()

	// Metrics

	if oldMetrics.isUpdated(c.appCfg) {
		if closer, ok := c.veryLastClosers[metricName]; ok {
			closer()
		}
		delete(c.veryLastClosers, metricName)

		preRunAndLog(c, metricName, initMetrics(c))
	}

	// Profiler

	if oldProfiler.isUpdated(c.appCfg) {
		if closer, ok := c.veryLastClosers[profilerName]; ok {
			closer()
		}
		delete(c.veryLastClosers, profilerName)

		preRunAndLog(c, profilerName, initProfiler(c))
	}

	tuneProfiles(c.appCfg.Pprof)
}
