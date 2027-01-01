package control

import (
	"context"
	"crypto/ecdsa"
	"fmt"
	"sync/atomic"

	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/engine"
	"github.com/nspcc-dev/neofs-node/pkg/services/control"
	"github.com/nspcc-dev/neofs-node/pkg/services/object/placement"
	"github.com/nspcc-dev/neofs-node/pkg/services/replicator"
	"github.com/nspcc-dev/neofs-node/pkg/services/sidechain"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"go.uber.org/zap"
)

// Server is an entity that serves
// Control service on storage node.
type Server struct {
	// initialization sync; locks any calls except
	// health checks before [Server.MarkReady] is
	// called
	available atomic.Bool

	*cfg

	log *zap.Logger
}

// HealthChecker is component interface for calculating
// the current health status of a node.
type HealthChecker interface {
	// NetmapStatus must calculate and return current status of the node in NeoFS network map.
	//
	// If status can not be calculated for any reason,
	// control.netmapStatus_STATUS_UNDEFINED should be returned.
	NetmapStatus() control.NetmapStatus

	// HealthStatus must calculate and return current health status of the node application.
	//
	// If status can not be calculated for any reason,
	// control.HealthStatus_HEALTH_STATUS_UNDEFINED should be returned.
	HealthStatus() control.HealthStatus
}

// NodeState is an interface of storage node network state.
type NodeState interface {
	// SetNetmapStatus switches the storage node to the given network status.
	//
	// If status is control.NetmapStatus_MAINTENANCE, the node additionally starts local maintenance.
	SetNetmapStatus(st control.NetmapStatus) error
	// IsLocalNodePublicKey checks whether given binary-encoded public key is
	// assigned in the network map to a local storage node running [Server].
	IsLocalNodePublicKey([]byte) bool
}

// MetadataChains provides access to metadata chains the node takes part in.
type MetadataChains interface {
	// List returns state of all the chains.
	List() []sidechain.ChainInfo
	// CallRPC performs Neo JSON-RPC call in the container's chain. It must return
	// [sidechain.ErrChainNotFound] if there is no such chain.
	CallRPC(ctx context.Context, cnr cid.ID, method string, params []byte) ([]byte, error)
}

// Option of the Server's constructor.
type Option func(*cfg)

type cfg struct {
	key *ecdsa.PrivateKey

	allowedKeys [][]byte

	healthChecker HealthChecker

	placement *placement.Service

	replicator *replicator.Replicator

	nodeState NodeState

	storage *engine.StorageEngine

	metaChains MetadataChains
}

// New creates, initializes and returns new Server instance.
// Must be marked as available with [Server.MarkReady] when all the
// components for serving are ready. Before [Server.MarkReady] call
// only health checks are available.
func New(key *ecdsa.PrivateKey, authorizedKeys [][]byte, healthChecker HealthChecker, l *zap.Logger) *Server {
	cfg := &cfg{
		key:           key,
		allowedKeys:   authorizedKeys,
		healthChecker: healthChecker,
	}

	return &Server{
		cfg: cfg,
		log: l,
	}
}

// SetMetadataChains enables operations with metadata chains. It must be called
// before [Server.MarkReady].
func (s *Server) SetMetadataChains(c MetadataChains) {
	s.metaChains = c
}

// MarkReady marks server available. Before this call none of the other calls
// are available except for the health checks.
func (s *Server) MarkReady(e *engine.StorageEngine, p *placement.Service, r *replicator.Replicator, st NodeState) {
	panicOnNil := func(name string, service any) {
		if service == nil {
			panic(fmt.Sprintf("'%s' is nil", name))
		}
	}

	panicOnNil("storage engine", e)
	panicOnNil("placement service", p)
	panicOnNil("replicator", r)
	panicOnNil("node state", st)

	s.storage = e
	s.placement = p
	s.replicator = r
	s.nodeState = st

	s.available.Store(true)
}
