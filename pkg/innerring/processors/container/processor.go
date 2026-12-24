package container

import (
	"errors"
	"fmt"

	"github.com/nspcc-dev/neo-go/pkg/util"
	nnscore "github.com/nspcc-dev/neofs-node/pkg/core/nns"
	timecore "github.com/nspcc-dev/neofs-node/pkg/core/time"
	"github.com/nspcc-dev/neofs-node/pkg/innerring/processors"
	"github.com/nspcc-dev/neofs-node/pkg/morph/client/container"
	fschaincontracts "github.com/nspcc-dev/neofs-node/pkg/morph/contracts"
	"github.com/nspcc-dev/neofs-node/pkg/morph/event"
	containerEvent "github.com/nspcc-dev/neofs-node/pkg/morph/event/container"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	protocontainer "github.com/nspcc-dev/neofs-sdk-go/proto/container"
	"github.com/nspcc-dev/neofs-sdk-go/session/v2"
	"github.com/panjf2000/ants/v2"
	"go.uber.org/zap"
)

const (
	containerDeleteMethod          = protocontainer.ContainerService_Delete_FullMethodName
	containerPutMethod             = protocontainer.ContainerService_Put_FullMethodName
	containerSetEACLMethod         = protocontainer.ContainerService_SetExtendedACL_FullMethodName
	containerSetAttributeMethod    = protocontainer.ContainerService_SetAttributeV2_FullMethodName
	containerRemoveAttributeMethod = protocontainer.ContainerService_RemoveAttributeV2_FullMethodName
)

type (
	// AlphabetState is a callback interface for inner ring global state.
	AlphabetState interface {
		IsAlphabet() bool
	}

	// Processor of events produced by container contract in FS chain.
	Processor struct {
		log                *zap.Logger
		pool               *ants.Pool
		alphabetState      AlphabetState
		cnrClient          *container.Client // notary must be enabled
		statisticsContract util.Uint160
		metaClient         processors.MetadataChain
		netState           NetworkState
		metaEnabled        bool
		allowEC            bool
		chainTime          timecore.Provider
		chainMagicNumber   uint64
		resolver           session.NNSResolver
	}

	// Params of the processor constructor.
	Params struct {
		Log                *zap.Logger
		PoolSize           int
		AlphabetState      AlphabetState
		ContainerClient    *container.Client
		StatisticsContract util.Uint160
		MetaClient         processors.MetadataChain
		NetworkState       NetworkState
		MetaEnabled        bool
		AllowEC            bool
		ChainTime          timecore.Provider
		MagicNumber        *uint64
	}
)

// NetworkState is an interface of a component
// that provides access to network state.
type NetworkState interface {
	// Epoch must return the number of the current epoch.
	//
	// Must return any error encountered
	// which did not allow reading the value.
	Epoch() (uint64, error)

	// NetMap must return actual network map.
	NetMap() (*netmap.NetMap, error)

	// GetEpochBlock returns FS chain height when given NeoFS epoch was ticked.
	GetEpochBlock(epoch uint64) (uint32, error)

	// GetEpochBlockByTime returns FS chain height of block index when the latest epoch that
	// started not later than the provided block time came.
	GetEpochBlockByTime(t uint32) (uint32, error)
}

// New creates a container contract processor instance.
func New(p *Params) (*Processor, error) {
	switch {
	case p.Log == nil:
		return nil, errors.New("ir/container: logger is not set")
	case p.AlphabetState == nil:
		return nil, errors.New("ir/container: global state is not set")
	case p.ContainerClient == nil:
		return nil, errors.New("ir/container: Container client is not set")
	case p.MetaEnabled && p.MetaClient == nil:
		return nil, errors.New("ir/container: MetaClient is not set")
	case p.NetworkState == nil:
		return nil, errors.New("ir/container: network state is not set")
	case p.ChainTime == nil:
		return nil, errors.New("ir/container: chain time provider is not set")
	case p.MagicNumber == nil:
		return nil, errors.New("ir/container: chain magic number is not set")
	}

	p.Log.Debug("container worker pool", zap.Int("size", p.PoolSize))

	pool, err := ants.NewPool(p.PoolSize, ants.WithNonblocking(true))
	if err != nil {
		return nil, fmt.Errorf("ir/container: can't create worker pool: %w", err)
	}

	return &Processor{
		log:                p.Log,
		pool:               pool,
		alphabetState:      p.AlphabetState,
		cnrClient:          p.ContainerClient,
		statisticsContract: p.StatisticsContract,
		netState:           p.NetworkState,
		metaClient:         p.MetaClient,
		metaEnabled:        p.MetaEnabled,
		allowEC:            p.AllowEC,
		chainTime:          p.ChainTime,
		resolver:           nnscore.NewResolver(p.ContainerClient.Morph()),
		chainMagicNumber:   *p.MagicNumber,
	}, nil
}

// ListenerNotificationParsers for the 'event.Listener' event producer.
func (cp *Processor) ListenerNotificationParsers() []event.NotificationParserInfo {
	return nil
}

// ListenerNotificationHandlers for the 'event.Listener' event producer.
func (cp *Processor) ListenerNotificationHandlers() []event.NotificationHandlerInfo {
	return nil
}

// ListenerNotaryParsers for the 'event.Listener' notary event producer.
func (cp *Processor) ListenerNotaryParsers() []event.NotaryParserInfo {
	var (
		p event.NotaryParserInfo

		pp = make([]event.NotaryParserInfo, 0, 9)
	)

	p.SetScriptHash(cp.cnrClient.ContractAddress())

	// create container
	p.SetRequestType(fschaincontracts.CreateContainerV2Method)
	p.SetParser(containerEvent.RestoreCreateContainerV2Request)
	pp = append(pp, p)

	// container delete
	p.SetRequestType(fschaincontracts.RemoveContainerMethod)
	p.SetUnaryParser(containerEvent.RestoreRemoveContainerRequest)
	pp = append(pp, p)

	// set EACL
	p.SetRequestType(fschaincontracts.PutContainerEACLMethod)
	p.SetUnaryParser(containerEvent.RestorePutContainerEACLRequest)
	pp = append(pp, p)

	// announce load
	p.SetRequestType(fschaincontracts.PutContainerReportMethod)
	p.SetUnaryParser(containerEvent.ParsePutReport)
	pp = append(pp, p)

	// set attribute
	p.SetRequestType(fschaincontracts.SetContainerAttributeMethod)
	p.SetUnaryParser(containerEvent.RestoreSetAttributeRequest)
	pp = append(pp, p)

	// remove attribute
	p.SetRequestType(fschaincontracts.RemoveContainerAttributeMethod)
	p.SetUnaryParser(containerEvent.RestoreRemoveAttributeRequest)
	pp = append(pp, p)

	if !cp.statisticsContract.Equals(util.Uint160{}) {
		p.SetScriptHash(cp.statisticsContract)
		p.SetRequestType(fschaincontracts.PutStatisticsContainerReportMethod)
		p.SetUnaryParser(containerEvent.ParsePutReport)
		pp = append(pp, p)
	}

	return pp
}

// ListenerNotaryHandlers for the 'event.Listener' notary event producer.
func (cp *Processor) ListenerNotaryHandlers() []event.NotaryHandlerInfo {
	var (
		h event.NotaryHandlerInfo

		hh = make([]event.NotaryHandlerInfo, 0, 9)
	)

	h.SetScriptHash(cp.cnrClient.ContractAddress())

	// create container
	h.SetRequestType(fschaincontracts.CreateContainerV2Method)
	h.SetHandler(cp.handleCreationRequest)
	hh = append(hh, h)

	// container delete
	h.SetRequestType(fschaincontracts.RemoveContainerMethod)
	h.SetHandler(cp.handleDelete)
	hh = append(hh, h)

	// set eACL
	h.SetRequestType(fschaincontracts.PutContainerEACLMethod)
	h.SetHandler(cp.handleSetEACL)
	hh = append(hh, h)

	// announce load
	h.SetRequestType(fschaincontracts.PutContainerReportMethod)
	h.SetHandler(cp.handleAnnounceLoad)
	hh = append(hh, h)

	// set attribute
	h.SetRequestType(fschaincontracts.SetContainerAttributeMethod)
	h.SetHandler(cp.handleSetAttribute)
	hh = append(hh, h)

	// remove attribute
	h.SetRequestType(fschaincontracts.RemoveContainerAttributeMethod)
	h.SetHandler(cp.handleRemoveAttribute)
	hh = append(hh, h)

	if !cp.statisticsContract.Equals(util.Uint160{}) {
		h.SetScriptHash(cp.statisticsContract)
		h.SetRequestType(fschaincontracts.PutStatisticsContainerReportMethod)
		h.SetHandler(cp.handleAnnounceLoad)
		hh = append(hh, h)
	}

	return hh
}

// TimersHandlers for the 'Timers' event producer.
func (cp *Processor) TimersHandlers() []event.NotificationHandlerInfo {
	return nil
}
