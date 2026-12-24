package main

import (
	"errors"
	"sync"
	"sync/atomic"

	"github.com/nspcc-dev/neofs-contract/rpc/nns"
	"github.com/nspcc-dev/neofs-node/pkg/morph/client"
	cntClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/container"
	statsClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/statistics"
	fschaincontracts "github.com/nspcc-dev/neofs-node/pkg/morph/contracts"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"go.uber.org/zap"
)

type containerStatisticsClient interface {
	PutReport(cID cid.ID, storageSize, objsNumber uint64, key []byte) error
	GetContainerQuota(cID cid.ID) (cntClient.Quota, error)
	GetUserQuota(u user.ID) (cntClient.Quota, error)
	GetReportsSummary(cID cid.ID) (cntClient.Summary, error)
	GetTakenSpaceByUser(u user.ID) (uint64, error)
}

type statisticsBackend interface {
	MigrationState() (int64, error)
	PutContainerReport(cID cid.ID, storageSize, objsNumber uint64, key []byte) error
	GetContainerQuota(cID cid.ID) (statsClient.Quota, error)
	GetUserQuota(u user.ID) (statsClient.Quota, error)
	GetReportsSummary(cID cid.ID) (statsClient.Summary, error)
	GetTakenSpaceByUser(u user.ID) (uint64, error)
}

type statisticsSource struct {
	log      *zap.Logger
	fallback containerStatisticsClient

	mu        sync.Mutex
	pending   statisticsBackend
	resolve   func() (statisticsBackend, error)
	initScope func() error

	active atomic.Pointer[statisticsBackend]
}

func newMorphStatisticsSource(log *zap.Logger, cli *client.Client, cnrCli *cntClient.Client) *statisticsSource {
	return newStatisticsSource(
		log,
		cnrCli,
		func() (statisticsBackend, error) {
			h, err := cli.NNSContractAddress(client.NNSStatisticsContractName)
			if err != nil {
				return nil, err
			}
			return statsClient.NewFromMorph(cli, h)
		},
		cli.InitFSChainScope,
	)
}

func newStatisticsSource(
	log *zap.Logger,
	fallback containerStatisticsClient,
	resolve func() (statisticsBackend, error),
	initScope func() error,
) *statisticsSource {
	return &statisticsSource{
		log:       log,
		fallback:  fallback,
		resolve:   resolve,
		initScope: initScope,
	}
}

func (s *statisticsSource) refresh() {
	if s.active.Load() != nil {
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.active.Load() != nil {
		return
	}

	if s.pending == nil {
		backend, err := s.resolve()
		if err != nil {
			if errors.Is(err, nns.ErrDomainNotFound) || errors.Is(err, nns.ErrRecordNotFound) {
				s.log.Debug("statistics contract is not registered in NNS yet")
				return
			}
			s.log.Warn("could not resolve statistics contract", zap.Error(err))
			return
		}
		s.pending = backend
	}

	state, err := s.pending.MigrationState()
	if err != nil {
		s.log.Warn("could not read statistics migration state", zap.Error(err))
		return
	}
	if state != fschaincontracts.StatisticsMigrationDone {
		s.log.Debug("statistics contract migration is not complete yet", zap.Int64("state", state))
		return
	}

	if err := s.initScope(); err != nil {
		s.log.Warn("could not refresh FS chain witness scope for statistics contract", zap.Error(err))
		return
	}

	backend := s.pending
	s.active.Store(&backend)
	s.log.Info("switched container statistics and quotas to statistics contract")
}

func (s *statisticsSource) PutReport(cID cid.ID, storageSize, objsNumber uint64, key []byte) error {
	if st := s.active.Load(); st != nil {
		return (*st).PutContainerReport(cID, storageSize, objsNumber, key)
	}
	return s.fallback.PutReport(cID, storageSize, objsNumber, key)
}

func (s *statisticsSource) GetContainerQuota(cID cid.ID) (cntClient.Quota, error) {
	if st := s.active.Load(); st != nil {
		return (*st).GetContainerQuota(cID)
	}
	return s.fallback.GetContainerQuota(cID)
}

func (s *statisticsSource) GetUserQuota(u user.ID) (cntClient.Quota, error) {
	if st := s.active.Load(); st != nil {
		return (*st).GetUserQuota(u)
	}
	return s.fallback.GetUserQuota(u)
}

func (s *statisticsSource) GetReportsSummary(cID cid.ID) (cntClient.Summary, error) {
	if st := s.active.Load(); st != nil {
		return (*st).GetReportsSummary(cID)
	}
	return s.fallback.GetReportsSummary(cID)
}

func (s *statisticsSource) GetTakenSpaceByUser(u user.ID) (uint64, error) {
	if st := s.active.Load(); st != nil {
		return (*st).GetTakenSpaceByUser(u)
	}
	return s.fallback.GetTakenSpaceByUser(u)
}
