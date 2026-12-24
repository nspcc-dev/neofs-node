package main

import (
	"errors"
	"testing"

	"github.com/nspcc-dev/neofs-contract/rpc/nns"
	cntClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/container"
	statsClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/statistics"
	fschaincontracts "github.com/nspcc-dev/neofs-node/pkg/morph/contracts"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type fakeContainerStats struct {
	putCalls    int
	cnrQuota    cntClient.Quota
	usrQuota    cntClient.Quota
	summary     cntClient.Summary
	takenByUser uint64
}

func (f *fakeContainerStats) PutReport(cid.ID, uint64, uint64, []byte) error {
	f.putCalls++
	return nil
}

func (f *fakeContainerStats) GetContainerQuota(cid.ID) (cntClient.Quota, error) {
	return f.cnrQuota, nil
}

func (f *fakeContainerStats) GetUserQuota(user.ID) (cntClient.Quota, error) {
	return f.usrQuota, nil
}

func (f *fakeContainerStats) GetReportsSummary(cid.ID) (cntClient.Summary, error) {
	return f.summary, nil
}

func (f *fakeContainerStats) GetTakenSpaceByUser(user.ID) (uint64, error) {
	return f.takenByUser, nil
}

type fakeStatisticsBackend struct {
	state       int64
	stateErr    error
	stateCalls  int
	putCalls    int
	cnrQuota    statsClient.Quota
	usrQuota    statsClient.Quota
	summary     statsClient.Summary
	takenByUser uint64
}

func (f *fakeStatisticsBackend) MigrationState() (int64, error) {
	f.stateCalls++
	return f.state, f.stateErr
}

func (f *fakeStatisticsBackend) PutContainerReport(cid.ID, uint64, uint64, []byte) error {
	f.putCalls++
	return nil
}

func (f *fakeStatisticsBackend) GetContainerQuota(cid.ID) (statsClient.Quota, error) {
	return f.cnrQuota, nil
}

func (f *fakeStatisticsBackend) GetUserQuota(user.ID) (statsClient.Quota, error) {
	return f.usrQuota, nil
}

func (f *fakeStatisticsBackend) GetReportsSummary(cid.ID) (statsClient.Summary, error) {
	return f.summary, nil
}

func (f *fakeStatisticsBackend) GetTakenSpaceByUser(user.ID) (uint64, error) {
	return f.takenByUser, nil
}

func TestStatisticsSourceMigrationCutover(t *testing.T) {
	fallback := &fakeContainerStats{
		cnrQuota:    cntClient.Quota{SoftLimit: 10, HardLimit: 20},
		usrQuota:    cntClient.Quota{SoftLimit: 30, HardLimit: 40},
		summary:     cntClient.Summary{Size: 100, NumberOfObjects: 2},
		takenByUser: 500,
	}
	stats := &fakeStatisticsBackend{
		cnrQuota:    statsClient.Quota{SoftLimit: 11, HardLimit: 21},
		usrQuota:    statsClient.Quota{SoftLimit: 31, HardLimit: 41},
		summary:     statsClient.Summary{Size: 101, NumberOfObjects: 3},
		takenByUser: 501,
	}

	var (
		resolveErr   = nns.ErrDomainNotFound
		resolveCalls int
		scopeErr     error
		scopeCalls   int
	)

	src := newStatisticsSource(
		zap.NewNop(),
		fallback,
		func() (statisticsBackend, error) {
			resolveCalls++
			if resolveErr != nil {
				return nil, resolveErr
			}
			return stats, nil
		},
		func() error {
			scopeCalls++
			return scopeErr
		},
	)

	var cID cid.ID
	var uID user.ID

	assertUsesFallback := func() {
		t.Helper()
		prev := fallback.putCalls
		require.NoError(t, src.PutReport(cID, 1, 1, nil))
		require.Equal(t, prev+1, fallback.putCalls)
		require.Zero(t, stats.putCalls)

		q, err := src.GetContainerQuota(cID)
		require.NoError(t, err)
		require.Equal(t, fallback.cnrQuota, q)

		uq, err := src.GetUserQuota(uID)
		require.NoError(t, err)
		require.Equal(t, fallback.usrQuota, uq)

		s, err := src.GetReportsSummary(cID)
		require.NoError(t, err)
		require.Equal(t, fallback.summary, s)

		taken, err := src.GetTakenSpaceByUser(uID)
		require.NoError(t, err)
		require.Equal(t, fallback.takenByUser, taken)
	}

	// Absent in NNS.
	src.refresh()
	require.Equal(t, 1, resolveCalls)
	require.Zero(t, scopeCalls)
	assertUsesFallback()

	// Deployed, state 0 (not started).
	resolveErr = nil
	stats.state = 0
	src.refresh()
	require.Equal(t, 2, resolveCalls)
	require.Equal(t, 1, stats.stateCalls)
	require.Zero(t, scopeCalls)
	assertUsesFallback()

	// State 1 (in progress).
	stats.state = 1
	src.refresh()
	require.Equal(t, 2, resolveCalls)
	require.Equal(t, 2, stats.stateCalls)
	require.Zero(t, scopeCalls)
	assertUsesFallback()

	// State 2, but scope refresh fails transiently: stays on fallback and retries next refresh.
	stats.state = fschaincontracts.StatisticsMigrationDone
	scopeErr = errors.New("temporary rpc error")
	src.refresh()
	require.Equal(t, 1, scopeCalls)
	assertUsesFallback()

	// Scope refresh succeeds: latches statistics backend.
	scopeErr = nil
	src.refresh()
	require.Equal(t, 2, scopeCalls)
	stateCallsAtLatch := stats.stateCalls

	// Subsequent refreshes are no-ops.
	src.refresh()
	require.Equal(t, stateCallsAtLatch, stats.stateCalls)
	require.Equal(t, 2, scopeCalls)

	require.NoError(t, src.PutReport(cID, 1, 1, nil))
	require.Equal(t, 1, stats.putCalls)

	q, err := src.GetContainerQuota(cID)
	require.NoError(t, err)
	require.Equal(t, stats.cnrQuota, q)

	uq, err := src.GetUserQuota(uID)
	require.NoError(t, err)
	require.Equal(t, stats.usrQuota, uq)

	s, err := src.GetReportsSummary(cID)
	require.NoError(t, err)
	require.Equal(t, stats.summary, s)

	taken, err := src.GetTakenSpaceByUser(uID)
	require.NoError(t, err)
	require.Equal(t, stats.takenByUser, taken)
}
