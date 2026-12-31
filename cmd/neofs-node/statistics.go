package main

import (
	"errors"
	"fmt"

	"github.com/nspcc-dev/neofs-contract/rpc/nns"
	"github.com/nspcc-dev/neofs-node/pkg/morph/client"
	cntClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/container"
	statsClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/statistics"
	fschaincontracts "github.com/nspcc-dev/neofs-node/pkg/morph/contracts"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
)

// statisticsClient provides container statistics and quotas. It's implemented
// by both Statistics and (deprecated) Container contract clients.
type statisticsClient interface {
	PutReport(cID cid.ID, storageSize, objsNumber uint64, key []byte) error
	GetContainerQuota(cID cid.ID) (cntClient.Quota, error)
	GetUserQuota(u user.ID) (cntClient.Quota, error)
	GetReportsSummary(cID cid.ID) (cntClient.Summary, error)
	GetTakenSpaceByUser(u user.ID) (uint64, error)
}

// newStatisticsClient returns Statistics contract client if the contract is
// deployed and migration to it is done, Container contract client otherwise.
func newStatisticsClient(cli *client.Client, cnrCli *cntClient.Client) (statisticsClient, error) {
	h, err := cli.NNSContractAddress(client.NNSStatisticsContractName)
	if err != nil {
		if errors.Is(err, nns.ErrDomainNotFound) || errors.Is(err, nns.ErrRecordNotFound) {
			return cnrCli, nil
		}
		return nil, fmt.Errorf("resolve statistics contract: %w", err)
	}

	statsCli, err := statsClient.NewFromMorph(cli, h)
	if err != nil {
		return nil, err
	}

	state, err := statsCli.MigrationState()
	if err != nil {
		return nil, fmt.Errorf("read statistics migration state: %w", err)
	}
	if state != fschaincontracts.StatisticsMigrationDone {
		return cnrCli, nil
	}

	return statsCli, nil
}
