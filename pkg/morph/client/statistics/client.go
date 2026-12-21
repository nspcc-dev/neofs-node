package statistics

import (
	"fmt"

	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neofs-node/pkg/morph/client"
	"github.com/nspcc-dev/neofs-node/pkg/morph/client/container"
	fschaincontracts "github.com/nspcc-dev/neofs-node/pkg/morph/contracts"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
)

// Summary represents summary container report.
type Summary = container.Summary

// Quota represents set quota limits.
type Quota = container.Quota

// Client is a wrapper over StaticClient which makes calls to the NeoFS
// Statistics contract.
type Client struct {
	client *client.StaticClient
}

// NewFromMorph returns a Statistics contract client wrapping the given morph client.
func NewFromMorph(cli *client.Client, contract util.Uint160) (*Client, error) {
	sc, err := client.NewStatic(cli, contract)
	if err != nil {
		return nil, fmt.Errorf("could not create statistics static client: %w", err)
	}

	return &Client{client: sc}, nil
}

// Morph returns the underlying morph client.
func (c Client) Morph() *client.Client {
	return c.client.Morph()
}

// ContractAddress returns the script hash of the associated Statistics contract.
func (c Client) ContractAddress() util.Uint160 {
	return c.client.ContractAddress()
}

// MigrationState returns the current statistics migration state from the contract.
func (c *Client) MigrationState() (int64, error) {
	var prm client.TestInvokePrm
	prm.SetMethod(fschaincontracts.StatisticsMigrationStateMethod)

	res, err := c.client.TestInvoke(prm)
	if err != nil {
		return 0, fmt.Errorf("could not invoke method (%s): %w", fschaincontracts.StatisticsMigrationStateMethod, err)
	}

	return parseMigrationState(res)
}

func parseMigrationState(res []stackitem.Item) (int64, error) {
	if ln := len(res); ln != 1 {
		return 0, fmt.Errorf("unexpected stack item count (%s): %d", fschaincontracts.StatisticsMigrationStateMethod, ln)
	}
	state, err := client.IntFromStackItem(res[0])
	if err != nil {
		return 0, fmt.Errorf("could not read migration state from stack: %w", err)
	}

	return state, nil
}

// PutContainerReport saves container usage statistics reported by a storage node
// through the Statistics contract.
func (c *Client) PutContainerReport(cID cid.ID, storageSize, objsNumber uint64, key []byte) error {
	var prm client.InvokePrm
	prm.SetMethod(fschaincontracts.PutStatisticsContainerReportMethod)
	prm.SetArgs(cID[:], storageSize, objsNumber, key)
	prm.RequireAlphabetSignature()

	err := c.client.Invoke(prm)
	if err != nil {
		return fmt.Errorf("could not invoke method (%s): %w", fschaincontracts.PutStatisticsContainerReportMethod, err)
	}

	return nil
}

// GetReportsSummary returns the summary container report from the Statistics contract.
func (c *Client) GetReportsSummary(cID cid.ID) (Summary, error) {
	var prm client.TestInvokePrm
	prm.SetMethod(fschaincontracts.GetStatisticsReportsSummaryMethod)
	prm.SetArgs(cID[:])

	res, err := c.client.TestInvoke(prm)
	if err != nil {
		return Summary{}, fmt.Errorf("could not invoke method (%s): %w", fschaincontracts.GetStatisticsReportsSummaryMethod, err)
	}
	if ln := len(res); ln != 1 {
		return Summary{}, fmt.Errorf("unexpected stack item count (%s): %d", fschaincontracts.GetStatisticsReportsSummaryMethod, ln)
	}

	var s Summary
	if err = s.FromStackItem(res[0]); err != nil {
		return Summary{}, fmt.Errorf("could not read reports summary from stack: %w", err)
	}

	return s, nil
}

// GetTakenSpaceByUser returns the total taken space across all containers owned
// by the given user.
func (c *Client) GetTakenSpaceByUser(u user.ID) (uint64, error) {
	var prm client.TestInvokePrm
	prm.SetMethod(fschaincontracts.GetTakenSpaceByUserMethod)
	prm.SetArgs(u[:])

	res, err := c.client.TestInvoke(prm)
	if err != nil {
		return 0, fmt.Errorf("could not invoke method (%s): %w", fschaincontracts.GetTakenSpaceByUserMethod, err)
	}
	if ln := len(res); ln != 1 {
		return 0, fmt.Errorf("unexpected stack item count (%s): %d", fschaincontracts.GetTakenSpaceByUserMethod, ln)
	}

	size, err := client.IntFromStackItem(res[0])
	if err != nil {
		return 0, fmt.Errorf("could not read taken space from stack: %w", err)
	}
	if size < 0 {
		return 0, fmt.Errorf("taken space is negative: %d", size)
	}

	return uint64(size), nil
}

// GetContainerQuota returns container size quotas from the Statistics contract.
func (c *Client) GetContainerQuota(cID cid.ID) (Quota, error) {
	return c.getQuota(fschaincontracts.GetContainerQuotaMethod, cID[:])
}

// GetUserQuota returns user size quotas from the Statistics contract.
func (c *Client) GetUserQuota(u user.ID) (Quota, error) {
	return c.getQuota(fschaincontracts.GetUserQuotaMethod, u[:])
}

func (c *Client) getQuota(method string, arg []byte) (Quota, error) {
	var prm client.TestInvokePrm
	prm.SetMethod(method)
	prm.SetArgs(arg)

	var q Quota
	res, err := c.client.TestInvoke(prm)
	if err != nil {
		return q, fmt.Errorf("could not invoke method (%s): %w", method, err)
	}
	if ln := len(res); ln != 1 {
		return q, fmt.Errorf("unexpected stack item count (%s): %d", method, ln)
	}
	if err = q.FromStackItem(res[0]); err != nil {
		return q, fmt.Errorf("could not read quota from stack: %w", err)
	}

	return q, nil
}
