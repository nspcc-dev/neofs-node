package statistics

import (
	"math/big"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	embeddedcontracts "github.com/nspcc-dev/neofs-contract/contracts"
	fschaincontracts "github.com/nspcc-dev/neofs-node/pkg/morph/contracts"
	"github.com/stretchr/testify/require"
)

func TestParseMigrationState(t *testing.T) {
	for _, want := range []int64{0, 1, fschaincontracts.StatisticsMigrationDone} {
		got, err := parseMigrationState([]stackitem.Item{stackitem.NewBigInteger(big.NewInt(want))})
		require.NoError(t, err)
		require.Equal(t, want, got)
	}

	_, err := parseMigrationState(nil)
	require.ErrorContains(t, err, "unexpected stack item count")

	_, err = parseMigrationState([]stackitem.Item{stackitem.NewMap()})
	require.Error(t, err)
}

func TestStatisticsMethodConstantsMatchContract(t *testing.T) {
	cs, err := embeddedcontracts.GetFS()
	require.NoError(t, err)

	required := map[string]bool{
		fschaincontracts.StatisticsMigrationStateMethod:     false,
		fschaincontracts.PutStatisticsContainerReportMethod: false,
		fschaincontracts.GetStatisticsReportsSummaryMethod:  false,
		fschaincontracts.GetTakenSpaceByUserMethod:          false,
		fschaincontracts.GetContainerQuotaMethod:            false,
		fschaincontracts.GetUserQuotaMethod:                 false,
	}

	for _, c := range cs {
		if c.Manifest.Name != "NeoFS Statistics" {
			continue
		}
		for _, m := range c.Manifest.ABI.Methods {
			if _, ok := required[m.Name]; ok {
				required[m.Name] = true
			}
		}
		for name, found := range required {
			require.True(t, found, "method %q missing from NeoFS Statistics contract manifest", name)
		}
		return
	}
	t.Fatal("statistics contract not found")
}
