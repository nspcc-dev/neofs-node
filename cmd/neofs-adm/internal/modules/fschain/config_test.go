package fschain

import (
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestSetConfigCompletion(t *testing.T) {
	completions, directive := setConfig.ValidArgsFunction(setConfig, nil, "")

	require.Equal(t, []string{
		"AccessBoxFee=",
		"BasicIncomeRate=",
		"ContainerFee=",
		"ContainerAliasFee=",
		"EigenTrustIterations=",
		"EpochDuration=",
		"MaxObjectSize=",
		"WithdrawFee=",
		"EigenTrustAlpha=",
		"TombstoneLifetime=",
	}, completions)
	require.Equal(t, cobra.ShellCompDirectiveNoSpace, directive)
}

func TestParseConfigPairAccessBoxFee(t *testing.T) {
	k, v, err := parseConfigPair("AccessBoxFee=42", false)
	require.NoError(t, err)
	require.Equal(t, netmapAccessBoxFeeKey, k)
	require.Equal(t, int64(42), v)

	_, _, err = parseConfigPair("AccessBoxFee=notanint", false)
	require.Error(t, err)
}

func TestAccessBoxContractDeployData(t *testing.T) {
	require.Contains(t, contractList, accessBoxContract)
	require.Contains(t, fullContractList, accessBoxContract)

	var c initializeContext
	require.Nil(t, c.getContractDeployData(util.Uint160{}, accessBoxContract, nil))
}

func TestStatisticsContractDeployData(t *testing.T) {
	require.Contains(t, contractList, statisticsContract)
	require.Contains(t, fullContractList, statisticsContract)

	var c initializeContext
	require.Nil(t, c.getContractDeployData(util.Uint160{}, statisticsContract, nil))
}
