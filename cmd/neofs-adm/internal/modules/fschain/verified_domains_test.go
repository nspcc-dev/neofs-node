package fschain

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

func TestVerifiedNodesDomainSetAccessListEmpty(t *testing.T) {
	viper.Reset()
	t.Cleanup(viper.Reset)

	err := verifiedNodesDomainSetAccessList(&cobra.Command{}, nil)
	require.ErrorContains(t, err, "neither Neo addresses nor public keys are set")
}
