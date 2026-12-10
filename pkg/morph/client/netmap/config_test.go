package netmap

import (
	"math/big"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/stretchr/testify/require"
)

func TestParseNetworkConfiguration(t *testing.T) {
	makeRecord := func(k string, v []byte) stackitem.Item {
		return stackitem.NewArray([]stackitem.Item{
			stackitem.NewByteArray([]byte(k)),
			stackitem.NewByteArray(v),
		})
	}
	uintBytes := func(v uint64) []byte {
		return stackitem.NewBigInteger(new(big.Int).SetUint64(v)).Bytes()
	}

	t.Run("zero AccessBoxFee from empty NeoVM integer", func(t *testing.T) {
		cfg, err := parseNetworkConfiguration([]stackitem.Item{
			makeRecord(MaxObjectSizeConfig, uintBytes(1024)),
			makeRecord(BasicIncomeRateConfig, uintBytes(0)),
			makeRecord(EpochDurationConfig, uintBytes(240)),
			makeRecord(ContainerFeeConfig, uintBytes(1000)),
			makeRecord(ContainerAliasFeeConfig, uintBytes(500)),
			makeRecord(AccessBoxFeeConfig, uintBytes(0)),
			makeRecord(EigenTrustIterationsConfig, uintBytes(4)),
			makeRecord(EigenTrustAlphaConfig, []byte("0.1")),
			makeRecord(WithdrawFeeConfig, uintBytes(0)),
			makeRecord(TombstoneLifetimeConfig, uintBytes(9876)),
			makeRecord("CustomParam", []byte("val")),
		})
		require.NoError(t, err)
		require.Equal(t, uint64(1024), cfg.MaxObjectSize)
		require.Equal(t, uint64(0), cfg.StoragePrice)
		require.Equal(t, uint64(240), cfg.EpochDuration)
		require.Equal(t, uint64(1000), cfg.ContainerFee)
		require.Equal(t, uint64(500), cfg.ContainerAliasFee)
		require.Equal(t, uint64(0), cfg.AccessBoxFee)
		require.Equal(t, uint64(4), cfg.EigenTrustIterations)
		require.InDelta(t, 0.1, cfg.EigenTrustAlpha, 1e-9)
		require.Equal(t, uint64(0), cfg.WithdrawalFee)
		require.Equal(t, uint64(9876), cfg.TombstoneLifetime)
		require.Equal(t, []RawNetworkParameter{{Name: "CustomParam", Value: []byte("val")}}, cfg.Raw)
	})

	t.Run("non-zero AccessBoxFee", func(t *testing.T) {
		cfg, err := parseNetworkConfiguration([]stackitem.Item{
			makeRecord(AccessBoxFeeConfig, uintBytes(42)),
		})
		require.NoError(t, err)
		require.Equal(t, uint64(42), cfg.AccessBoxFee)
		require.Empty(t, cfg.Raw)
	})
}
