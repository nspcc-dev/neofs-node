package fschain

import (
	"errors"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"
	"github.com/nspcc-dev/neofs-contract/rpc/nns"
	"github.com/stretchr/testify/require"
)

func TestResolveContractDumpInfos(t *testing.T) {
	nnsHash := util.Uint160{1}
	cnrHash := util.Uint160{2}
	statsHash := util.Uint160{3}

	t.Run("skips unregistered statistics contract", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			resp *result.Invoke
		}{
			{
				name: "domain not found",
				resp: &result.Invoke{
					State:          vmstate.Fault.String(),
					FaultException: "token not found",
				},
			},
			{
				name: "record not found",
				resp: &result.Invoke{
					State: vmstate.Halt.String(),
					Stack: []stackitem.Item{stackitem.NewArray(nil)},
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				inv := &fakeRPCInvoker{
					call: func(contract util.Uint160, operation string, params ...any) (*result.Invoke, error) {
						require.Equal(t, nnsHash, contract)
						require.Equal(t, "resolve", operation)
						if params[0].(string) == nns.NameStatistics+"."+nns.ContractTLD {
							return tc.resp, nil
						}
						return newResolveResult(cnrHash), nil
					},
				}
				infos, err := resolveContractDumpInfos(nns.NewReader(inv, nnsHash), []string{containerContract, statisticsContract})
				require.NoError(t, err)
				require.Equal(t, []contractDumpInfo{{name: containerContract, hash: cnrHash}}, infos)
			})
		}
	})

	t.Run("fails on missing required contract", func(t *testing.T) {
		inv := &fakeRPCInvoker{
			call: func(util.Uint160, string, ...any) (*result.Invoke, error) {
				return &result.Invoke{
					State:          vmstate.Fault.String(),
					FaultException: "token not found",
				}, nil
			},
		}
		_, err := resolveContractDumpInfos(nns.NewReader(inv, nnsHash), []string{containerContract})
		require.ErrorIs(t, err, nns.ErrDomainNotFound)
	})

	t.Run("includes statistics when registered", func(t *testing.T) {
		inv := &fakeRPCInvoker{
			call: func(_ util.Uint160, _ string, params ...any) (*result.Invoke, error) {
				if params[0].(string) == nns.NameStatistics+"."+nns.ContractTLD {
					return newResolveResult(statsHash), nil
				}
				return newResolveResult(cnrHash), nil
			},
		}
		infos, err := resolveContractDumpInfos(nns.NewReader(inv, nnsHash), []string{containerContract, statisticsContract})
		require.NoError(t, err)
		require.Equal(t, []contractDumpInfo{
			{name: containerContract, hash: cnrHash},
			{name: statisticsContract, hash: statsHash},
		}, infos)
	})

	t.Run("returns RPC error", func(t *testing.T) {
		inv := &fakeRPCInvoker{
			call: func(util.Uint160, string, ...any) (*result.Invoke, error) {
				return nil, errors.New("rpc down")
			},
		}
		_, err := resolveContractDumpInfos(nns.NewReader(inv, nnsHash), []string{statisticsContract})
		require.ErrorContains(t, err, "rpc down")
	})
}
