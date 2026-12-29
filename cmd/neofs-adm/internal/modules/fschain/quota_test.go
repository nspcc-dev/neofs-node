package fschain

import (
	"errors"
	"math/big"
	"testing"

	"github.com/google/uuid"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"
	"github.com/nspcc-dev/neofs-contract/rpc/nns"
	fschaincontracts "github.com/nspcc-dev/neofs-node/pkg/morph/contracts"
	"github.com/stretchr/testify/require"
)

type fakeRPCInvoker struct {
	call func(contract util.Uint160, operation string, params ...any) (*result.Invoke, error)
}

func (f *fakeRPCInvoker) Call(contract util.Uint160, operation string, params ...any) (*result.Invoke, error) {
	return f.call(contract, operation, params...)
}

func (f *fakeRPCInvoker) CallAndExpandIterator(util.Uint160, string, int, ...any) (*result.Invoke, error) {
	return nil, errors.New("unexpected CallAndExpandIterator")
}

func (f *fakeRPCInvoker) TerminateSession(uuid.UUID) error {
	return nil
}

func (f *fakeRPCInvoker) TraverseIterator(uuid.UUID, *result.Iterator, int) ([]stackitem.Item, error) {
	return nil, errors.New("unexpected TraverseIterator")
}

func newResolveResult(h util.Uint160) *result.Invoke {
	return &result.Invoke{
		State: vmstate.Halt.String(),
		Stack: []stackitem.Item{
			stackitem.NewArray([]stackitem.Item{
				stackitem.NewByteArray([]byte(h.StringLE())),
			}),
		},
	}
}

func TestResolveStatisticsTarget(t *testing.T) {
	nnsHash := util.Uint160{1}
	cnrHash := util.Uint160{2}
	statsHash := util.Uint160{9}

	t.Run("domain not found falls back to container", func(t *testing.T) {
		inv := &fakeRPCInvoker{
			call: func(_ util.Uint160, _ string, params ...any) (*result.Invoke, error) {
				if params[0].(string) == nns.NameContainer+"."+nns.ContractTLD {
					return newResolveResult(cnrHash), nil
				}
				return &result.Invoke{
					State:          vmstate.Fault.String(),
					FaultException: "token not found",
				}, nil
			},
		}
		h, ok, err := resolveStatisticsTarget(inv, nns.NewReader(inv, nnsHash))
		require.NoError(t, err)
		require.False(t, ok)
		require.Equal(t, cnrHash, h)
	})

	t.Run("record not found falls back to container", func(t *testing.T) {
		inv := &fakeRPCInvoker{
			call: func(_ util.Uint160, _ string, params ...any) (*result.Invoke, error) {
				if params[0].(string) == nns.NameContainer+"."+nns.ContractTLD {
					return newResolveResult(cnrHash), nil
				}
				return &result.Invoke{
					State: vmstate.Halt.String(),
					Stack: []stackitem.Item{stackitem.NewArray(nil)},
				}, nil
			},
		}
		h, ok, err := resolveStatisticsTarget(inv, nns.NewReader(inv, nnsHash))
		require.NoError(t, err)
		require.False(t, ok)
		require.Equal(t, cnrHash, h)
	})

	t.Run("NNS RPC error is propagated", func(t *testing.T) {
		inv := &fakeRPCInvoker{
			call: func(util.Uint160, string, ...any) (*result.Invoke, error) {
				return nil, errors.New("nns rpc down")
			},
		}
		_, _, err := resolveStatisticsTarget(inv, nns.NewReader(inv, nnsHash))
		require.ErrorContains(t, err, "nns rpc down")
	})

	t.Run("migrationState RPC error is propagated", func(t *testing.T) {
		inv := &fakeRPCInvoker{
			call: func(contract util.Uint160, _ string, _ ...any) (*result.Invoke, error) {
				if contract == nnsHash {
					return newResolveResult(statsHash), nil
				}
				return nil, errors.New("stats rpc down")
			},
		}
		_, _, err := resolveStatisticsTarget(inv, nns.NewReader(inv, nnsHash))
		require.ErrorContains(t, err, "stats rpc down")
	})

	hugeState := new(big.Int).Lsh(big.NewInt(1), 80)

	for _, tc := range []struct {
		name     string
		state    *big.Int
		wantUse  bool
		wantHash util.Uint160
	}{
		{name: "not started", state: big.NewInt(0), wantUse: false, wantHash: cnrHash},
		{name: "in progress", state: big.NewInt(1), wantUse: false, wantHash: cnrHash},
		{name: "non-int64 state falls back", state: hugeState, wantUse: false, wantHash: cnrHash},
		{name: "done", state: big.NewInt(fschaincontracts.StatisticsMigrationDone), wantUse: true, wantHash: statsHash},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inv := &fakeRPCInvoker{
				call: func(contract util.Uint160, operation string, params ...any) (*result.Invoke, error) {
					switch contract {
					case nnsHash:
						require.Equal(t, "resolve", operation)
						if params[0].(string) == nns.NameStatistics+"."+nns.ContractTLD {
							return newResolveResult(statsHash), nil
						}
						return newResolveResult(cnrHash), nil
					case statsHash:
						require.Equal(t, fschaincontracts.StatisticsMigrationStateMethod, operation)
						return &result.Invoke{
							State: vmstate.Halt.String(),
							Stack: []stackitem.Item{stackitem.NewBigInteger(tc.state)},
						}, nil
					default:
						t.Fatalf("unexpected contract call %s.%s", contract, operation)
						return nil, nil
					}
				},
			}
			h, ok, err := resolveStatisticsTarget(inv, nns.NewReader(inv, nnsHash))
			require.NoError(t, err)
			require.Equal(t, tc.wantUse, ok)
			require.Equal(t, tc.wantHash, h)
		})
	}
}
