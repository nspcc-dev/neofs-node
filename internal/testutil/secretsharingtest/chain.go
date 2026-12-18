package secretsharingtest

import (
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/config"
	"github.com/nspcc-dev/neo-go/pkg/config/netmode"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/encoding/fixedn"
	"github.com/nspcc-dev/neo-go/pkg/neotest"
	"github.com/nspcc-dev/neo-go/pkg/network"
	"github.com/nspcc-dev/neo-go/pkg/services/rpcsrv"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neofs-contract/contracts"
	contracttests "github.com/nspcc-dev/neofs-contract/tests"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// RPCConfig describes the local FS-chain fixture.
type RPCConfig struct {
	Endpoint string
	Network  netmode.Magic
	Genesis  util.Uint256
	Contract util.Uint160
}

// NewChain deploys the embedded NNS and Secret Sharing contracts and starts RPC.
func NewChain(t testing.TB, group string, size int) (nns, service *neotest.ContractInvoker, issuer neotest.Signer, members []neotest.SingleSigner, cfg RPCConfig) {
	t.Helper()
	e, members := contracttests.NewExecutorWithAlphabet(t, size)
	deploy := Deployer(t, e)
	nns = e.CommitteeInvoker(deploy("NameService", []any{[]any{[]any{"neofs", "ops@example.org"}}}))
	nns.Invoke(t, true, "register", group, e.CommitteeHash, "ops@example.org", 101, 102, 3_600, 104)
	issuer = e.NewAccount(t)
	service = e.NewInvoker(deploy("NeoFS Secret Sharing", nil))
	_, cfg = Serve(t, service)
	return nns, service, issuer, members, cfg
}

// Deployer deploys embedded FS-chain contracts on the supplied chain.
func Deployer(t testing.TB, e *neotest.Executor) func(string, any) util.Uint160 {
	t.Helper()
	e.DisableCoverage() // Embedded contracts do not include compiler debug information.
	embedded, err := contracts.GetFS()
	require.NoError(t, err)
	return func(name string, data any) util.Uint160 {
		for _, c := range embedded {
			if c.Manifest.Name == name {
				ctr := neotest.Contract{
					Hash: state.CreateContractHash(e.Validator.ScriptHash(), c.NEF.Checksum, c.Manifest.Name),
					NEF:  &c.NEF, Manifest: &c.Manifest,
				}
				e.DeployContract(t, &ctr, data)
				return ctr.Hash
			}
		}
		t.Fatalf("embedded contract %q not found", name)
		return util.Uint160{}
	}
}

// Serve starts local P2P and RPC servers for the service's chain.
func Serve(t testing.TB, service *neotest.ContractInvoker) (*network.Server, RPCConfig) {
	t.Helper()
	bc := service.Chain

	logger := zap.NewNop()
	netCfg, err := network.NewServerConfig(config.Config{ProtocolConfiguration: bc.GetConfig().ProtocolConfiguration})
	require.NoError(t, err)
	netCfg.Addresses = []config.AnnounceableAddress{{Address: "127.0.0.1:0"}}
	netSrv, err := network.NewServer(netCfg, bc, bc.GetStateSyncModule(), logger)
	require.NoError(t, err)
	// Large ceremonies exceed the relay channel's capacity without a consumer.
	netSrv.Start()
	t.Cleanup(netSrv.Shutdown)
	errCh := make(chan error, 2)
	rpc := rpcsrv.New(bc, config.RPC{
		BasicService: config.BasicService{Enabled: true, Addresses: []string{"127.0.0.1:0"}},
		MaxGasInvoke: fixedn.Fixed8FromInt64(10),
	}, netSrv, nil, logger, errCh)
	rpc.Start()
	t.Cleanup(rpc.Shutdown)
	select {
	case err := <-errCh:
		require.NoError(t, err)
	default:
	}
	return netSrv, RPCConfig{
		Endpoint: "http://" + rpc.Addresses()[0], Network: bc.GetConfig().Magic,
		Genesis: bc.GetHeaderHash(0), Contract: service.Hash,
	}
}
