package metachain

import (
	"context"
	"math/big"
	"net"
	"path/filepath"
	"testing"
	"time"

	neogoconfig "github.com/nspcc-dev/neo-go/pkg/config"
	"github.com/nspcc-dev/neo-go/pkg/core/storage/dbconfig"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/actor"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/gas"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/wallet"
	metachaincore "github.com/nspcc-dev/neofs-node/pkg/core/metachain"
	"github.com/nspcc-dev/neofs-node/pkg/innerring/config"
	"github.com/nspcc-dev/neofs-node/pkg/services/sidechain"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
)

// TestSync checks that IR and SN are able to work in the same metadata chain.
// RPC server of the IR has no listeners, only the internal client is used.
func TestSync(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	acc, err := wallet.NewAccount()
	require.NoError(t, err)
	w, err := wallet.NewWallet(filepath.Join(t.TempDir(), "wallet.json"))
	require.NoError(t, err)
	require.NoError(t, acc.Encrypt("pass", w.Scrypt))
	w.AddAccount(acc)
	require.NoError(t, w.Save())

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	irAddr := l.Addr().String()
	require.NoError(t, l.Close())

	var (
		errCh = make(chan error, 10)
		log   = zaptest.NewLogger(t)
		prm   = metachaincore.ProtocolParams{Magic: 123, Committee: keys.PublicKeys{acc.PublicKey()}}
	)

	ir, err := NewMetaChain(&config.Consensus{
		Storage: config.Storage{Type: dbconfig.InMemoryDB},
		P2P:     config.P2P{Listen: []string{irAddr}},
	}, prm, &config.Wallet{Path: w.Path(), Password: "pass"}, errCh, log.Named("IR"))
	require.NoError(t, err)
	require.NoError(t, ir.Run(ctx))
	defer ir.Stop()

	prm.Seeds = []string{irAddr}
	sn, err := sidechain.New(neogoconfig.Config{
		ProtocolConfiguration: metachaincore.ProtocolConfiguration(prm),
		ApplicationConfiguration: neogoconfig.ApplicationConfiguration{
			DBConfiguration: dbconfig.DBConfiguration{Type: dbconfig.InMemoryDB},
			Relay:           true,
			P2P: neogoconfig.P2P{
				Addresses:         []string{"127.0.0.1:0"},
				MinPeers:          1,
				AttemptConnPeers:  1,
				DialTimeout:       time.Second,
				ProtoTickInterval: 100 * time.Millisecond,
				PingInterval:      time.Second,
				PingTimeout:       10 * time.Second,
			},
		},
	}, nil, log.Named("SN"))
	require.NoError(t, err)
	sn.Start(nil)
	defer sn.Stop()
	require.Eventually(t, sn.Synced, 20*time.Second, 50*time.Millisecond)

	cli, err := ir.BuildWSClient(ctx)
	require.NoError(t, err)
	act, err := actor.NewSimple(cli, acc)
	require.NoError(t, err)
	txHash, vub, err := gas.New(act).Transfer(act.Sender(), util.Uint160{1}, big.NewInt(1), nil)
	require.NoError(t, err)
	res, err := act.WaitSuccess(ctx, txHash, vub, nil)
	require.NoError(t, err)

	height, err := cli.GetTransactionHeight(res.Container)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return sn.Height() >= height }, 20*time.Second, 50*time.Millisecond)
	require.Empty(t, errCh)
}
