package storagecfg

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	nodeconfig "github.com/nspcc-dev/neofs-node/cmd/neofs-node/config"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor/fstree"
	"github.com/stretchr/testify/require"
)

func TestApplyTemplate(t *testing.T) {
	// ENVs have priority over config files.
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); strings.HasPrefix(k, "NEOFS_") {
			t.Setenv(k, "") // restored after the test
			require.NoError(t, os.Unsetenv(k))
		}
	}

	key, err := keys.NewPrivateKey()
	require.NoError(t, err)

	for network, netCfg := range n3config {
		for _, relay := range []bool{false, true} {
			for _, tlsCert := range []string{"", "/path/to/cert"} {
				t.Run(fmt.Sprintf("%s/relay=%t/tls=%t", network, relay, tlsCert != ""), func(t *testing.T) {
					var c config
					c.Wallet.Path = "/path/to/wallet.json"
					c.Wallet.Account = "NXxRAFPqPstaPByndKMHuC8iGcaHgtRY3m"
					c.Wallet.Password = "password"
					c.AuthorizedKeys = []string{key.PublicKey().StringCompressed()}
					c.AnnouncedAddress = "grpc://1.2.3.4:8080"
					c.Endpoint = "0.0.0.0:8080"
					c.ControlEndpoint = "127.0.0.1:8090"
					c.TLSCert = tlsCert
					c.Attribute.Locode = "RU MOW"
					c.MorphRPC = netCfg.MorphRPC
					c.Relay = relay
					if !relay {
						c.BlobstorPath = "/storage/blob"
						c.MetabasePath = "/storage/meta"
					}

					data, err := applyTemplate(c)
					require.NoError(t, err)

					path := filepath.Join(t.TempDir(), "config.yml")
					require.NoError(t, os.WriteFile(path, data, 0o600))

					cfg, err := nodeconfig.New(nodeconfig.WithConfigFile(path))
					require.NoError(t, err)

					require.Equal(t, c.Wallet.Path, cfg.Node.Wallet.Path)
					require.Equal(t, c.Wallet.Account, cfg.Node.Wallet.Address)
					require.Equal(t, []string{c.AnnouncedAddress}, cfg.Node.Addresses)
					require.Equal(t, []string{"UN-LOCODE:RU MOW"}, cfg.Node.Attributes)
					require.Equal(t, relay, cfg.Node.Relay)

					require.Len(t, cfg.GRPC, 1)
					require.Equal(t, c.Endpoint, cfg.GRPC[0].Endpoint)
					require.Equal(t, tlsCert != "", cfg.GRPC[0].TLS.Enabled)
					require.Equal(t, tlsCert, cfg.GRPC[0].TLS.Certificate)

					require.Equal(t, keys.PublicKeys{key.PublicKey()}, cfg.Control.AuthorizedKeys)
					require.Equal(t, c.ControlEndpoint, cfg.Control.GRPC.Endpoint)

					require.Len(t, cfg.FSChain.Endpoints, len(netCfg.MorphRPC))
					for i := range netCfg.MorphRPC {
						require.Equal(t, "wss://"+netCfg.MorphRPC[i]+"/ws", cfg.FSChain.Endpoints[i])
					}

					if relay {
						require.Empty(t, cfg.Storage.ShardList)
						return
					}
					require.Len(t, cfg.Storage.ShardList, 1)
					sh := cfg.Storage.ShardList[0]
					require.Equal(t, fstree.Type, sh.Blobstor.Type)
					require.Equal(t, c.BlobstorPath, sh.Blobstor.Path)
					require.EqualValues(t, 2, sh.Blobstor.Depth)
					require.Equal(t, c.MetabasePath, sh.Metabase.Path)
					require.EqualValues(t, 200, sh.GC.RemoverBatchSize)
				})
			}
		}
	}
}
