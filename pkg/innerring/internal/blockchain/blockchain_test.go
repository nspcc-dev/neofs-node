package blockchain

import (
	"math/big"
	"path/filepath"
	"slices"
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/core"
	"github.com/nspcc-dev/neo-go/pkg/core/storage/dbconfig"
	"github.com/nspcc-dev/neo-go/pkg/crypto/hash"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/encoding/fixedn"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/trigger"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"
	"github.com/nspcc-dev/neo-go/pkg/wallet"
	"github.com/nspcc-dev/neofs-node/pkg/innerring/config"
	"github.com/stretchr/testify/require"
)

func newTestCommitteeAndWallet(tb testing.TB, count int) (keys.PublicKeys, config.Wallet) {
	tb.Helper()

	privKeys := make([]*keys.PrivateKey, count)
	committee := make(keys.PublicKeys, count)
	for i := range count {
		pk, err := keys.NewPrivateKey()
		require.NoError(tb, err)
		privKeys[i] = pk
		committee[i] = pk.PublicKey()
	}
	// Reverse-sort so any accidental in-place sort of cfg.Committee is detected.
	slices.SortFunc(committee, func(a, b *keys.PublicKey) int { return b.Cmp(a) })

	const pass = "testpass"
	walletPath := filepath.Join(tb.TempDir(), "wallet.json")
	w, err := wallet.NewWallet(walletPath)
	require.NoError(tb, err)
	w.Scrypt = keys.ScryptParams{N: 2, R: 1, P: 1}

	acc := wallet.NewAccountFromPrivateKey(privKeys[0])
	require.NoError(tb, acc.Encrypt(pass, w.Scrypt))
	acc.Default = true
	w.AddAccount(acc)
	require.NoError(tb, w.Save())

	return committee, config.Wallet{
		Path:     walletPath,
		Password: pass,
	}
}

func newTestBlockchain(tb testing.TB, cfg *config.Consensus, w config.Wallet) *Blockchain {
	tb.Helper()

	bc, err := New(cfg, &w, make(chan error, 1), nil)
	require.NoError(tb, err)
	tb.Cleanup(func() {
		close(bc.chErr)
		require.NoError(tb, bc.storage.Close())
	})
	return bc
}

func TestGenesisGASTransfer(t *testing.T) {
	// 0.5 GAS minted to committee[0] in block 0 PostPersist.
	const genesisCommitteeReward = 50_000_000

	t.Run("disabled by default", func(t *testing.T) {
		committee, w := newTestCommitteeAndWallet(t, 4)
		cfg := &config.Consensus{
			Magic:     15405,
			Committee: committee,
			Storage:   config.Storage{Type: dbconfig.InMemoryDB},
		}

		bc := newTestBlockchain(t, cfg, w)

		genesis, err := bc.core.GetBlock(bc.core.GetHeaderHash(0))
		require.NoError(t, err)
		require.Empty(t, genesis.Transactions)

		for i, pub := range committee {
			expected := big.NewInt(0)
			if i == 0 {
				expected.SetInt64(genesisCommitteeReward)
			}
			bal := bc.core.GetUtilityTokenBalance(pub.GetScriptHash(), util.Uint160{})
			require.Equal(t, expected, bal)
		}
	})

	t.Run("exceeds initial supply", func(t *testing.T) {
		committee, w := newTestCommitteeAndWallet(t, 4)
		cfg := &config.Consensus{
			Magic:                    15405,
			Committee:                committee,
			Storage:                  config.Storage{Type: dbconfig.InMemoryDB},
			GasPerCommitteeInGenesis: 13_000_000, // 4 * 13M = 52M, leaves < 10 GAS
		}

		_, err := New(cfg, &w, make(chan error, 1), nil)
		require.Error(t, err)
	})

	for _, tc := range []struct {
		name                   string
		committeeSize          int
		validatorsHistory      map[uint32]uint32
		setRolesInGenesis      bool
		gasPerCommittee        uint32
		genesisValidatorsCount int
	}{
		{
			name:                   "single node",
			committeeSize:          1,
			gasPerCommittee:        10000,
			genesisValidatorsCount: 1,
		},
		{
			name:                   "validators history unset",
			committeeSize:          4,
			gasPerCommittee:        10000,
			genesisValidatorsCount: 4,
		},
		{
			name:                   "with set_roles_in_genesis",
			committeeSize:          4,
			setRolesInGenesis:      true,
			gasPerCommittee:        10000,
			genesisValidatorsCount: 4,
		},
		{
			name:                   "validators history smaller than committee",
			committeeSize:          4,
			validatorsHistory:      map[uint32]uint32{0: 1},
			gasPerCommittee:        5000,
			genesisValidatorsCount: 1,
		},
		{
			name:                   "validators history subset of committee",
			committeeSize:          7,
			validatorsHistory:      map[uint32]uint32{0: 4},
			gasPerCommittee:        10000,
			genesisValidatorsCount: 4,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			committee, w := newTestCommitteeAndWallet(t, tc.committeeSize)
			origOrder := committee.Copy()

			cfg := &config.Consensus{
				Magic:                    15405,
				Committee:                committee,
				Storage:                  config.Storage{Type: dbconfig.InMemoryDB},
				ValidatorsHistory:        config.ValidatorsHistory{Height: tc.validatorsHistory},
				SetRolesInGenesis:        tc.setRolesInGenesis,
				GasPerCommitteeInGenesis: tc.gasPerCommittee,
			}

			bc := newTestBlockchain(t, cfg, w)

			if !tc.setRolesInGenesis {
				require.Equal(t, origOrder, cfg.Committee)
			}

			genesis, err := bc.core.GetBlock(bc.core.GetHeaderHash(0))
			require.NoError(t, err)
			require.Len(t, genesis.Transactions, 1)

			tx := genesis.Transactions[0]
			res, err := bc.core.GetAppExecResults(tx.Hash(), trigger.Application)
			require.NoError(t, err)
			require.Len(t, res, 1)
			require.Equal(t, vmstate.Halt, res[0].VMState, "fault exception: %s", res[0].FaultException)

			transferAmount := int64(fixedn.Fixed8FromInt64(int64(tc.gasPerCommittee)))
			for i, pub := range origOrder {
				expected := transferAmount
				if i == 0 {
					expected += genesisCommitteeReward
				}
				bal := bc.core.GetUtilityTokenBalance(pub.GetScriptHash(), util.Uint160{})
				require.Equal(t, big.NewInt(expected), bal)
			}

			redeemScript, err := smartcontract.CreateDefaultMultiSigRedeemScript(origOrder[:tc.genesisValidatorsCount].Copy())
			require.NoError(t, err)
			standbyHash := hash.Hash160(redeemScript)

			expectedStandbyBal := big.NewInt(core.DefaultInitialGAS - int64(tc.committeeSize)*transferAmount - tx.SystemFee)
			require.Equal(t, expectedStandbyBal, bc.core.GetUtilityTokenBalance(standbyHash, util.Uint160{}))
		})
	}
}
