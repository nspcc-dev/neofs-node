package fschain

import (
	"fmt"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/actor"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/invoker"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/trigger"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/vmstate"
	"github.com/nspcc-dev/neo-go/pkg/wallet"
	"github.com/nspcc-dev/neofs-contract/rpc/nns"
	"github.com/nspcc-dev/neofs-node/cmd/neofs-adm/internal/modules/config"
	"github.com/nspcc-dev/neofs-node/cmd/neofs-adm/internal/modules/n3util"
	morphClient "github.com/nspcc-dev/neofs-node/pkg/morph/client"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

type cache struct {
	nnsHash     util.Uint160
	nnsContract *nns.ContractReader
}

type hashVUBPair struct {
	hash util.Uint256
	vub  uint32
}

type initializeContext struct {
	cache
	Client          *rpcclient.Client
	CommitteeAct    *actor.Actor     // committee actor with the Global witness scope
	ReadOnlyInvoker *invoker.Invoker // R/O contract invoker, does not contain any signer
	SentTxs         []hashVUBPair
	// CommitteeAcc is used for retrieving the committee address and the verification script.
	CommitteeAcc *wallet.Account
	// ConsensusAcc is used for retrieving the committee address and the verification script.
	ConsensusAcc *wallet.Account
	Wallets      []*wallet.Wallet
	Command      *cobra.Command
}

func newInitializeContext(cmd *cobra.Command, v *viper.Viper) (*initializeContext, error) {
	walletDir := config.ResolveHomePath(viper.GetString(alphabetWalletsFlag))
	wallets, err := n3util.OpenAlphabetWallets(v, walletDir)
	if err != nil {
		return nil, err
	}

	c, err := n3util.GetN3Client(v)
	if err != nil {
		return nil, fmt.Errorf("can't create N3 client: %w", err)
	}

	committeeAcc, err := n3util.GetWalletAccount(wallets[0], committeeAccountName)
	if err != nil {
		return nil, fmt.Errorf("can't find committee account: %w", err)
	}

	consensusAcc, err := n3util.GetWalletAccount(wallets[0], consensusAccountName)
	if err != nil {
		return nil, fmt.Errorf("can't find consensus account: %w", err)
	}

	commAct, err := actor.New(c, []actor.SignerAccount{{
		Signer: transaction.Signer{
			Account: committeeAcc.Contract.ScriptHash(),
			Scopes:  transaction.Global, // Used for test invocations only, safe to be this way.
		},
		Account: committeeAcc,
	}})
	if err != nil {
		return nil, fmt.Errorf("client context: %w", err)
	}

	return &initializeContext{
		Client:          c,
		CommitteeAct:    commAct,
		ReadOnlyInvoker: invoker.New(c, nil),
		ConsensusAcc:    consensusAcc,
		CommitteeAcc:    committeeAcc,
		Wallets:         wallets,
		Command:         cmd,
	}, nil
}

func (c *initializeContext) awaitTx() error {
	if len(c.SentTxs) == 0 {
		return nil
	}

	err := awaitTx(c.Command, c.Client, c.SentTxs)
	c.SentTxs = c.SentTxs[:0]

	return err
}

func (c *initializeContext) sendTx(tx *transaction.Transaction) error {
	h, err := c.Client.SendRawTransaction(tx)
	if err != nil {
		return err
	}

	if h != tx.Hash() {
		return fmt.Errorf("sent and actual tx hashes mismatch:\n\tsent: %v\n\tactual: %v", tx.Hash().StringLE(), h.StringLE())
	}

	c.SentTxs = append(c.SentTxs, hashVUBPair{hash: h, vub: tx.ValidUntilBlock})

	return nil
}

func (c *initializeContext) nnsReader() (util.Uint160, *nns.ContractReader, error) {
	if c.nnsContract == nil {
		h, err := nns.InferHash(c.Client)
		if err != nil {
			return util.Uint160{}, nil, err
		}
		c.nnsHash = h
		c.nnsContract = nns.NewReader(invoker.New(c.Client, nil), h)
	}
	return c.nnsHash, c.nnsContract, nil
}

func (c *initializeContext) getSigner(fancyScope bool, acc *wallet.Account) transaction.Signer {
	var signer = &transaction.Signer{
		Account: acc.Contract.ScriptHash(),
		Scopes:  transaction.CalledByEntry,
	}

	if !fancyScope {
		return *signer
	}

	nnsHash, nnsReader, err := c.nnsReader()
	if err != nil {
		return *signer
	}

	balanceHash, _ := nnsReader.ResolveFSContract(nns.NameBalance)
	cntHash, _ := nnsReader.ResolveFSContract(nns.NameContainer)
	netmapHash, _ := nnsReader.ResolveFSContract(nns.NameNetmap)

	signer = morphClient.GetUniversalSignerScope(nnsHash, balanceHash, cntHash, netmapHash)
	signer.Account = acc.Contract.ScriptHash()

	return *signer
}

func awaitTx(cmd *cobra.Command, c *rpcclient.Client, txs []hashVUBPair) error {
	cmd.Println("Waiting for transactions to persist...")

	const pollInterval = time.Second

	tick := time.NewTicker(pollInterval)

	at := trigger.Application

	var retErr error

	currBlock, err := c.GetBlockCount()
	if err != nil {
		return fmt.Errorf("can't fetch current block height: %w", err)
	}

loop:
	for i := range txs {
		res, err := c.GetApplicationLog(txs[i].hash, &at)
		if err == nil {
			if retErr == nil && len(res.Executions) > 0 && res.Executions[0].VMState != vmstate.Halt {
				retErr = fmt.Errorf("tx %d persisted in %s state: %s",
					i, res.Executions[0].VMState, res.Executions[0].FaultException)
			}
			continue loop
		}
		if txs[i].vub < currBlock {
			return fmt.Errorf("tx was not persisted: vub=%d, height=%d", txs[i].vub, currBlock)
		}
		for range tick.C {
			// We must fetch current height before application log, to avoid race condition.
			currBlock, err = c.GetBlockCount()
			if err != nil {
				return fmt.Errorf("can't fetch current block height: %w", err)
			}
			res, err := c.GetApplicationLog(txs[i].hash, &at)
			if err == nil {
				if retErr == nil && len(res.Executions) > 0 && res.Executions[0].VMState != vmstate.Halt {
					retErr = fmt.Errorf("tx %d persisted in %s state: %s",
						i, res.Executions[0].VMState, res.Executions[0].FaultException)
				}
				continue loop
			}
			if txs[i].vub < currBlock {
				return fmt.Errorf("tx was not persisted: vub=%d, height=%d", txs[i].vub, currBlock)
			}
		}
	}

	return retErr
}

// sendCommitteeTx creates transaction from script, signs it by committee nodes and sends it to RPC.
// If fancyScope is true, universal NeoFS scope is used for the signer, otherwise it'll be CalledByEntry.
func (c *initializeContext) sendCommitteeTx(script []byte, fancyScope bool) error {
	return c.sendMultiTx(script, fancyScope, false)
}

// sendConsensusTx creates transaction from script, signs it by alphabet nodes and sends it to RPC.
// Not that because this is used only after the contracts were initialized and deployed,
// we always try to have a fancy scope.
func (c *initializeContext) sendConsensusTx(script []byte) error {
	return c.sendMultiTx(script, true, true)
}

func (c *initializeContext) sendMultiTx(script []byte, fancyScope bool, withConsensus bool) error {
	var act *actor.Actor
	var err error

	withConsensus = withConsensus && !c.ConsensusAcc.Contract.ScriptHash().Equals(c.CommitteeAcc.ScriptHash())
	if fancyScope {
		// Even for consensus signatures we need the committee to pay.
		signers := make([]actor.SignerAccount, 1, 2)
		signers[0] = actor.SignerAccount{
			Signer:  c.getSigner(fancyScope, c.CommitteeAcc),
			Account: c.CommitteeAcc,
		}
		if withConsensus {
			var s = signers[0].Signer
			s.Account = c.ConsensusAcc.Contract.ScriptHash()
			signers = append(signers, actor.SignerAccount{
				Signer:  s,
				Account: c.ConsensusAcc,
			})
		}
		act, err = actor.New(c.Client, signers)
	} else {
		if withConsensus {
			panic("BUG: should never happen")
		}
		act, err = c.CommitteeAct, nil
	}
	if err != nil {
		return fmt.Errorf("could not create actor: %w", err)
	}

	tx, err := act.MakeUnsignedRun(script, []transaction.Attribute{{Type: transaction.HighPriority}})
	if err != nil {
		return fmt.Errorf("could not perform test invocation: %w", err)
	}

	if err := c.multiSign(tx, committeeAccountName); err != nil {
		return err
	}
	if withConsensus {
		if err := c.multiSign(tx, consensusAccountName); err != nil {
			return err
		}
	}

	return c.sendTx(tx)
}
