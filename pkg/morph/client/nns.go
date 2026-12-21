package client

import (
	"errors"
	"fmt"
	"strconv"
	"sync/atomic"

	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/invoker"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neofs-contract/rpc/nns"
)

const (
	// NNSBalanceContractName is a name of the balance contract in NNS.
	NNSBalanceContractName = nns.NameBalance
	// NNSContainerContractName is a name of the container contract in NNS.
	NNSContainerContractName = nns.NameContainer
	// NNSNetmapContractName is a name of the netmap contract in NNS.
	NNSNetmapContractName = nns.NameNetmap
	// NNSProxyContractName is a name of the proxy contract in NNS.
	NNSProxyContractName = nns.NameProxy
	// NNSReputationContractName is a name of the reputation contract in NNS.
	NNSReputationContractName = nns.NameReputation
	// NNSAccessBoxContractName is a name of the access box contract in NNS.
	NNSAccessBoxContractName = nns.NameAccessBox
	// NNSStatisticsContractName is a name of the statistics contract in NNS.
	NNSStatisticsContractName = nns.NameStatistics
)

var (
	// ErrNNSRecordNotFound means that there is no such record in NNS contract.
	ErrNNSRecordNotFound = errors.New("record has not been found in NNS contract")
)

// NNSAlphabetContractName returns contract name of the alphabet contract in NNS
// based on alphabet index.
func NNSAlphabetContractName(index int) string {
	return nns.NameAlphabetPrefix + strconv.Itoa(index)
}

// NNSContractAddress returns contract address script hash based on its name
// in NNS contract.
// If script hash has not been found, returns ErrNNSRecordNotFound.
func (c *Client) NNSContractAddress(name string) (sh util.Uint160, err error) {
	var conn = c.conn.Load()

	if conn == nil {
		return util.Uint160{}, ErrConnectionLost
	}

	nnsHash, err := c.NNSHash()
	if err != nil {
		return util.Uint160{}, err
	}

	var nnsReader = nns.NewReader(invoker.New(conn.client, nil), nnsHash)

	return nnsReader.ResolveFSContract(name)
}

// HasUserInNNS checks NNS for the given domain name and address,
// returning true if such record exists.
func (c *Client) HasUserInNNS(name string, addr util.Uint160) (bool, error) {
	var conn = c.conn.Load()

	if conn == nil {
		return false, ErrConnectionLost
	}

	nnsHash, err := c.NNSHash()
	if err != nil {
		return false, err
	}

	reader := nns.NewReader(invoker.New(conn.client, nil), nnsHash)
	hasNeoRecord, err := reader.HasNeoRecord(name, addr)
	if err != nil {
		return false, fmt.Errorf("resolve users for %q in NNS: %w", name, err)
	}

	return hasNeoRecord, nil
}

// NNSHash returns NNS contract hash.
func (c *Client) NNSHash() (util.Uint160, error) {
	var conn = c.conn.Load()

	if conn == nil {
		return util.Uint160{}, ErrConnectionLost
	}

	nnsHash := c.cache.nns()

	if nnsHash == nil {
		h, err := nns.InferHash(conn.client)
		if err != nil {
			return util.Uint160{}, fmt.Errorf("InferHash: %w", err)
		}

		c.cache.setNNSHash(h)
		nnsHash = &h
	}
	return *nnsHash, nil
}

// InitFSChainScope allows to replace [WithAutoFSChainScope] option and
// postpone FS chain scope initialization when NNS contract is not yet ready
// while Client is already needed.
func (c *Client) InitFSChainScope() error {
	var conn = c.conn.Load()

	if conn == nil {
		return ErrConnectionLost
	}

	return autoFSChainScope(conn.client, &c.signer)
}

func autoFSChainScope(ws *rpcclient.WSClient, signer *atomic.Pointer[transaction.Signer]) error {
	nnsHash, err := nns.InferHash(ws)
	if err != nil {
		return fmt.Errorf("resolve NNS contract address: %w", err)
	}

	s, err := resolveFSChainScope(nns.NewReader(invoker.New(ws, nil), nnsHash), nnsHash)
	if err != nil {
		return err
	}

	signer.Store(s)
	return nil
}

func resolveFSChainScope(nnsReader *nns.ContractReader, nnsHash util.Uint160) (*transaction.Signer, error) {
	balanceHash, err := nnsReader.ResolveFSContract(nns.NameBalance)
	if err != nil {
		return nil, fmt.Errorf("resolve Balance contract address by NNS domain name %q: %w", nns.NameBalance, err)
	}
	cntHash, err := nnsReader.ResolveFSContract(nns.NameContainer)
	if err != nil {
		return nil, fmt.Errorf("resolve Container contract address by NNS domain name %q: %w", nns.NameContainer, err)
	}
	netmapHash, err := nnsReader.ResolveFSContract(nns.NameNetmap)
	if err != nil {
		return nil, fmt.Errorf("resolve Netmap contract address by NNS domain name %q: %w", nns.NameNetmap, err)
	}
	statsHash, err := nnsReader.ResolveFSContract(nns.NameStatistics)
	if err != nil {
		if !errors.Is(err, nns.ErrDomainNotFound) && !errors.Is(err, nns.ErrRecordNotFound) {
			return nil, fmt.Errorf("resolve Statistics contract address by NNS domain name %q: %w", nns.NameStatistics, err)
		}
		statsHash = util.Uint160{}
	}

	return GetUniversalSignerScope(nnsHash, balanceHash, cntHash, netmapHash, statsHash), nil
}

// GetUniversalSignerScope returns a universal (applicable for any valid NeoFS
// contract call) scope that should be used by IR and SNs. It contains a set of
// Rules for contracts calling each other and a regular CalledByEntry permission.
func GetUniversalSignerScope(nnsHash, balanceHash, cntHash, netmapHash, statsHash util.Uint160) *transaction.Signer {
	s := &transaction.Signer{
		Scopes: transaction.CalledByEntry | transaction.Rules,
		Rules: []transaction.WitnessRule{{
			Action: transaction.WitnessAllow,
			Condition: &transaction.ConditionAnd{
				(*transaction.ConditionCalledByContract)(&cntHash),
				(*transaction.ConditionScriptHash)(&balanceHash),
			},
		}, {
			Action: transaction.WitnessAllow,
			Condition: &transaction.ConditionAnd{
				(*transaction.ConditionCalledByContract)(&cntHash),
				(*transaction.ConditionScriptHash)(&nnsHash),
			},
		}, {
			Action: transaction.WitnessAllow,
			Condition: &transaction.ConditionAnd{
				(*transaction.ConditionCalledByContract)(&netmapHash),
				(*transaction.ConditionScriptHash)(&cntHash),
			},
		}, {
			Action: transaction.WitnessAllow,
			Condition: &transaction.ConditionAnd{
				(*transaction.ConditionCalledByContract)(&netmapHash),
				(*transaction.ConditionScriptHash)(&balanceHash),
			},
		}},
	}
	if !statsHash.Equals(util.Uint160{}) {
		s.Rules = append(s.Rules, transaction.WitnessRule{
			Action: transaction.WitnessAllow,
			Condition: &transaction.ConditionAnd{
				(*transaction.ConditionCalledByContract)(&cntHash),
				(*transaction.ConditionScriptHash)(&statsHash),
			},
		})
	}
	return s
}
