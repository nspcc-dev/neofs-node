package fschain

import (
	"archive/tar"
	"compress/gzip"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	io2 "github.com/nspcc-dev/neo-go/pkg/io"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/actor"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/callflag"
	"github.com/nspcc-dev/neo-go/pkg/vm/emit"
	"github.com/nspcc-dev/neo-go/pkg/vm/opcode"
	"github.com/nspcc-dev/neofs-contract/common"
	"github.com/nspcc-dev/neofs-contract/rpc/nns"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

func updateContracts(cmd *cobra.Command, _ []string) error {
	ctrPath, err := cmd.Flags().GetString(contractsInitFlag)
	if err != nil {
		return fmt.Errorf("invalid contracts path: %w", err)
	}

	contracts, err := readContracts(ctrPath)
	if err != nil {
		return err
	}

	wCtx, err := newInitializeContext(cmd, viper.GetViper())
	if err != nil {
		return fmt.Errorf("initialization error: %w", err)
	}

	if err := wCtx.updateNNS(contracts[nnsContract]); err != nil {
		return err
	}

	return wCtx.updateContracts(contracts)
}

func (c *initializeContext) updateNNS(cs *contractState) error {
	nnsCs, err := c.Client.GetContractStateByID(nns.ID)
	if err != nil {
		return fmt.Errorf("can't fetch NNS contract state: %w", err)
	}
	if nnsCs.NEF.Checksum == cs.NEF.Checksum {
		c.Command.Println("NNS contract is already updated.")
		return nil
	}

	act, err := actor.NewSimple(c.Client, c.CommitteeAcc)
	if err != nil {
		return fmt.Errorf("creating actor: %w", err)
	}

	nnsCnt := nns.New(act, nnsCs.Hash)
	tx, err := nnsCnt.UpdateUnsigned(cs.RawNEF, cs.RawManifest, nil)
	if err != nil {
		return fmt.Errorf("creating tx: %w", err)
	}

	if err := c.multiSignAndSend(tx, committeeAccountName); err != nil {
		return fmt.Errorf("can't send update transaction: %w", err)
	}

	return c.awaitTx()
}

func (c *initializeContext) updateContracts(contracts map[string]*contractState) error {
	alphaCs := contracts[alphabetContract]

	_, nnsReader, err := c.nnsReader()
	if err != nil {
		return err
	}

	w := io2.NewBufBinWriter()

	// Reuse alphabet contract NEF via static slot to stay within the 65535-byte script limit.
	emit.Instruction(w.BinWriter, opcode.INITSSLOT, []byte{1})
	emit.Bytes(w.BinWriter, alphaCs.RawNEF)
	emit.Opcodes(w.BinWriter, opcode.STSFLD0)

	for i := range c.Wallets {
		ctrHash, err := nnsReader.ResolveFSContract(getAlphabetNNSDomain(i))
		if err != nil {
			return fmt.Errorf("can't resolve hash for contract update: %w", err)
		}

		emit.Opcodes(w.BinWriter, opcode.PUSHNULL)
		emit.Bytes(w.BinWriter, alphaCs.RawManifest)
		emit.Opcodes(w.BinWriter, opcode.LDSFLD0)
		emit.Int(w.BinWriter, 3)
		emit.Opcodes(w.BinWriter, opcode.PACK)
		emit.AppCallNoArgs(w.BinWriter, ctrHash, updateMethodName, callflag.All)
	}

	if err := c.sendCommitteeTx(w.Bytes(), false); err != nil {
		if !strings.Contains(err.Error(), common.ErrAlreadyUpdated) {
			return err
		}
		c.Command.Println("Alphabet contracts are already updated.")
	}

	w.Reset()

	for _, ctrName := range contractList {
		cs := contracts[ctrName]

		ctrHash, err := nnsReader.ResolveFSContract(ctrName)
		if err != nil {
			return fmt.Errorf("can't resolve hash for contract update: %w", err)
		}

		res, err := c.CommitteeAct.MakeCall(ctrHash, updateMethodName, cs.RawNEF, cs.RawManifest, nil)
		if err != nil {
			if !strings.Contains(err.Error(), common.ErrAlreadyUpdated) {
				return fmt.Errorf("update contract %s: %w", ctrName, err)
			}
			c.Command.Printf("%s contract is already updated.\n", ctrName)
			continue
		}

		w.WriteBytes(res.Script)
	}

	if w.Len() > 0 {
		if err := c.sendCommitteeTx(w.Bytes(), true); err != nil {
			return err
		}
	}
	return c.awaitTx()
}

func readContracts(ctrPath string) (map[string]*contractState, error) {
	names := append([]string{nnsContract, alphabetContract}, contractList...)

	fi, err := os.Stat(ctrPath)
	if err != nil {
		return nil, fmt.Errorf("invalid contracts path: %w", err)
	}

	if fi.IsDir() {
		contracts := make(map[string]*contractState, len(names))
		for _, ctrName := range names {
			cs, err := readContract(filepath.Join(ctrPath, ctrName), ctrName)
			if err != nil {
				return nil, err
			}
			contracts[ctrName] = cs
		}
		return contracts, nil
	}

	r, err := os.Open(ctrPath)
	if err != nil {
		return nil, fmt.Errorf("can't open contracts archive: %w", err)
	}
	defer r.Close()

	m, err := readContractsFromArchive(r, names)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		if err := m[name].parse(); err != nil {
			return nil, err
		}
	}
	return m, nil
}

func readContractsFromArchive(file io.Reader, names []string) (map[string]*contractState, error) {
	m := make(map[string]*contractState, len(names))
	for i := range names {
		m[names[i]] = new(contractState)
	}

	gr, err := gzip.NewReader(file)
	if err != nil {
		return nil, fmt.Errorf("contracts file must be tar.gz archive: %w", err)
	}
	defer gr.Close()

	r := tar.NewReader(gr)
	for h, err := r.Next(); ; h, err = r.Next() {
		if err != nil {
			break
		}

		dir, _ := filepath.Split(h.Name)
		ctrName := filepath.Base(dir)

		cs, ok := m[ctrName]
		if !ok {
			continue
		}

		switch {
		case strings.HasSuffix(h.Name, "contract.nef"):
			cs.RawNEF, err = io.ReadAll(r)
			if err != nil {
				return nil, fmt.Errorf("can't read NEF file for %s contract: %w", ctrName, err)
			}
		case strings.HasSuffix(h.Name, "config.json") ||
			strings.HasSuffix(h.Name, "manifest.json"):
			cs.RawManifest, err = io.ReadAll(r)
			if err != nil {
				return nil, fmt.Errorf("can't read manifest file for %s contract: %w", ctrName, err)
			}
		}
		m[ctrName] = cs
	}

	for ctrName, cs := range m {
		if cs.RawNEF == nil {
			return nil, fmt.Errorf("NEF for %s contract wasn't found", ctrName)
		}
		if cs.RawManifest == nil {
			return nil, fmt.Errorf("manifest for %s contract wasn't found", ctrName)
		}
	}
	return m, nil
}
