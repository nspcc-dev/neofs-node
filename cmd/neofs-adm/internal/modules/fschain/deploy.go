package fschain

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/nspcc-dev/neo-go/cli/cmdargs"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/encoding/address"
	"github.com/nspcc-dev/neo-go/pkg/io"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/management"
	"github.com/nspcc-dev/neo-go/pkg/services/rpcsrv/params"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/callflag"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/manifest"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/nef"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/emit"
	"github.com/nspcc-dev/neo-go/pkg/vm/opcode"
	"github.com/nspcc-dev/neofs-contract/rpc/nns"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

const (
	contractPathFlag = "contract"
	updateFlag       = "update"
	customZoneFlag   = "domain"

	updateMethodName = "update"
	deployMethodName = "deploy"
)

type contractState struct {
	NEF         *nef.File
	RawNEF      []byte
	Manifest    *manifest.Manifest
	RawManifest []byte
	Hash        util.Uint160
}

var deployCmd = &cobra.Command{
	Use:   "deploy",
	Short: "Deploy or update smart-contracts",
	Long: `Deploy additional smart-contracts or update existing ones (including core NeoFS contracts).
All contracts are deployed and updated by the committee, so access to the alphabet wallets is required.
Optionally, arguments can be provided to be passed to a contract's _deploy function.
The syntax is the same as for 'neo-go contract testinvokefunction' command.
Compiled contract file name must be either '<name>_contract.nef' or 'contract.nef'.
Contract's manifest file name must be either 'config.json' or 'manifest.json'.
The contract NNS name is taken by stripping '_contract.nef' from the NEF file name, or from the contract directory name when the NEF file is 'contract.nef'.
With '--update' and the default 'neofs' domain:
- Name the contract 'nns' (case-insensitive, e.g. 'nns_contract.nef' or 'nns/contract.nef') to update the NNS contract directly by contract ID.
- Include the 0-based alphabet index in the name (e.g. 'alphabet0_contract.nef', 'alphabet1_contract.nef', or directory 'alphabet0/' with 'contract.nef') to update individual alphabet contracts ('alphabet<N>.neofs').`,
	PreRun: func(cmd *cobra.Command, _ []string) {
		_ = viper.BindPFlag(alphabetWalletsFlag, cmd.Flags().Lookup(alphabetWalletsFlag))
		_ = viper.BindPFlag(endpointFlag, cmd.Flags().Lookup(endpointFlag))
	},
	RunE: deployContractCmd,
}

func init() {
	ff := deployCmd.Flags()

	ff.String(alphabetWalletsFlag, "", "Path to alphabet wallets dir")
	_ = deployCmd.MarkFlagFilename(alphabetWalletsFlag)

	ff.StringP(endpointFlag, "r", "", "N3 RPC node endpoint")
	ff.String(contractPathFlag, "", "Path to the contract directory")
	_ = deployCmd.MarkFlagFilename(contractPathFlag)

	ff.Bool(updateFlag, false, "Update an existing contract")
	ff.String(customZoneFlag, nns.ContractTLD, "Custom zone for NNS")
}

func deployContractCmd(cmd *cobra.Command, args []string) error {
	ctrPath, _ := cmd.Flags().GetString(contractPathFlag)
	ctrName, err := probeContractName(ctrPath)
	if err != nil {
		return err
	}

	cs, err := readContract(ctrPath, ctrName)
	if err != nil {
		return err
	}

	v := viper.GetViper()
	c, err := newInitializeContext(cmd, v)
	if err != nil {
		return fmt.Errorf("initialization error: %w", err)
	}

	nnsHash, err := nns.InferHash(c.Client)
	if err != nil {
		return fmt.Errorf("can't fetch NNS contract hash: %w", err)
	}
	nnsReader := nns.NewReader(c.ReadOnlyInvoker, nnsHash)

	callHash := management.Hash
	method := deployMethodName
	zone, _ := cmd.Flags().GetString(customZoneFlag)
	domain := ctrName + "." + zone
	isUpdate, _ := cmd.Flags().GetBool(updateFlag)
	if isUpdate {
		cs.Hash, err = resolveUpdateContractHash(nnsHash, nnsReader, ctrName, zone)
		if err != nil {
			return err
		}
		callHash = cs.Hash
		method = updateMethodName
	} else {
		cs.Hash = state.CreateContractHash(
			c.CommitteeAcc.Contract.ScriptHash(),
			cs.NEF.Checksum,
			cs.Manifest.Name)
	}

	w := io.NewBufBinWriter()
	if err := emitDeploymentArguments(w.BinWriter, args); err != nil {
		return err
	}
	emit.Bytes(w.BinWriter, cs.RawManifest)
	emit.Bytes(w.BinWriter, cs.RawNEF)
	emit.Int(w.BinWriter, 3)
	emit.Opcodes(w.BinWriter, opcode.PACK)
	emit.AppCallNoArgs(w.BinWriter, callHash, method, callflag.All)
	emit.Opcodes(w.BinWriter, opcode.DROP) // contract state on stack
	if !isUpdate {
		bw := io.NewBufBinWriter()
		emit.Instruction(bw.BinWriter, opcode.INITSSLOT, []byte{1})
		emit.AppCall(bw.BinWriter, nnsHash, "getPrice", callflag.All)
		emit.Opcodes(bw.BinWriter, opcode.STSFLD0)
		emit.AppCall(bw.BinWriter, nnsHash, "setPrice", callflag.All, 1)

		start := bw.Len()
		needRecord := false

		ok, err := c.nnsRootRegistered(nnsHash, zone)
		if err != nil {
			return err
		} else if !ok {
			needRecord = true

			emit.AppCall(bw.BinWriter, nnsHash, "registerTLD", callflag.All,
				zone,
				"ops@nspcc.ru", int64(3600), int64(600), int64(defaultExpirationTime), int64(3600))
			emit.AppCall(bw.BinWriter, nnsHash, "register", callflag.All,
				domain, c.CommitteeAcc.Contract.ScriptHash(),
				"ops@nspcc.ru", int64(3600), int64(600), int64(defaultExpirationTime), int64(3600))
			emit.Opcodes(bw.BinWriter, opcode.ASSERT)
		} else {
			s, ok, err := c.nnsRegisterDomainScript(nnsHash, cs.Hash, domain)
			if err != nil {
				return err
			}
			needRecord = !ok
			if len(s) != 0 {
				bw.WriteBytes(s)
			}
		}
		if needRecord {
			emit.AppCall(bw.BinWriter, nnsHash, "deleteRecords", callflag.All, domain, nns.TXT)
			emit.AppCall(bw.BinWriter, nnsHash, "addRecord", callflag.All,
				domain, nns.TXT, address.Uint160ToString(cs.Hash))
		}

		if bw.Err != nil {
			panic(fmt.Errorf("BUG: can't create deployment script: %w", w.Err))
		} else if bw.Len() != start {
			w.WriteBytes(bw.Bytes())
			emit.Opcodes(w.BinWriter, opcode.LDSFLD0, opcode.PUSH1, opcode.PACK)
			emit.AppCallNoArgs(w.BinWriter, nnsHash, "setPrice", callflag.All)

			if needRecord {
				c.Command.Printf("NNS: Set %s -> %s\n", domain, cs.Hash.StringLE())
			}
		}
	}

	if w.Err != nil {
		panic(fmt.Errorf("BUG: can't create deployment script: %w", w.Err))
	}

	if err := c.sendCommitteeTx(w.Bytes(), false); err != nil {
		return err
	}
	return c.awaitTx()
}

func emitDeploymentArguments(w *io.BinWriter, args []string) error {
	_, ps, err := cmdargs.ParseParams(args, true)
	if err != nil {
		return err
	}

	if len(ps) == 0 {
		emit.Opcodes(w, opcode.NEWARRAY0)
		return nil
	}

	if len(ps) != 1 {
		return fmt.Errorf("at most one argument is expected for deploy, got %d", len(ps))
	}

	// We could emit this directly, but round-trip through JSON is more robust.
	// This a CLI, so optimizing the conversion is not worth the effort.
	data, err := json.Marshal(ps)
	if err != nil {
		return err
	}

	var pp params.Params
	if err := json.Unmarshal(data, &pp); err != nil {
		return err
	}
	return params.ExpandArrayIntoScript(w, pp)
}

func resolveUpdateContractHash(nnsHash util.Uint160, nnsReader *nns.ContractReader, ctrName, zone string) (util.Uint160, error) {
	if zone == nns.ContractTLD {
		if strings.EqualFold(ctrName, nnsContract) {
			return nnsHash, nil
		}
		if strings.EqualFold(ctrName, alphabetContract) {
			return util.Uint160{}, fmt.Errorf("alphabet contract name must include 0-based index (e.g. %s)", getAlphabetNNSDomain(0))
		}

		h, err := nnsReader.ResolveFSContract(ctrName)
		if err != nil {
			return util.Uint160{}, fmt.Errorf("can't fetch contract hash from NNS: %w", err)
		}
		return h, nil
	}

	h, err := nnsResolveHash(nnsReader, ctrName+"."+zone)
	if err != nil {
		return util.Uint160{}, fmt.Errorf("can't fetch contract hash from NNS: %w", err)
	}
	return h, nil
}

func probeContractName(ctrPath string) (string, error) {
	ds, err := os.ReadDir(ctrPath)
	if err != nil {
		return "", fmt.Errorf("can't read directory: %w", err)
	}

	var (
		ctrName  string
		hasPlain bool
		nefCount int
	)
	for i := range ds {
		if ds[i].IsDir() {
			continue
		}
		name := ds[i].Name()
		if before, ok := strings.CutSuffix(name, "_contract.nef"); ok {
			if before == "" {
				return "", fmt.Errorf("empty contract name in %s", name)
			}
			ctrName = before
			nefCount++
		} else if name == "contract.nef" {
			hasPlain = true
			nefCount++
		}
	}

	if nefCount == 0 {
		return "", fmt.Errorf("can't find any NEF files in %s", ctrPath)
	}
	if nefCount > 1 {
		return "", fmt.Errorf("multiple NEF files found in %s", ctrPath)
	}
	if hasPlain {
		absPath, err := filepath.Abs(ctrPath)
		if err != nil {
			return "", fmt.Errorf("can't resolve contract directory path: %w", err)
		}
		ctrName = filepath.Base(absPath)
		if ctrName == "" || ctrName == "." || ctrName == string(filepath.Separator) {
			return "", fmt.Errorf("can't infer contract name from directory %s", ctrPath)
		}
	}
	return ctrName, nil
}

func readContract(ctrPath, ctrName string) (*contractState, error) {
	rawNef, err := os.ReadFile(filepath.Join(ctrPath, ctrName+"_contract.nef"))
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("can't read NEF file for %s contract: %w", ctrName, err)
		}
		rawNef, err = os.ReadFile(filepath.Join(ctrPath, "contract.nef"))
		if err != nil {
			return nil, fmt.Errorf("can't read NEF file for %s contract: %w", ctrName, err)
		}
	}
	rawManif, err := os.ReadFile(filepath.Join(ctrPath, "config.json"))
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("can't read manifest file for %s contract: %w", ctrName, err)
		}
		rawManif, err = os.ReadFile(filepath.Join(ctrPath, "manifest.json"))
		if err != nil {
			return nil, fmt.Errorf("can't read manifest file for %s contract: %w", ctrName, err)
		}
	}

	cs := &contractState{
		RawNEF:      rawNef,
		RawManifest: rawManif,
	}

	return cs, cs.parse()
}

func (cs *contractState) parse() error {
	nf, err := nef.FileFromBytes(cs.RawNEF)
	if err != nil {
		return fmt.Errorf("can't parse NEF file: %w", err)
	}

	m := new(manifest.Manifest)
	if err := json.Unmarshal(cs.RawManifest, m); err != nil {
		return fmt.Errorf("can't parse manifest file: %w", err)
	}

	cs.NEF = &nf
	cs.Manifest = m
	return nil
}
