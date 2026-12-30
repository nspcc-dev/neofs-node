package control

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/nspcc-dev/neofs-node/cmd/neofs-cli/internal/commonflags"
	"github.com/nspcc-dev/neofs-node/cmd/neofs-cli/internal/key"
	"github.com/nspcc-dev/neofs-node/pkg/services/control"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/spf13/cobra"
)

var metachainCmd = &cobra.Command{
	Use:   "metachain",
	Short: "Operations with storage node's metadata chains",
	Long:  "Operations with storage node's metadata chains",
}

var metachainListCmd = &cobra.Command{
	Use:   "list",
	Short: "List metadata chains",
	Long:  "List metadata chains the storage node takes part in",
	Args:  cobra.NoArgs,
	RunE:  metachainList,
}

var metachainRPCCmd = &cobra.Command{
	Use:   "rpc <method> [<param>...]",
	Short: "Call Neo RPC method in metadata chain",
	Long: `Call Neo RPC method in the metadata chain of the container.
Every parameter that is a valid JSON is passed as is, others are passed as
strings. Use quoted JSON string to pass a number as a string.`,
	Example: `neofs-cli control metachain rpc --cid <CID> getblock 123 true
neofs-cli control metachain rpc --cid <CID> getapplicationlog 0x<hash>`,
	Args: cobra.MinimumNArgs(1),
	RunE: metachainRPC,
}

func initControlMetachainCmd() {
	metachainCmd.AddCommand(metachainListCmd, metachainRPCCmd)

	initControlFlags(metachainListCmd)

	initControlFlags(metachainRPCCmd)
	metachainRPCCmd.Flags().String(commonflags.CIDFlag, "", commonflags.CIDFlagUsage)
	_ = metachainRPCCmd.MarkFlagRequired(commonflags.CIDFlag)
}

func metachainList(cmd *cobra.Command, _ []string) error {
	pk, err := key.Get(cmd)
	if err != nil {
		return err
	}

	req := &control.ListMetadataChainsRequest{Body: new(control.ListMetadataChainsRequest_Body)}
	err = signRequest(pk, req)
	if err != nil {
		return err
	}

	ctx, cancel := commonflags.GetCommandContext(cmd)
	defer cancel()

	cli, err := getClient(ctx)
	if err != nil {
		return err
	}

	resp, err := cli.ListMetadataChains(ctx, req)
	if err != nil {
		return fmt.Errorf("rpc error: %w", err)
	}
	err = verifyResponse(resp.GetSignature(), resp.GetBody())
	if err != nil {
		return err
	}

	for _, c := range resp.GetBody().GetChains() {
		id, err := cid.DecodeBytes(c.GetContainerId())
		if err != nil {
			return fmt.Errorf("invalid container ID in response: %w", err)
		}
		cmd.Printf("%s: magic %d, height %d, peers %d, synced %t\n", id, c.GetMagic(), c.GetHeight(), c.GetPeers(), c.GetSynced())
	}
	return nil
}

func metachainRPC(cmd *cobra.Command, args []string) error {
	cidStr, err := cmd.Flags().GetString(commonflags.CIDFlag)
	if err != nil {
		return fmt.Errorf("reading %s flag: %w", commonflags.CIDFlag, err)
	}
	id, err := cid.DecodeString(cidStr)
	if err != nil {
		return fmt.Errorf("invalid container ID: %w", err)
	}
	params, err := encodeRPCParams(args[1:])
	if err != nil {
		return err
	}

	pk, err := key.Get(cmd)
	if err != nil {
		return err
	}

	req := &control.MetadataChainRPCRequest{Body: &control.MetadataChainRPCRequest_Body{
		ContainerId: id[:],
		Method:      args[0],
		Params:      params,
	}}
	err = signRequest(pk, req)
	if err != nil {
		return err
	}

	ctx, cancel := commonflags.GetCommandContext(cmd)
	defer cancel()

	cli, err := getClient(ctx)
	if err != nil {
		return err
	}

	resp, err := cli.MetadataChainRPC(ctx, req)
	if err != nil {
		return fmt.Errorf("rpc error: %w", err)
	}
	err = verifyResponse(resp.GetSignature(), resp.GetBody())
	if err != nil {
		return err
	}

	var out bytes.Buffer
	err = json.Indent(&out, resp.GetBody().GetResponse(), "", "  ")
	if err != nil {
		return fmt.Errorf("invalid JSON in response: %w", err)
	}
	cmd.Println(out.String())
	return nil
}

// encodeRPCParams composes JSON array of the command line arguments.
func encodeRPCParams(args []string) ([]byte, error) {
	params := make([]any, len(args))
	for i, a := range args {
		if json.Valid([]byte(a)) {
			params[i] = json.RawMessage(a)
		} else {
			params[i] = a
		}
	}
	return json.Marshal(params)
}
