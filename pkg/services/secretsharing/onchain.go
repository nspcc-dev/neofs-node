package secretsharing

import (
	"context"
	"errors"
	"fmt"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient"
	"github.com/nspcc-dev/neo-go/pkg/rpcclient/invoker"
	"github.com/nspcc-dev/neo-go/pkg/util"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
)

// ErrRecordAccessDenied means the record policy or application binding denied access.
var ErrRecordAccessDenied = errors.New("threshold record access denied")

// AuthorizeOnChain checks current access and the expected issuer and group
// without requesting shares.
// The caller supplies and owns a client for a trusted RPC endpoint.
func AuthorizeOnChain(ctx context.Context, client *rpcclient.Client, contract util.Uint160, id ID, pub *keys.PublicKey, issuer util.Uint160, group string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	reader := contractrpc.NewReader(invoker.New(client, nil), contract)
	if _, err := boundRecord(reader, id, pub, issuer, group); err != nil {
		return err
	}
	return ctx.Err()
}

// ReadAuthorizedRecord reads the record only if the recipient currently has access.
func ReadAuthorizedRecord(reader *contractrpc.ContractReader, id ID, pub *keys.PublicKey) (contractrpc.ThresholdRecord, error) {
	record, err := reader.GetThresholdRecord(id[:], pub)
	if err != nil {
		if contractrpc.IsAccessDenied(err) {
			return contractrpc.ThresholdRecord{}, fmt.Errorf("%w: %w", ErrRecordAccessDenied, err)
		}
		return contractrpc.ThresholdRecord{}, fmt.Errorf("read threshold record: %w", err)
	}
	return record, nil
}

func boundRecord(reader *contractrpc.ContractReader, id ID, pub *keys.PublicKey, issuer util.Uint160, group string) (contractrpc.ThresholdRecord, error) {
	record, err := ReadAuthorizedRecord(reader, id, pub)
	if err != nil {
		return contractrpc.ThresholdRecord{}, err
	}
	if record.Issuer != issuer || record.Group != group {
		return contractrpc.ThresholdRecord{}, fmt.Errorf("%w: threshold record issuer or group mismatch", ErrRecordAccessDenied)
	}
	return record, nil
}

// ShareRequest is an on-chain request for shares of Record for PublicKey.
type ShareRequest struct {
	Record    ID
	PublicKey *keys.PublicKey
	Deadline  uint64
}

// ReadShareRequest decodes and validates the stored request.
func ReadShareRequest(reader *contractrpc.ContractReader, id util.Uint256) (ShareRequest, error) {
	request, err := reader.GetShareRequest(id)
	if err != nil {
		if contractrpc.IsAccessDenied(err) {
			return ShareRequest{}, fmt.Errorf("%w: %w", ErrRecordAccessDenied, err)
		}
		return ShareRequest{}, fmt.Errorf("read share request: %w", err)
	}
	if request == nil || len(request.RecordID) != len(ID{}) {
		return ShareRequest{}, errors.New("invalid share request record ID")
	}
	if request.PublicKey.GetScriptHash() != request.Recipient {
		return ShareRequest{}, errors.New("share request recipient key mismatch")
	}
	if !request.Deadline.IsUint64() {
		return ShareRequest{}, errors.New("invalid share request deadline")
	}
	return ShareRequest{Record: ID(request.RecordID), PublicKey: request.PublicKey, Deadline: request.Deadline.Uint64()}, nil
}
