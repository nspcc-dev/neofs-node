package innerring

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/wallet"
	sharingprocessor "github.com/nspcc-dev/neofs-node/pkg/innerring/processors/secretsharing"
	"github.com/nspcc-dev/neofs-node/pkg/services/secretsharing"
	"github.com/smartcontractkit/tdh2/go/tdh2/tdh2easy"
	"go.uber.org/zap"
)

func serveSecretSharing(ctx context.Context, server *Server, log *zap.Logger, participantFile string, signer *wallet.Account) error {
	if participantFile == "" {
		return nil
	}

	participant, err := readShareParticipant(participantFile)
	if err != nil {
		return fmt.Errorf("load secret sharing participant %q: %w", participantFile, err)
	}
	processor, err := sharingprocessor.New(server.fsChainClient, participant.contract, participant.ShareIssuer, signer, log)
	if err != nil {
		participant.Share.Clear()
		return fmt.Errorf("start secret sharing processor: %w", err)
	}
	server.registerCloser(func() error {
		// Workers must finish using the share before it can be cleared.
		err := processor.Close(context.WithoutCancel(ctx))
		participant.Share.Clear()
		return err
	})
	log.Info("started secret sharing processor", zap.Int("share_index", participant.Share.Index()))
	return bindFSChainProcessor(processor, server)
}

type shareParticipant struct {
	contract util.Uint160
	secretsharing.ShareIssuer
}

// The IR operator provisions its share before enabling the service. The
// participant file is read once and is separate from the consensus wallet.
func readShareParticipant(path string) (shareParticipant, error) {
	var cfg struct {
		RPC struct {
			Contract                   util.Uint160
			Network, Genesis, Endpoint json.RawMessage // Legacy fields, ignored.
		}
		Committee secretsharing.Committee
		Share     []byte
	}
	f, err := os.Open(path)
	if err != nil {
		return shareParticipant{}, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return shareParticipant{}, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return shareParticipant{}, errors.New("participant file must be private and regular")
	}
	d := json.NewDecoder(io.LimitReader(f, 32<<10))
	d.DisallowUnknownFields()
	if err := d.Decode(&cfg); err != nil {
		return shareParticipant{}, err
	}
	defer clear(cfg.Share)
	share := new(tdh2easy.PrivateShare)
	if err := share.Unmarshal(cfg.Share); err != nil {
		return shareParticipant{}, err
	}
	return shareParticipant{
		contract:    cfg.RPC.Contract,
		ShareIssuer: secretsharing.ShareIssuer{Committee: cfg.Committee, Share: share},
	}, nil
}
