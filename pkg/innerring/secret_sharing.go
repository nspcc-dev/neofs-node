package innerring

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/wallet"
	"github.com/nspcc-dev/neofs-contract/rpc/nns"
	"github.com/nspcc-dev/neofs-node/pkg/innerring/config"
	sharingprocessor "github.com/nspcc-dev/neofs-node/pkg/innerring/processors/secretsharing"
	"go.uber.org/zap"
)

func serveSecretSharing(ctx context.Context, server *Server, log *zap.Logger, cfg *config.Config, signer *wallet.Account) error {
	if !cfg.SecretSharing.Enabled {
		return nil
	}
	if signer == nil || !signer.CanSign() {
		return errors.New("missing share response signer")
	}
	hash, err := server.fsChainClient.NNSContractAddress(nns.NameSecretSharing)
	if err != nil {
		return fmt.Errorf("resolve secret sharing contract: %w", err)
	}
	participantFile := cfg.Node.PersistentState.Path + ".secret-sharing"
	processor, err := sharingprocessor.New(server.fsChainClient, hash, participantFile, signer, log)
	if err != nil {
		return fmt.Errorf("create secret sharing processor: %w", err)
	}
	server.registerCloser(func() error {
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		return processor.Close(shutdownCtx)
	})
	if err := bindFSChainProcessor(processor, server); err != nil {
		return err
	}
	server.fsChainListener.RegisterHeaderHandler(processor.HandleHeader)
	processor.Start(ctx)
	return nil
}
