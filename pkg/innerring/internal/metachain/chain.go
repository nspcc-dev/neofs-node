package metachain

import (
	metachaincore "github.com/nspcc-dev/neofs-node/pkg/core/metachain"
	"github.com/nspcc-dev/neofs-node/pkg/innerring/config"
	"github.com/nspcc-dev/neofs-node/pkg/innerring/internal/blockchain"
	"go.uber.org/zap"
)

// NewMetaChain returns side chain with redefined/custom native contracts.
// Protocol settings are taken from prm, the ones from cfg are ignored. See
// [metachaincore.NewCustomNatives] and [metachaincore.ProtocolConfiguration]
// for details.
func NewMetaChain(cfg *config.Consensus, prm metachaincore.ProtocolParams, wallet *config.Wallet, errChan chan<- error, log *zap.Logger) (*blockchain.Blockchain, error) {
	return blockchain.NewCustom(cfg, metachaincore.ProtocolConfiguration(prm), metachaincore.NewCustomNatives, wallet, errChan, log)
}
