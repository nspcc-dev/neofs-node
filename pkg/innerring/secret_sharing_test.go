package innerring

import (
	"testing"

	"github.com/nspcc-dev/neofs-node/pkg/innerring/config"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestSecretSharingResponderConfig(t *testing.T) {
	s := new(Server)
	log := zap.NewNop()
	cfg := new(config.Config)
	require.NoError(t, serveSecretSharing(t.Context(), s, log, cfg, nil))
	require.Empty(t, s.closers, "secret sharing is disabled by default")
	cfg.SecretSharing.Enabled = true
	require.ErrorContains(t, serveSecretSharing(t.Context(), s, log, cfg, nil), "missing share response signer")
	require.Empty(t, s.closers, "startup failures leave no running responder")
}
