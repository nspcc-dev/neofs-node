package commonflags

import (
	"github.com/spf13/cobra"
	"github.com/spf13/viper"
)

const (
	TTL          = "ttl"
	TTLShorthand = ""
	TTLDefault   = 2
	TTLUsage     = "TTL value in request meta header"
)

// InitAPI inits common flags for storage node services.
func InitAPI(cmd *cobra.Command) {
	ff := cmd.Flags()

	ff.Uint32P(TTL, TTLShorthand, TTLDefault, TTLUsage)
}

// BindAPI binds API flags of storage node services to the viper.
func BindAPI(cmd *cobra.Command) {
	ff := cmd.Flags()

	_ = viper.BindPFlag(TTL, ff.Lookup(TTL))
}
