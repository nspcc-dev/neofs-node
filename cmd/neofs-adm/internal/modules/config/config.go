package config

import (
	"github.com/nspcc-dev/neo-go/cli/input"
	"github.com/spf13/viper"
)

func GetPassword(v *viper.Viper, name string) (string, error) {
	key := "credentials." + name
	if v.IsSet(key) {
		return v.GetString(key), nil
	}

	prompt := "Password for " + name + " wallet > "
	return input.ReadPassword(prompt)
}

func GetStoragePassword(v *viper.Viper, name string) (string, error) {
	key := "storage." + name
	if name != "" && v.IsSet(key) {
		return v.GetString(key), nil
	}
	return input.ReadPassword("New password > ")
}
