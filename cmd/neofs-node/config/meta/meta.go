package metaconfig

// AddressDefault is a default address of metadata chains.
const AddressDefault = ":20334"

// Meta contains configuration for Meta service.
type Meta struct {
	// Path to the directory with metadata. Service is disabled if it is empty.
	Path string `mapstructure:"path"`

	// Address to listen Neo P2P of all the metadata chains on in the form of
	// "[host]:[port][:announcedPort]".
	//
	// Optional: defaults to [AddressDefault].
	Address string `mapstructure:"address"`

	// SeedPort overrides ports of the FS chain seed nodes for metadata chains.
	//
	// Optional: by default, FS chain addresses are used as is.
	SeedPort uint16 `mapstructure:"seed_port"`
}

// Normalize sets default values for unset fields.
func (m *Meta) Normalize() {
	if m.Address == "" {
		m.Address = AddressDefault
	}
}
