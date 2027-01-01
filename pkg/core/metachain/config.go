package metachaincore

import (
	"crypto/sha256"
	"encoding/binary"
	"time"

	neogoconfig "github.com/nspcc-dev/neo-go/pkg/config"
	"github.com/nspcc-dev/neo-go/pkg/config/netmode"
	"github.com/nspcc-dev/neo-go/pkg/core/native/noderoles"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
)

const (
	timePerBlock    = 50 * time.Millisecond
	maxTimePerBlock = 20 * time.Second

	defaultMaxTraceableBlocks          = 17280
	defaultMaxValidUntilBlockIncrement = 8640

	// Memory for the pool is allocated in advance, so its size matters when
	// there are many chains.
	memPoolSize              = 5000
	notaryRequestPayloadPool = 1000
)

// Magic returns network magic of the metadata chain that serves the given
// container in the NeoFS network with the given FS chain magic. The result is
// never zero. Different containers can have the same magic, although it is
// unlikely.
func Magic(fsChainMagic uint32, cnr cid.ID) uint32 {
	b := make([]byte, 4, 4+cid.Size)
	binary.LittleEndian.PutUint32(b, fsChainMagic)
	h := sha256.Sum256(append(b, cnr[:]...))
	// zero is treated as an unset value
	return max(binary.LittleEndian.Uint32(h[:]), 1)
}

// ProtocolParams groups metadata chain parameters that depend on the NeoFS
// network.
type ProtocolParams struct {
	// Network magic of the metadata chain.
	Magic uint32
	// Committee of the FS chain.
	Committee keys.PublicKeys
	// P2P addresses of the nodes to connect to.
	Seeds []string
	// FS chain settings, defaults are used for zero values.
	MaxTraceableBlocks          uint32
	MaxValidUntilBlockIncrement uint32
}

// ProtocolConfiguration returns protocol configuration of the metadata chain.
// All the nodes of the chain must use it, otherwise their states can diverge.
func ProtocolConfiguration(p ProtocolParams) neogoconfig.ProtocolConfiguration {
	if p.MaxTraceableBlocks == 0 {
		p.MaxTraceableBlocks = defaultMaxTraceableBlocks
	}
	if p.MaxValidUntilBlockIncrement == 0 {
		p.MaxValidUntilBlockIncrement = defaultMaxValidUntilBlockIncrement
	}

	committee := make([]string, len(p.Committee))
	for i := range p.Committee {
		committee[i] = p.Committee[i].StringCompressed()
	}

	return neogoconfig.ProtocolConfiguration{
		Genesis: neogoconfig.Genesis{
			MaxTraceableBlocks:          p.MaxTraceableBlocks,
			MaxValidUntilBlockIncrement: p.MaxValidUntilBlockIncrement,
			Roles: map[noderoles.Role]keys.PublicKeys{
				noderoles.P2PNotary:     p.Committee,
				noderoles.NeoFSAlphabet: p.Committee,
			},
			TimePerBlock: timePerBlock,
		},
		Magic:                           netmode.Magic(p.Magic),
		Hardforks:                       hardforks(),
		MaxTraceableBlocks:              p.MaxTraceableBlocks,
		MaxValidUntilBlockIncrement:     p.MaxValidUntilBlockIncrement,
		MemPoolSize:                     memPoolSize,
		P2PNotaryRequestPayloadPoolSize: notaryRequestPayloadPool,
		P2PSigExtensions:                true,
		SeedList:                        p.Seeds,
		StandbyCommittee:                committee,
		TimePerBlock:                    timePerBlock,
		MaxTimePerBlock:                 maxTimePerBlock,
		ValidatorsCount:                 uint32(len(committee)),
		VerifyTransactions:              true,
	}
}

// hardforks returns hardforks enabled in metadata chains. The list is explicit
// so that neo-go update can't change behavior of the existing chains silently.
func hardforks() map[string]uint32 {
	return map[string]uint32{
		neogoconfig.HFAspidochelone.String(): 0,
		neogoconfig.HFBasilisk.String():      0,
		neogoconfig.HFCockatrice.String():    0,
		neogoconfig.HFDomovoi.String():       0,
		neogoconfig.HFEchidna.String():       0,
		neogoconfig.HFFaun.String():          0,
		neogoconfig.HFGorgon.String():        0,
		neogoconfig.HFHuyao.String():         0,
	}
}
