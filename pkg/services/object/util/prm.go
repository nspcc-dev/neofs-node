package util

import (
	"github.com/nspcc-dev/neofs-node/pkg/services/object/common"
	"github.com/nspcc-dev/neofs-sdk-go/bearer"
	"github.com/nspcc-dev/neofs-sdk-go/session"
	sessionv2 "github.com/nspcc-dev/neofs-sdk-go/session/v2"
)

// maxLocalTTL is maximum TTL for an operation to be considered local.
const maxLocalTTL = 1

type CommonPrm struct {
	local bool

	tokens common.RequestTokens

	ttl uint32
}

// TTL returns TTL for new requests.
func (p *CommonPrm) TTL() uint32 {
	if p != nil {
		return p.ttl
	}

	return 1
}

func (p *CommonPrm) WithLocalOnly(v bool) *CommonPrm {
	if p != nil {
		p.local = v
	}

	return p
}

func (p *CommonPrm) LocalOnly() bool {
	if p != nil {
		return p.local
	}

	return false
}

func (p *CommonPrm) SessionToken() *session.Object {
	if p != nil {
		return p.tokens.SessionV1
	}

	return nil
}

func (p *CommonPrm) SessionTokenV2() *sessionv2.Token {
	if p != nil {
		return p.tokens.Session
	}

	return nil
}

func (p *CommonPrm) BearerToken() *bearer.Token {
	if p != nil {
		return p.tokens.Bearer
	}

	return nil
}

// ForgetTokens forgets all the tokens read from the request's
// meta information before.
func (p *CommonPrm) ForgetTokens() {
	if p != nil {
		p.tokens = common.RequestTokens{}
	}
}

// CommonPrmFromRequest is a temporary copy-paste of [CommonPrmFromV2].
func CommonPrmFromRequest(ttl uint32, tokens common.RequestTokens) *CommonPrm {
	return &CommonPrm{
		local:  ttl <= maxLocalTTL,
		tokens: tokens,
		ttl:    ttl - 1, // decrease TTL for new requests
	}
}
