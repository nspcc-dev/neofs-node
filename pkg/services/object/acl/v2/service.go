package v2

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/trigger"
	"github.com/nspcc-dev/neo-go/pkg/util"
	icrypto "github.com/nspcc-dev/neofs-node/internal/crypto"
	isessions "github.com/nspcc-dev/neofs-node/internal/sessions"
	containercore "github.com/nspcc-dev/neofs-node/pkg/core/container"
	netmapcore "github.com/nspcc-dev/neofs-node/pkg/core/netmap"
	nnscore "github.com/nspcc-dev/neofs-node/pkg/core/nns"
	timecore "github.com/nspcc-dev/neofs-node/pkg/core/time"
	"github.com/nspcc-dev/neofs-node/pkg/network/peerauth"
	"github.com/nspcc-dev/neofs-node/pkg/services/object/common"
	"github.com/nspcc-dev/neofs-sdk-go/bearer"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container/acl"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	neofsecdsa "github.com/nspcc-dev/neofs-sdk-go/crypto/ecdsa"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	protoacl "github.com/nspcc-dev/neofs-sdk-go/proto/acl"
	protoobject "github.com/nspcc-dev/neofs-sdk-go/proto/object"
	iprotobuf "github.com/nspcc-dev/neofs-sdk-go/proto/protobuf"
	protosession "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	"github.com/nspcc-dev/neofs-sdk-go/session"
	sessionv2 "github.com/nspcc-dev/neofs-sdk-go/session/v2"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"go.uber.org/zap"
)

type bearerTokenCommonCheckResult struct {
	token bearer.Token
	err   error
}

// Service checks basic ACL rules.
type Service struct {
	*cfg

	c senderClassifier
	r *nnscore.Resolver

	sessionTokenCommonCheckCache *isessions.ObjectSessionsCache
	bearerTokenCommonCheckCache  *lru.Cache[[sha256.Size]byte, bearerTokenCommonCheckResult]
}

// Option represents Service constructor option.
type Option func(*cfg)

// FSChain provides base non-contract functionality of the FS chain required for
// [Service] to work.
type FSChain interface {
	InvokeContainedScript(tx *transaction.Transaction, header *block.Header, _ *trigger.Type, _ *bool) (*result.Invoke, error)

	// InContainerInLastTwoEpochs checks whether given public key belongs to any SN
	// from the referenced container either in the current or the previous NeoFS
	// epoch.
	InContainerInLastTwoEpochs(_ cid.ID, pub []byte) (bool, error)

	// HasUserInNNS checks whether given user is listed in the NNS domain.
	HasUserInNNS(name string, addr util.Uint160) (bool, error)
}

// Netmapper must provide network map information.
type Netmapper interface {
	netmapcore.Source
	// ServerInContainer checks if current node belongs to requested containercore.
	// Any unknown state must be returned as `(false, error.New("explanation"))`,
	// not `(false, nil)`.
	ServerInContainer(cid.ID) (bool, error)
	// GetEpochBlock returns FS chain height when given NeoFS epoch was ticked.
	GetEpochBlock(epoch uint64) (uint32, error)
	// GetEpochBlockByTime returns FS chain height of block index when the latest epoch that
	// started not later than the provided block time came.
	GetEpochBlockByTime(t uint32) (uint32, error)
}

type cfg struct {
	log *zap.Logger

	containers containercore.Source

	irFetcher InnerRingFetcher

	nm Netmapper

	chainTime timecore.Provider
}

func defaultCfg() *cfg {
	return &cfg{
		log: zap.L(),
	}
}

// New is a constructor for object ACL checking service.
func New(fsChain FSChain, sessionsCache *isessions.ObjectSessionsCache, opts ...Option) Service {
	cfg := defaultCfg()

	for i := range opts {
		opts[i](cfg)
	}

	panicOnNil := func(v any, name string) {
		if v == nil {
			panic(fmt.Sprintf("ACL service: %s is nil", name))
		}
	}

	panicOnNil(cfg.nm, "netmap client")
	panicOnNil(cfg.irFetcher, "inner Ring fetcher")
	panicOnNil(cfg.containers, "container source")
	panicOnNil(fsChain, "FS chain")
	panicOnNil(cfg.chainTime, "chain time provider")
	panicOnNil(sessionsCache, "sessions cache")

	bearerTokenCheckCache, err := lru.New[[sha256.Size]byte, bearerTokenCommonCheckResult](1000)
	if err != nil {
		panic(fmt.Errorf("unexpected error in lru.New: %w", err))
	}

	return Service{
		cfg: cfg,
		c: senderClassifier{
			log:       cfg.log,
			innerRing: cfg.irFetcher,
			fsChain:   fsChain,
		},
		r:                            nnscore.NewResolver(fsChain),
		sessionTokenCommonCheckCache: sessionsCache,
		bearerTokenCommonCheckCache:  bearerTokenCheckCache,
	}
}

// ResetTokenCheckCache resets cache of session and bearer tokens' check results.
func (b Service) ResetTokenCheckCache() {
	b.bearerTokenCommonCheckCache.Purge()
	b.r.PurgeCache()
}

// VerifySessionV1TokenMessage validates m and converts it into [sessionSDK.Object].
func (b Service) VerifySessionV1TokenMessage(m *protosession.SessionToken, reqVerb session.ObjectVerb, reqCnr cid.ID, reqObj oid.ID) (session.Object, error) {
	mb := make([]byte, m.MarshaledSize())
	m.MarshalStable(mb)

	cacheKey := sha256.Sum256(mb)
	sToken, err := b.sessionTokenCommonCheckCache.AuthenticateTokenV1(cacheKey, func() (session.Object, error) {
		return b.decodeAndVerifySessionTokenCommon(m, mb)
	})
	if err != nil {
		return session.Object{}, err
	}

	if err := b.verifySessionTokenAgainstRequest(sToken, reqVerb, reqCnr, reqObj); err != nil {
		return session.Object{}, err
	}

	return sToken, nil
}

func getCredentialsFromSessionV1Token(token session.Object, reqAuthor user.ID, reqKey []byte) (user.ID, []byte, error) {
	sig, ok := token.Signature()
	if !ok {
		return user.ID{}, nil, errors.New("missing signature in session token")
	}

	// The issuer may use a session key held by a remote node.
	if reqAuthor == token.Issuer() {
		return token.Issuer(), sig.PublicKeyBytes(), nil
	}

	var key neofsecdsa.PublicKey
	if err := key.Decode(reqKey); err != nil {
		return user.ID{}, nil, fmt.Errorf("session token requires an ECDSA-signed request: %w", err)
	}
	// V1 holders must authenticate with ECDSA, not N3.
	if user.NewFromECDSAPublicKey(ecdsa.PublicKey(key)) != reqAuthor {
		return user.ID{}, nil, errors.New("session token requires an ECDSA-signed request")
	}
	if !token.AssertAuthKey(&key) {
		return user.ID{}, nil, errors.New("session token is not bound to the request signer")
	}

	return token.Issuer(), sig.PublicKeyBytes(), nil
}

type sessionTokenWithEncodedBody struct {
	session.Object
	body []byte
}

func (x sessionTokenWithEncodedBody) SignedData() []byte {
	return x.body
}

func (b Service) decodeAndVerifySessionTokenCommon(m *protosession.SessionToken, mb []byte) (session.Object, error) {
	var token session.Object
	if err := token.FromProtoMessage(m); err != nil {
		return token, fmt.Errorf("invalid session token: %w", err)
	}

	currentEpoch, err := b.nm.Epoch()
	if err != nil {
		return token, serverInternalError("get current epoch", err)
	}
	if token.ExpiredAt(currentEpoch) {
		return token, apistatus.ErrSessionTokenExpired
	}
	if !token.ValidAt(currentEpoch) {
		return token, fmt.Errorf("%s: token is invalid at %d epoch)", invalidRequestMessage, currentEpoch)
	}

	body, err := iprotobuf.GetFirstBytesField(mb)
	if err != nil {
		return token, fmt.Errorf("get body from calculated session token binary: %w", err)
	}

	if err := icrypto.AuthenticateToken(sessionTokenWithEncodedBody{
		Object: token,
		body:   body,
	}, historicN3ScriptRunner{
		FSChain:   b.c.fsChain,
		Netmapper: b.nm,
	}); err != nil {
		return token, fmt.Errorf("authenticate session token: %w", err)
	}

	return token, nil
}

func (b Service) verifySessionTokenAgainstRequest(token session.Object, reqVerb session.ObjectVerb, reqCnr cid.ID, reqObj oid.ID) error {
	if err := assertSessionRelation(token, reqCnr, reqObj); err != nil {
		return err
	}

	if !assertVerb(token, reqVerb) {
		return errInvalidVerb
	}

	return nil
}

// VerifySessionTokenMessage validates mV2 and returns converts it into [sessionv2.Token].
func (b Service) VerifySessionTokenMessage(mV2 *protosession.SessionTokenV2, reqVerb sessionv2.Verb, reqCnr cid.ID) (sessionv2.Token, error) {
	mb := make([]byte, mV2.MarshaledSize())
	mV2.MarshalStable(mb)

	cacheKey := sha256.Sum256(mb)
	sToken, err := b.sessionTokenCommonCheckCache.AuthenticateTokenV2(cacheKey, func() (sessionv2.Token, error) {
		return b.decodeAndVerifySessionTokenV2Common(mV2, mb)
	})
	if err != nil {
		return sessionv2.Token{}, err
	}

	currentTime := b.chainTime.Now().Round(time.Second)
	if sToken.Exp().Before(currentTime) {
		return sessionv2.Token{}, apistatus.ErrSessionTokenExpired
	}
	if !sToken.ValidAt(currentTime) {
		return sessionv2.Token{}, fmt.Errorf("%s: V2 token is invalid at %s, token iat %s, nbf %s, exp %s", invalidRequestMessage, currentTime, sToken.Iat(), sToken.Nbf(), sToken.Exp())
	}

	if !sToken.AssertVerb(reqVerb, reqCnr) {
		return sessionv2.Token{}, errInvalidVerb
	}

	return sToken, nil
}

func (b Service) getCredentialsFromSessionToken(token sessionv2.Token, reqAuthor user.ID) (user.ID, []byte, error) {
	var key []byte
	origin := &token
	for origin != nil {
		sig, ok := origin.Signature()
		if !ok {
			return user.ID{}, nil, errors.New("missing signature in V2 session token")
		}
		key = sig.PublicKeyBytes()
		origin = origin.Origin()
	}

	// Accept the presented token's issuer, not arbitrary origin issuers.
	if reqAuthor == token.Issuer() {
		return token.OriginalIssuer(), key, nil
	}

	ok, err := token.AssertAuthority(reqAuthor, b.r)
	if err != nil {
		return user.ID{}, nil, fmt.Errorf("assert session v2 authority: %w", err)
	}
	if !ok {
		return user.ID{}, nil, errors.New("session token is not bound to the request signer")
	}

	return token.OriginalIssuer(), key, nil
}

func getCredentialsFromPeerPublicKey(key *keys.PublicKey) (user.ID, []byte, error) {
	return user.NewFromECDSAPublicKey(ecdsa.PublicKey(*key)), key.Bytes(), nil
}

func (b Service) getRequestCredentials(ctx context.Context, req interface {
	GetMetaHeader() *protosession.RequestMetaHeader
	GetVerifyHeader() *protosession.RequestVerificationHeader
}, tokens common.RequestTokens) (user.ID, []byte, error) {
	if req.GetVerifyHeader() == nil && req.GetMetaHeader().GetTtl() == 1 {
		key, err := peerauth.PeerPublicKey(ctx)
		if err == nil && key != nil {
			return getCredentialsFromPeerPublicKey(key)
		}
	}
	reqAuthor, reqKey, err := icrypto.GetRequestAuthor(req.GetVerifyHeader(), req.GetMetaHeader())
	if err != nil {
		return user.ID{}, nil, err
	}
	if tokens.Session != nil {
		return b.getCredentialsFromSessionToken(*tokens.Session, reqAuthor)
	}
	if tokens.SessionV1 != nil {
		return getCredentialsFromSessionV1Token(*tokens.SessionV1, reqAuthor, reqKey)
	}
	return reqAuthor, reqKey, nil
}

type sessionTokenV2WithEncodedBody struct {
	sessionv2.Token
	body []byte
}

func (x sessionTokenV2WithEncodedBody) SignedData() []byte {
	return x.body
}

func (b Service) decodeAndVerifySessionTokenV2Common(m *protosession.SessionTokenV2, mb []byte) (sessionv2.Token, error) {
	var token sessionv2.Token
	if err := token.FromProtoMessage(m); err != nil {
		return token, fmt.Errorf("invalid V2 session token: %w", err)
	}

	if err := token.Validate(b.r); err != nil {
		return token, fmt.Errorf("validate V2 session token: %w", err)
	}

	body, err := iprotobuf.GetFirstBytesField(mb)
	if err != nil {
		return token, fmt.Errorf("get body from calculated session token v2 binary: %w", err)
	}

	if err := icrypto.AuthenticateTokenV2(sessionTokenV2WithEncodedBody{
		Token: token,
		body:  body,
	}, historicN3ScriptRunner{
		FSChain:   b.c.fsChain,
		Netmapper: b.nm,
	}); err != nil {
		return token, fmt.Errorf("authenticate session token v2: %w", err)
	}

	return token, nil
}

// VerifyBearerTokenMessage validates m and returns converts it into [bearer.Token].
func (b Service) VerifyBearerTokenMessage(m *protoacl.BearerToken) (bearer.Token, error) {
	mb := make([]byte, m.MarshaledSize())
	m.MarshalStable(mb)

	cacheKey := sha256.Sum256(mb)
	res, ok := b.bearerTokenCommonCheckCache.Get(cacheKey)
	if !ok {
		res.token, res.err = b.decodeAndVerifyBearerTokenCommon(m, mb)
		b.bearerTokenCommonCheckCache.Add(cacheKey, res)
	}
	if res.err != nil {
		return bearer.Token{}, res.err
	}

	return res.token, nil
}

type bearerTokenWithEncodedBody struct {
	bearer.Token
	body []byte
}

func (x bearerTokenWithEncodedBody) SignedData() []byte {
	return x.body
}

func (b Service) decodeAndVerifyBearerTokenCommon(m *protoacl.BearerToken, mb []byte) (bearer.Token, error) {
	var token bearer.Token
	if err := token.FromProtoMessage(m); err != nil {
		return token, fmt.Errorf("invalid bearer token: %w", err)
	}

	currentEpoch, err := b.nm.Epoch()
	if err != nil {
		return token, serverInternalError("get current epoch", err)
	}
	if !token.ValidAt(currentEpoch) {
		var errAccessDenied apistatus.ObjectAccessDenied
		errAccessDenied.WriteReason("bearer token has expired")
		return token, errAccessDenied
	}

	body, err := iprotobuf.GetFirstBytesField(mb)
	if err != nil {
		return token, fmt.Errorf("get body from calculated bearer token binary: %w", err)
	}

	if err := icrypto.AuthenticateToken(bearerTokenWithEncodedBody{
		Token: token,
		body:  body,
	}, historicN3ScriptRunner{
		FSChain:   b.c.fsChain,
		Netmapper: b.nm,
	}); err != nil {
		var errAccessDenied apistatus.ObjectAccessDenied
		errAccessDenied.WriteReason(fmt.Sprintf("authenticate bearer token: %s", err))
		return token, errAccessDenied
	}

	return token, nil
}

func (b Service) verifyBearerTokenAgainstRequest(token bearer.Token, reqCnr cid.ID, ownerCnr, reqSender user.ID) error {
	if token.ResolveIssuer() != ownerCnr {
		return errors.New("bearer token issuer differs from the container owner")
	}

	cnr := token.EACLTable().GetCID()
	if !cnr.IsZero() && cnr != reqCnr {
		return errors.New("bearer token was created for another container")
	}

	if !token.AssertUser(reqSender) {
		return errors.New("bearer token owner differs from the request sender")
	}

	return nil
}

// GetRequestToInfo resolves RequestInfo from the request to check it using
// [ACLChecker].
func (b Service) GetRequestToInfo(ctx context.Context, request *protoobject.GetRequest, cnr cid.ID, tokens common.RequestTokens) (RequestInfo, error) {
	return b.findRequestInfo(ctx, request, cnr, acl.OpObjectGet, tokens)
}

// HeadRequestToInfo resolves RequestInfo from the request to check it using
// [ACLChecker].
func (b Service) HeadRequestToInfo(ctx context.Context, request *protoobject.HeadRequest, cnr cid.ID, tokens common.RequestTokens) (RequestInfo, error) {
	return b.findRequestInfo(ctx, request, cnr, acl.OpObjectHead, tokens)
}

// SearchV2RequestToInfo resolves RequestInfo from the request to check it using
// [ACLChecker].
func (b Service) SearchV2RequestToInfo(ctx context.Context, request *protoobject.SearchV2Request, id cid.ID, tokens common.RequestTokens) (RequestInfo, error) {
	return b.findRequestInfo(ctx, request, id, acl.OpObjectSearch, tokens)
}

// DeleteRequestToInfo resolves RequestInfo from the request to check it using
// [ACLChecker].
func (b Service) DeleteRequestToInfo(ctx context.Context, request *protoobject.DeleteRequest, cnr cid.ID, tokens common.RequestTokens) (RequestInfo, error) {
	return b.findRequestInfo(ctx, request, cnr, acl.OpObjectDelete, tokens)
}

var ErrSkipRequest = errors.New("skip request")

// PutRequestToInfo resolves RequestInfo from the request to check it using
// [ACLChecker]. Returns [ErrSkipRequest] if check should not be performed.
func (b Service) PutRequestToInfo(ctx context.Context, request *protoobject.PutRequest, initPart *protoobject.PutRequest_Body_Init, cnr cid.ID, op acl.Op, tokens common.RequestTokens) (RequestInfo, user.ID, error) {
	inContainer, err := b.nm.ServerInContainer(cnr)
	if err != nil {
		return RequestInfo{}, user.ID{}, serverInternalError("checking if node in container", err)
	}

	header := initPart.Header

	if header.GetSplit() != nil && !inContainer {
		// skip ACL checks for split objects if it is not a container
		// node, since it requires additional object operations (e.g.,
		// requesting the other split parts) that may (or may not) be
		// prohibited by ACL rules; this node is not going to store such
		// objects anyway
		return RequestInfo{}, user.ID{}, ErrSkipRequest
	}

	mOwner := header.GetOwnerId()
	if mOwner == nil {
		return RequestInfo{}, user.ID{}, errors.New("missing object owner")
	}

	var idOwner user.ID
	err = idOwner.FromProtoMessage(mOwner)
	if err != nil {
		return RequestInfo{}, user.ID{}, fmt.Errorf("invalid object owner: %w", err)
	}

	reqInfo, err := b.findRequestInfo(ctx, request, cnr, op, tokens)
	if err != nil {
		return RequestInfo{}, user.ID{}, err
	}

	replication := reqInfo.RequestRole == acl.RoleContainer && request.GetMetaHeader().GetTtl() == 1
	if op == acl.OpObjectDelete {
		// the only exception when writing tombstone should not be treated as deletion
		// is intra-container replication: container nodes must be able to replicate
		// such objects while deleting is prohibited
		if replication {
			reqInfo.Operation = acl.OpObjectPut
		}
	}

	return reqInfo, idOwner, nil
}

// serverInternalError returns a failure to read the data needed to serve a
// request as [apistatus.ServerInternal], so that object handlers do not report
// it as a bad request. Status errors keep their status.
func serverInternalError(action string, err error) error {
	if errors.Is(err, apistatus.Error) {
		return fmt.Errorf("%s: %w", action, err)
	}
	var errInternal apistatus.ServerInternal
	errInternal.SetMessage(fmt.Sprintf("%s: %s", action, err))
	return errInternal
}

func (b Service) findRequestInfo(ctx context.Context, req interface {
	GetMetaHeader() *protosession.RequestMetaHeader
	GetVerifyHeader() *protosession.RequestVerificationHeader
}, idCnr cid.ID, op acl.Op, tokens common.RequestTokens) (RequestInfo, error) {
	var info RequestInfo
	reqAuthor, reqAuthorPub, err := b.getRequestCredentials(ctx, req, tokens)
	if err != nil {
		return info, fmt.Errorf("get request author: %w", err)
	}

	cnr, err := b.containers.Get(idCnr)
	if err != nil {
		return info, serverInternalError("get container", err)
	}

	if tokens.Bearer != nil {
		if err := b.verifyBearerTokenAgainstRequest(*tokens.Bearer, idCnr, cnr.Owner(), reqAuthor); err != nil {
			var errAccessDenied apistatus.ObjectAccessDenied
			errAccessDenied.WriteReason(err.Error())
			return info, errAccessDenied
		}
	}

	// find request role and key
	role, err := b.c.classify(idCnr, cnr.Owner(), reqAuthor, reqAuthorPub)
	if err != nil {
		return info, err
	}

	info.Container = cnr
	info.RequestRole = role
	info.Operation = op

	// it is assumed that at the moment the key will be valid,
	// otherwise the request would not pass validation
	info.SenderKey = reqAuthorPub
	info.SenderAccount = &reqAuthor

	// add bearer token if it is present in request
	info.Bearer = tokens.Bearer

	info.SrcRequest = req

	return info, nil
}
