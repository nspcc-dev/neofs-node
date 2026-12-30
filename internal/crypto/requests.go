package crypto

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	stdhash "hash"

	"github.com/nspcc-dev/neo-go/pkg/crypto/hash"
	"github.com/nspcc-dev/neofs-node/pkg/network/peerauth"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	protoencoding "github.com/nspcc-dev/neofs-sdk-go/proto/encoding"
	"github.com/nspcc-dev/neofs-sdk-go/proto/protobuf"
	"github.com/nspcc-dev/neofs-sdk-go/proto/protobuf/protoscan"
	"github.com/nspcc-dev/neofs-sdk-go/proto/refs"
	protosession "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"google.golang.org/protobuf/encoding/protowire"
)

// VerifyRequestSignatures checks whether all request signatures are set and
// valid. Returns [apistatus.SignatureVerification] otherwise.
func VerifyRequestSignatures[B protoencoding.Message](req neofscrypto.SignedRequest[B]) error {
	return verifyRequestSignatures(req, nil)
}

// VerifyRequestSignature is the same [VerifyRequestSignaturesWithContext] but
// for API v2.29+. It requires magic number and a canonical gRPC method name
// according to provided req. Supports [neofscrypto.N3] scheme.
func VerifyRequestSignature[B protoencoding.Message](ctx context.Context, req neofscrypto.SignedRequest[B], magic uint64, method string, fsChain N3ScriptRunner) error {
	return VerifyStreamRequestSignature(ctx, req, req.GetMetaHeader(), magic, method, fsChain)
}

// VerifyStreamRequestSignature verifies a v2.29+ stream request signature,
// using streamMeta to check whether an unsigned inter-node request is allowed
// when req carries no meta header.
func VerifyStreamRequestSignature[B protoencoding.Message](ctx context.Context, req neofscrypto.SignedRequest[B], streamMeta *protosession.RequestMetaHeader, magic uint64, method string, fsChain N3ScriptRunner) error {
	if ctx != nil && !requestNeedsSignature(ctx, req.GetVerifyHeader() != nil, streamMeta) {
		return nil
	}

	var err error
	if req.GetMetaHeader() != nil {
		if fsChain == nil {
			err = neofscrypto.VerifyRequest[B](req, magic, method, nil)
		} else {
			err = neofscrypto.VerifyRequestN3(req, magic, method, nil, func(data, invocScript, verifScript []byte) error {
				verifScriptHash := hash.Hash160(verifScript)
				return verifyN3ScriptsNow(fsChain, verifScriptHash, invocScript, verifScript, func() [sha256.Size]byte {
					return sha256.Sum256(data)
				})
			})
		}
	} else {
		err = verifyRequestSignatureWithoutMeta(req, magic, method, fsChain)
	}
	if err != nil {
		var st apistatus.SignatureVerification
		st.SetMessage(err.Error())
		return st
	}

	return nil
}

// VerifyBinaryStreamRequestSignatureWithoutMeta is a binary alternative to
// [VerifyStreamRequestSignature] for requests without meta header allowing to
// customize request encoding.
func VerifyBinaryStreamRequestSignatureWithoutMeta(ctx context.Context, verifyHdr *protobuf.BuffersSlice, streamMeta *protosession.RequestMetaHeader, magic uint64, method string, fsChain N3ScriptRunner, lenBodyFn func() int, hashBodyFn func(stdhash.Hash)) error {
	if ctx != nil && !requestNeedsSignature(ctx, verifyHdr != nil, streamMeta) {
		return nil
	}

	err := verifyBinaryRequestSignatureWithoutMeta(verifyHdr, magic, method, fsChain, lenBodyFn, hashBodyFn)
	if err != nil {
		var st apistatus.SignatureVerification
		st.SetMessage(err.Error())
		return st
	}

	return nil
}

func verifyBinaryRequestSignatureWithoutMeta(verifyHdr *protobuf.BuffersSlice, magic uint64, method string, fsChain N3ScriptRunner, lenBodyFn func() int, hashBodyFn func(stdhash.Hash)) error {
	if verifyHdr == nil {
		return errors.New("missing verification header") // TODO: share error
	}

	sig, err := parseRequestSignatureFromVerificationHeaderProtobuf(*verifyHdr)
	if err != nil {
		return err
	}

	h := sha256.New()

	bodyLen := lenBodyFn()
	if bodyLen > 0 {
		var tag [1 + binary.MaxVarintLen64]byte
		tag[0] = protobuf.TagBytes1
		n := binary.PutUvarint(tag[1:], uint64(bodyLen))

		h.Write(tag[:1+n])
		hashBodyFn(h)
	}

	return verifyRequestSignDataWithoutMeta(sig, magic, method, fsChain, h.Sum(nil))
}

func verifyRequestSignatureWithoutMeta[B protoencoding.Message](req neofscrypto.SignedRequest[B], magic uint64, method string, fsChain N3ScriptRunner) error {
	vh := req.GetVerifyHeader()
	if vh == nil {
		return errors.New("missing verification header")
	}
	sig := vh.RequestSignature
	if sig == nil {
		return errors.New("missing request's signature")
	}

	rawReq, sz := protoencoding.EncodeRequest(nil, req.GetBody(), req.GetMetaHeader())
	reqHash := sha256.Sum256(rawReq[:sz])

	return verifyRequestSignDataWithoutMeta(sig, magic, method, fsChain, reqHash[:])
}

func verifyRequestSignDataWithoutMeta(sig *refs.Signature, magic uint64, method string, fsChain N3ScriptRunner, reqSHA256Hash []byte) error {
	sd := &refs.RequestSignData{
		MagicNumber: magic,
		Method:      method,
		RequestHash: reqSHA256Hash,
	}

	if sig.Scheme == refs.SignatureScheme_N3 && fsChain != nil {
		sdBytes := protoencoding.MarshalMessage(sd)
		verifScriptHash := hash.Hash160(sig.Key)
		return verifyN3ScriptsNow(fsChain, verifScriptHash, sig.Sign, sig.Key, func() [sha256.Size]byte {
			return sha256.Sum256(sdBytes)
		})
	}

	return neofscrypto.VerifyMessageSignature(sd, sig, nil)
}

// VerifyRequestSignaturesWithContext is same as [VerifyRequestSignatures], but
// skips verification for an authenticated inter-node request with TTL equal to one.
func VerifyRequestSignaturesWithContext[B protoencoding.Message](ctx context.Context, req neofscrypto.SignedRequest[B]) error {
	if !requestNeedsSignature(ctx, req.GetVerifyHeader() != nil, req.GetMetaHeader()) {
		return nil
	}
	return verifyRequestSignatures(req, nil)
}

func verifyRequestSignatures[B protoencoding.Message](req neofscrypto.SignedRequest[B], verifyN3 func(data, invocScript, verifScript []byte) error) error {
	err := neofscrypto.VerifyRequestWithBufferN3(req, nil, verifyN3)
	if err != nil {
		var st apistatus.SignatureVerification
		st.SetMessage(err.Error())
		return st
	}
	return nil
}

// VerifyRequestSignaturesN3 is same as [VerifyRequestSignatures] but supports
// [neofscrypto.N3] scheme.
func VerifyRequestSignaturesN3[B protoencoding.Message](ctx context.Context, req neofscrypto.SignedRequest[B], fsChain N3ScriptRunner) error {
	if !requestNeedsSignature(ctx, req.GetVerifyHeader() != nil, req.GetMetaHeader()) {
		return nil
	}
	return verifyRequestSignatures(req, func(data, invocScript, verifScript []byte) error {
		verifScriptHash := hash.Hash160(verifScript)
		return verifyN3ScriptsNow(fsChain, verifScriptHash, invocScript, verifScript, func() [sha256.Size]byte {
			return sha256.Sum256(data)
		})
	})
}

func requestNeedsSignature(ctx context.Context, isVerifyHdrSet bool, meta *protosession.RequestMetaHeader) bool {
	if isVerifyHdrSet {
		return true
	}
	if meta == nil || meta.GetTtl() != 1 {
		return true
	}
	return !peerauth.IsTrustedPeer(ctx)
}

// GetRequestAuthor returns ID of the request author along with public key from
// the request verification header. meta is the request's meta header: which
// signature carries verified authorship depends on the request's declared API
// version, exactly as in neofs-sdk-go's request signature verification, so
// the two must never be decided independently.
func GetRequestAuthor(vh *protosession.RequestVerificationHeader, meta *protosession.RequestMetaHeader) (user.ID, []byte, error) {
	if vh == nil {
		return user.ID{}, nil, errors.New("missing verification header")
	}

	var sig *refs.Signature
	if singleRequestSignature(meta) {
		// For this API version, neofs-sdk-go verifies RequestSignature only
		// (see multipleReqSignatures in neofs-sdk-go/crypto/proto.go);
		// BodySignature carries no verified authentication and must be
		// ignored for identity, or a caller could pass verification with
		// their own key while naming an arbitrary victim as the author.
		sig = vh.RequestSignature
		if sig == nil {
			return user.ID{}, nil, errors.New("missing request signature")
		}
	} else {
		sig = vh.BodySignature
		if sig == nil {
			if vh.RequestSignature == nil {
				return user.ID{}, nil, errors.New("missing body/request signature")
			}
			sig = vh.RequestSignature
		}
	}

	switch sig.Scheme {
	default:
		return user.ID{}, nil, fmt.Errorf("unsupported scheme %v", sig.Scheme)
	case refs.SignatureScheme_ECDSA_SHA512, refs.SignatureScheme_ECDSA_RFC6979_SHA256, refs.SignatureScheme_ECDSA_RFC6979_SHA256_WALLET_CONNECT:
		// TODO: being called with VerifyRequestSignatures, public key is decoded twice.
		//  Not so big overhead, but still better to avoid this
		ecdsaPub, err := decodeECDSAPublicKey(sig.Key)
		if err != nil {
			return user.ID{}, nil, fmt.Errorf("invalid ECDSA key: %w", err)
		}
		return user.NewFromECDSAPublicKey(*ecdsaPub), sig.Key, nil
	case refs.SignatureScheme_N3:
		return user.NewFromScriptHash(hash.Hash160(sig.Key)), sig.Key, nil
	}
}

// singleRequestSignature reports whether a request declaring this meta header
// is, per the NeoFS API protocol, authenticated by a single RequestSignature
// rather than the older per-field signature set. This must mirror
// multipleReqSignatures in neofs-sdk-go/crypto/proto.go (negated): that is the
// function that actually decides, during signature verification, which
// field(s) are checked.
func singleRequestSignature(m *protosession.RequestMetaHeader) bool {
	return m != nil && m.Version != nil &&
		(m.Version.Major > 2 || (m.Version.Major == 2 && m.Version.Minor >= 26))
}

func parseRequestSignatureFromVerificationHeaderProtobuf(verifyHdrBuffers protobuf.BuffersSlice) (*refs.Signature, error) {
	var res *refs.Signature

	var opts protoscan.ScanMessageOptions
	opts.InterceptNested = func(num protowire.Number, buffers protobuf.BuffersSlice) error {
		if num != protosession.FieldRequestVerificationHeaderRequestSignature {
			return protoscan.ErrContinue
		}

		if res != nil {
			return errors.New("repeated request signature field")
		}

		var err error
		res, err = parseSignatureFromProtobuf(buffers)
		return err
	}

	err := protoscan.ScanMessage(verifyHdrBuffers, protoscan.RequestVerificationHeaderScheme, opts)
	if err != nil {
		return nil, fmt.Errorf("invalid verification header: %w", err)
	}

	if res == nil {
		return nil, errors.New("missing request signature")
	}

	return res, nil
}

func parseSignatureFromProtobuf(buffers protobuf.BuffersSlice) (*refs.Signature, error) {
	var res refs.Signature

	var opts protoscan.ScanMessageOptions
	opts.InterceptBytes = func(num protowire.Number, buffers protobuf.BuffersSlice) error {
		switch num {
		default:
			return protoscan.ErrContinue
		case refs.FieldSignatureKey:
			res.Key = buffers.ReadOnlyData()
		case refs.FieldSignatureValue:
			res.Sign = buffers.ReadOnlyData()
		}
		return nil
	}
	opts.InterceptEnum = func(num protowire.Number, e int32) error {
		res.Scheme = refs.SignatureScheme(e)
		return nil
	}

	err := protoscan.ScanMessage(buffers, protoscan.SignatureScheme, opts)
	if err != nil {
		return nil, err
	}

	return &res, nil
}
