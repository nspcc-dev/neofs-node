package objectcore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	"github.com/nspcc-dev/neo-go/pkg/neorpc/result"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/trigger"
	"github.com/nspcc-dev/neo-go/pkg/util"
	icrypto "github.com/nspcc-dev/neofs-node/internal/crypto"
	isessions "github.com/nspcc-dev/neofs-node/internal/sessions"
	islices "github.com/nspcc-dev/neofs-node/internal/slices"
	containercore "github.com/nspcc-dev/neofs-node/pkg/core/container"
	netmapcore "github.com/nspcc-dev/neofs-node/pkg/core/netmap"
	nnscore "github.com/nspcc-dev/neofs-node/pkg/core/nns"
	versioncore "github.com/nspcc-dev/neofs-node/pkg/core/version"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"github.com/nspcc-dev/neofs-sdk-go/session/v2"
	"github.com/nspcc-dev/neofs-sdk-go/version"
)

// FormatValidator represents an object format validator.
type FormatValidator struct {
	*cfg
	fsChain        FSChain
	netmapContract NetmapContract
	containers     containercore.Source
	resolver       session.NNSResolver
}

// FormatValidatorOption represents a FormatValidator constructor option.
type FormatValidatorOption func(*cfg)

type cfg struct {
	netState netmapcore.State
	now      func() time.Time
	e        LockSource
	sv       SplitVerifier
	tv       TombVerifier
	sCache   *isessions.ObjectSessionsCache

	maxObjSizeSrc interface{ MaxObjectSize() uint64 }
}

// DeleteHandler is an interface of delete queue processor.
type DeleteHandler interface {
	// DeleteObjects places objects to a removal queue.
	//
	// Returns apistatus.LockNonRegularObject if at least one object
	// is locked.
	DeleteObjects(oid.Address, ...oid.Address) error
}

// LockSource is a source of lock relations between the objects.
type LockSource interface {
	// IsLocked must clarify object's lock status.
	IsLocked(ctx context.Context, address oid.Address) (bool, error)
}

// Locker is an object lock storage interface.
type Locker interface {
	// Lock list of objects as locked by locker in the specified container.
	//
	// Returns apistatus.LockNonRegularObject if at least object in locked
	// list is irregular (not type of REGULAR).
	Lock(idCnr cid.ID, locker oid.ID, locked []oid.ID) error
}

// SplitVerifier represent split validation unit. It verifies V2 split
// chains based on the link object's payload (list of ID+ObjectSize pairs).
type SplitVerifier interface {
	// VerifySplit must verify split hierarchy and return any error that did
	// not allow processing the chain. Must break (if possible) any internal
	// computations if context is done. The second and the third args are the
	// first part's address used as a chain unique identifier that also must
	// be checked. The fourth arg is the link object to check, including its
	// payload.
	VerifySplit(context.Context, cid.ID, oid.ID, object.Object, [][]byte) error
}

// TombVerifier represents tombstone validation unit. It verifies tombstone
// object received by the node.
type TombVerifier interface {
	// VerifyTombStoneWithoutPayload must verify API 2.18+ tombstones without
	// payload.
	VerifyTombStoneWithoutPayload(ctx context.Context, t object.Object) error
}

// FSChain provides base non-contract functionality of the FS chain required for
// [FormatValidator] to work.
type FSChain interface {
	InvokeContainedScript(tx *transaction.Transaction, header *block.Header, _ *trigger.Type, _ *bool) (*result.Invoke, error)
	HasUserInNNS(name string, addr util.Uint160) (bool, error)
}

// NetmapContract represents Netmap contract deployed in the FS chain required
// for [FormatValidator] to work.
type NetmapContract interface {
	// GetEpochBlock returns FS chain height when given NeoFS epoch was ticked.
	GetEpochBlock(epoch uint64) (uint32, error)
	// GetEpochBlockByTime returns FS chain height of block index when the latest epoch that
	// started not later than the provided block time came.
	GetEpochBlockByTime(t uint32) (uint32, error)
}

type historicN3ScriptRunner struct {
	FSChain
	NetmapContract
	session.NNSResolver
}

var errNilObject = errors.New("object is nil")

var errNilID = errors.New("missing identifier")

var errNilCID = errors.New("missing container identifier")

func defaultCfg() *cfg {
	return &cfg{now: time.Now}
}

// NewFormatValidator creates, initializes and returns FormatValidator instance.
func NewFormatValidator(fsChain FSChain, netmapContract NetmapContract, containers containercore.Source, opts ...FormatValidatorOption) *FormatValidator {
	cfg := defaultCfg()

	for i := range opts {
		opts[i](cfg)
	}

	return &FormatValidator{
		cfg:            cfg,
		fsChain:        fsChain,
		netmapContract: netmapContract,
		containers:     containers,
		resolver:       nnscore.NewResolver(fsChain),
	}
}

// Validate validates object format.
//
// Does not validate payload checksum and content.
// If unprepared is true, only fields set by user are validated.
// If allowAllVersions is true, skips the minimum version check for new objects.
// Version-specific format rules still apply.
//
// Returns nil error if the object has valid structure.
func (v *FormatValidator) Validate(ctx context.Context, obj *object.Object, unprepared, allowAllVersions bool) error {
	return v.validate(ctx, obj, unprepared, allowAllVersions, 0)
}

const maxObjectNestingLevel = 2

var firstAPIVersionWithoutSplitV1 = version.New(2, 29)

func (v *FormatValidator) validate(ctx context.Context, obj *object.Object, unprepared, allowAllVersions bool, nestingLevel int) error {
	if obj == nil {
		return errNilObject
	}

	ver := obj.Version()
	if !allowAllVersions && !versioncore.ValidNewObject(ver) {
		return fmt.Errorf("invalid version for a non-replicated object: %s", ver)
	}

	splitID := obj.SplitID()
	if ver != nil && ver.Compare(firstAPIVersionWithoutSplitV1) >= 0 && (splitID != nil || len(obj.Children()) != 0) {
		return errors.New("v1 split fields are forbidden since API version 2.29")
	}

	var expirationRequired bool

	switch obj.Type() {
	case object.TypeStorageGroup: //nolint:staticcheck // TypeStorageGroup is deprecated and that's exactly what we want to check here.
		return fmt.Errorf("strorage group type is no longer supported")
	case object.TypeLink:
		if obj.Parent() == nil {
			return fmt.Errorf("link object missing parent")
		}
	case object.TypeLock, object.TypeTombstone:
		if !unprepared {
			if !versioncore.SysObjTargetShouldBeInHeader(obj.Version()) {
				return fmt.Errorf("obsolete %s object version", obj.Type())
			}
		}
		if len(obj.Payload()) > 0 {
			return fmt.Errorf("%s object has payload", obj.Type())
		}
		if obj.AssociatedObject().IsZero() {
			return fmt.Errorf("%s object has zero associated object", obj.Type())
		}
		expirationRequired = true
	default:
	}

	var hdrLen = obj.HeaderLen()
	if hdrLen > object.MaxHeaderLen {
		return fmt.Errorf("object header length exceeds the limit: %d>%d", hdrLen, object.MaxHeaderLen)
	}

	if !unprepared && obj.GetID().IsZero() {
		return errNilID
	}

	cnrID := obj.GetContainerID()
	if cnrID.IsZero() {
		return errNilCID
	}

	if err := v.checkOwner(obj); err != nil {
		return err
	}

	cnr, err := v.containers.Get(cnrID)
	if err != nil {
		return fmt.Errorf("read container by ID=%s: %w", cnrID, err)
	}

	isEC, err := v.checkEC(*obj, cnr.PlacementPolicy().ECRules(), unprepared, nestingLevel > 0)
	if err != nil {
		return err
	}

	if obj.SessionToken() != nil && obj.SessionTokenV2() != nil {
		return errors.New("both V1 and V2 session tokens are set")
	}

	_, firstSet := obj.FirstID()
	par := obj.Parent()

	if !isEC && obj.HasParent() {
		if splitID != nil {
			// V1 split
			if firstSet {
				return errors.New("v1 split: first object ID is set")
			}
		} else {
			// V2 split

			if firstSet {
				// 2nd+ parts

				typ := obj.Type()

				// link object only
				if typ == object.TypeLink && (par == nil || par.Signature() == nil) {
					return errors.New("v2 split: incorrect link object's parent header")
				}

				if prevID := obj.GetPreviousID(); typ != object.TypeLink && prevID.IsZero() {
					return errors.New("v2 split: middle part does not have previous object ID")
				}
			}
		}
	}

	if err := v.checkAttributes(obj); err != nil {
		return fmt.Errorf("invalid attributes: %w", err)
	}
	if err := v.checkExpiration(ctx, *obj, expirationRequired); err != nil {
		return fmt.Errorf("expiration attribute: %w", err)
	}

	if !unprepared {
		if err := obj.VerifyID(); err != nil {
			return fmt.Errorf("could not validate header fields: invalid identifier: %w", err)
		}

		if !isEC {
			if err := icrypto.AuthenticateObject(*obj, historicN3ScriptRunner{
				FSChain:        v.fsChain,
				NetmapContract: v.netmapContract,
			}, v.sCache, v.resolver); err != nil {
				return fmt.Errorf("authenticate: %w", err)
			}
		}
	}

	if par != nil {
		if nestingLevel == maxObjectNestingLevel {
			return fmt.Errorf("max object nesting level %d overflow", maxObjectNestingLevel)
		}

		// it is possible to have a split of a split
		prepared := firstSet || splitID != nil || isEC
		return v.validate(ctx, par, !prepared, allowAllVersions, nestingLevel+1)
	}

	return nil
}

// ContentMeta describes NeoFS meta information that brings object's payload if the object
// is one of:
//   - object.TypeTombstone;
//   - object.TypeLink;
//   - object.TypeLock.
type ContentMeta struct {
	objs []oid.ID
}

// Objects returns objects that the original object's payload affects:
//   - inhumed objects, if the original object is a Tombstone;
//   - locked objects, if the original object is a Lock;
//   - nil, if the original object is a Regular object.
func (i ContentMeta) Objects() []oid.ID {
	return i.objs
}

// ValidateContent validates payload content according to the object type.
// Since it operates on a finalized object it also checks for some attributes
// that can be omitted by [FormatValidator.Validate] for unprepared objects.
func (v *FormatValidator) ValidateContent(ctx context.Context, o *object.Object) error {
	return v.ValidateChunkedContent(ctx, *o, [][]byte{o.Payload()})
}

// ValidateChunkedContent validates payload content according to the object type.
// Since it operates on a finalized object it also checks for some attributes
// that can be omitted by [FormatValidator.Validate] for unprepared objects.
func (v *FormatValidator) ValidateChunkedContent(ctx context.Context, hdr object.Object, chunks [][]byte) error {
	switch hdr.Type() {
	case object.TypeRegular:
		// ignore regular objects, they do not need payload formatting
	case object.TypeLink:
		if islices.TwoDimSliceElementCount(chunks) == 0 {
			return errors.New("empty payload in the link object")
		}

		firstObjID, set := hdr.FirstID()
		if !set {
			return errors.New("link object does not have first object ID")
		}

		cnr := hdr.GetContainerID()
		if cnr.IsZero() {
			return errors.New("link object does not have container ID")
		}

		err := v.sv.VerifySplit(ctx, cnr, firstObjID, hdr, chunks)
		if err != nil {
			return fmt.Errorf("link object's split chain verification: %w", err)
		}
	case object.TypeTombstone, object.TypeLock:
		if !versioncore.SysObjTargetShouldBeInHeader(hdr.Version()) {
			return fmt.Errorf("pre-2.18 %s is not supported", hdr.Type())
		}

		if islices.TwoDimSliceElementCount(chunks) > 0 {
			return fmt.Errorf("non-empty payload in %s", hdr.Type())
		}

		if hdr.Type() == object.TypeTombstone {
			return v.tv.VerifyTombStoneWithoutPayload(ctx, hdr)
		}
	default:
		// ignore all other object types, they do not need payload formatting
	}
	return nil
}

var errExpired = errors.New("object has expired")

func (v *FormatValidator) checkExpiration(ctx context.Context, obj object.Object, expirationRequired bool) error {
	expTime := obj.ExpirationTime()
	exp, err := Expiration(obj)
	var current uint64
	if !expTime.IsZero() {
		if expTime.Unix() <= 0 {
			return fmt.Errorf("non-positive expiration time %d", expTime.Unix())
		}
		if !errors.Is(err, ErrNoExpiration) {
			return errors.New("expiration time and epoch are mutually exclusive")
		}
		exp = uint64(expTime.Unix())
		current = uint64(v.now().Unix())
		err = nil
	} else if err == nil {
		current = v.netState.CurrentEpoch()
	}
	if err != nil {
		if errors.Is(err, ErrNoExpiration) {
			if !expirationRequired {
				return nil
			}
			err = fmt.Errorf("%s object: %w", obj.Type(), err)
		}

		return err
	}

	if exp < current {
		// an object could be expired but locked;
		// put such an object is a correct operation

		cID := obj.GetContainerID()
		oID := obj.GetID()

		var addr oid.Address
		addr.SetContainer(cID)
		addr.SetObject(oID)

		locked, err := v.e.IsLocked(ctx, addr)
		if err != nil {
			return fmt.Errorf("locking status check for an expired object: %w", err)
		}

		if !locked {
			return fmt.Errorf("%w: expiration: %d, current: %d", errExpired, exp, current)
		}
	}

	return nil
}

var (
	errDuplAttr     = errors.New("duplication of attributes detected")
	errEmptyAttrVal = errors.New("empty attribute value")
	errZeroByte     = errors.New("illegal zero byte")
)

func checkZeroByte(k, v string) error {
	if strings.IndexByte(k, 0x00) >= 0 {
		return fmt.Errorf("invalid key: %w", errZeroByte)
	}
	if strings.IndexByte(v, 0x00) >= 0 {
		return fmt.Errorf("invalid value: %w", errZeroByte)
	}
	return nil
}

func (v *FormatValidator) checkAttributes(obj *object.Object) error {
	as := obj.Attributes()

	mUnique := make(map[string]struct{}, len(as))

	for i, a := range as {
		key := a.Key()

		if _, was := mUnique[key]; was {
			return errDuplAttr
		}

		val := a.Value()
		if a.Value() == "" {
			return errEmptyAttrVal
		}

		if err := checkZeroByte(key, val); err != nil {
			return fmt.Errorf("invalid attribute #%d: %w", i, err)
		}

		mUnique[key] = struct{}{}
	}

	return nil
}

var errIncorrectOwner = errors.New("incorrect object owner")

func (v *FormatValidator) checkOwner(obj *object.Object) error {
	if obj.Owner().IsZero() {
		return errIncorrectOwner
	}

	return nil
}

// WithNetState returns options to set the network state interface.
func WithNetState(netState netmapcore.State) FormatValidatorOption {
	return func(c *cfg) {
		c.netState = netState
	}
}

// WithTimeSource sets the clock used to validate expiration time.
// By default, local system time is used.
func WithTimeSource(now func() time.Time) FormatValidatorOption {
	return func(c *cfg) {
		c.now = now
	}
}

// WithLockSource return option to set a Locked objects source.
func WithLockSource(e LockSource) FormatValidatorOption {
	return func(c *cfg) {
		c.e = e
	}
}

// WithSplitVerifier returns option to set a SplitVerifier.
func WithSplitVerifier(sv SplitVerifier) FormatValidatorOption {
	return func(c *cfg) {
		c.sv = sv
	}
}

// WithTombVerifier returns option to set a TombVerifier.
func WithTombVerifier(tv TombVerifier) FormatValidatorOption {
	return func(c *cfg) {
		c.tv = tv
	}
}

// WithMaxObjectSizeSource returns option to set the source of the network's
// maximum object size. EC parts with a parent declaring a larger payload are
// rejected. MaxObjectSize must return 0 if the value cannot be obtained. EC
// parts are rejected if the source is not set or returns 0.
func WithMaxObjectSizeSource(src interface{ MaxObjectSize() uint64 }) FormatValidatorOption {
	return func(c *cfg) {
		c.maxObjSizeSrc = src
	}
}

// WithSessionTokensCache returns option to set shared session tokens
// cache.
func WithSessionTokensCache(sCache *isessions.ObjectSessionsCache) FormatValidatorOption {
	return func(c *cfg) {
		c.sCache = sCache
	}
}
