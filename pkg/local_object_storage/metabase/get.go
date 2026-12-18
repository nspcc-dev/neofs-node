package meta

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/nspcc-dev/bbolt"
	ierrors "github.com/nspcc-dev/neofs-node/internal/errors"
	objectcore "github.com/nspcc-dev/neofs-node/pkg/core/object"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/util/logicerr"
	"github.com/nspcc-dev/neofs-sdk-go/checksum"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"github.com/nspcc-dev/neofs-sdk-go/version"
)

// Get returns partial object header data for specified address (as stored in
// metabase). This header contains user-defined attributes and mandatory
// header fields that can be used as search filters like size, checksum and
// owner. It does not contain parent header, session token and attributes with
// `$Object:` keys.
//
// "raw" flag controls virtual object processing, when false (default) a
// proper object header is returned, when true only SplitInfo of virtual
// object is returned.
//
// Returns an error of type apistatus.ObjectNotFound if object is missing in DB.
// Returns an error of type apistatus.ObjectAlreadyRemoved if object has been placed in graveyard.
// Returns the object.ErrObjectIsExpired if the object is presented but already expired.
//
// If raw and the object is a parent of some stored objects, Get returns:
// - [object.SplitInfoError] wrapping [object.SplitInfo] collected from parts if object is split;
// - [iec.ErrPartitionedObject] if object is EC.
func (db *DB) Get(addr oid.Address, raw bool) (*object.Object, error) {
	db.modeMtx.RLock()
	defer db.modeMtx.RUnlock()

	if db.mode.NoMetabase() {
		return nil, ErrDegradedMode
	}
	var (
		err       error
		hdr       *object.Object
		currEpoch = db.epochState.CurrentEpoch()
		currTime  = db.now().Unix()
	)

	err = db.boltDB.View(func(tx *bbolt.Tx) error {
		var metaBucket = tx.Bucket(metaBucketKey(addr.Container()))

		if metaBucket == nil {
			return logicerr.Wrap(apistatus.ObjectNotFound{})
		}
		metaCursor := metaBucket.Cursor()
		if containerMarkedGC(metaCursor) {
			return logicerr.Wrap(apistatus.ObjectNotFound{})
		}

		hdr, err = get(metaCursor, addr, true, raw, currEpoch, currTime)

		return err
	})

	return hdr, err
}

// If raw and the object is a parent of some stored objects, get returns:
// - [object.SplitInfoError] wrapping [object.SplitInfo] collected from parts if object is split;
// - [iec.ErrPartitionedObject] if object is EC.
func get(metaCursor *bbolt.Cursor, addr oid.Address, checkStatus, raw bool, currEpoch uint64, currTime int64) (*object.Object, error) {
	var (
		cnr   = addr.Container()
		objID = addr.Object()
	)

	if checkStatus {
		switch objectStatus(metaCursor, objID, currEpoch, currTime) {
		case statusGCMarked:
			return nil, logicerr.Wrap(apistatus.ObjectNotFound{})
		case statusTombstoned:
			return nil, logicerr.Wrap(apistatus.ObjectAlreadyRemoved{})
		case statusExpired:
			return nil, ErrObjectIsExpired
		}
	}

	if raw {
		err := getParentInfo(metaCursor, cnr, objID)
		if errors.Is(err, ierrors.ErrParentObject) {
			return nil, logicerr.Wrap(err)
		}
		// Otherwise it can be a valid non-split object.
	}

	// Reconstruct header from available data.
	var (
		attrs     []object.Attribute
		ecRuleIdx *uint32
		ecPartIdx *uint32
		obj       = new(object.Object)
	)
	for attrKey, attrVal := range iterIDAttrs(metaCursor, objID) {
		switch string(attrKey) {
		case object.FilterVersion:
			var v version.Version
			err := v.DecodeString(string(attrVal))
			if err != nil {
				return nil, fmt.Errorf("invalid version in meta of %s/%s: %w", cnr, objID, err)
			}
			obj.SetVersion(&v)
		case object.FilterOwnerID:
			var u user.ID
			if len(u) != len(attrVal) {
				return nil, fmt.Errorf("invalid owner in meta of %s/%s: length %d", cnr, objID, len(attrVal))
			}
			copy(u[:], attrVal)
			obj.SetOwner(u)
		case object.FilterType:
			var t object.Type

			if !t.DecodeString(string(attrVal)) {
				return nil, fmt.Errorf("invalid type in meta of %s/%s: garbage value", cnr, objID)
			}
			obj.SetType(t)
		case object.FilterCreationEpoch:
			s, err := strconv.ParseUint(string(attrVal), 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid epoch in meta of %s/%s: %w", cnr, objID, err)
			}
			obj.SetCreationEpoch(s)
		case object.FilterExpirationTime:
			s, err := strconv.ParseInt(string(attrVal), 10, 64)
			if err == nil {
				err = obj.SetExpirationTime(time.Unix(s, 0))
			}
			if err != nil {
				return nil, fmt.Errorf("invalid expiration time in meta of %s/%s: %w", cnr, objID, err)
			}
		case object.FilterPayloadSize:
			s, err := strconv.ParseUint(string(attrVal), 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid size in meta of %s/%s: %w", cnr, objID, err)
			}
			obj.SetPayloadSize(s)
		case object.FilterPayloadChecksum:
			if len(attrVal) != sha256.Size {
				return nil, fmt.Errorf("invalid checksum in meta of %s/%s: length %d", cnr, objID, len(attrVal))
			}
			var ch = checksum.NewSHA256([sha256.Size]byte(attrVal))
			obj.SetPayloadChecksum(ch)
		case object.FilterSplitID:
			id := object.NewSplitIDFromV2(attrVal)
			if id == nil {
				return nil, fmt.Errorf("invalid split ID in meta of %s/%s: garbage value", cnr, objID)
			}
			obj.SetSplitID(id)
		case object.FilterFirstSplitObject:
			id, err := oid.DecodeBytes(attrVal)
			if err != nil {
				return nil, fmt.Errorf("invalid first split ID in meta of %s/%s: %w", cnr, objID, err)
			}
			obj.SetFirstID(id)
		case object.FilterParentID:
			id, err := oid.DecodeBytes(attrVal)
			if err != nil {
				return nil, fmt.Errorf("invalid parent ID in meta of %s/%s: %w", cnr, objID, err)
			}
			obj.SetParentID(id)
		case object.FilterPhysical, object.FilterRoot:
			// Not real attributes, ignored.
		case object.AttributeAssociatedObject:
			id, err := oid.DecodeBytes(attrVal)
			if err != nil {
				return nil, fmt.Errorf("invalid associated object in meta of %s/%s: %w", cnr, objID, err)
			}
			attrs = append(attrs, object.NewAttribute(string(attrKey), id.EncodeToString()))
		case object.FilterECPartRuleIndex:
			u, err := strconv.ParseUint(string(attrVal), 10, 32)
			if err != nil {
				return nil, fmt.Errorf("invalid EC rule index in meta of %s/%s: %w", cnr, objID, err)
			}
			ecRuleIdx = new(uint32(u))
		case object.FilterECPartIndex:
			u, err := strconv.ParseUint(string(attrVal), 10, 32)
			if err != nil {
				return nil, fmt.Errorf("invalid EC part index in meta of %s/%s: %w", cnr, objID, err)
			}
			ecPartIdx = new(uint32(u))
		default:
			attrs = append(attrs, object.NewAttribute(string(attrKey), string(attrVal)))
		}
	}
	// Any valid object has an owner.
	if obj.Owner().IsZero() {
		return nil, logicerr.Wrap(apistatus.ObjectNotFound{})
	}
	if (ecRuleIdx != nil) != (ecPartIdx != nil) {
		return nil, fmt.Errorf("EC rule and part indexes presence mismatch in meta of %s/%s", cnr, objID)
	}
	obj.SetAttributes(attrs...)
	obj.SetContainerID(cnr)
	obj.SetID(objID)
	if ecRuleIdx != nil && ecPartIdx != nil {
		obj.SetECPartInfo(object.NewECPartInfo(*ecRuleIdx, *ecPartIdx))
	}
	return obj, nil
}

func iterIDAttrs(cur *bbolt.Cursor, obj oid.ID) func(yield func(k, v []byte) bool) {
	var pref = slices.Concat([]byte{metaPrefixIDAttr}, obj[:])

	return func(yield func(k, v []byte) bool) {
		for dbKey, _ := cur.Seek(pref); bytes.HasPrefix(dbKey, pref); dbKey, _ = cur.Next() {
			kv := dbKey[len(pref):]
			k, v, found := bytes.Cut(kv, objectcore.MetaAttributeDelimiter)
			if !found || len(k) == 0 || len(v) == 0 {
				continue
			}
			if !yield(k, v) {
				break
			}
		}
	}
}
