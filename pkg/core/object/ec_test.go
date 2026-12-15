package objectcore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"

	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	"github.com/nspcc-dev/neofs-node/internal/testutil"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oidtest "github.com/nspcc-dev/neofs-sdk-go/object/id/test"
	"github.com/nspcc-dev/neofs-sdk-go/session"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/stretchr/testify/require"
)

func TestFormatValidator_Validate_EC(t *testing.T) {
	const ruleIdx = 1

	irule := iec.Rule{DataPartNum: 12, ParityPartNum: 4}
	rule := netmap.NewECRule(uint32(irule.DataPartNum), uint32(irule.ParityPartNum))
	cnrID := cidtest.ID()
	otherCnrID := cidtest.OtherID(cnrID)
	netmapECRules := []netmap.ECRule{
		netmap.NewECRule(3, 1),
		rule,
		netmap.NewECRule(6, 3),
	}

	var policy netmap.PlacementPolicy
	policy.SetECRules(netmapECRules)

	var cnr container.Container
	cnr.SetPlacementPolicy(policy)

	cnrs := newMockContainers()
	cnrs.setContainer(cnrID, cnr)
	cnrs.setContainer(otherCnrID, cnr)

	creator := usertest.User()
	owner := creator.UserID()
	otherOwner := usertest.OtherID(owner)

	const parentPldLen = 4 << 10
	parentPld := testutil.RandByteSlice(parentPldLen)

	v := NewFormatValidator(nil, nil, cnrs, WithMaxObjectSizeSource(testMaxObjectSize(parentPldLen)))

	var parent object.Object
	parent.SetContainerID(cnrID)
	parent.SetOwner(owner)
	parent.SetPayloadSize(parentPldLen)
	parent.SetPayload(parentPld)
	parent.SetAttributes(
		object.NewAttribute("attr1", "val1"),
		object.NewAttribute("attr2", "val2"),
	)
	require.NoError(t, parent.SetVerificationFields(creator))

	parts, hashes, err := iec.Encode(irule, parentPld)
	require.NoError(t, err)
	encodeHashes(t, &parent, creator, netmapECRules, ruleIdx, hashes)

	var ecParts []object.Object
	for i := range parts {
		obj, err := iec.FormObjectForECPart(creator, parent, parts[i], iec.PartInfo{
			RuleIndex: ruleIdx,
			Index:     i,
		})
		require.NoError(t, err)

		ecParts = append(ecParts, obj)
	}

	corruptParent := func(t *testing.T, obj object.Object, f func(*object.Object)) object.Object {
		var cp object.Object
		obj.CopyTo(&cp)
		f(&cp)
		require.NoError(t, cp.SetVerificationFields(creator))
		return cp
	}

	corruptPart := func(t *testing.T, f func(*object.Object)) object.Object {
		var cp object.Object
		ecParts[0].CopyTo(&cp)
		f(&cp)
		require.NoError(t, cp.CalculateAndSetID())
		return cp
	}

	for _, tc := range []struct {
		name          string
		err           string
		corruptParent func(*object.Object)
		corruptPart   func(*object.Object)
	}{
		{name: "missing parent header", err: "invalid regular EC part object: missing parent header", corruptPart: func(obj *object.Object) {
			obj.SetParent(nil)
		}},
		{name: "parent with EC attribute", err: "invalid regular EC part object: parent object has prohibited EC __NEOFS__EC_FOO attribute", corruptParent: func(obj *object.Object) {
			obj.SetAttributes(
				object.NewAttribute("__NEOFS__EC_FOO", "any"),
			)
		}, corruptPart: func(obj *object.Object) {}},
		{name: "unknown object type", err: "unsupported object type 6", corruptPart: func(obj *object.Object) {
			obj.SetType(6)
		}},
		{name: "negative object type", err: "unsupported object type -1", corruptPart: func(obj *object.Object) {
			obj.SetType(-1)
		}},
		{name: "mixed EC and non-EC attributes (non-EC first)", err: "mix of EC (__NEOFS__EC_RULE_IDX) and non-EC (foo) attributes", corruptPart: func(obj *object.Object) {
			obj.SetAttributes(
				object.NewAttribute("foo", "bar"),
				object.NewAttribute(object.AttributeECRuleIndex, "1"),
				object.NewAttribute(object.AttributeECPartIndex, "0"),
			)
		}},
		{name: "mixed EC and non-EC attributes (EC first)", err: "mix of EC (__NEOFS__EC_PART_IDX) and non-EC (foo) attributes", corruptPart: func(obj *object.Object) {
			obj.SetAttributes(
				object.NewAttribute(object.AttributeECPartIndex, "0"),
				object.NewAttribute("foo", "bar"),
				object.NewAttribute(object.AttributeECRuleIndex, "1"),
			)
		}},
		{name: "proto version mismatch", err: "invalid regular EC part object: diff proto version in parent (v1.2) and part (v3.4)", corruptParent: func(obj *object.Object) {
			v := version.New(1, 2)
			obj.SetVersion(&v)
		}, corruptPart: func(obj *object.Object) {
			v := version.New(3, 4)
			obj.SetVersion(&v)
		}},
		{name: "container mismatch", err: fmt.Sprintf("invalid regular EC part object: diff container in parent (%s) and part (%s)",
			cnrID, otherCnrID), corruptParent: func(obj *object.Object) {
			obj.SetContainerID(cnrID)
		}, corruptPart: func(obj *object.Object) {
			obj.SetContainerID(otherCnrID)
		}},
		{name: "owner mismatch", err: fmt.Sprintf("invalid regular EC part object: diff owner in parent (%s) and part (%s)",
			owner, otherOwner), corruptParent: func(obj *object.Object) {
			obj.SetOwner(owner)
		}, corruptPart: func(obj *object.Object) {
			obj.SetOwner(otherOwner)
		}},
		{name: "owner mismatch", err: fmt.Sprintf("invalid regular EC part object: diff creation epoch in parent (%d) and part (%d)",
			1, 2), corruptParent: func(obj *object.Object) {
			obj.SetCreationEpoch(1)
		}, corruptPart: func(obj *object.Object) {
			obj.SetCreationEpoch(2)
		}},
		{name: "missing EC attributes", err: "missing EC attributes in regular object", corruptPart: func(obj *object.Object) {
			obj.SetAttributes()
		}},
		{name: "non-int rule index attribute", err: "invalid regular EC part object: unavailable part info: invalid index attribute __NEOFS__EC_RULE_IDX: " +
			`strconv.Atoi: parsing "foo": invalid syntax`, corruptPart: func(obj *object.Object) {
			obj.SetAttributes(
				object.NewAttribute(object.AttributeECRuleIndex, "foo"),
				object.NewAttribute(object.AttributeECPartIndex, "0"),
			)
		}},
		{name: "non-int part index attribute", err: "invalid regular EC part object: unavailable part info: invalid index attribute __NEOFS__EC_PART_IDX: " +
			`strconv.Atoi: parsing "foo": invalid syntax`, corruptPart: func(obj *object.Object) {
			obj.SetAttributes(
				object.NewAttribute(object.AttributeECRuleIndex, "1"),
				object.NewAttribute(object.AttributeECPartIndex, "foo"),
			)
		}},
		{name: "negative rule index attribute", err: "invalid regular EC part object: unavailable part info: invalid index attribute __NEOFS__EC_RULE_IDX: " +
			"negative value -1", corruptPart: func(obj *object.Object) {
			obj.SetAttributes(
				object.NewAttribute(object.AttributeECRuleIndex, "-1"),
				object.NewAttribute(object.AttributeECPartIndex, "0"),
			)
		}},
		{name: "negative part index attribute", err: "invalid regular EC part object: unavailable part info: invalid index attribute __NEOFS__EC_PART_IDX: " +
			"negative value -1", corruptPart: func(obj *object.Object) {
			obj.SetAttributes(
				object.NewAttribute(object.AttributeECRuleIndex, "1"),
				object.NewAttribute(object.AttributeECPartIndex, "-1"),
			)
		}},
		{name: "too big rule index", err: "invalid regular EC part object: rule index attribute (3) overflows total number of rules in policy (3)", corruptPart: func(obj *object.Object) {
			obj.SetAttributes(
				object.NewAttribute(object.AttributeECRuleIndex, "3"),
				object.NewAttribute(object.AttributeECPartIndex, "0"),
			)
		}},
		{name: "too big part index", err: "invalid regular EC part object: part index attribute (16) overflows total number of parts in policy (16)", corruptPart: func(obj *object.Object) {
			obj.SetAttributes(
				object.NewAttribute(object.AttributeECRuleIndex, "1"),
				object.NewAttribute(object.AttributeECPartIndex, "16"),
			)
		}},
		{name: "wrong payload len", err: "invalid regular EC part object: wrong part payload len: expected 342, got 343, parent 4096", corruptPart: func(obj *object.Object) {
			obj.SetPayloadSize(343)
		}},
		{name: "session token in part", err: "invalid regular EC part object: session token detected", corruptPart: func(obj *object.Object) {
			obj.SetSessionToken(new(session.Object))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.corruptParent != nil {
				parent := corruptParent(t, parent, tc.corruptParent)
				cp := corruptPart(t, func(obj *object.Object) {
					obj.SetParent(&parent)
					tc.corruptPart(obj)
				})
				require.EqualError(t, v.Validate(context.Background(), &cp, false, true), tc.err)
				return
			}

			cp := corruptPart(t, tc.corruptPart)
			require.EqualError(t, v.Validate(context.Background(), &cp, false, true), tc.err)
		})
	}

	t.Run("tombstone", func(t *testing.T) {
		cp := corruptPart(t, func(obj *object.Object) {
			ver218 := version.New(2, 18)
			obj.SetVersion(&ver218)
			obj.SetPayload(nil)
			obj.AssociateDeleted(oidtest.ID())
		})
		require.EqualError(t, v.Validate(context.Background(), &cp, false, true), "mix of EC (__NEOFS__EC_RULE_IDX) and non-EC (__NEOFS__ASSOCIATE) attributes")
	})

	t.Run("blank", func(t *testing.T) {
		for i := range ecParts {
			require.EqualError(t, v.Validate(context.Background(), &ecParts[i], true, true), "blank object with EC attributes")
		}

		obj := blankValidObject(creator)
		obj.SetContainerID(cnrID)
		require.NoError(t, v.Validate(context.Background(), obj, true, true))
	})

	t.Run("non-EC container", func(t *testing.T) {
		cnr := cidtest.ID()
		cnrs.setContainer(cnr, container.Container{}) // any

		v := NewFormatValidator(nil, nil, cnrs)

		cp := corruptPart(t, func(obj *object.Object) {
			obj.SetContainerID(cnr)
		})

		require.EqualError(t, v.Validate(context.Background(), &cp, false, true), "object with EC attributes __NEOFS__EC_RULE_IDX in container without EC rules")
	})

	t.Run("split", func(t *testing.T) {
		const parentPldLen = 4 << 10
		const splitPartPldLimit = parentPldLen / 4
		parentPld := testutil.RandByteSlice(parentPldLen)

		var parent object.Object
		parent.SetContainerID(cnrID)
		parent.SetOwner(owner)
		parent.SetPayloadSize(parentPldLen)
		parent.SetAttributes(
			object.NewAttribute("attr1", "val1"),
			object.NewAttribute("attr2", "val2"),
		)

		var splitParts []object.Object
		var linkItems []object.MeasuredObject
		for buf := bytes.NewBuffer(parentPld); buf.Len() > 0; {
			partPld := buf.Next(splitPartPldLimit)

			var part object.Object
			part.SetContainerID(cnrID)
			part.SetOwner(owner)
			part.SetPayload(partPld)
			part.SetPayloadSize(uint64(len(partPld)))

			if len(splitParts) == 0 {
				var cp object.Object
				parent.CopyTo(&cp)

				part.SetParent(&cp)
			} else {
				part.SetFirstID(splitParts[0].GetID())
				part.SetPreviousID(splitParts[len(splitParts)-1].GetID())
			}

			if buf.Len() > 0 {
				require.NoError(t, part.SetVerificationFields(creator))

				var linkItem object.MeasuredObject
				linkItem.SetObjectSize(uint32(part.PayloadSize()))
				linkItem.SetObjectID(part.GetID())

				linkItems = append(linkItems, linkItem)
			}

			splitParts = append(splitParts, part)
		}

		require.NoError(t, parent.SetVerificationFields(creator))

		last := &splitParts[len(splitParts)-1]
		last.SetParent(&parent)
		require.NoError(t, last.SetVerificationFields(creator))

		var lastLinkItem object.MeasuredObject
		lastLinkItem.SetObjectSize(uint32(last.PayloadSize()))
		lastLinkItem.SetObjectID(last.GetID())

		var linker object.Object
		linker.SetContainerID(cnrID)
		linker.SetOwner(owner)
		linker.SetType(object.TypeLink)
		var link object.Link
		link.SetObjects(linkItems)
		linker.WriteLink(link)

		require.NoError(t, linker.SetVerificationFields(creator))

		require.Error(t, v.Validate(context.Background(), &linker, false, true)) // Missing parent

		linker.SetParent(&parent)
		require.NoError(t, linker.SetVerificationFields(creator))
		require.NoError(t, v.Validate(context.Background(), &linker, false, true))

		for i := range splitParts {
			parts, hashes, err := iec.Encode(irule, splitParts[i].Payload())
			require.NoError(t, err)
			encodeHashes(t, &splitParts[i], creator, netmapECRules, ruleIdx, hashes)

			for j := range parts {
				ecPart, err := iec.FormObjectForECPart(creator, splitParts[i], parts[j], iec.PartInfo{
					RuleIndex: ruleIdx,
					Index:     j,
				})
				require.NoError(t, err)

				require.NoError(t, v.Validate(context.Background(), &ecPart, false, true))
			}
		}
	})

	t.Run("parent payload exceeding max object size", func(t *testing.T) {
		rules := []netmap.ECRule{netmap.NewECRule(3, 1)}
		var policy netmap.PlacementPolicy
		policy.SetECRules(rules)
		var cnr container.Container
		cnr.SetPlacementPolicy(policy)
		cnrID := cidtest.ID()
		cnrs.setContainer(cnrID, cnr)

		const maxObjSize = 3 << 10
		v := NewFormatValidator(nil, nil, cnrs, WithMaxObjectSizeSource(testMaxObjectSize(maxObjSize)))

		for _, tc := range []struct {
			parentPldLen uint64
			partPldLen   uint64
		}{
			{parentPldLen: math.MaxUint64, partPldLen: 0}, // expected part len overflows to 0
			{parentPldLen: math.MaxUint64 - 1, partPldLen: 0},
			{parentPldLen: maxObjSize + 1, partPldLen: maxObjSize/3 + 1},
		} {
			var parent object.Object
			parent.SetContainerID(cnrID)
			parent.SetOwner(owner)
			parent.SetPayloadSize(tc.parentPldLen)
			h := sha256.Sum256(make([]byte, tc.partPldLen))
			encodeHashes(t, &parent, creator, rules, 0, [][sha256.Size]byte{h, h, h, h})

			part, err := iec.FormObjectForECPart(creator, parent, make([]byte, tc.partPldLen), iec.PartInfo{RuleIndex: 0, Index: 0})
			require.NoError(t, err)

			require.EqualError(t, v.Validate(context.Background(), &part, false, true),
				fmt.Sprintf("invalid regular EC part object: parent payload len %d exceeds max object size %d", tc.parentPldLen, maxObjSize))
		}

		for _, v := range []*FormatValidator{
			NewFormatValidator(nil, nil, cnrs, WithMaxObjectSizeSource(testMaxObjectSize(0))),
			NewFormatValidator(nil, nil, cnrs),
		} {
			require.EqualError(t, v.Validate(context.Background(), &ecParts[0], false, true),
				"invalid regular EC part object: failed to obtain max object size setting")
		}
	})

	t.Run("part created by 3rd party", func(t *testing.T) {
		otherCreator := usertest.User()
		for i := range parts {
			obj, err := iec.FormObjectForECPart(otherCreator, parent, parts[i], iec.PartInfo{
				RuleIndex: ruleIdx,
				Index:     i,
			})
			require.NoError(t, err)

			require.NoError(t, v.Validate(context.Background(), &obj, false, true))
		}
	})

	for i := range ecParts {
		require.NoError(t, v.Validate(context.Background(), &ecParts[i], false, true))
	}
}

type testMaxObjectSize uint64

func (x testMaxObjectSize) MaxObjectSize() uint64 { return uint64(x) }

func encodeHashes(t *testing.T, ecParent *object.Object, creator user.Signer, ecRules []netmap.ECRule, ruleIndex int, ruleHashes [][sha256.Size]byte) {
	var hashes []string
	zeroHash := hex.EncodeToString(make([]byte, sha256.Size))
	for i, rule := range ecRules {
		if i == ruleIndex {
			for _, h := range ruleHashes {
				hashes = append(hashes, hex.EncodeToString(h[:]))
			}
			continue
		}
		numOfParts := rule.DataPartNum() + rule.ParityPartNum()
		hashesStubs := make([]string, 0, numOfParts)
		for range numOfParts {
			hashesStubs = append(hashesStubs, zeroHash)
		}
		hashes = slices.Concat(hashes, hashesStubs)
	}

	attrs := ecParent.Attributes()
	attrs = append(attrs, object.NewAttribute(object.AttributeECPartHashes, strings.Join(hashes, ",")))
	ecParent.SetAttributes(attrs...)

	require.NoError(t, ecParent.SetVerificationFields(creator))
}
