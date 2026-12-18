package objectcore

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
)

func (v *FormatValidator) checkEC(hdr object.Object, rules []netmap.ECRule, blank bool, isParent bool) (bool, error) {
	ecPartInfo, isECPart := hdr.GetECPartInfo()

	ecPartHashes := hdr.ECPartHashes()

	if len(rules) == 0 {
		if isECPart {
			return false, errors.New("EC part object in container without EC rules")
		}
		if len(ecPartHashes) > 0 {
			return false, errors.New("object with EC part hashes in container without EC rules")
		}
		return false, nil
	}

	switch typ := hdr.Type(); typ {
	default:
		return false, fmt.Errorf("unsupported object type %v", typ)
	case object.TypeTombstone, object.TypeLock, object.TypeLink:
		if isECPart {
			return false, fmt.Errorf("EC part object of %s type", typ)
		}
		if len(ecPartHashes) > 0 {
			return false, fmt.Errorf("object with EC part hashes of %s type", typ)
		}
		return false, nil
	case object.TypeRegular:
	}

	if isParent {
		if isECPart {
			return false, errors.New("parent regular object with EC part info")
		}
		return false, nil
	}

	if len(ecPartHashes) > 0 {
		return false, errors.New("EC part hashes in non-parent regular object")
	}

	if blank {
		if isECPart {
			return false, errors.New("EC part info in blank non-parent regular object")
		}
		return false, nil
	}

	if !isECPart {
		return false, errors.New("missing EC part info in non-parent regular object")
	}

	if err := v.checkECPart(hdr, ecPartInfo, rules); err != nil {
		return false, fmt.Errorf("invalid regular EC part object: %w", err)
	}

	return true, nil
}

func (v *FormatValidator) checkECPart(part object.Object, pi object.ECPartInfo, rules []netmap.ECRule) error {
	if len(part.Attributes()) > 0 {
		return errors.New("non-empty attributes")
	}

	if part.Signature() != nil {
		return errors.New("signed EC part")
	}

	if part.SessionToken() != nil {
		return errors.New("session token detected")
	}

	if part.SessionTokenV2() != nil {
		return errors.New("session V2 token detected")
	}

	if !part.ExpirationTime().IsZero() {
		return errors.New("expiration time detected")
	}

	if !part.GetPreviousID().IsZero() {
		return errors.New("previous split object ID detected")
	}

	if !part.GetFirstID().IsZero() {
		return errors.New("first split object ID detected")
	}

	if len(part.Children()) > 0 {
		return errors.New("split children detected")
	}

	if part.SplitID() != nil {
		return errors.New("split ID detected")
	}

	parent := part.Parent()
	if parent == nil {
		return errors.New("missing parent header")
	}

	if parentVal, partVal := parent.Version(), part.Version(); !equalProtoVersions(parentVal, partVal) {
		return fmt.Errorf("diff proto version in parent (%s) and part (%s)", stringifyVersion(parentVal), stringifyVersion(partVal))
	}

	if parentVal, partVal := parent.GetContainerID(), part.GetContainerID(); parentVal != partVal {
		return fmt.Errorf("diff container in parent (%s) and part (%s)", parentVal, partVal)
	}

	if parentVal, partVal := parent.Owner(), part.Owner(); parentVal != partVal {
		return fmt.Errorf("diff owner in parent (%s) and part (%s)", parentVal, partVal)
	}

	if parentVal, partVal := parent.CreationEpoch(), part.CreationEpoch(); parentVal != partVal {
		return fmt.Errorf("diff creation epoch in parent (%d) and part (%d)", parentVal, partVal)
	}

	ruleIdx := pi.RuleIndex()

	if ruleIdx >= uint32(len(rules)) {
		return fmt.Errorf("rule index (%d) overflows total number of rules in policy (%d)", ruleIdx, len(rules))
	}

	rule := rules[ruleIdx]
	dataPartNum := rule.DataPartNum()
	if total := dataPartNum + rule.ParityPartNum(); pi.PartIndex() >= total {
		return fmt.Errorf("part index (%d) overflows total number of parts in policy (%d)", pi.PartIndex(), total)
	}

	parentPldLen := parent.PayloadSize()
	partPldLen := part.PayloadSize()

	var maxObjSize uint64
	if v.maxObjSizeSrc != nil {
		maxObjSize = v.maxObjSizeSrc.MaxObjectSize()
	}
	if maxObjSize == 0 {
		return errors.New("failed to obtain max object size setting")
	}
	if parentPldLen > maxObjSize {
		return fmt.Errorf("parent payload len %d exceeds max object size %d", parentPldLen, maxObjSize)
	}

	if exp := (parentPldLen + uint64(dataPartNum) - 1) / uint64(dataPartNum); exp != partPldLen {
		return fmt.Errorf("wrong part payload len: expected %d, got %d, parent %d", exp, partPldLen, parentPldLen)
	}

	return checkECParent(*parent, part, rules, pi)
}

func checkECParent(parent, part object.Object, rules []netmap.ECRule, pi object.ECPartInfo) error {
	cs, ok := part.PayloadChecksum()
	if !ok {
		return errors.New("EC part does not have payload checksum")
	}

	var off int
	for i, rule := range rules {
		if uint32(i) == pi.RuleIndex() {
			off += int(pi.PartIndex())
			break
		}
		off += int(rule.DataPartNum() + rule.ParityPartNum())
	}

	ecPartHashes := parent.ECPartHashes()

	if len(ecPartHashes) <= off {
		return fmt.Errorf("parent header does not have enough checksums for EC part: EC rule index: %d, part index: %d", pi.RuleIndex(), pi.PartIndex())
	}

	if !bytes.Equal(cs.Value(), ecPartHashes[off][:]) {
		return fmt.Errorf("EC part payload checksum (%x) does not equal parent's one (%x)", cs.Value(), ecPartHashes[off][:])
	}

	return nil
}
