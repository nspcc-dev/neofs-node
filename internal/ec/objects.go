package ec

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"strconv"

	"github.com/nspcc-dev/neofs-sdk-go/checksum"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	"github.com/nspcc-dev/neofs-sdk-go/object"
)

// PartInfo groups information about single EC part produced according to some [Rule].
type PartInfo struct {
	// Index of EC rule in the container storage policy.
	RuleIndex int
	// Part index.
	Index int
}

// FormObjectForECPart forms object for EC part produced from given parent object.
func FormObjectForECPart(signer neofscrypto.Signer, parent object.Object, part []byte, partInfo PartInfo) (object.Object, error) {
	return FormObjectForECPartWithHash(signer, parent, part, sha256.Sum256(part), partInfo)
}

// FormObjectForECPartWithHash is the same as [FormObjectForECPart], but uses
// given SHA-256 hash of the part (e.g. returned by [Encode]) as the payload
// checksum instead of calculating it.
func FormObjectForECPartWithHash(signer neofscrypto.Signer, parent object.Object, part []byte, partHash [sha256.Size]byte, partInfo PartInfo) (object.Object, error) {
	if partInfo.RuleIndex < 0 {
		return object.Object{}, fmt.Errorf("negative rule index %d", partInfo.RuleIndex)
	}
	if int64(partInfo.RuleIndex) > math.MaxUint32 {
		return object.Object{}, fmt.Errorf("rule index %d overflows uint32", partInfo.RuleIndex)
	}
	if partInfo.Index < 0 {
		return object.Object{}, fmt.Errorf("negative part index %d", partInfo.Index)
	}
	if int64(partInfo.Index) > math.MaxUint32 {
		return object.Object{}, fmt.Errorf("part index %d overflows uint32", partInfo.Index)
	}

	var obj object.Object
	obj.SetVersion(parent.Version())
	obj.SetContainerID(parent.GetContainerID())
	obj.SetOwner(parent.Owner())
	obj.SetCreationEpoch(parent.CreationEpoch())
	obj.SetType(object.TypeRegular)

	obj.SetParent(&parent)
	obj.SetECPartInfo(object.NewECPartInfo(uint32(partInfo.RuleIndex), uint32(partInfo.Index)))

	obj.SetPayload(part)
	obj.SetPayloadSize(uint64(len(part)))
	obj.SetPayloadChecksum(checksum.NewSHA256(partHash))
	err := obj.CalculateAndSetID()
	if err != nil {
		return obj, fmt.Errorf("form calculating object ID: %w", err)
	}

	return obj, nil
}

// DecodePartInfoFromAttributes decodes EC part info from given object
// attributes. It one of attributes is set, the other must be set too. If both
// are missing, DecodePartInfoFromAttributes returns [PartInfo.RuleIndex] = -1
// without error.
func DecodePartInfoFromAttributes(ruleIdxAttr, partIdxAttr string) (PartInfo, error) {
	// TODO: sync with object GET server
	// TODO: sync with GetPartInfo, it does not check for numeric limits.
	if ruleIdxAttr == "" {
		if partIdxAttr != "" {
			return PartInfo{}, errors.New("part index is set, rule index is not")
		}
		return PartInfo{RuleIndex: -1}, nil
	}
	if partIdxAttr == "" {
		return PartInfo{}, errors.New("rule index is set, part index is not")
	}

	ruleIdx, err := decodeUint8StringToInt(ruleIdxAttr)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return PartInfo{}, errors.New("rule index out of range")
		}
		return PartInfo{}, fmt.Errorf("decode rule index: %w", err)
	}
	partIdx, err := decodeUint8StringToInt(partIdxAttr)
	if err != nil {
		if errors.Is(err, strconv.ErrRange) {
			return PartInfo{}, errors.New("part index out of range")
		}
		return PartInfo{}, fmt.Errorf("decode part index: %w", err)
	}

	return PartInfo{
		RuleIndex: ruleIdx,
		Index:     partIdx,
	}, nil
}

// returns [strconv.ErrRange] if value >= 256.
func decodeUint8StringToInt(s string) (int, error) {
	n, err := strconv.ParseUint(s, 10, 8)
	if err != nil {
		return 0, err
	}
	return int(n), nil
}
