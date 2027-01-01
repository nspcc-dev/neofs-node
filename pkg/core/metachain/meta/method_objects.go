package meta

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/mr-tron/base58"
	"github.com/nspcc-dev/neo-go/pkg/core/interop"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/core/storage"
	"github.com/nspcc-dev/neo-go/pkg/crypto/hash"
	"github.com/nspcc-dev/neo-go/pkg/io"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract/callflag"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/emit"
	"github.com/nspcc-dev/neo-go/pkg/vm/opcode"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
)

type objectMeta struct {
	cID  util.Uint256
	oID  util.Uint256
	size uint64
	typ  uint8

	firstPart    util.Uint256
	previousPart util.Uint256
	locked       util.Uint256
	deleted      util.Uint256
}

func (m *objectMeta) parse(ic *interop.Context, metaInfo []stackitem.MapElement) error {
	// required

	cID, err := stackitem.ToUint256(requiredInMap(metaInfo, "cid"))
	if err != nil {
		panic("invalid container ID")
	}
	m.cID = cID

	oID, err := stackitem.ToUint256(requiredInMap(metaInfo, "oid"))
	if err != nil {
		panic("incorrect object ID")
	}
	m.oID = oID

	m.size, err = stackitem.ToUint64(requiredInMap(metaInfo, "size"))
	if err != nil {
		panic("incorrect object size")
	}

	vub, err := stackitem.ToUint32(requiredInMap(metaInfo, "validUntil"))
	if err != nil {
		panic("incorrect vub")
	}
	if vub <= ic.PersistedBlockHeight()+1 {
		panic(fmt.Sprintf("incorrect vub: object cannot be accepted: %d <= %d (current height)", vub, ic.PersistedBlockHeight()+1))
	}

	magic, err := stackitem.ToInt64(requiredInMap(metaInfo, "network"))
	if err != nil {
		panic(fmt.Sprintf("incorrect network magic: %s", err.Error()))
	}
	if magic != int64(ic.Network) {
		panic(fmt.Sprintf("incorrect network magic: %d != %d (actual network magic number)", magic, ic.Network))
	}

	// optional
	if v, ok := getFromMap(metaInfo, "type"); ok {
		typ, err := stackitem.ToUint8(v)
		if err != nil {
			panic(fmt.Sprintf("incorrect object type: %s", err.Error()))
		}
		switch object.Type(typ) {
		case object.TypeRegular, object.TypeTombstone, object.TypeLock, object.TypeLink:
		default:
			panic(fmt.Errorf("incorrect object type: %d", typ))
		}
		m.typ = typ
	}

	if v, ok := getFromMap(metaInfo, "firstPart"); ok {
		first, err := stackitem.ToUint256(v)
		if err != nil {
			panic(fmt.Errorf("incorrect first part object ID: %w", err))
		}
		m.firstPart = first
	}
	if v, ok := getFromMap(metaInfo, "previousPart"); ok {
		prev, err := stackitem.ToUint256(v)
		if err != nil {
			panic(fmt.Errorf("incorrect previous part object ID: %w", err))
		}
		m.previousPart = prev
	}
	if v, ok := getFromMap(metaInfo, "locked"); ok {
		locked, err := stackitem.ToUint256(v)
		if err != nil {
			panic(fmt.Sprintf("incorrect locked object: %s", err))
		}
		if m.typ != uint8(object.TypeLock) {
			panic("non-LOCK object with associated locked object")
		}

		m.locked = locked
	}
	if v, ok := getFromMap(metaInfo, "deleted"); ok {
		deleted, err := stackitem.ToUint256(v)
		if err != nil {
			panic(fmt.Sprintf("incorrect deleted object: %s", err))
		}
		if m.typ != uint8(object.TypeTombstone) {
			panic("non-TS object with associated deleted object")
		}

		m.deleted = deleted
	}

	return nil
}

func (m *MetaData) submitObjectPut(ic *interop.Context, args []stackitem.Item) stackitem.Item {
	const argsNumber = 1
	if len(args) != argsNumber {
		panic(fmt.Errorf("unexpected number of args: %d expected, %d given", argsNumber, len(args)))
	}
	metaInfoRaw, ok := args[0].Value().([]byte)
	if !ok {
		panic(fmt.Errorf("unexpected first argument value: %T expected, %T given", metaInfoRaw, args[0].Value()))
	}
	metaInfoSI, err := stackitem.Deserialize(metaInfoRaw)
	if err != nil {
		panic(fmt.Errorf("cannot deserialize meta information from byte array: %w", err))
	}
	metaInfo, ok := metaInfoSI.Value().([]stackitem.MapElement)
	if !ok {
		panic(fmt.Errorf("unexpected deserialized meta information value: expected %T, %T given", metaInfo, metaInfoSI.Value()))
	}

	var o objectMeta
	err = o.parse(ic, metaInfo)
	if err != nil {
		panic(err)
	}

	if getStorageItem(ic, append([]byte{metaContainersPrefix}, o.cID.BytesBE()...)) == nil {
		panic("container does not support chained metadata")
	}

	cnrListRaw := getStorageItem(ic, append([]byte{containerPlacementPrefix}, o.cID.BytesBE()...))
	placementI, err := stackitem.Deserialize(cnrListRaw)
	if err != nil {
		panic(fmt.Errorf("cannot deserialize container placement list: %w", err))
	}
	var placement Placement
	err = placement.FromStackItem(placementI)
	if err != nil {
		panic(fmt.Errorf("cannot retrieve placement vector from stack item: %w", err))
	}

	err = isSignedBySNs(ic, m.Hash, o.cID.BytesBE(), len(placement.Vectors))
	if err != nil {
		panic(err)
	}

	err = storeObject(ic, o, metaInfoRaw)
	if err != nil {
		panic(fmt.Errorf("cannot store %s/%s object: %w", base58.Encode(o.cID.BytesBE()), base58.Encode(o.oID.BytesBE()), err))
	}

	err = ic.AddNotification(m.Hash, objectPutEvent, stackitem.NewArray([]stackitem.Item{
		stackitem.Make(o.cID.BytesBE()),
		stackitem.Make(o.oID.BytesBE()),
		stackitem.NewMapWithValue(metaInfo)}))
	if err != nil {
		panic(err)
	}

	switch {
	case !o.locked.Equals(util.Uint256{}):
		err = ic.AddNotification(m.Hash, objectLockedEvent, stackitem.NewArray([]stackitem.Item{
			stackitem.Make(o.cID.BytesBE()),
			stackitem.Make(o.locked.BytesBE()),
		}))
		if err != nil {
			panic(fmt.Errorf("locked notification: %w", err))
		}
	case !o.deleted.Equals(util.Uint256{}):
		err = ic.AddNotification(m.Hash, objectDeletedEvent, stackitem.NewArray([]stackitem.Item{
			stackitem.Make(o.cID.BytesBE()),
			stackitem.Make(o.deleted.BytesBE()),
		}))
		if err != nil {
			panic(fmt.Errorf("deleted notification: %w", err))
		}
	default:
	}

	return stackitem.Null{}
}

func makeStorageKey(storagePrefix storage.KeyPrefix, contractID int32, key []byte) []byte {
	// 1 for prefix + 4 for Uint32 + len(key) for key
	k := make([]byte, 5+len(key))
	k[0] = byte(storagePrefix)
	binary.LittleEndian.PutUint32(k[1:], uint32(contractID))
	copy(k[5:], key)

	return k
}

func putStorageItem(ic *interop.Context, key, value []byte) {
	ic.DAO.Store.Put(makeStorageKey(ic.DAO.Version.StoragePrefix, MetaDataContractID, key), value)
}

func getStorageItem(ic *interop.Context, key []byte) state.StorageItem {
	v, err := ic.DAO.Store.Get(makeStorageKey(ic.DAO.Version.StoragePrefix, MetaDataContractID, key))
	if err != nil {
		return nil
	}
	return v
}

func deleteStorageItem(ic *interop.Context, key []byte) {
	ic.DAO.Store.Delete(makeStorageKey(ic.DAO.Version.StoragePrefix, MetaDataContractID, key))
}

func storeObject(ic *interop.Context, parsed objectMeta, rawMeta []byte) error {
	key := make([]byte, 1+cid.Size+oid.Size)
	copy(key[1:], parsed.cID.BytesBE())

	if !parsed.deleted.Equals(util.Uint256{}) {
		key[0] = lockedByIndex
		copy(key[1+32:], parsed.deleted.BytesBE())

		if l := getStorageItem(ic, key); l != nil {
			return errors.New("locked object deletion")
		}
		key[0] = typeIndex
		if t := getStorageItem(ic, key); t != nil {
			return fmt.Errorf("non-regular object deletion: %s", object.Type(t[0]))
		}

		key[0] = addrIndex
		deleteStorageItem(ic, key)
	}

	copy(key[1+32:], parsed.oID.BytesBE())

	key[0] = addrIndex
	putStorageItem(ic, key, rawMeta)
	if object.Type(parsed.typ) != object.TypeRegular {
		key[0] = typeIndex
		putStorageItem(ic, key, []byte{parsed.typ})
	}

	if !parsed.locked.Equals(util.Uint256{}) {
		key[0] = lockedByIndex
		copy(key[1+32:], parsed.locked.BytesBE())
		putStorageItem(ic, key, parsed.oID.BytesBE())
	}

	return nil
}

type indexedSig struct {
	ind uint8
	sig []byte
}

func (m *MetaData) verifyPlacementSignatures(ic *interop.Context, args []stackitem.Item) stackitem.Item {
	var (
		signedData = make([]byte, 4, 4+util.Uint256Size)
		h          = ic.Container.Hash()
	)
	binary.LittleEndian.PutUint32(signedData, ic.Network)
	signedData = append(signedData, h[:]...)
	signedDataHash := sha256.Sum256(signedData)

	const expectedNumberOfArgs = 2
	if len(args) != expectedNumberOfArgs {
		return stackitem.Make(false)
	}

	cID, err := stackitem.ToUint256(args[0])
	if err != nil {
		panic(err)
	}
	if getStorageItem(ic, append([]byte{metaContainersPrefix}, cID.BytesBE()...)) == nil {
		panic("container does not support chained metadata")
	}

	sigsVectorsRaw, ok := args[1].Value().([]stackitem.Item)
	if !ok {
		panic(fmt.Errorf("unexpected second argument value: %T expected, %s given", sigsVectorsRaw, args[1].Type()))
	}
	var sigVectors = make([][]indexedSig, 0, len(sigsVectorsRaw))
	for i := range sigsVectorsRaw {
		vectorRaw, ok := sigsVectorsRaw[i].Value().([]stackitem.Item)
		if !ok {
			panic(fmt.Errorf("unexpected %d signatures vector value: %T expected, %T given", i, vectorRaw, sigsVectorsRaw[i].Value()))
		}
		vector := make([]indexedSig, 0, len(vectorRaw))
		for j := range vectorRaw {
			indSig, ok := vectorRaw[j].Value().([]stackitem.Item)
			if !ok {
				panic(fmt.Errorf("unexpected %d indexed signature value in %d signatures vector: %s expected, %s given", j, i, stackitem.ArrayT, vectorRaw[j].Type()))
			}
			if l := len(indSig); l != 2 {
				panic(fmt.Errorf("indexed signature has unexpected number of fields: %d (%d expected)", l, 2))
			}
			ind, err := stackitem.ToUint8(indSig[0])
			if err != nil {
				panic(fmt.Errorf("parsing signature index: %w", err))
			}
			sig, err := indSig[1].TryBytes()
			if err != nil {
				panic(fmt.Errorf("parsing signature: %w", err))
			}
			vector = append(vector, indexedSig{ind: ind, sig: sig})
		}
		sigVectors = append(sigVectors, vector)
	}

	cnrListRaw := getStorageItem(ic, append([]byte{containerPlacementPrefix}, cID[:]...))
	placementI, err := stackitem.Deserialize(cnrListRaw)
	if err != nil {
		panic(fmt.Errorf("cannot deserialize container placement list: %w", err))
	}
	var placement Placement
	err = placement.FromStackItem(placementI)
	if err != nil {
		panic(fmt.Errorf("cannot retrieve placement vector from stack item: %w", err))
	}
	if len(sigVectors) != len(placement.Vectors) {
		panic(fmt.Errorf("unexpected number of signature vectors: %d signatures, %d placement vectors found", len(sigVectors), len(placement.Vectors)))
	}

	var confirmedReplicas uint32
	for i, sigVector := range sigVectors {
		vector := placement.Vectors[i]
		if vector.MinECParts != 0 {
			if placement.MaxReplicas != 0 && len(sigVector) == 0 {
				continue // This EC rule was not needed to meet the global limit.
			}
			if len(sigVector) < int(vector.MinECParts) || len(sigVector) > int(vector.REP) {
				panic(fmt.Errorf("number of signatures for %d EC vector is outside [%d, %d]: %d", i, vector.MinECParts, vector.REP, len(sigVector)))
			}
		} else if placement.MaxReplicas == 0 && len(sigVector) != int(vector.REP) {
			panic(fmt.Errorf("number of signatures for %d vector differs REP: %d != %d", i, len(sigVector), vector.REP))
		} else if placement.MaxReplicas != 0 && len(sigVector) > int(vector.REP) {
			panic(fmt.Errorf("number of signatures for %d vector exceeds REP: %d > %d", i, len(sigVector), vector.REP))
		}
		for j, sigIndexed := range sigVector {
			if int(sigIndexed.ind) >= len(placement.Vectors[i].Nodes) {
				panic(fmt.Errorf("signature's index in %d vector is bigger than number of nodes: %d > %d", i, int(sigIndexed.ind), len(placement.Vectors[i].Nodes)))
			}
			k := placement.Vectors[i].Nodes[int(sigIndexed.ind)]
			if k == nil {
				panic(fmt.Errorf("%d signature in %d vector is duplicated", j, i))
			}

			if !k.Verify(sigIndexed.sig, signedDataHash[:]) {
				panic(fmt.Errorf("%d signature in %d vector invalid for %d node", j, i, sigIndexed.ind))
			}
			vector.Nodes[int(sigIndexed.ind)] = nil // Reject duplicate indices in this vector.
		}
		if vector.MinECParts != 0 {
			confirmedReplicas++ // A complete EC placement counts once.
		} else {
			confirmedReplicas += uint32(len(sigVector))
		}
	}

	if confirmedReplicas < placement.MaxReplicas {
		panic(fmt.Errorf("max initial placement replicas: %d, only %d were confirmed", placement.MaxReplicas, confirmedReplicas))
	}

	return stackitem.NewBool(true)
}

func verifScript(hash util.Uint160, cID []byte, placementVectorsNumber int) []byte {
	var (
		verifScriptBuf = io.NewBufBinWriter()
		writer         = verifScriptBuf.BinWriter
	)
	emit.Int(writer, int64(placementVectorsNumber)) // sigs array length
	emit.Opcodes(writer, opcode.PACK)
	emit.Bytes(writer, cID)
	emit.Int(writer, 2) // number or args
	emit.Opcodes(writer, opcode.PACK)
	emit.AppCallNoArgs(writer, hash, "verifyPlacementSignatures", callflag.ReadOnly)

	return verifScriptBuf.Bytes()
}

func isSignedBySNs(ic *interop.Context, contract util.Uint160, cID []byte, placementVectorsNumber int) error {
	if l := len(ic.Tx.Signers); l != 1 {
		return fmt.Errorf("expected exactly 1 witness script, got %d", l)
	}

	acc := hash.Hash160(verifScript(contract, cID, placementVectorsNumber))
	if !ic.Tx.Sender().Equals(acc) {
		return fmt.Errorf("not signed by %s account", acc)
	}

	return nil
}

func requiredInMap(m []stackitem.MapElement, key string) stackitem.Item {
	v, ok := getFromMap(m, key)
	if !ok {
		panic("missing required '" + key + "' key in map")
	}

	return v
}

func getFromMap(m []stackitem.MapElement, key string) (stackitem.Item, bool) {
	k := stackitem.Make(key)
	i := slices.IndexFunc(m, func(e stackitem.MapElement) bool {
		return e.Key.Equals(k)
	})
	if i == -1 {
		return nil, false
	}

	return m[i].Value, true
}
