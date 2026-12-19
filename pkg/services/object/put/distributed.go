package putsvc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"strings"
	"sync"

	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	igrpc "github.com/nspcc-dev/neofs-node/internal/grpc"
	iobject "github.com/nspcc-dev/neofs-node/internal/object"
	islices "github.com/nspcc-dev/neofs-node/internal/slices"
	clientcore "github.com/nspcc-dev/neofs-node/pkg/core/client"
	netmapcore "github.com/nspcc-dev/neofs-node/pkg/core/netmap"
	objectcore "github.com/nspcc-dev/neofs-node/pkg/core/object"
	chaincontainer "github.com/nspcc-dev/neofs-node/pkg/morph/client/container"
	"github.com/nspcc-dev/neofs-node/pkg/services/meta"
	svcutil "github.com/nspcc-dev/neofs-node/pkg/services/object/util"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	protostatus "github.com/nspcc-dev/neofs-sdk-go/proto/status"
	"go.uber.org/zap"
)

type metaCollection struct {
	sortedNodes [][]netmap.NodeInfo // by public keys, required for metadata optimization

	dataToSign      []byte
	metaTransaction *transaction.Transaction

	signaturesMtx sync.RWMutex
	signatures    [][]meta.IndexedSignature
	// maxSignatures is how many signatures the placement policy requires
	// for each vector.
	maxSignatures []int
}

// addSignature keeps a node's signature for a placement vector up to the
// placement policy requirement. When allVectors is true, it also records the
// signature for every other vector containing pubKey.
func (m *metaCollection) addSignature(vector int, ind uint8, pubKey []byte, sig neofscrypto.Signature, allVectors bool) {
	m.signaturesMtx.Lock()
	defer m.signaturesMtx.Unlock()

	addToVector := func(v int, i uint8) {
		if len(m.signatures[v]) >= m.maxSignatures[v] {
			return
		}
		if slices.ContainsFunc(m.signatures[v], func(existing meta.IndexedSignature) bool {
			return existing.Index == i
		}) {
			return
		}
		m.signatures[v] = append(m.signatures[v], meta.IndexedSignature{Index: i, Signature: sig})
	}

	addToVector(vector, ind)
	if !allVectors {
		return
	}
	for v, nodes := range m.sortedNodes {
		if v == vector || len(m.signatures[v]) >= m.maxSignatures[v] {
			continue
		}
		i := slices.IndexFunc(nodes, func(info netmap.NodeInfo) bool {
			return bytes.Equal(info.PublicKey(), pubKey)
		})
		if i >= 0 {
			addToVector(v, uint8(i))
		}
	}
}

type distributedTarget struct {
	opCtx context.Context

	placementIterator placementIterator

	obj     *object.Object
	fsState netmapcore.StateDetailed

	cnrClient               *chaincontainer.Client
	metainfoConsistencyAttr string

	metaSvc        *meta.Meta
	metaSigner     neofscrypto.Signer
	metaCollection *metaCollection

	containerNodes       ContainerNodes
	localNodeInContainer bool
	localNodeSigner      neofscrypto.Signer
	sessionSigner        neofscrypto.Signer
	// - object if localOnly
	// - replicate request if localNodeInContainer
	// - payload otherwise
	encodedObject encodedObject

	relay func(nodeDesc) error

	fmt *objectcore.FormatValidator

	localStorage      ObjectStorage
	clientConstructor ClientConstructor
	commonPrm         *svcutil.CommonPrm
	keyStorage        *svcutil.KeyStorage

	localOnly bool

	// EC handling rules and caches:
	//
	// When object from request is an EC part, ecPart.RuleIndex is >= 0.
	// Otherwise, ecPart.RuleIndex is negative.
	// When request means node-side EC encoding, ecRules is non-empty,
	// original object payload is stored in objectPayload and payload
	// objects are stored in encodedECParts.
	ecPart             iec.PartInfo
	ecSplitOnlyObject  bool // if true, encodedECParts are the only payload to PUT
	ecRules            []iec.Rule
	ecMinPartNums      []uint32 // indexed by EC rule, zero requires all parts
	payloadAlreadyRead bool
	encodedECParts     [][][]byte            // according to ecRules indexing
	encodedECHashes    [][][sha256.Size]byte // SHA-256 of encodedECParts
	objectPayload      []byte

	initialPolicy *netmap.InitialPlacementPolicy

	postPlacementReplicator PostPlacementReplicator

	replicateV2InitRequestMtx sync.RWMutex
	replicateV2InitRequest    replicateV2InitRequest
}

type nodeDesc struct {
	local           bool
	broadcast       bool
	placementVector int
	info            netmap.NodeInfo
}

// errIncompletePut is returned if processing on a container fails.
type errIncompletePut struct {
	singleErr error
}

func (x errIncompletePut) Error() string {
	const commonMsg = "incomplete object PUT by placement"

	if x.singleErr != nil {
		return fmt.Sprintf("%s: %v", commonMsg, x.singleErr)
	}

	return commonMsg
}

func (x errIncompletePut) Unwrap() error { return x.singleErr }

func newMaxReplicasError(maxReplicas, done uint, lastRule int, lastRuleErr error) error {
	err := fmt.Errorf("unreachable MaxReplicas: %d of %d replicas placed in total, aborted on rule #%d (%w)",
		done, maxReplicas, lastRule, lastRuleErr)
	return newCompletionError(err, done > 0)
}

// modifyECParentObject modifies parent header for EC split by attaching EC
// part hashes to parent object's attributes. It must be called only with
// non-empty t.ecRules.
func (t *distributedTarget) modifyECParentObject(hdr *object.Object, reader io.Reader) error {
	if len(t.ecRules) == 0 {
		panic("incorrect usage of EC parts modifier with undefined EC rules")
	}
	if hdr.Type() != object.TypeRegular {
		return nil
	}

	var (
		b          = getPayload()
		payloadLen = int(hdr.PayloadSize())
	)
	if cap(b) < payloadLen {
		putPayload(b)
		b = make([]byte, 0, payloadLen)
	}
	if cap(b) != payloadLen {
		// prohibit using additional slice's capacity for EC library, it may lead
		// to data corruption for multiple EC rules cases
		b = b[:0:payloadLen]
	}
	buff := bytes.NewBuffer(b)

	n, err := io.Copy(buff, reader)
	if err != nil {
		return fmt.Errorf("reading EC object payload from slicer: %w", err)
	}
	if int(n) != payloadLen {
		return fmt.Errorf("read %d bytes from slicer, but claimed payload len is %d", n, payloadLen)
	}
	t.payloadAlreadyRead = true
	t.objectPayload = buff.Bytes()

	var (
		totalECParts int
		hashes       strings.Builder
	)
	for _, r := range t.ecRules {
		totalECParts += int(r.DataPartNum) + int(r.ParityPartNum)
	}
	hashes.Grow(totalECParts*sha256.Size*2 + totalECParts - 1)
	for i, rule := range t.ecRules {
		payloadParts, sums, err := iec.Encode(rule, t.objectPayload)
		if err != nil {
			return fmt.Errorf("split object payload into EC parts for rule #%d (%s): %w", i, rule, err)
		}

		t.encodedECParts = append(t.encodedECParts, payloadParts)
		t.encodedECHashes = append(t.encodedECHashes, sums)

		if len(sums) == 0 {
			continue
		}
		if hashes.Len() > 0 {
			hashes.WriteByte(',')
		}
		hashes.WriteString(hex.EncodeToString(sums[0][:]))
		for i := 1; i < len(sums); i++ {
			hashes.WriteByte(',')
			hashes.WriteString(hex.EncodeToString(sums[i][:]))
		}
	}

	var (
		foundAttr bool
		attrs     = hdr.Attributes()
		hashesStr = hashes.String()
	)
	for i := range attrs {
		if attrs[i].Key() == object.AttributeECPartHashes {
			foundAttr = true
			attrs[i].SetValue(hashesStr)
		}
	}
	if !foundAttr {
		attrs = append(attrs, object.NewAttribute(object.AttributeECPartHashes, hashesStr))
	}
	hdr.SetAttributes(attrs...)

	return nil
}

func (t *distributedTarget) WriteHeader(hdr *object.Object) error {
	if t.doNotEncodeOriginalObject(hdr) {
		t.obj = hdr
		return nil
	}

	payloadLen := hdr.PayloadSize()
	if payloadLen > math.MaxInt {
		return fmt.Errorf("too big payload of physically stored for this server %d > %d", payloadLen, math.MaxInt)
	}

	if t.localNodeInContainer {
		var err error
		if t.localOnly {
			t.encodedObject, err = encodeObjectWithoutPayload(*hdr, int(payloadLen))
		} else {
			t.encodedObject, err = encodeReplicateRequestWithoutPayload(t.localNodeSigner, *hdr, int(payloadLen), t.metainfoConsistencyAttr != "")
		}
		if err != nil {
			return fmt.Errorf("encode object into binary: %w", err)
		}
	} else if payloadLen > 0 {
		b := getPayload()
		if cap(b) < int(payloadLen) {
			putPayload(b)
			b = make([]byte, 0, payloadLen)
		}
		t.encodedObject = encodedObject{b: b}
	}

	t.obj = hdr

	return nil
}

func (t *distributedTarget) Write(p []byte) (n int, err error) {
	if t.doNotEncodeOriginalObject(t.obj) {
		return len(p), nil
	}

	if t.payloadAlreadyRead {
		if t.objectPayload != nil {
			t.encodedObject.b = append(t.encodedObject.b, t.objectPayload...)
			t.objectPayload = nil
		}
	} else {
		t.encodedObject.b = append(t.encodedObject.b, p...)
	}

	return len(p), nil
}

func (t *distributedTarget) resetECParts() {
	t.payloadAlreadyRead = false
	t.objectPayload = nil
	if len(t.encodedECParts) > 0 && len(t.encodedECParts[0]) > 0 {
		// EC parts share memory, so only one slice can be reused.
		putPayload(t.encodedECParts[0][0])
	}
	t.encodedECParts = nil
	t.encodedECHashes = nil
}

func (t *distributedTarget) Close() (oid.ID, error) {
	defer func() {
		if len(t.encodedObject.b) > 0 {
			putPayload(t.encodedObject.b)
		}
		t.encodedObject.b = nil
		t.resetMetaCollection()
		t.resetECParts()
		t.replicateV2InitRequest.reset()
	}()

	if !t.doNotEncodeOriginalObject(t.obj) {
		t.obj.SetPayload(t.encodedObject.b[t.encodedObject.pldOff:])
	}

	typ := t.obj.Type()
	tombOrLink := typ == object.TypeLink || typ == object.TypeTombstone

	// v2 split link object and tombstone validations are expensive routines
	// and are useless if the node does not belong to the container, since
	// another node is responsible for the validation and may decline it,
	// does not matter what this node thinks about it
	if !tombOrLink || t.localNodeInContainer {
		var err error
		if err = t.fmt.ValidateContent(t.opCtx, t.obj); err != nil {
			return oid.ID{}, fmt.Errorf("(%T) could not validate payload content: %w", t, err)
		}
	}

	err := t.encodeMetaIfRequested(*t.obj)
	if err != nil {
		return oid.ID{}, err
	}

	err = t.saveObject(*t.obj, t.encodedObject)
	if err != nil {
		if errors.Is(err, apistatus.ErrIncomplete) {
			return t.obj.GetID(), err
		}
		return oid.ID{}, err
	}

	return t.obj.GetID(), nil
}

func (t *distributedTarget) saveObject(obj object.Object, encObj encodedObject) error {
	if t.localOnly && t.sessionSigner == nil {
		return t.distributeObject(obj, encObj, nil)
	}

	objNodeLists, err := t.containerNodes.SortForObject(t.obj.GetID())
	if err != nil {
		return fmt.Errorf("sort container nodes by object ID: %w", err)
	}

	// TODO: handle rules in parallel. https://github.com/nspcc-dev/neofs-node/issues/3503

	repRules := t.containerNodes.PrimaryCounts()
	fullRepRules := repRules
	ecRules := t.containerNodes.ECRules()
	if typ := obj.Type(); typ == object.TypeTombstone || typ == object.TypeLock || typ == object.TypeLink || len(obj.Children()) > 0 {
		broadcast := typ != object.TypeLock || !t.localOnly

		useRepRules := repRules
		if broadcast && len(ecRules) > 0 {
			useRepRules = make([]uint, len(repRules)+len(ecRules))
			copy(useRepRules, repRules)
			for i := range ecRules {
				useRepRules[len(repRules)+i] = uint(ecRules[i].DataPartNum + ecRules[i].ParityPartNum)
			}
		}

		err = t.distributeObject(obj, encObj, func(obj object.Object, encObj encodedObject) error {
			return t.placementIterator.iterateNodesForObject(obj.GetID(), useRepRules, objNodeLists, broadcast, func(node nodeDesc) error {
				node.broadcast = broadcast
				return t.sendObject(obj, encObj, node, nil)
			})
		})
		if err != nil {
			return err
		}

		return t.submitMetaCollection(obj)
	}

	initial := t.initialPolicy != nil

	if t.ecPart.RuleIndex >= 0 { // already encoded EC part
		total := int(ecRules[t.ecPart.RuleIndex].DataPartNum + ecRules[t.ecPart.RuleIndex].ParityPartNum)
		nodes := objNodeLists[len(repRules)+t.ecPart.RuleIndex]

		// part info should already be verified, so we don't prevent out-of-range panic here
		if initial && len(t.initialPolicy.ReplicaLimits()) != 0 && t.initialPolicy.ReplicaLimits()[len(repRules)+t.ecPart.RuleIndex] == 0 {
			// Client can seal objects himself, but he is unlikely to enforce placement policies.
			// Using SDK slicer as an example, the object is PUT to any SN.
			// But this object should still be replicated according to the full policy.
			postPlacementNodes := ecNodesForPart(nodes, t.ecPart.Index, total)
			if len(postPlacementNodes) > 0 {
				t.postPlacementReplicator.HandlePostPlacement(&obj, postPlacementNodes)
			}
			return nil
		}

		return t.saveECPart(obj, encObj, t.ecPart.RuleIndex, t.ecPart.Index, total, nodes)
	}

	if t.sessionSigner == nil {
		// Here object sealed on the client side is placed. If it's an EC part, then it's already processed.
		// Otherwise, it is a regular object replica and policy is REP+EC, so no EC should/can be performed.
		if len(repRules) == 0 {
			// already checked and must not happen, and following code is not ready for this
			panic("unexpected lack of REP rules")
		}
		ecRules = nil
	}

	var maxReplicas uint
	var ecLimits []uint32
	var ruleOrder []int
	var appliedECRules []bool
	ruleNum := len(repRules) + len(ecRules)

	if initial {
		appliedECRules = make([]bool, len(ecRules))

		initialLimits := t.initialPolicy.ReplicaLimits()
		if t.sessionSigner == nil { // same as above
			if len(initialLimits) < len(repRules) {
				return fmt.Errorf("ReplicaLimits has len %d while main policy has %d REP rules", len(initialLimits), len(repRules))
			}
			initialLimits = initialLimits[:len(repRules)]
		}

		if len(initialLimits) > 0 {
			// TODO: make ContainerNodes.PrimaryCounts() to return []uint32, and just assign
			repRules = make([]uint, len(repRules)) // recreation is required to not mutate the cache
			for i := range repRules {
				repRules[i] = uint(initialLimits[i])
			}
			ecLimits = initialLimits[len(repRules):]
		}

		maxReplicas = uint(t.initialPolicy.MaxReplicas())
		if maxReplicas > 0 && t.initialPolicy.PreferLocal() {
			ruleOrder = make([]int, 0, ruleNum)
			for i := range repRules {
				if repRules[i] > 0 {
					ruleOrder = append(ruleOrder, i)
				}
			}
			for i := range ecRules {
				if ecLimits == nil || ecLimits[i] > 0 {
					ruleOrder = append(ruleOrder, len(repRules)+i)
				}
			}
			slices.SortStableFunc(ruleOrder, func(a, b int) int {
				var (
					localA = localNodeInSet(t.placementIterator.neoFSNet, objNodeLists[a])
					localB = localNodeInSet(t.placementIterator.neoFSNet, objNodeLists[b])
				)
				if localA == localB {
					return 0
				}
				if localA {
					return -1
				}
				return 1
			})
			ruleNum = len(ruleOrder)
		}
	}

	getRuleIdx := func(i int) int {
		if ruleOrder == nil {
			return i
		}
		return ruleOrder[i]
	}

	// TODO: check possibility of using math induction instead:
	//  MIN0 = MAX - REP1 - REP2 - ... - REPn
	//  MIN1 = MIN0 + REP1 - OK0
	//  In practice there are few rules.
	sumLimitsSinceRule := func(from int) uint {
		var res uint
		for i := from; i < ruleNum; i++ {
			ruleIdx := getRuleIdx(i)
			if ecRuleIdx := ruleIdx - len(repRules); ecRuleIdx >= 0 {
				if ecLimits != nil {
					res += uint(ecLimits[ecRuleIdx])
				} else {
					res++
				}
			} else {
				res += repRules[ruleIdx]
			}
		}
		return res
	}

	leftReplicas := maxReplicas

	handleECRule := func(pos, ruleIdx, ecRuleIdx int, payloadParts [][]byte, ecRule iec.Rule) (bool, error) {
		err := t.applyECRule(t.sessionSigner, obj, ecRuleIdx, payloadParts, ecRule, t.minECPartNum(ecRuleIdx), objNodeLists[ruleIdx])
		if err != nil {
			err = fmt.Errorf("apply EC rule #%d (%s): %w", ecRuleIdx, ecRules[ecRuleIdx], err)
			if maxReplicas == 0 {
				return false, err
			}
			if leftReplicas > sumLimitsSinceRule(pos+1) {
				return false, newMaxReplicasError(maxReplicas, maxReplicas-leftReplicas, ruleIdx, err)
			}
			// A failed EC rule does not contribute to MaxReplicas, even if
			// some parts were stored and signed before it failed.
			if t.metaCollection != nil {
				t.metaCollection.signaturesMtx.Lock()
				t.metaCollection.signatures[ruleIdx] = t.metaCollection.signatures[ruleIdx][:0]
				t.metaCollection.signaturesMtx.Unlock()
			}
			t.placementIterator.log.Info("PUT by EC rule failure", zap.Stringer("object", obj.Address()), zap.Error(err))
			return false, nil
		}
		if appliedECRules != nil {
			appliedECRules[ecRuleIdx] = true
		}
		if maxReplicas > 0 {
			leftReplicas--
			return leftReplicas == 0, nil
		}
		return false, nil
	}

	var repProg *repProgress
	var l *zap.Logger
	var anyStored bool

	for i := range ruleNum {
		ruleIdx := getRuleIdx(i)

		if ecRuleIdx := ruleIdx - len(repRules); ecRuleIdx >= 0 {
			if ecLimits != nil && ecLimits[ecRuleIdx] == 0 { // disabled by policy
				continue
			}

			payloadParts := t.encodedECParts[ecRuleIdx]
			fin, err := handleECRule(i, ruleIdx, ecRuleIdx, payloadParts, ecRules[ecRuleIdx])
			if err != nil {
				return err
			}
			if fin {
				break
			}

			continue
		}

		if repRules[ruleIdx] == 0 { // disabled by policy
			continue
		}

		if l == nil {
			l = t.placementIterator.log.With(zap.Stringer("oid", obj.GetID()))
		}

		if repProg == nil {
			repProg = newRepProgress(objNodeLists[:len(repRules)])
		}

		var minReps, maxReps uint
		if maxReplicas > 0 {
			if sum := sumLimitsSinceRule(i + 1); leftReplicas > sum {
				minReps = leftReplicas - sum
			}
			maxReps = min(repRules[ruleIdx], leftReplicas)
		} else {
			minReps, maxReps = repRules[ruleIdx], repRules[ruleIdx]
		}

		stored, err := t.placementIterator.handleREPRule(l, repProg, ruleIdx, minReps, maxReps, objNodeLists[ruleIdx], func(node nodeDesc) error {
			return t.sendObject(obj, encObj, node, nil)
		})
		anyStored = anyStored || stored > 0
		if err != nil {
			if maxReplicas > 0 {
				return newMaxReplicasError(maxReplicas, maxReplicas-leftReplicas+stored, ruleIdx, err)
			}
			return newCompletionError(err, anyStored)
		}

		if maxReplicas > 0 {
			if leftReplicas <= stored { // < should never happen
				break
			}
			leftReplicas -= stored
		}
	}

	err = t.submitMetaCollection(obj)
	if err != nil {
		return err
	}

	if initial {
		if len(fullRepRules) > 0 && repProg != nil {
			t.replicateRemainingPrimaryNodes(obj, objNodeLists[:len(fullRepRules)], fullRepRules, repProg)
		}
		if t.sessionSigner != nil && len(ecRules) > 0 {
			t.replicateRemainingECRules(obj, ecRules, objNodeLists[len(fullRepRules):], appliedECRules)
		}
	}
	return nil
}

func (t *distributedTarget) minECPartNum(ruleIdx int) uint32 {
	if ruleIdx < len(t.ecMinPartNums) {
		return t.ecMinPartNums[ruleIdx]
	}
	return 0
}

func (t *distributedTarget) replicateRemainingPrimaryNodes(obj object.Object, nodeLists [][]netmap.NodeInfo, repRules []uint, prog *repProgress) {
	remainingNodes := prog.remainingPrimaryNodes(nodeLists, repRules)
	if len(remainingNodes) == 0 {
		return
	}

	t.postPlacementReplicator.HandlePostPlacement(&obj, remainingNodes)
}

func (t *distributedTarget) replicateRemainingECRules(obj object.Object, ecRules []iec.Rule, nodeLists [][]netmap.NodeInfo, applied []bool) {
	for ruleIdx := range ecRules {
		if applied[ruleIdx] {
			continue
		}

		payloadParts := t.encodedECParts[ruleIdx]
		totalParts := len(payloadParts)
		for partIdx := range payloadParts {
			partObj, err := formObjectForECPart(t.sessionSigner, obj, ruleIdx, partIdx, payloadParts, t.encodedECHashes[ruleIdx])
			if err != nil {
				t.placementIterator.log.Info("failed to form EC part object for post-placement replication",
					zap.Stringer("object", obj.Address()),
					zap.Int("rule_idx", ruleIdx),
					zap.Int("part_idx", partIdx),
					zap.Error(err))
				continue
			}

			nodes := ecNodesForPart(nodeLists[ruleIdx], partIdx, totalParts)
			if len(nodes) == 0 {
				continue
			}
			t.postPlacementReplicator.HandlePostPlacement(&partObj, nodes)
		}
	}
}

func (t *distributedTarget) resetMetaCollection() {
	if t.metaCollection == nil {
		return
	}

	// this field is reused for sliced objects of the same container with
	// the same placement policy; placement's len must be kept the same, do
	// not nil the slice, keep it initialized
	for i := range t.metaCollection.signatures {
		t.metaCollection.signatures[i] = t.metaCollection.signatures[i][:0]
	}

	t.metaCollection.metaTransaction = nil
	t.metaCollection.dataToSign = nil
}

func (t *distributedTarget) distributeObject(obj object.Object, encObj encodedObject,
	placementFn func(obj object.Object, encObj encodedObject) error) error {
	id := obj.GetID()
	var err error
	if t.localOnly {
		var l = t.placementIterator.log.With(zap.Stringer("oid", id))

		err = t.writeObjectLocally(obj, encObj)
		if err != nil {
			svcutil.LogServiceError(l, "PUT", slices.Values([]string{"local"}), err)
		}
	} else {
		err = placementFn(obj, encObj)
	}
	if err != nil {
		return err
	}

	return nil
}

func (t *distributedTarget) sendObject(obj object.Object, encObj encodedObject, node nodeDesc, nonConcurrentReplicateV2InitReq *replicateV2InitRequest) error {
	if node.local {
		if err := t.writeObjectLocally(obj, encObj); err != nil {
			return fmt.Errorf("write object locally: %w", err)
		}

		if t.metaCollection != nil {
			sig, err := t.metaSigner.Sign(t.metaCollection.dataToSign)
			if err != nil {
				return fmt.Errorf("failed to sign object metadata: %w", err)
			}

			ind := slices.IndexFunc(t.metaCollection.sortedNodes[node.placementVector], func(info netmap.NodeInfo) bool {
				return bytes.Equal(info.PublicKey(), node.info.PublicKey())
			})
			if ind < 0 {
				// unexpected at all
				return fmt.Errorf("local node is not container's part, placement vector number: %d, public key: %X", node.placementVector, node.info.PublicKey())
			}

			t.metaCollection.addSignature(node.placementVector, uint8(ind), node.info.PublicKey(), neofscrypto.NewSignature(t.metaSigner.Scheme(), t.metaSigner.Public(), sig), node.broadcast)
		}

		return nil
	}

	if t.relay != nil {
		return t.relay(node)
	}

	var sigsRaw []byte
	var err error
	if encObj.hdrOff > 0 {
		var conn clientcore.MultiAddressClient
		conn, err = t.clientConstructor.Get(t.opCtx, node.info)
		if err == nil {
			if clientcore.CompareAPIVersion(conn, iobject.ReplicateV2FirstAPIVersion) >= 0 && obj.PayloadSize() > igrpc.DefaultChunkSize {
				hdr := encObj.b[encObj.hdrOff:encObj.pldFldOff]
				payload := encObj.b[encObj.pldOff:]
				var mtx *sync.RWMutex
				if nonConcurrentReplicateV2InitReq == nil {
					mtx = &t.replicateV2InitRequestMtx
					nonConcurrentReplicateV2InitReq = &t.replicateV2InitRequest
				}
				sigsRaw, err = t.replicateV2(t.opCtx, mtx, nonConcurrentReplicateV2InitReq, obj.GetID(), hdr, payload, conn)
			} else {
				sigsRaw, err = sendReplicationRequestToNode(t.opCtx, conn, encObj.b)
			}
			if err != nil {
				err = fmt.Errorf("replicate object to remote node (key=%x): %w", node.info.PublicKey(), err)
			}
		} else {
			err = fmt.Errorf("connect to remote node: %w", err)
		}
	} else {
		err = putObjectToNode(t.opCtx, node.info, &obj, t.keyStorage, t.clientConstructor, t.commonPrm)
	}
	if err != nil {
		return fmt.Errorf("could not close object stream: %w", err)
	}

	if t.metaCollection != nil {
		// These should technically be errors, but we don't have
		// a complete implementation now, so errors are substituted with logs.
		var l = t.placementIterator.log.With(zap.Stringer("oid", obj.GetID()),
			zap.String("node", addressLogString(node.info)))

		sigs, err := decodeSignatures(sigsRaw)
		if err != nil {
			return fmt.Errorf("failed to decode signatures: %w", err)
		}

		for i, sig := range sigs {
			if !bytes.Equal(sig.PublicKeyBytes(), node.info.PublicKey()) {
				l.Warn("public key differs in object meta signature", zap.Int("signature index", i))
				continue
			}

			if !sig.Verify(t.metaCollection.dataToSign) {
				continue
			}

			ind := slices.IndexFunc(t.metaCollection.sortedNodes[node.placementVector], func(info netmap.NodeInfo) bool {
				return bytes.Equal(info.PublicKey(), node.info.PublicKey())
			})
			if ind < 0 {
				// unexpected at all
				return fmt.Errorf("remote node is not container's part, placement vector number: %d, public key: %X", node.placementVector, node.info.PublicKey())
			}

			t.metaCollection.addSignature(node.placementVector, uint8(ind), node.info.PublicKey(), sig, node.broadcast)

			return nil
		}

		return errors.New("signatures were not found in object's metadata")
	}

	return nil
}

func (t *distributedTarget) writeObjectLocally(obj object.Object, encObj encodedObject) error {
	if err := putObjectLocally(t.opCtx, t.localStorage, &obj, &encObj); err != nil {
		return err
	}

	return nil
}

func decodeSignatures(b []byte) ([]neofscrypto.Signature, error) {
	res := make([]neofscrypto.Signature, 3)
	for i := range res {
		var offset int
		var err error

		res[i], offset, err = decodeSignature(b)
		if err != nil {
			return nil, fmt.Errorf("decoding %d signature from proto message: %w", i, err)
		}

		b = b[offset:]
	}

	return res, nil
}

func decodeSignature(b []byte) (neofscrypto.Signature, int, error) {
	if len(b) < 4 {
		return neofscrypto.Signature{}, 0, fmt.Errorf("unexpected signature format: len: %d", len(b))
	}
	l := int(binary.LittleEndian.Uint32(b[:4]))
	if len(b) < 4+l {
		return neofscrypto.Signature{}, 0, fmt.Errorf("unexpected signature format: len: %d, len claimed: %d", len(b), l)
	}

	var res neofscrypto.Signature
	err := res.Unmarshal(b[4 : 4+l])
	if err != nil {
		return neofscrypto.Signature{}, 0, fmt.Errorf("invalid signature: %w", err)
	}

	return res, 4 + l, nil
}

type errNotEnoughNodes struct {
	listIndex int
	required  uint
	left      uint
}

func (x errNotEnoughNodes) Error() string {
	return fmt.Sprintf("number of replicas cannot be met for list #%d: %d required, %d nodes remaining",
		x.listIndex, x.required, x.left)
}

type placementIterator struct {
	log      *zap.Logger
	neoFSNet NeoFSNetwork
}

type nodeResult struct {
	desc      nodeDesc
	succeeded bool
	err       error
}

type nodeCounters struct {
	stored    uint
	processed uint
}

type repProgress struct {
	nodeResultsMtx    sync.RWMutex
	nodeResults       map[string]nodeResult
	nodesCounters     []nodeCounters
	nextNodeGroupKeys []string
	wg                sync.WaitGroup
}

func newRepProgress(nodeLists [][]netmap.NodeInfo) *repProgress {
	return &repProgress{
		nodeResults:   make(map[string]nodeResult, islices.TwoDimSliceElementCount(nodeLists)),
		nodesCounters: make([]nodeCounters, len(nodeLists)),
	}
}

func (p *repProgress) remainingPrimaryNodes(nodeLists [][]netmap.NodeInfo, repRules []uint) []netmap.NodeInfo {
	var totalPrimaries int
	for i := range nodeLists {
		totalPrimaries += primaryNodesCount(nodeLists[i], repRules, i)
	}

	remainingNodes := make([]netmap.NodeInfo, 0, totalPrimaries)
	seen := make(map[string]struct{}, totalPrimaries)

	p.nodeResultsMtx.RLock()
	defer p.nodeResultsMtx.RUnlock()

	for i := range nodeLists {
		for j := range primaryNodesCount(nodeLists[i], repRules, i) {
			node := nodeLists[i][j]
			pk := string(node.PublicKey())
			if _, ok := seen[pk]; ok {
				continue
			}
			seen[pk] = struct{}{}

			res, ok := p.nodeResults[pk]
			if ok && res.succeeded {
				continue
			}

			remainingNodes = append(remainingNodes, node)
		}
	}

	return remainingNodes
}

func primaryNodesCount(nodes []netmap.NodeInfo, repRules []uint, i int) int {
	if i >= len(repRules) || int(repRules[i]) >= len(nodes) {
		return len(nodes)
	}

	return int(repRules[i])
}

func repToNode(l *zap.Logger, prog *repProgress, pubKeyStr string, listInd int, nr nodeResult, f func(nodeDesc) error) {
	nr.desc.placementVector = listInd
	err := f(nr.desc)
	prog.nodeResultsMtx.Lock()
	if nr.succeeded = err == nil; nr.succeeded {
		prog.nodesCounters[listInd].stored++
	}
	nr.err = err
	prog.nodeResults[pubKeyStr] = nr
	prog.nodeResultsMtx.Unlock()
	if err != nil {
		svcutil.LogServiceError(l, "PUT", nr.desc.info.NetworkEndpoints(), err)
	}
}

func (x placementIterator) handleREPRule(l *zap.Logger, prog *repProgress, listInd int, minReps, maxReps uint, nodeList []netmap.NodeInfo, f func(desc nodeDesc) error) (uint, error) {
	for {
		if prog.nodesCounters[listInd].stored >= maxReps { // > should never happen
			return prog.nodesCounters[listInd].stored, nil
		}

		var minRequired uint
		if minReps > prog.nodesCounters[listInd].stored {
			minRequired = minReps - prog.nodesCounters[listInd].stored
		}

		listLen := uint(len(nodeList))
		processed := prog.nodesCounters[listInd].processed
		if listLen-processed < minRequired {
			var err error = errNotEnoughNodes{listIndex: listInd, required: minRequired, left: listLen - processed}
			// All writes to nodeResults have finished after wg.Wait.
			// Among this rule's candidates, prefer service-specific failures.
			var cause, fallback error
			for _, node := range nodeList[:processed] {
				e := prog.nodeResults[string(node.PublicKey())].err
				if e == nil {
					continue
				}
				if errors.Is(e, apistatus.Error) {
					code := apistatus.FromError(e).GetCode()
					// InternalServerError starts the common failure section;
					// ObjectAccessDenied starts the service-specific sections.
					if code >= protostatus.ObjectAccessDenied {
						cause = e
						break
					}
					if code > protostatus.InternalServerError && cause == nil {
						cause = e
					}
				}
				if fallback == nil {
					fallback = e
				}
			}
			if cause == nil {
				cause = fallback
			}
			if cause != nil {
				err = fmt.Errorf("%w (node error: %w)", err, cause)
			}
			return prog.nodesCounters[listInd].stored, errIncompletePut{singleErr: err}
		} else if processed >= listLen { // > should never happen
			// The required minimum is reached, and the maximum is unreachable.
			return prog.nodesCounters[listInd].stored, nil
		}

		replRem := maxReps - prog.nodesCounters[listInd].stored // overflow prevented above

		prog.nextNodeGroupKeys = slices.Grow(prog.nextNodeGroupKeys, int(replRem))[:0]
		for ; prog.nodesCounters[listInd].processed < listLen && uint(len(prog.nextNodeGroupKeys)) < replRem; prog.nodesCounters[listInd].processed++ {
			j := prog.nodesCounters[listInd].processed
			pk := nodeList[j].PublicKey()
			pks := string(pk)
			prog.nodeResultsMtx.RLock()
			nr, ok := prog.nodeResults[pks]
			prog.nodeResultsMtx.RUnlock()
			if ok {
				if nr.succeeded { // in some previous list
					prog.nodesCounters[listInd].stored++
					replRem--
				}
				continue
			}
			nr.desc.local = x.neoFSNet.IsLocalNodePublicKey(pk)
			nr.desc.info = nodeList[j]
			nr.desc.placementVector = listInd

			prog.nodeResultsMtx.Lock()
			prog.nodeResults[pks] = nr
			prog.nodeResultsMtx.Unlock()
			prog.nextNodeGroupKeys = append(prog.nextNodeGroupKeys, pks)
		}
		for j := range prog.nextNodeGroupKeys {
			pks := prog.nextNodeGroupKeys[j]
			prog.nodeResultsMtx.RLock()
			nr := prog.nodeResults[pks]
			prog.nodeResultsMtx.RUnlock()
			if nr.desc.local {
				prog.wg.Go(func() { repToNode(l, prog, pks, listInd, nr, f) })
				continue
			}
			prog.wg.Go(func() {
				repToNode(l, prog, pks, listInd, nr, f)
			})
		}
		prog.wg.Wait()
	}
}

func (x placementIterator) iterateNodesForObject(obj oid.ID, replCounts []uint, nodeLists [][]netmap.NodeInfo, broadcast bool, f func(nodeDesc) error) error {
	var l = x.log.With(zap.Stringer("oid", obj))

	prog := newRepProgress(nodeLists)
	var anyStored bool

	// TODO: processing node lists in ascending size can potentially reduce failure
	//  latency and volume of "unfinished" data to be garbage-collected. Also after
	//  the failure of any of the nodes the ability to comply with the policy
	//  requirements may be lost.
	for i := range replCounts {
		// Broadcast objects go to all nodes of a list at once; the policy
		// still sets how many must take them.
		maxReps := replCounts[i]
		if broadcast {
			maxReps = uint(len(nodeLists[i]))
		}
		stored, err := x.handleREPRule(l, prog, i, replCounts[i], maxReps, nodeLists[i], f)
		anyStored = anyStored || stored > 0
		if err != nil {
			return newCompletionError(err, anyStored)
		}
	}
	return nil
}
