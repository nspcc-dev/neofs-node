package putsvc

import (
	"bytes"
	"context"
	"crypto/elliptic"
	"errors"
	"fmt"
	"slices"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	clientcore "github.com/nspcc-dev/neofs-node/pkg/core/client"
	"github.com/nspcc-dev/neofs-node/pkg/services/meta"
	"github.com/nspcc-dev/neofs-node/pkg/services/object/internal"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	neofsecdsa "github.com/nspcc-dev/neofs-sdk-go/crypto/ecdsa"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"go.uber.org/zap"
)

type Streamer struct {
	*cfg

	ctx context.Context

	target   internal.Target
	pipeline *ecPipeline
	writeErr error // a failed chunk can leave the slicer in an incomplete state

	relay func(clientcore.MultiAddressClient) error

	maxPayloadSz uint64 // network config

	neoFSNet NeoFSNetwork
}

var errNotInit = errors.New("stream not initialized")

var errInitRecall = errors.New("init recall")

func (p *Streamer) Init(prm *PutInitPrm) error {
	// initialize destination target
	if err := p.initTarget(prm); err != nil {
		return fmt.Errorf("(%T) could not initialize object target: %w", p, err)
	}

	if err := p.target.WriteHeader(prm.hdr); err != nil {
		return fmt.Errorf("(%T) could not write header to target: %w", p, err)
	}
	return nil
}

// MaxObjectSize returns maximum payload size for the streaming session.
//
// Must be called after the successful Init.
func (p *Streamer) MaxObjectSize() uint64 {
	return p.maxPayloadSz
}

func (p *Streamer) initTarget(prm *PutInitPrm) error {
	// prevent re-calling
	if p.target != nil {
		return errInitRecall
	}

	// prepare needed put parameters
	if err := p.preparePrm(prm); err != nil {
		return fmt.Errorf("(%T) could not prepare put parameters: %w", p, err)
	}

	p.maxPayloadSz = p.maxSizeSrc.MaxObjectSize()
	if p.maxPayloadSz == 0 {
		return fmt.Errorf("(%T) could not obtain max object size parameter", p)
	}

	if prm.hdr.Signature() != nil || prm.ecPart.RuleIndex >= 0 {
		p.relay = prm.relay

		// prepare untrusted-Put object target
		p.target = &validatingTarget{
			l:            p.log,
			ctx:          p.ctx,
			nextTarget:   p.newDistrubutedWriter(prm),
			fmt:          p.fmtValidator,
			quotaLimiter: p.quotaLimiter,
			cachedCnr:    prm.cnr,
			isECPart:     prm.ecPart.RuleIndex >= 0,
			maxPayloadSz: p.maxPayloadSz,
		}

		return nil
	}

	sToken := prm.common.SessionToken()
	sTokenV2 := prm.common.SessionTokenV2()

	// prepare trusted-Put object target

	sessionKey, err := p.keyStorage.GetKey(nil)
	if err != nil {
		return fmt.Errorf("(%T) could not receive node key for V2 token: %w", p, err)
	}
	if sTokenV2 != nil {
		// For V2 tokens, the key is stored as the subjects
		if keyForSession, err := p.keyStorage.GetKeyBySubjects(sTokenV2.Subjects()); err == nil {
			sessionKey = keyForSession
		} else if p.nnsResolver != nil {
			nodeUser := user.NewFromECDSAPublicKey(sessionKey.PublicKey)
			ok, authErr := sTokenV2.AssertAuthority(nodeUser, p.nnsResolver)
			if authErr != nil {
				return fmt.Errorf("assert authority for session v2 token: %w", authErr)
			}
			if !ok {
				return fmt.Errorf("session v2 token authority assertion failed")
			}
			// node key is already in key
		} else {
			return fmt.Errorf("get key for session v2 token: %w", err)
		}
	} else if sToken != nil {
		authUser, err := sToken.AuthUser()
		if err != nil {
			return fmt.Errorf("could not get session auth user: %w", err)
		}
		sessionKey, err = p.keyStorage.GetKey(&authUser)
		if err != nil {
			return fmt.Errorf("(%T) could not receive session key: %w", p, err)
		}
	}

	signer := neofsecdsa.SignerRFC6979(*sessionKey)

	// In case session token is missing, the line above returns the default key.
	// If it isn't owner key, replication attempts will fail, thus this check.
	if sToken == nil && sTokenV2 == nil {
		ownerObj := prm.hdr.Owner()
		if ownerObj.IsZero() {
			return errors.New("missing object owner")
		}

		ownerSession := user.NewFromECDSAPublicKey(signer.PublicKey)

		if ownerObj != ownerSession {
			return fmt.Errorf("(%T) session token is missing but object owner id is different from the default key", p)
		}
	}

	sessionSigner := user.NewAutoIDSigner(*sessionKey)
	prm.sessionSigner = sessionSigner
	dTarget := p.newDistrubutedWriter(prm)
	var next internal.Target = dTarget
	var splitModifier splitObjectModifier
	if len(prm.ecRules) > 0 && prm.ecPart.RuleIndex < 0 {
		splitModifier = dTarget.modifyECParentObject
		// Only pipeline node-side splits under a single EC rule. Keep
		// initial placement and metadata submission in stream order.
		size := prm.hdr.PayloadSize()
		if (size == 0 || size > p.maxPayloadSz) && len(prm.ecRules) == 1 && dTarget.ecSplitOnlyObject &&
			!dTarget.localOnly && dTarget.initialPolicy == nil && dTarget.metainfoConsistencyAttr == "" {
			p.pipeline = &ecPipeline{
				distributedTarget: dTarget,
				spare:             p.newDistrubutedWriter(prm),
				budget:            p.childBudget,
			}
			next = p.pipeline
			splitModifier = p.pipeline.prepare
		}
	}
	p.target = &validatingTarget{
		l:                p.log,
		ctx:              p.ctx,
		fmt:              p.fmtValidator,
		unpreparedObject: true,
		quotaLimiter:     p.quotaLimiter,
		cachedCnr:        prm.cnr,
		isECPart:         prm.ecPart.RuleIndex >= 0,
		nextTarget: newSlicingTarget(
			p.ctx,
			p.maxPayloadSz,
			sessionSigner,
			sToken,
			sTokenV2,
			p.networkState.CurrentEpoch(),
			next,
			splitModifier,
		),
	}

	return nil
}

func (p *Streamer) preparePrm(prm *PutInitPrm) error {
	localNodeKey, err := p.keyStorage.GetKey(nil)
	if err != nil {
		return fmt.Errorf("get local node's private key: %w", err)
	}

	idCnr := prm.hdr.GetContainerID()
	if idCnr.IsZero() {
		return errors.New("missing container ID")
	}

	unpaidSinceEpoch, err := p.payments.UnpaidSince(idCnr)
	if err != nil {
		p.log.Warn("cannot check container payment status, allow object PUT",
			zap.Stringer("cID", idCnr),
			zap.Error(err))
	} else {
		if unpaidSinceEpoch >= 0 {
			return fmt.Errorf("container is unpaid since epoch %d", unpaidSinceEpoch)
		}
	}

	// get container to store the object
	prm.cnr, err = p.cnrSrc.Get(idCnr)
	if err != nil {
		return fmt.Errorf("(%T) could not get container by ID: %w", p, err)
	}

	prm.containerNodes, err = p.neoFSNet.GetContainerNodes(idCnr)
	if err != nil {
		return fmt.Errorf("select storage nodes for the container: %w", err)
	}
	cnrNodes := prm.containerNodes.Unsorted()
	ecRules := prm.containerNodes.ECRules()
	ecRulesN := len(ecRules)
	if typ := prm.hdr.Type(); ecRulesN > 0 && typ != object.TypeTombstone && typ != object.TypeLock && typ != object.TypeLink {
		ecPart, err := iec.GetPartInfo(*prm.hdr)
		if err != nil {
			return fmt.Errorf("get EC part info from object header: %w", err)
		}

		repRulesN := len(prm.containerNodes.PrimaryCounts())
		if ecPart.Index >= 0 {
			if ecPart.RuleIndex >= ecRulesN {
				return fmt.Errorf("invalid EC part info in object header: EC rule idx=%d with %d rules in total", ecPart.RuleIndex, ecRulesN)
			}
			if prm.hdr.Signature() != nil {
				return errors.New("signed EC part object")
			}
			prm.localNodeInContainer = localNodeInSet(p.neoFSNet, cnrNodes[repRulesN+ecPart.RuleIndex])
		} else {
			if repRulesN == 0 && prm.hdr.Signature() != nil {
				return errors.New("missing EC part info in signed object")
			}
			prm.localNodeInContainer = localNodeInSets(p.neoFSNet, cnrNodes)
		}

		prm.ecPart = ecPart
		prm.ecRules = ecRules
	} else {
		prm.localNodeInContainer = localNodeInSets(p.neoFSNet, cnrNodes)
		prm.ecPart.RuleIndex = -1
	}
	if !prm.localNodeInContainer && prm.common.LocalOnly() {
		return errors.New("local operation on the node not compliant with the container storage policy")
	}

	prm.localNodeSigner = (*neofsecdsa.Signer)(localNodeKey)
	prm.localSignerRFC6979 = (*neofsecdsa.SignerRFC6979)(localNodeKey)

	return nil
}

func (p *Streamer) newDistrubutedWriter(prm *PutInitPrm) *distributedTarget {
	var relay func(nodeDesc) error
	if p.relay != nil && !prm.localNodeInContainer {
		relay = func(node nodeDesc) error {
			c, err := p.clientConstructor.Get(p.ctx, node.info)
			if err != nil {
				return fmt.Errorf("could not create SDK client %s: %w", addressLogString(node.info), err)
			}

			return p.relay(c)
		}
	}

	metaAttr := metaAttribute(prm.cnr)

	policyRules := prm.cnr.PlacementPolicy().ECRules()
	minPartNums := make([]uint32, len(policyRules))
	for i := range policyRules {
		minPartNums[i] = policyRules[i].MinPartNum()
	}

	return &distributedTarget{
		opCtx:   p.ctx,
		fsState: p.networkState,
		metaSvc: p.metaSvc,
		placementIterator: placementIterator{
			log:      p.log,
			neoFSNet: p.neoFSNet,
		},
		localStorage:            p.localStore,
		keyStorage:              p.keyStorage,
		commonPrm:               prm.common,
		clientConstructor:       p.clientConstructor,
		relay:                   relay,
		fmt:                     p.fmtValidator,
		containerNodes:          prm.containerNodes,
		ecPart:                  prm.ecPart,
		ecRules:                 prm.ecRules,
		ecMinPartNums:           minPartNums,
		ecSplitOnlyObject:       prm.ecPart.RuleIndex < 0 && len(prm.containerNodes.PrimaryCounts()) == 0,
		localNodeInContainer:    prm.localNodeInContainer,
		localNodeSigner:         prm.localNodeSigner,
		sessionSigner:           prm.sessionSigner,
		cnrClient:               p.cnrClient,
		metainfoConsistencyAttr: metaAttr,
		metaCollection:          initMetaColletion(metaAttr, prm.localNodeInContainer, prm.containerNodes),
		metaSigner:              prm.localSignerRFC6979,
		localOnly:               prm.common.LocalOnly(),
		initialPolicy:           prm.cnr.PlacementPolicy().Initial(),
		postPlacementReplicator: p.postPlacementReplicator,
	}
}

func initMetaColletion(metaAttr string, localNodeInContainer bool, containerNodes ContainerNodes) *metaCollection {
	if metaAttr == "" {
		return nil
	}
	if !localNodeInContainer {
		// if node is not container's part, it will send objects using PUT,
		// not REPLICATE, it will be other nodes' responsibility to submit
		// meta information
		return nil
	}

	cnrNodes := cloneNodes(containerNodes.Unsorted())
	for _, vector := range cnrNodes {
		slices.SortFunc(vector, func(a, b netmap.NodeInfo) int {
			// comparing compressed public keys without decompression (in most
			// cases), taken from neo-go source code

			k1Raw := a.PublicKey()
			k2Raw := b.PublicKey()

			// Sort by ECPoint's (X, Y) components: compare X first, and then compare Y.
			cmpX := bytes.Compare(k1Raw[1:], k2Raw[1:])
			if cmpX != 0 {
				return cmpX
			}
			// The case when X components are the same is extremely rare, thus we perform
			// key deserialization only if needed. No error can occur.
			ka, _ := keys.NewPublicKeyFromBytes(k1Raw, elliptic.P256())
			kb, _ := keys.NewPublicKeyFromBytes(k2Raw, elliptic.P256())
			return ka.Y.Cmp(kb.Y)
		})
	}

	maxSignatures := make([]int, 0, len(containerNodes.PrimaryCounts())+len(containerNodes.ECRules()))
	for _, n := range containerNodes.PrimaryCounts() {
		maxSignatures = append(maxSignatures, int(n))
	}
	for _, rule := range containerNodes.ECRules() {
		maxSignatures = append(maxSignatures, int(rule.DataPartNum+rule.ParityPartNum))
	}

	return &metaCollection{
		sortedNodes:   cnrNodes,
		signatures:    make([][]meta.IndexedSignature, len(maxSignatures)),
		maxSignatures: maxSignatures,
	}
}

func cloneNodes(orig [][]netmap.NodeInfo) [][]netmap.NodeInfo {
	res := make([][]netmap.NodeInfo, len(orig))
	for i, vector := range orig {
		res[i] = slices.Clone(vector)
	}
	return res
}

func (p *Streamer) SendChunk(prm *PutChunkPrm) error {
	if p.target == nil {
		return errNotInit
	}

	if p.writeErr != nil {
		return p.writeErr
	}
	if _, err := p.target.Write(prm.chunk); err != nil {
		if prev := p.pipeline.wait(); prev != nil {
			err = prev
		}
		p.writeErr = fmt.Errorf("(%T) could not write payload chunk to target: %w", p, err)
		return p.writeErr
	}

	return nil
}

func (p *Streamer) Close() (oid.ID, error) {
	if p.target == nil {
		return oid.ID{}, errNotInit
	}

	if p.writeErr != nil {
		return oid.ID{}, p.writeErr
	}

	// The slicer writes the last child and the link in Close. Neither may
	// be published before all intermediate children have succeeded.
	if p.pipeline != nil {
		if err := p.pipeline.wait(); err != nil {
			p.writeErr = err
			return oid.ID{}, err
		}
		p.pipeline.spare = nil
	}
	id, err := p.target.Close()
	if err != nil && !errors.Is(err, apistatus.ErrIncomplete) {
		return oid.ID{}, fmt.Errorf("(%T) could not close object target: %w", p, err)
	}

	return id, err
}

func metaAttribute(cnr container.Container) string {
	return cnr.Attribute("__NEOFS__METAINFO_CONSISTENCY")
}
