package putsvc

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/klauspost/reedsolomon"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neofs-node/internal/chaintime"
	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	iobject "github.com/nspcc-dev/neofs-node/internal/object"
	isessions "github.com/nspcc-dev/neofs-node/internal/sessions"
	islices "github.com/nspcc-dev/neofs-node/internal/slices"
	"github.com/nspcc-dev/neofs-node/internal/testutil"
	clientcore "github.com/nspcc-dev/neofs-node/pkg/core/client"
	"github.com/nspcc-dev/neofs-node/pkg/services/object/common"
	objutil "github.com/nspcc-dev/neofs-node/pkg/services/object/util"
	svcutil "github.com/nspcc-dev/neofs-node/pkg/services/util"
	storage "github.com/nspcc-dev/neofs-node/pkg/util/state/session"
	"github.com/nspcc-dev/neofs-sdk-go/checksum"
	"github.com/nspcc-dev/neofs-sdk-go/client"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	containertest "github.com/nspcc-dev/neofs-sdk-go/container/test"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	neofscryptotest "github.com/nspcc-dev/neofs-sdk-go/crypto/test"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	netmaptest "github.com/nspcc-dev/neofs-sdk-go/netmap/test"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	oidtest "github.com/nspcc-dev/neofs-sdk-go/object/id/test"
	objecttest "github.com/nspcc-dev/neofs-sdk-go/object/test"
	protoobject "github.com/nspcc-dev/neofs-sdk-go/proto/object"
	protorefs "github.com/nspcc-dev/neofs-sdk-go/proto/refs"
	protostatus "github.com/nspcc-dev/neofs-sdk-go/proto/status"
	"github.com/nspcc-dev/neofs-sdk-go/reputation"
	"github.com/nspcc-dev/neofs-sdk-go/session"
	sessionv2 "github.com/nspcc-dev/neofs-sdk-go/session/v2"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/nspcc-dev/tzhash/tz"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

const (
	currentEpoch       = 123
	maxObjectSize      = 1000
	networkMagicNumber = 12345
)

type quotas struct {
	soft, hard uint64
}

func (q quotas) AvailableQuotasLeft(cID cid.ID, owner user.ID) (uint64, uint64, error) {
	return q.soft, q.hard, nil
}

type payments struct {
	m map[cid.ID]int64
}

func (p *payments) UnpaidSince(cID cid.ID) (unpaidFromEpoch int64, err error) {
	if p.m == nil {
		return -1, nil
	}

	e, ok := p.m[cID]
	if !ok {
		return -1, nil
	}

	return e, nil
}

type expirationTestStorage struct{ ObjectStorage }

func (expirationTestStorage) IsLocked(context.Context, oid.Address) (bool, error) {
	return false, nil
}

func TestService_ExpirationChainTime(t *testing.T) {
	cluster := newTestClusterForRepPolicy(t, 1, 1, 1)
	var clock chaintime.AtomicChainTimeProvider
	clock.Set(99000)
	svc := NewService(&cluster.nodeNetworks[0], nil, nil, nil,
		WithNetworkState(&cluster.nodeNetworks[0]),
		WithContainerSource(mockContainer(containertest.Container())),
		WithObjectStorage(expirationTestStorage{}),
		WithTimeSource(clock.Now),
	)
	owner := usertest.User()
	obj := newSignedRegularObject(t, owner, owner.ID)
	require.NoError(t, obj.SetExpirationTime(time.Unix(100, 0)))
	// Local wall-clock time is far ahead of this object. Only the supplied
	// chain clock determines whether the service accepts its expiration.
	for _, tc := range []struct {
		name    string
		ms      uint64
		expired bool
	}{
		{name: "before", ms: 99000},
		{name: "equal", ms: 100000},
		{name: "same second", ms: 100999},
		{name: "after", ms: 101000, expired: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock.Set(tc.ms)
			err := svc.fmtValidator.Validate(context.Background(), &obj, true, true)
			if tc.expired {
				require.ErrorContains(t, err, "expired")
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestService_VerifyObjectHeader_ECParentSize(t *testing.T) {
	rules := []netmap.ECRule{netmap.NewECRule(3, 1)}
	var policy netmap.PlacementPolicy
	policy.SetECRules(rules)
	cnr := containertest.Container()
	cnr.SetPlacementPolicy(policy)

	cluster := newTestClusterForRepPolicy(t, 1, 1, 1)
	svc := NewService(&cluster.nodeNetworks[0], nil, nil, nil,
		WithNetworkState(&cluster.nodeNetworks[0]),
		WithContainerSource(mockContainer(cnr)),
		WithMaxSizeSource(mockMaxSize(maxObjectSize)),
	)

	owner := usertest.User()
	parent := *object.New(cidtest.ID(), owner.ID)
	parent.SetPayloadSize(maxObjectSize + 1)
	part, err := iec.FormObjectForECPart(owner, parent, make([]byte, maxObjectSize/3+1), iec.PartInfo{})
	require.NoError(t, err)

	require.EqualError(t, svc.VerifyObjectHeader(context.Background(), part), fmt.Sprintf(
		"validate object format: invalid regular EC part object: parent payload len %d exceeds max object size %d",
		maxObjectSize+1, maxObjectSize))
}

func TestPayments(t *testing.T) {
	var (
		cluster  = newTestClusterForRepPolicy(t, 1, 1, 1)
		nodeKey  = neofscryptotest.ECDSAPrivateKey()
		cnr      = containertest.Container()
		rep      = netmap.ReplicaDescriptor{}
		p        = netmaptest.PlacementPolicy()
		cID      = cidtest.ID()
		owner    = usertest.User()
		payments = &payments{map[cid.ID]int64{cID: 123}}
	)

	rep.SetNumberOfObjects(1)
	p.SetReplicas([]netmap.ReplicaDescriptor{rep})
	cnr.SetPlacementPolicy(p)

	s := NewService(&cluster.nodeNetworks[0], nil,
		quotas{math.MaxUint64, math.MaxUint64},
		payments,
		WithLogger(zaptest.NewLogger(t)),
		WithKeyStorage(objutil.NewKeyStorage(&nodeKey, cluster.nodeSessions[0], &cluster.nodeNetworks[0])),
		WithObjectStorage(&cluster.nodeLocalStorages[0]),
		WithMaxSizeSource(mockMaxSize(maxObjectSize)),
		WithContainerSource(mockContainer(cnr)),
		WithNetworkState(&cluster.nodeNetworks[0]),
		WithClientConstructor(cluster.nodeServices),
		WithSplitChainVerifier(mockSplitVerifier{}),
		WithPostPlacementReplicator(mockPostPlacementReplicator{}),
	)

	t.Run("session v1", func(t *testing.T) {
		stream, err := s.Put(context.Background())
		require.NoError(t, err)

		var sessionToken session.Object
		sessionToken.SetID(uuid.New())
		sessionToken.SetExp(1)
		sessionToken.BindContainer(cID)
		sessionToken.SetAuthKey(cluster.nodeSessions[0].signer.Public())
		require.NoError(t, sessionToken.Sign(owner))

		commonPrm := objutil.CommonPrmFromRequest(2, common.RequestTokens{
			SessionV1: &sessionToken,
		})

		o := objecttest.Object()
		o.SetContainerID(cID)
		o.ResetRelations()
		o.SetType(object.TypeRegular)
		ip := new(PutInitPrm).
			WithObject(&o).
			WithCommonPrm(commonPrm)

		err = stream.Init(ip)
		require.ErrorContains(t, err, "container is unpaid")

		payments.m[cID] = -1

		require.NoError(t, stream.Init(ip))

		payments.m[cID] = 123 // reset for next test
	})

	t.Run("session v2", func(t *testing.T) {
		stream, err := s.Put(context.Background())
		require.NoError(t, err)

		sessionTokenV2 := newSessionTokenV2(t, cID, owner, cluster.nodeSessions, []sessionv2.Verb{sessionv2.VerbObjectPut})

		commonPrm := objutil.CommonPrmFromRequest(2, common.RequestTokens{
			Session: sessionTokenV2,
		})

		o := objecttest.Object()
		o.SetContainerID(cID)
		o.ResetRelations()
		o.SetType(object.TypeRegular)
		ip := new(PutInitPrm).
			WithObject(&o).
			WithCommonPrm(commonPrm)

		err = stream.Init(ip)
		require.ErrorContains(t, err, "container is unpaid")

		payments.m[cID] = -1

		require.NoError(t, stream.Init(ip))
	})
}

func TestQuotas(t *testing.T) {
	const hardLimit = 2
	var (
		nodeKey = neofscryptotest.ECDSAPrivateKey()
	)

	cluster := newTestClusterForRepPolicy(t, 1, 1, 1)

	cnr := containertest.Container()
	rep := netmap.ReplicaDescriptor{}
	rep.SetNumberOfObjects(1)
	p := netmaptest.PlacementPolicy()
	p.SetReplicas([]netmap.ReplicaDescriptor{rep})
	cnr.SetPlacementPolicy(p)

	s := NewService(&cluster.nodeNetworks[0], nil,
		quotas{hard: hardLimit},
		&payments{},
		WithLogger(zaptest.NewLogger(t)),
		WithKeyStorage(objutil.NewKeyStorage(&nodeKey, cluster.nodeSessions[0], &cluster.nodeNetworks[0])),
		WithObjectStorage(&cluster.nodeLocalStorages[0]),
		WithMaxSizeSource(mockMaxSize(maxObjectSize)),
		WithContainerSource(mockContainer(cnr)),
		WithNetworkState(&cluster.nodeNetworks[0]),
		WithClientConstructor(cluster.nodeServices),
		WithSplitChainVerifier(mockSplitVerifier{}),
		WithPostPlacementReplicator(mockPostPlacementReplicator{}),
	)

	cID := cidtest.ID()
	owner := usertest.User()

	var sessionToken session.Object
	sessionToken.SetID(uuid.New())
	sessionToken.SetExp(1)
	sessionToken.BindContainer(cID)
	sessionToken.SetAuthKey(cluster.nodeSessions[0].signer.Public())
	require.NoError(t, sessionToken.Sign(owner))

	commonPrm := objutil.CommonPrmFromRequest(2, common.RequestTokens{
		SessionV1: &sessionToken,
	})

	sessionTokenV2 := newSessionTokenV2(t, cID, owner, cluster.nodeSessions, []sessionv2.Verb{sessionv2.VerbObjectPut})

	commonPrmV2 := objutil.CommonPrmFromRequest(2, common.RequestTokens{
		Session: sessionTokenV2,
	})

	t.Run("known size before streaming", func(t *testing.T) {
		stream, err := s.Put(context.Background())
		require.NoError(t, err)

		o := objecttest.Object()
		o.SetPayloadSize(hardLimit + 1)
		o.SetContainerID(cID)
		o.SetOwner(owner.ID)
		o.ResetRelations()
		o.SetType(object.TypeRegular)

		ip := new(PutInitPrm).
			WithObject(&o).
			WithCommonPrm(commonPrm)

		err = stream.Init(ip)
		require.ErrorIs(t, err, apistatus.QuotaExceeded{})
	})

	t.Run("known size before streaming/sessionv2", func(t *testing.T) {
		stream, err := s.Put(context.Background())
		require.NoError(t, err)

		o := objecttest.Object()
		o.SetPayloadSize(hardLimit + 1)
		o.SetContainerID(cID)
		o.SetOwner(owner.ID)
		o.ResetRelations()
		o.SetType(object.TypeRegular)

		ip := new(PutInitPrm).
			WithObject(&o).
			WithCommonPrm(commonPrmV2)

		err = stream.Init(ip)
		require.ErrorIs(t, err, apistatus.QuotaExceeded{})
	})

	t.Run("payload exceeded", func(t *testing.T) {
		stream, err := s.Put(context.Background())
		require.NoError(t, err)

		o := objecttest.Object()
		o.SetPayloadSize(0) // unknown, so only quotas limit the stream
		o.SetContainerID(cID)
		o.SetOwner(owner.ID)
		o.ResetRelations()
		o.SetType(object.TypeRegular)

		ip := new(PutInitPrm).
			WithObject(&o).
			WithCommonPrm(commonPrm)
		err = stream.Init(ip)
		require.NoError(t, err)

		sendPrm := PutChunkPrm{make([]byte, hardLimit+1)}
		err = stream.SendChunk(&sendPrm)
		require.ErrorIs(t, err, apistatus.ErrQuotaExceeded)
	})

	t.Run("payload exceeded/sessionv2", func(t *testing.T) {
		stream, err := s.Put(context.Background())
		require.NoError(t, err)

		o := objecttest.Object()
		o.SetPayloadSize(0) // unknown, so only quotas limit the stream
		o.SetContainerID(cID)
		o.SetOwner(owner.ID)
		o.ResetRelations()
		o.SetType(object.TypeRegular)

		ip := new(PutInitPrm).
			WithObject(&o).
			WithCommonPrm(commonPrmV2)
		err = stream.Init(ip)
		require.NoError(t, err)

		sendPrm := PutChunkPrm{make([]byte, hardLimit+1)}
		err = stream.SendChunk(&sendPrm)
		require.ErrorIs(t, err, apistatus.ErrQuotaExceeded)
	})
}

func Test_Slicing_REP3(t *testing.T) {
	const repNodes = 3
	const cnrReserveNodes = 2
	const outCnrNodes = 2

	cluster := newTestClusterForRepPolicy(t, repNodes, cnrReserveNodes, outCnrNodes)

	for _, tc := range []struct {
		name string
		ln   uint64
	}{
		{name: "no payload", ln: 0},
		{name: "1B", ln: 1},
		{name: "limit-1B", ln: maxObjectSize - 1},
		{name: "exactly limit", ln: maxObjectSize},
		{name: "limit+1b", ln: maxObjectSize + 1},
		{name: "limitX2", ln: maxObjectSize * 2},
		{name: "limitX4-1", ln: maxObjectSize + 4 - 1},
		{name: "limitX5", ln: maxObjectSize * 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testSlicingREP3(t, cluster, tc.ln, repNodes, cnrReserveNodes, outCnrNodes, false)
			t.Run("sessionv2", func(t *testing.T) {
				testSlicingREP3(t, cluster, tc.ln, repNodes, cnrReserveNodes, outCnrNodes, true)
			})
		})
	}

	t.Run("tombstone", func(t *testing.T) {
		testTombstoneSlicing(t, cluster, repNodes+cnrReserveNodes, outCnrNodes, false)
		t.Run("sessionv2", func(t *testing.T) {
			testTombstoneSlicing(t, cluster, repNodes+cnrReserveNodes, outCnrNodes, true)
		})
	})

	t.Run("lock", func(t *testing.T) {
		testLockSlicing(t, cluster, repNodes+cnrReserveNodes, outCnrNodes, false)
		t.Run("sessionv2", func(t *testing.T) {
			testLockSlicing(t, cluster, repNodes+cnrReserveNodes, outCnrNodes, true)
		})
	})

	t.Run("link", func(t *testing.T) {
		testLinkSlicing(t, cluster, repNodes+cnrReserveNodes, outCnrNodes, false)
		t.Run("sessionv2", func(t *testing.T) {
			testLinkSlicing(t, cluster, repNodes+cnrReserveNodes, outCnrNodes, true)
		})
	})
}

func Test_Slicing_ChildFailure(t *testing.T) {
	cluster := newTestClusterForRepPolicy(t, 1, 0, 0)
	errStore := errors.New("cannot store child")
	cluster.nodeLocalStorages[0].err = errStore

	owner := usertest.User()
	obj := object.New(cidtest.ID(), owner.UserID())
	token := newSessionTokenV2(t, obj.GetContainerID(), owner, cluster.nodeSessions, []sessionv2.Verb{sessionv2.VerbObjectPut})
	commonPrm := objutil.CommonPrmFromRequest(2, common.RequestTokens{Session: token})
	stream, err := cluster.nodeServices[0].svc.Put(t.Context())
	require.NoError(t, err)
	require.NoError(t, stream.Init(new(PutInitPrm).WithObject(obj).WithCommonPrm(commonPrm)))

	// Crossing the size limit stores the first child during SendChunk.
	err = stream.SendChunk(new(PutChunkPrm).WithChunk(make([]byte, maxObjectSize+1)))
	require.ErrorIs(t, err, errStore)
	require.ErrorIs(t, stream.SendChunk(new(PutChunkPrm).WithChunk([]byte{1})), err)
	id, closeErr := stream.Close()
	require.ErrorIs(t, closeErr, err)
	require.Zero(t, id)
}

func Test_Slicing_EC(t *testing.T) {
	rules := []iec.Rule{
		{DataPartNum: 2, ParityPartNum: 2},
		{DataPartNum: 3, ParityPartNum: 1},
		{DataPartNum: 6, ParityPartNum: 3},
		{DataPartNum: 12, ParityPartNum: 4},
	}

	maxRule := slices.MaxFunc(rules, func(a, b iec.Rule) int {
		return cmp.Compare(a.DataPartNum+a.ParityPartNum, b.DataPartNum+b.ParityPartNum)
	})

	maxTotalParts := int(maxRule.DataPartNum + maxRule.ParityPartNum)
	const cnrReserveNodes = 2
	const outCnrNodes = 2

	var cnr container.Container
	var policy netmap.PlacementPolicy
	ecRules := make([]netmap.ECRule, len(rules))
	for i := range rules {
		ecRules[i].SetDataPartNum(uint32(rules[i].DataPartNum))
		ecRules[i].SetParityPartNum(uint32(rules[i].ParityPartNum))
	}
	policy.SetECRules(ecRules)
	cnr.SetPlacementPolicy(policy)

	cluster := newTestClusterForRepPolicyWithContainer(t, uint(maxTotalParts), cnrReserveNodes, outCnrNodes, cnr)
	for i := range cluster.nodeNetworks {
		// TODO: add alternative to newTestClusterForRepPolicy for EC instead
		cluster.nodeNetworks[i].cnrNodes.repCounts = nil
		for range len(rules) - 1 {
			cluster.nodeNetworks[i].cnrNodes.unsorted = append(cluster.nodeNetworks[i].cnrNodes.unsorted, cluster.nodeNetworks[i].cnrNodes.unsorted[0])
			cluster.nodeNetworks[i].cnrNodes.sorted = append(cluster.nodeNetworks[i].cnrNodes.sorted, cluster.nodeNetworks[i].cnrNodes.sorted[0])
		}
		cluster.nodeNetworks[i].cnrNodes.ecRules = rules
	}

	for _, tc := range []struct {
		name string
		ln   uint64
		skip string
	}{
		{name: "no payload", ln: 0},
		{name: "1B", ln: 1},
		{name: "limit-1B", ln: maxObjectSize - 1},
		{name: "exactly limit", ln: maxObjectSize},
		{name: "limit+1b", ln: maxObjectSize + 1, skip: "https://github.com/nspcc-dev/neofs-node/issues/3500"},
		{name: "limitX2", ln: maxObjectSize * 2, skip: "https://github.com/nspcc-dev/neofs-node/issues/3500"},
		{name: "limitX4-1", ln: maxObjectSize + 4 - 1, skip: "https://github.com/nspcc-dev/neofs-node/issues/3500"},
		{name: "limitX5", ln: maxObjectSize * 5, skip: "https://github.com/nspcc-dev/neofs-node/issues/3500"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.skip != "" {
				t.Skip(tc.skip)
			}
			testSlicingECRules(t, cluster, tc.ln, rules, maxTotalParts, cnrReserveNodes, outCnrNodes, false)
			t.Run("sessionv2", func(t *testing.T) {
				testSlicingECRules(t, cluster, tc.ln, rules, maxTotalParts, cnrReserveNodes, outCnrNodes, true)
			})
		})
	}

	t.Run("tombstone", func(t *testing.T) {
		testTombstoneSlicing(t, cluster, maxTotalParts+cnrReserveNodes, outCnrNodes, false)
		t.Run("sessionv2", func(t *testing.T) {
			testTombstoneSlicing(t, cluster, maxTotalParts+cnrReserveNodes, outCnrNodes, true)
		})
	})

	t.Run("lock", func(t *testing.T) {
		testLockSlicing(t, cluster, maxTotalParts+cnrReserveNodes, outCnrNodes, false)
		t.Run("sessionv2", func(t *testing.T) {
			testLockSlicing(t, cluster, maxTotalParts+cnrReserveNodes, outCnrNodes, true)
		})
	})

	t.Run("link", func(t *testing.T) {
		testLinkSlicing(t, cluster, maxTotalParts+cnrReserveNodes, outCnrNodes, false)
		t.Run("sessionv2", func(t *testing.T) {
			testLinkSlicing(t, cluster, maxTotalParts+cnrReserveNodes, outCnrNodes, true)
		})
	})

	t.Run("minimum EC parts", func(t *testing.T) {
		const dataParts, parityParts = 12, 4
		for _, tc := range []struct {
			name      string
			minParts  uint32
			available int
			success   bool
			localOnly bool
		}{
			{name: "all parts", minParts: 14, available: 16, success: true},
			{name: "above minimum", minParts: 14, available: 15, success: true},
			{name: "at minimum", minParts: 14, available: 14, success: true},
			{name: "below minimum", minParts: 14, available: 13},
			{name: "data parts only", minParts: 14, available: 12},
			{name: "minimum equals data parts", minParts: 12, available: 12, success: true},
			{name: "below data parts", minParts: 14, available: 11},
			{name: "no parts", minParts: 14},
			{name: "default requires all parts", available: 15},
			{name: "local PUT with minimum", minParts: 14, available: 1, success: true, localOnly: true},
			{name: "local PUT with default", available: 1, success: true, localOnly: true},
			{name: "local PUT storage failure", minParts: 14, localOnly: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rule := iec.Rule{DataPartNum: dataParts, ParityPartNum: parityParts}
				policyRule := netmap.NewECRule(dataParts, parityParts)
				policyRule.SetMinPartNum(tc.minParts)
				var policy netmap.PlacementPolicy
				policy.SetECRules([]netmap.ECRule{policyRule})
				var cnr container.Container
				cnr.SetPlacementPolicy(policy)
				cluster := newTestClusterForRepPolicyWithContainer(t, dataParts+parityParts, 0, 0, cnr)
				for i := range cluster.nodeNetworks {
					cluster.nodeNetworks[i].cnrNodes.repCounts = nil
					cluster.nodeNetworks[i].cnrNodes.ecRules = []iec.Rule{rule}
					if i >= tc.available {
						cluster.nodeLocalStorages[i].err = errors.New("cannot store object")
					}
				}

				owner := usertest.User()
				var obj object.Object
				obj.SetContainerID(cidtest.ID())
				obj.SetOwner(owner.UserID())
				obj.SetPayload(testutil.RandByteSlice(maxObjectSize - 1))
				token := newSessionTokenV2(t, cidtest.ID(), owner, nil, []sessionv2.Verb{sessionv2.VerbObjectPut})
				pk := cluster.nodeSessions[0].signer.ECDSAPrivateKey.PublicKey
				require.NoError(t, token.SetSubjects([]sessionv2.Target{sessionv2.NewTargetUser(user.NewFromECDSAPublicKey(pk))}))
				require.NoError(t, token.Sign(owner))

				ttl := uint32(2)
				if tc.localOnly {
					ttl = 1
				}
				err := putObjectWithSessionTTL(cluster.nodeServices[0], obj, nil, token, ttl)
				if tc.success {
					require.NoError(t, err)
				} else if !tc.localOnly && tc.available >= dataParts {
					require.ErrorIs(t, err, apistatus.ErrIncomplete)
				} else {
					require.Error(t, err)
					require.NotErrorIs(t, err, apistatus.ErrIncomplete)
				}
				var stored int
				for i := range cluster.nodeLocalStorages {
					if tc.localOnly && tc.success && i == 0 {
						require.Len(t, cluster.nodeLocalStorages[i].objs, dataParts+parityParts)
					} else {
						require.LessOrEqual(t, len(cluster.nodeLocalStorages[i].objs), 1)
					}
					stored += len(cluster.nodeLocalStorages[i].objs)
				}
				if tc.localOnly && tc.success {
					require.Equal(t, dataParts+parityParts, stored)
				} else if !tc.localOnly && tc.available < dataParts {
					require.LessOrEqual(t, stored, tc.available)
				} else {
					require.Equal(t, tc.available, stored)
				}
			})
		}
	})

	t.Run("same EC scheme with different minimums", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			available int
			success   bool
		}{
			{name: "both thresholds met", available: 3, success: true},
			{name: "second threshold not met", available: 2},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rules := []iec.Rule{{DataPartNum: 2, ParityPartNum: 2}, {DataPartNum: 2, ParityPartNum: 2}}
				policyRules := []netmap.ECRule{netmap.NewECRule(2, 2), netmap.NewECRule(2, 2)}
				policyRules[0].SetMinPartNum(2)
				policyRules[1].SetMinPartNum(3)
				var policy netmap.PlacementPolicy
				policy.SetECRules(policyRules)
				var cnr container.Container
				cnr.SetPlacementPolicy(policy)
				env := newPlacementTestEnv(t, cnr, nil, rules, false, true)
				var nodeIdx int
				for i := range env.nodeLists {
					available := 2
					if i == 1 {
						available = tc.available
					}
					for j := range env.nodeLists[i] {
						if j >= available {
							env.cluster.nodeLocalStorages[nodeIdx].err = errors.New("cannot store object")
						}
						nodeIdx++
					}
				}
				owner := usertest.User()
				obj := newSessionRegularObject(owner.UserID())
				token := newSessionTokenV2ForNode(t, env.cluster, env.nodeLists, -1, owner)
				err := putObjectWithSession(env.cluster.nodeServices[0], obj, nil, token)
				if tc.success {
					require.NoError(t, err)
				} else {
					require.Error(t, err)
				}
			})
		}
	})

	t.Run("no EC parts on the same node", func(t *testing.T) {
		const (
			dataPartNum     = 12
			parityPartNum   = 4
			cnrReserveNodes = 2
			outCnrNodes     = 2

			nodesToPutThrough = 0
		)

		rules := []iec.Rule{{DataPartNum: dataPartNum, ParityPartNum: parityPartNum}}

		var (
			cnr     container.Container
			policy  netmap.PlacementPolicy
			ecRules = make([]netmap.ECRule, len(rules))
			owner   = usertest.User()
		)
		for i := range rules {
			ecRules[i].SetDataPartNum(uint32(rules[i].DataPartNum))
			ecRules[i].SetParityPartNum(uint32(rules[i].ParityPartNum))
		}
		policy.SetECRules(ecRules)
		cnr.SetPlacementPolicy(policy)

		cluster := newTestClusterForRepPolicyWithContainer(t, dataPartNum+parityPartNum, cnrReserveNodes, outCnrNodes, cnr)

		// REP cluster to EC cluster magic
		for i := range cluster.nodeNetworks {
			cluster.nodeNetworks[i].cnrNodes.repCounts = nil
			for range len(rules) - 1 {
				cluster.nodeNetworks[i].cnrNodes.unsorted = append(cluster.nodeNetworks[i].cnrNodes.unsorted, cluster.nodeNetworks[i].cnrNodes.unsorted[0])
				cluster.nodeNetworks[i].cnrNodes.sorted = append(cluster.nodeNetworks[i].cnrNodes.sorted, cluster.nodeNetworks[i].cnrNodes.sorted[0])
			}
			cluster.nodeNetworks[i].cnrNodes.ecRules = rules
		}

		var srcObj object.Object
		srcObj.SetContainerID(cidtest.ID())
		srcObj.SetOwner(owner.UserID())
		srcObj.SetAttributes(object.NewAttribute("attr1", "val1"))
		srcObj.SetPayload(testutil.RandByteSlice(maxObjectSize - 1))

		sessionTokenV2 := newSessionTokenV2(t, cidtest.ID(), owner, nil, []sessionv2.Verb{sessionv2.VerbObjectPut})

		pk := cluster.nodeSessions[nodesToPutThrough].signer.ECDSAPrivateKey.PublicKey
		require.NoError(t, sessionTokenV2.SetSubjects([]sessionv2.Target{sessionv2.NewTargetUser(user.NewFromECDSAPublicKey(pk))}))
		require.NoError(t, sessionTokenV2.Sign(owner))

		t.Run("only data part number of nodes available", func(t *testing.T) {
			// break any node that is further than dataPartNum+1 index
			for i := range cluster.nodeLocalStorages {
				if i < dataPartNum+1 {
					continue
				}
				cluster.nodeLocalStorages[i].err = errors.New("cannot store object")
			}

			err := putObjectWithSession(cluster.nodeServices[nodesToPutThrough], srcObj, nil, sessionTokenV2)
			require.ErrorContains(t, err, fmt.Sprintf("incomplete object PUT by placement: only %d EC parts were put successfully for %d/%d EC rule", dataPartNum+1, dataPartNum, parityPartNum))
		})

		t.Run("less than data part number of nodes available", func(t *testing.T) {
			// break any node that is further than dataPartNum/2 index
			for i := range cluster.nodeLocalStorages {
				if i < dataPartNum/2 {
					continue
				}
				cluster.nodeLocalStorages[i].err = errors.New("cannot store object")
			}

			err := putObjectWithSession(cluster.nodeServices[nodesToPutThrough], srcObj, nil, sessionTokenV2)
			require.ErrorContains(t, err, "not enough nodes for EC parts")
		})
	})
}

func testSlicingREP3(t *testing.T, cluster *testCluster, ln uint64, repNodes, cnrReserveNodes, outCnrNodes int, isSessionTokenV2 bool) {
	owner := usertest.User()

	var srcObj object.Object
	srcObj.SetContainerID(cidtest.ID())
	srcObj.SetOwner(owner.UserID())
	srcObj.SetAttributes(
		object.NewAttribute("attr1", "val1"),
		object.NewAttribute("attr2", "val2"),
	)
	srcObj.SetPayload(testutil.RandByteSlice(ln))

	var (
		sessionToken   *session.Object
		sessionTokenV2 *sessionv2.Token
	)
	if isSessionTokenV2 {
		sessionTokenV2 = newSessionTokenV2(t, cidtest.ID(), owner, cluster.nodeSessions, []sessionv2.Verb{sessionv2.VerbObjectPut})
	} else {
		sessionToken = &session.Object{}
		sessionToken.SetID(uuid.New())
		sessionToken.SetExp(1)
		sessionToken.BindContainer(cidtest.ID())
	}

	testThroughNode := func(t *testing.T, idx int) {
		if isSessionTokenV2 {
			storeObjectWithSession(t, cluster.nodeServices[idx], srcObj, nil, sessionTokenV2)
		} else {
			sessionToken.SetAuthKey(cluster.nodeSessions[idx].signer.Public())
			require.NoError(t, sessionToken.Sign(owner))

			storeObjectWithSession(t, cluster.nodeServices[idx], srcObj, sessionToken, nil)
		}

		nodeObjLists := cluster.allStoredObjects()

		var restoredObj object.Object
		if ln > maxObjectSize {
			restoredObj = assertSplitChain(t, maxObjectSize, ln, sessionToken, sessionTokenV2, nodeObjLists[0])

			for i := 1; i < repNodes; i++ {
				require.Equal(t, nodeObjLists[0], nodeObjLists[i], i)
			}
			linkerOnly := []object.Object{nodeObjLists[0][len(nodeObjLists[0])-1]}
			for i := repNodes; i < repNodes+cnrReserveNodes; i++ {
				require.Equal(t, linkerOnly, nodeObjLists[i], i)
			}
			for i := repNodes + cnrReserveNodes; i < len(nodeObjLists); i++ {
				require.Empty(t, nodeObjLists[i], i)
			}
		} else {
			require.Len(t, nodeObjLists[0], 1)
			restoredObj = nodeObjLists[0][0]

			for i := 1; i < repNodes; i++ {
				require.Len(t, nodeObjLists[i], 1, i)

				obj := nodeObjLists[i][0]
				// require.Equal(t, restoredObj, obj) can fail for empty payload because []byte{} != []byte(nil)
				require.Equal(t, restoredObj.CutPayload(), obj.CutPayload())
				require.True(t, bytes.Equal(restoredObj.Payload(), obj.Payload()))
			}
			for i := repNodes; i < len(nodeObjLists); i++ {
				require.Empty(t, nodeObjLists[i], i)
			}
		}

		assertObjectIntegrity(t, restoredObj, false)
		require.True(t, bytes.Equal(srcObj.Payload(), restoredObj.Payload()))
		require.Equal(t, srcObj.GetContainerID(), restoredObj.GetContainerID())
		if isSessionTokenV2 {
			require.Equal(t, sessionTokenV2, restoredObj.SessionTokenV2())
			require.Equal(t, sessionTokenV2.Issuer(), restoredObj.Owner())
		} else {
			require.Equal(t, sessionToken, restoredObj.SessionToken())
			require.Equal(t, sessionToken.Issuer(), restoredObj.Owner())
		}
		require.EqualValues(t, currentEpoch, restoredObj.CreationEpoch())
		require.Equal(t, object.TypeRegular, restoredObj.Type())
		require.Equal(t, srcObj.Attributes(), restoredObj.Attributes())
		require.False(t, restoredObj.HasParent())

		cluster.resetAllStoredObjects()
	}

	for i := range repNodes + cnrReserveNodes + outCnrNodes {
		testThroughNode(t, i)
	}
}

func attachECHashes(t *testing.T, parentObject *object.Object, rules []iec.Rule) {
	var hashes []string
	payload := parentObject.Payload()
	payload = slices.Clip(payload)
	for _, rule := range rules {
		_, sums, err := iec.Encode(rule, payload)
		require.NoError(t, err)
		for _, sum := range sums {
			hashes = append(hashes, hex.EncodeToString(sum[:]))
		}
	}

	attrs := parentObject.Attributes()
	attrs = append(attrs, object.NewAttribute(object.AttributeECPartHashes, strings.Join(hashes, ",")))
	parentObject.SetAttributes(attrs...)
}

func testSlicingECRules(t *testing.T, cluster *testCluster, ln uint64, rules []iec.Rule, maxTotalParts, cnrReserveNodes, outCnrNodes int, isSessionV2 bool) {
	owner := usertest.User()
	var srcObj object.Object
	srcObj.SetContainerID(cidtest.ID())
	srcObj.SetOwner(owner.UserID())
	srcObj.SetAttributes(
		object.NewAttribute("attr1", "val1"),
		object.NewAttribute("attr2", "val2"),
	)

	var (
		sessionTokenV2 *sessionv2.Token
		sessionToken   *session.Object
	)

	if isSessionV2 {
		sessionTokenV2 = newSessionTokenV2(t, cidtest.ID(), owner, nil, []sessionv2.Verb{sessionv2.VerbObjectPut})
	} else {
		sessionToken = &session.Object{}
		sessionToken.SetID(uuid.New())
		sessionToken.SetExp(1)
		sessionToken.BindContainer(cidtest.ID())
		srcObj.SetPayload(testutil.RandByteSlice(ln))
	}

	var expectedECParent object.Object
	srcObj.CopyTo(&expectedECParent)
	attachECHashes(t, &expectedECParent, rules)

	testThroughNode := func(t *testing.T, idx int) {
		if isSessionV2 {
			pk := cluster.nodeSessions[idx].signer.ECDSAPrivateKey.PublicKey
			require.NoError(t, sessionTokenV2.SetSubjects([]sessionv2.Target{sessionv2.NewTargetUser(user.NewFromECDSAPublicKey(pk))}))

			require.NoError(t, sessionTokenV2.Sign(owner))
			storeObjectWithSession(t, cluster.nodeServices[idx], srcObj, nil, sessionTokenV2)
		} else {
			sessionToken.SetAuthKey(cluster.nodeSessions[idx].signer.Public())
			require.NoError(t, sessionToken.Sign(owner))

			storeObjectWithSession(t, cluster.nodeServices[idx], srcObj, sessionToken, nil)
		}

		nodeObjLists := cluster.allStoredObjects()

		var restoredObj object.Object
		if ln > maxObjectSize {
			restoredObj = checkAndCutSplitECObject(t, ln, sessionToken, sessionTokenV2, rules, nodeObjLists)
		} else {
			restoredObj = checkAndCutUnsplitECObject(t, rules, nodeObjLists)
		}

		require.Zero(t, islices.TwoDimSliceElementCount(nodeObjLists))

		assertObjectIntegrity(t, restoredObj, true)
		require.Equal(t, expectedECParent.GetContainerID(), restoredObj.GetContainerID())
		if isSessionV2 {
			require.Equal(t, sessionTokenV2, restoredObj.SessionTokenV2())
			require.Equal(t, sessionTokenV2.Issuer(), restoredObj.Owner())
		} else {
			require.Equal(t, sessionToken, restoredObj.SessionToken())
			require.Equal(t, sessionToken.Issuer(), restoredObj.Owner())
		}
		require.EqualValues(t, currentEpoch, restoredObj.CreationEpoch())
		require.Equal(t, object.TypeRegular, restoredObj.Type())
		require.Equal(t, expectedECParent.Attributes(), restoredObj.Attributes())
		require.False(t, restoredObj.HasParent())
		require.True(t, bytes.Equal(expectedECParent.Payload(), restoredObj.Payload()))

		cluster.resetAllStoredObjects()
	}

	for i := range maxTotalParts + cnrReserveNodes + outCnrNodes {
		testThroughNode(t, i)
	}
}

func testTombstoneSlicing(t *testing.T, cluster *testCluster, cnrNodeNum, outCnrNodeNum int, isSessionV2 bool) {
	testSysObjectSlicing(t, cluster, cnrNodeNum, outCnrNodeNum, object.TypeTombstone, (*object.Object).AssociateDeleted, isSessionV2)
}

func testLockSlicing(t *testing.T, cluster *testCluster, cnrNodeNum, outCnrNodeNum int, isSessionV2 bool) {
	testSysObjectSlicing(t, cluster, cnrNodeNum, outCnrNodeNum, object.TypeLock, (*object.Object).AssociateLocked, isSessionV2)
}

func testLinkSlicing(t *testing.T, cluster *testCluster, cnrNodeNum, outCnrNodeNum int, isSessionV2 bool) {
	owner := usertest.User()

	var verCur = version.Current()

	// LINK objects are members of a V2 split chain and must reference a signed
	// parent object with a proper ID.
	var parentObj object.Object
	parentObj.SetVersion(&verCur)
	parentObj.SetContainerID(cidtest.ID())
	parentObj.SetOwner(owner.UserID())
	parentID, err := parentObj.CalculateID()
	require.NoError(t, err)
	parentObj.SetID(parentID)
	require.NoError(t, parentObj.Sign(owner))

	var srcObj object.Object
	srcObj.SetVersion(&verCur)
	srcObj.SetContainerID(parentObj.GetContainerID())
	srcObj.SetOwner(owner.UserID())
	srcObj.SetAttributes(
		object.NewAttribute(object.AttributeExpirationEpoch, "123"), //nolint:staticcheck
	)

	// Set up a LINK object referencing a few child objects.
	children := make([]object.MeasuredObject, 3)
	for i := range children {
		children[i].SetObjectID(oidtest.ID())
		children[i].SetObjectSize(uint32(maxObjectSize * (i + 1)))
	}
	var link object.Link
	link.SetObjects(children)
	srcObj.WriteLink(link)
	srcObj.SetFirstID(children[0].ObjectID())
	srcObj.SetParent(&parentObj)

	var (
		sessionToken   *session.Object
		sessionTokenV2 *sessionv2.Token
	)
	if isSessionV2 {
		sessionTokenV2 = newSessionTokenV2(t, cidtest.ID(), owner, nil, []sessionv2.Verb{sessionv2.VerbObjectPut})
	} else {
		sessionToken = &session.Object{}
		sessionToken.SetID(uuid.New())
		sessionToken.SetExp(1)
		sessionToken.BindContainer(cidtest.ID())
	}

	testThroughNode := func(t *testing.T, idx int) {
		if isSessionV2 {
			pk := cluster.nodeSessions[idx].signer.ECDSAPrivateKey.PublicKey
			require.NoError(t, sessionTokenV2.SetSubjects([]sessionv2.Target{sessionv2.NewTargetUser(user.NewFromECDSAPublicKey(pk))}))

			require.NoError(t, sessionTokenV2.Sign(owner))

			storeObjectWithSession(t, cluster.nodeServices[idx], srcObj, nil, sessionTokenV2)
		} else {
			sessionToken.SetAuthKey(cluster.nodeSessions[idx].signer.Public())
			require.NoError(t, sessionToken.Sign(owner))

			storeObjectWithSession(t, cluster.nodeServices[idx], srcObj, sessionToken, nil)
		}

		nodeObjLists := cluster.allStoredObjects()

		var restoredObj object.Object
		for i := range cnrNodeNum { // link objects are broadcast
			require.Len(t, nodeObjLists[i], 1)

			obj := nodeObjLists[i][0]

			if i == 0 {
				restoredObj = obj
			} else {
				require.Equal(t, restoredObj.Marshal(), obj.Marshal())
			}
		}

		require.Zero(t, islices.TwoDimSliceElementCount(nodeObjLists[cnrNodeNum:]))

		assertObjectIntegrity(t, restoredObj, false)
		require.NotEmpty(t, restoredObj.Payload())
		require.Equal(t, srcObj.GetContainerID(), restoredObj.GetContainerID())
		if isSessionV2 {
			require.Equal(t, sessionTokenV2, restoredObj.SessionTokenV2())
			require.Equal(t, sessionTokenV2.Issuer(), restoredObj.Owner())
		} else {
			require.Equal(t, sessionToken, restoredObj.SessionToken())
			require.Equal(t, sessionToken.Issuer(), restoredObj.Owner())
		}
		require.EqualValues(t, currentEpoch, restoredObj.CreationEpoch())
		require.Equal(t, object.TypeLink, restoredObj.Type())
		require.Equal(t, srcObj.Attributes(), restoredObj.Attributes())
		require.True(t, restoredObj.HasParent())

		var gotLink object.Link
		require.NoError(t, restoredObj.ReadLink(&gotLink))
		require.Equal(t, children, gotLink.Objects())

		cluster.resetAllStoredObjects()
	}

	for i := range cnrNodeNum + outCnrNodeNum {
		testThroughNode(t, i)
	}

	t.Run("all nodes failed", func(t *testing.T) {
		for i := range cnrNodeNum {
			cluster.nodeLocalStorages[i].err = errors.New("some error")
		}

		for i := range cnrNodeNum {
			var err error
			if isSessionV2 {
				pk := cluster.nodeSessions[i].signer.ECDSAPrivateKey.PublicKey
				require.NoError(t, sessionTokenV2.SetSubjects([]sessionv2.Target{sessionv2.NewTargetUser(user.NewFromECDSAPublicKey(pk))}))

				require.NoError(t, sessionTokenV2.Sign(owner))
				err = putObjectWithSession(cluster.nodeServices[i], srcObj, nil, sessionTokenV2)
			} else {
				sessionToken.SetAuthKey(cluster.nodeSessions[i].signer.Public())
				require.NoError(t, sessionToken.Sign(owner))

				err = putObjectWithSession(cluster.nodeServices[i], srcObj, sessionToken, nil)
			}
			require.ErrorContains(t, err, "incomplete object PUT by placement: number of replicas cannot be met for list #0")
			require.ErrorContains(t, err, "some error")
			require.NotErrorIs(t, err, apistatus.ErrIncomplete)
		}

		for i := range cnrNodeNum {
			cluster.nodeLocalStorages[i].err = nil
		}
	})
}

func testSysObjectSlicing(t *testing.T, cluster *testCluster, cnrNodeNum, outCnrNodeNum int, typ object.Type, associate func(*object.Object, oid.ID), isSessionV2 bool) {
	target := oidtest.ID()
	owner := usertest.User()

	var verCur = version.Current()
	var srcObj object.Object
	srcObj.SetVersion(&verCur)
	srcObj.SetContainerID(cidtest.ID())
	srcObj.SetOwner(owner.UserID())
	srcObj.SetAttributes(
		object.NewAttribute(object.AttributeExpirationEpoch, "123"), //nolint:staticcheck
	)
	associate(&srcObj, target)

	var (
		sessionToken   *session.Object
		sessionTokenV2 *sessionv2.Token
	)
	if isSessionV2 {
		sessionTokenV2 = newSessionTokenV2(t, cidtest.ID(), owner, nil, []sessionv2.Verb{sessionv2.VerbObjectPut})
	} else {
		sessionToken = &session.Object{}
		sessionToken.SetID(uuid.New())
		sessionToken.SetExp(1)
		sessionToken.BindContainer(cidtest.ID())
	}

	testThroughNode := func(t *testing.T, idx int) {
		if isSessionV2 {
			pk := cluster.nodeSessions[idx].signer.ECDSAPrivateKey.PublicKey
			require.NoError(t, sessionTokenV2.SetSubjects([]sessionv2.Target{sessionv2.NewTargetUser(user.NewFromECDSAPublicKey(pk))}))

			require.NoError(t, sessionTokenV2.Sign(owner))

			storeObjectWithSession(t, cluster.nodeServices[idx], srcObj, nil, sessionTokenV2)
		} else {
			sessionToken.SetAuthKey(cluster.nodeSessions[idx].signer.Public())
			require.NoError(t, sessionToken.Sign(usertest.User()))

			storeObjectWithSession(t, cluster.nodeServices[idx], srcObj, sessionToken, nil)
		}

		nodeObjLists := cluster.allStoredObjects()

		var restoredObj object.Object
		for i := range cnrNodeNum { // tombstones are broadcast
			require.Len(t, nodeObjLists[i], 1)

			obj := nodeObjLists[i][0]

			if i == 0 {
				restoredObj = obj
			} else {
				require.Equal(t, restoredObj.Marshal(), obj.Marshal())
			}
		}

		require.Zero(t, islices.TwoDimSliceElementCount(nodeObjLists[cnrNodeNum:]))

		assertObjectIntegrity(t, restoredObj, false)
		require.Empty(t, restoredObj.Payload())
		require.Equal(t, srcObj.GetContainerID(), restoredObj.GetContainerID())
		if isSessionV2 {
			require.Equal(t, sessionTokenV2, restoredObj.SessionTokenV2())
			require.Equal(t, sessionTokenV2.Issuer(), restoredObj.Owner())
		} else {
			require.Equal(t, sessionToken, restoredObj.SessionToken())
			require.Equal(t, sessionToken.Issuer(), restoredObj.Owner())
		}
		require.EqualValues(t, currentEpoch, restoredObj.CreationEpoch())
		require.Equal(t, typ, restoredObj.Type())
		require.Equal(t, target, restoredObj.AssociatedObject())
		require.Equal(t, srcObj.Attributes(), restoredObj.Attributes())
		require.False(t, restoredObj.HasParent())

		cluster.resetAllStoredObjects()
	}

	for i := range cnrNodeNum + outCnrNodeNum {
		testThroughNode(t, i)
	}

	t.Run("all nodes failed", func(t *testing.T) {
		for i := range cnrNodeNum {
			cluster.nodeLocalStorages[i].err = errors.New("some error")
		}

		for i := range cnrNodeNum {
			var err error
			if isSessionV2 {
				pk := cluster.nodeSessions[i].signer.ECDSAPrivateKey.PublicKey
				require.NoError(t, sessionTokenV2.SetSubjects([]sessionv2.Target{sessionv2.NewTargetUser(user.NewFromECDSAPublicKey(pk))}))

				require.NoError(t, sessionTokenV2.Sign(owner))
				err = putObjectWithSession(cluster.nodeServices[i], srcObj, nil, sessionTokenV2)
			} else {
				sessionToken.SetAuthKey(cluster.nodeSessions[i].signer.Public())
				require.NoError(t, sessionToken.Sign(owner))

				err = putObjectWithSession(cluster.nodeServices[i], srcObj, sessionToken, nil)
			}
			require.ErrorContains(t, err, "incomplete object PUT by placement: number of replicas cannot be met for list #0")
			require.ErrorContains(t, err, "some error")
			require.NotErrorIs(t, err, apistatus.ErrIncomplete)
		}

		for i := range cnrNodeNum {
			cluster.nodeLocalStorages[i].err = nil
		}
	})

	if typ == object.TypeTombstone && isSessionV2 {
		t.Run("locked target", func(t *testing.T) {
			pk := cluster.nodeSessions[0].signer.ECDSAPrivateKey.PublicKey
			require.NoError(t, sessionTokenV2.SetSubjects([]sessionv2.Target{sessionv2.NewTargetUser(user.NewFromECDSAPublicKey(pk))}))
			require.NoError(t, sessionTokenV2.Sign(owner))

			for i := range cnrNodeNum {
				cluster.nodeLocalStorages[i].err = apistatus.ErrObjectLocked
			}
			// Only remote replicas report the typed cause.
			cluster.nodeLocalStorages[0].err = errors.New("local storage unavailable")
			t.Cleanup(func() {
				for i := range cnrNodeNum {
					cluster.nodeLocalStorages[i].err = nil
				}
				cluster.resetAllStoredObjects()
			})

			err := putObjectWithSession(cluster.nodeServices[0], srcObj, nil, sessionTokenV2)
			require.ErrorIs(t, err, apistatus.ErrObjectLocked)
			require.NotErrorIs(t, err, apistatus.ErrIncomplete)
			require.EqualValues(t, protostatus.ObjectLocked, svcutil.ToStatus(err).GetCode())

			cluster.nodeLocalStorages[1].err = nil
			err = putObjectWithSession(cluster.nodeServices[0], srcObj, nil, sessionTokenV2)
			require.ErrorIs(t, err, apistatus.ErrIncomplete)
			require.NotErrorIs(t, err, apistatus.ErrObjectLocked)
			require.EqualValues(t, protostatus.IncompleteSuccess, svcutil.ToStatus(err).GetCode())
			require.Len(t, cluster.nodeLocalStorages[1].objs, 1)
		})
	}
}

func newTestClusterForRepPolicy(t *testing.T, repNodes, cnrReserveNodes, outCnrNodes uint) *testCluster {
	return newTestClusterForRepPolicyWithContainer(t, repNodes, cnrReserveNodes, outCnrNodes, container.Container{})
}

func newTestClusterForRepPolicyWithContainer(t *testing.T, repNodes, cnrReserveNodes, outCnrNodes uint, cnr container.Container) *testCluster {
	allNodes := allocNodes([]uint{repNodes + cnrReserveNodes + outCnrNodes})[0]
	cnrNodes := allNodes[:repNodes+cnrReserveNodes]

	cn := mockContainerNodes{
		unsorted:  [][]netmap.NodeInfo{cnrNodes},
		sorted:    [][]netmap.NodeInfo{cnrNodes},
		repCounts: []uint{repNodes},
	}

	cluster := testCluster{
		nodeServices:      make(nodeServices, len(allNodes)),
		nodeNetworks:      make([]mockNetwork, len(allNodes)),
		nodeSessions:      make([]mockNodeSession, len(allNodes)),
		nodeLocalStorages: make([]inMemLocalStorage, len(allNodes)),
	}

	for i := range allNodes {
		nodeKey, err := keys.NewPrivateKey()
		require.NoError(t, err)
		allNodes[i].SetPublicKey(nodeKey.PublicKey().Bytes())

		cluster.nodeNetworks[i] = mockNetwork{
			mockNodeState: mockNodeState{
				epoch: currentEpoch,
			},
			localPub: allNodes[i].PublicKey(),
			cnrNodes: cn,
		}

		cluster.nodeSessions[i] = mockNodeSession{
			signer:    neofscryptotest.Signer(),
			expiresAt: cluster.nodeNetworks[i].epoch + 1,
		}

		cluster.nodeServices[i] = newServiceClient(t, NewService(&cluster.nodeNetworks[i], nil,
			quotas{math.MaxUint64, math.MaxUint64},
			&payments{},
			WithSessionsCache(isessions.NewObjectSessionsCache(1)),
			WithLogger(zaptest.NewLogger(t).With(zap.Int("node", i))),
			WithKeyStorage(objutil.NewKeyStorage(&nodeKey.PrivateKey, cluster.nodeSessions[i], &cluster.nodeNetworks[i])),
			WithObjectStorage(&cluster.nodeLocalStorages[i]),
			WithMaxSizeSource(mockMaxSize(maxObjectSize)),
			WithContainerSource(mockContainer(cnr)),
			WithNetworkState(&cluster.nodeNetworks[i]),
			WithClientConstructor(cluster.nodeServices),
			WithSplitChainVerifier(mockSplitVerifier{}),
			WithPostPlacementReplicator(mockPostPlacementReplicator{}),
			WithTombstoneVerifier(mockTombstoneVerifier{}),
		))
	}

	return &cluster
}

type mockSplitVerifier struct{}

func (mockSplitVerifier) VerifySplit(context.Context, cid.ID, oid.ID, *object.Object) error {
	return nil
}

type mockTombstoneVerifier struct {
}

func (mockTombstoneVerifier) VerifyTomb(context.Context, cid.ID, object.Tombstone) error {
	panic("unimplemented")
}

func (mockTombstoneVerifier) VerifyTombStoneWithoutPayload(context.Context, object.Object) error {
	return nil
}

type mockContainer container.Container

func (x mockContainer) Get(cid.ID) (container.Container, error) {
	return container.Container(x), nil
}

type mockNetwork struct {
	mockNodeState
	localPub []byte
	cnrNodes mockContainerNodes
}

func (x *mockNetwork) ChainMagicNumber() uint64 {
	return networkMagicNumber
}

func (*mockNetwork) CurrentBlock() uint32 {
	panic("unimplemented")
}

func (*mockNetwork) CurrentEpochDuration() uint64 {
	panic("unimplemented")
}

func (x *mockNetwork) GetContainerNodes(cid.ID) (ContainerNodes, error) {
	return x.cnrNodes, nil
}

func (x *mockNetwork) IsLocalNodePublicKey(pub []byte) bool {
	return bytes.Equal(x.localPub, pub)
}

func (*mockNetwork) GetEpochBlock(uint64) (uint32, error) {
	panic("unimplemented")
}

func (*mockNetwork) GetEpochBlockByTime(uint32) (uint32, error) {
	panic("unimplemented")
}

type mockContainerNodes struct {
	unsorted  [][]netmap.NodeInfo
	sorted    [][]netmap.NodeInfo
	repCounts []uint
	ecRules   []iec.Rule
}

func (x mockContainerNodes) Unsorted() [][]netmap.NodeInfo {
	return x.unsorted
}

func (x mockContainerNodes) SortForObject(oid.ID) ([][]netmap.NodeInfo, error) {
	return x.sorted, nil
}

func (x mockContainerNodes) PrimaryCounts() []uint {
	return x.repCounts
}

func (x mockContainerNodes) ECRules() []iec.Rule {
	return x.ecRules
}

type mockMaxSize uint64

func (x mockMaxSize) MaxObjectSize() uint64 {
	return uint64(x)
}

type mockNodeSession struct {
	signer    neofscryptotest.VariableSigner
	expiresAt uint64
}

func (x mockNodeSession) FindTokenBySubjects([]sessionv2.Target) *storage.PrivateToken {
	return storage.NewPrivateToken(&x.signer.ECDSAPrivateKey, x.expiresAt)
}

func (x mockNodeSession) GetToken(user.ID) *storage.PrivateToken {
	return storage.NewPrivateToken(&x.signer.ECDSAPrivateKey, x.expiresAt)
}

type mockNodeState struct {
	epoch uint64
}

func (x mockNodeState) CurrentEpoch() uint64 {
	return x.epoch
}

type mockPostPlacementReplicator struct{}

func (mockPostPlacementReplicator) HandlePostPlacement(*object.Object, []netmap.NodeInfo) {}

type capturePostPlacementReplicator struct {
	calls int
	obj   object.Object
	nodes []netmap.NodeInfo
}

func (x *capturePostPlacementReplicator) HandlePostPlacement(obj *object.Object, nodes []netmap.NodeInfo) {
	x.calls++
	x.obj = *obj
	x.nodes = slices.Clone(nodes)
}

type testPostPlacementReplicator struct {
	t        *testing.T
	services nodeServices
}

func (x testPostPlacementReplicator) HandlePostPlacement(obj *object.Object, nodes []netmap.NodeInfo) {
	if pi, err := iec.GetPartInfo(*obj); err == nil && pi.Index >= 0 {
		nodes = nodes[:1]
	}

	for i := range nodes {
		ns, err := x.services.lookupNode(nodes[i])
		require.NoError(x.t, err)
		require.NoError(x.t, ns.svc.ValidateAndStoreObjectLocally(context.Background(), *obj))
	}
}

type inMemLocalStorage struct {
	mtx  sync.RWMutex
	objs []object.Object
	err  error
}

func (x *inMemLocalStorage) Put(_ context.Context, obj *object.Object, objBin []byte) error {
	if x.err != nil {
		return x.err
	}

	if objBin != nil {
		if !bytes.Equal(objBin, obj.Marshal()) {
			return errors.New("binary mismatches object")
		}
	}

	var cp object.Object
	obj.CopyTo(&cp)

	x.mtx.Lock()
	x.objs = append(x.objs, cp)
	x.mtx.Unlock()

	return nil
}

func (x *inMemLocalStorage) Delete(oid.Address, uint64, []oid.ID) error {
	panic("unimplemented")
}

func (x *inMemLocalStorage) Lock(oid.Address, []oid.ID) error {
	panic("unimplemented")
}

func (x *inMemLocalStorage) IsLocked(context.Context, oid.Address) (bool, error) {
	panic("unimplemented")
}

type nodeServices []*serviceClient

func (x nodeServices) lookupNode(node netmap.NodeInfo) (*serviceClient, error) {
	ind := slices.IndexFunc(x, func(c *serviceClient) bool {
		return c.svc.neoFSNet.IsLocalNodePublicKey(node.PublicKey())
	})
	if ind < 0 {
		return nil, errors.New("unknown node")
	}
	return x[ind], nil
}

func (x nodeServices) Get(_ context.Context, node netmap.NodeInfo) (clientcore.MultiAddressClient, error) {
	return x.lookupNode(node)
}

type testObjectServiceServer struct {
	protoobject.UnimplementedObjectServiceServer
	svc *Service
}

func (x testObjectServiceServer) Replicate(ctx context.Context, req *protoobject.ReplicateRequest) (*protoobject.ReplicateResponse, error) {
	if req.Object == nil {
		return &protoobject.ReplicateResponse{
			Status: &protostatus.Status{Code: protostatus.BadRequest, Message: "missing object in request"},
		}, nil
	}

	var obj object.Object
	if err := obj.FromProtoMessage(req.Object); err != nil {
		return &protoobject.ReplicateResponse{
			Status: &protostatus.Status{Code: protostatus.BadRequest, Message: fmt.Sprintf("invalid object in request: %v", err)},
		}, nil
	}

	if err := x.svc.ValidateAndStoreObjectLocally(ctx, obj); err != nil {
		if errors.Is(err, apistatus.Error) {
			return &protoobject.ReplicateResponse{Status: apistatus.FromError(err)}, nil
		}
		return &protoobject.ReplicateResponse{
			Status: &protostatus.Status{Code: protostatus.InternalServerError, Message: fmt.Sprintf("validate and store object locally: %v", err)},
		}, nil
	}

	return new(protoobject.ReplicateResponse), nil
}

func (x testObjectServiceServer) ReplicateV2(stream protoobject.ObjectService_ReplicateV2Server) error {
	firstReq, err := stream.Recv()
	if err != nil {
		return err
	}

	reqInit, ok := firstReq.StreamPart.(*protoobject.ReplicateV2Request_Init_)
	if !ok {
		resp := &protoobject.ReplicateV2Response{
			Status: &protostatus.Status{
				Code: protostatus.BadRequest, Message: "first request does not contain init field",
			},
		}
		return stream.SendAndClose(resp)
	}

	initPart := reqInit.Init
	if initPart == nil { // not expected to ever happen, but better to keep safe
		resp := &protoobject.ReplicateV2Response{
			Status: &protostatus.Status{
				Code: protostatus.InternalServerError, Message: "first request contains nil init field",
			},
		}
		return stream.SendAndClose(resp)
	}

	if initPart.Object == nil {
		resp := &protoobject.ReplicateV2Response{
			Status: &protostatus.Status{
				Code: protostatus.BadRequest, Message: "object field is missing",
			},
		}
		return stream.SendAndClose(resp)
	}

	var obj object.Object
	if err := obj.FromProtoMessage(initPart.Object); err != nil {
		resp := &protoobject.ReplicateV2Response{
			Status: &protostatus.Status{Code: protostatus.BadRequest, Message: fmt.Sprintf("invalid object in request: %v", err)},
		}
		return stream.SendAndClose(resp)
	}

	for {
		req, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}

		chunkPart, ok := req.StreamPart.(*protoobject.ReplicateV2Request_PayloadChunk)
		if !ok {
			resp := &protoobject.ReplicateV2Response{
				Status: &protostatus.Status{Code: protostatus.BadRequest, Message: "non-chunk subsequent message"},
			}
			return stream.SendAndClose(resp)
		}

		obj.SetPayload(append(obj.Payload(), chunkPart.PayloadChunk...))
	}

	if err := x.svc.ValidateAndStoreObjectLocally(stream.Context(), obj); err != nil {
		resp := &protoobject.ReplicateV2Response{
			Status: &protostatus.Status{Code: protostatus.InternalServerError, Message: fmt.Sprintf("validate and store object locally: %v", err)},
		}
		return stream.SendAndClose(resp)
	}

	return stream.SendAndClose(new(protoobject.ReplicateV2Response))
}

type serviceClient struct {
	svc      *Service
	grpcConn *grpc.ClientConn
}

func newServiceClient(t *testing.T, svc *Service) *serviceClient {
	srv := grpc.NewServer()
	t.Cleanup(srv.GracefulStop)

	protoobject.RegisterObjectServiceServer(srv, testObjectServiceServer{svc: svc})

	bufConn := bufconn.Listen(100 << 10)

	go func() { _ = srv.Serve(bufConn) }()

	grpcConn, err := grpc.NewClient("localhost:8080", // any
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return bufConn.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)

	return &serviceClient{
		svc:      svc,
		grpcConn: grpcConn,
	}
}

func (m *serviceClient) APIVersion() *protorefs.Version {
	return version.Current().ProtoMessage()
}

func (m *serviceClient) ObjectPutInit(ctx context.Context, hdr object.Object, _ user.Signer, _ client.PrmObjectPutInit) (client.ObjectWriter, error) {
	stream, err := m.svc.Put(ctx)
	if err != nil {
		return nil, err
	}

	// TODO: following is needed because struct parameters privatize some data. Refactor to avoid this.
	commonPrm := objutil.CommonPrmFromRequest(1, common.RequestTokens{})

	var ip PutInitPrm
	ip.WithObject(hdr.CutPayload())
	ip.WithCommonPrm(commonPrm)

	if err := stream.Init(&ip); err != nil {
		return nil, err
	}

	return (*testPayloadStream)(stream), nil
}

func (m *serviceClient) ReplicateObject(ctx context.Context, _ oid.ID, src io.ReadSeeker, _ neofscrypto.Signer, _ bool) (*neofscrypto.Signature, error) {
	objBin, err := io.ReadAll(src)
	if err != nil {
		return nil, err
	}

	var msg protoobject.Object
	if err := proto.Unmarshal(objBin, &msg); err != nil {
		return nil, err
	}

	var obj object.Object
	if err := obj.FromProtoMessage(&msg); err != nil {
		return nil, err
	}
	return nil, m.svc.ValidateAndStoreObjectLocally(ctx, obj)
}

func (m *serviceClient) ObjectDelete(context.Context, cid.ID, oid.ID, user.Signer, client.PrmObjectDelete) (oid.ID, error) {
	panic("unimplemented")
}

func (m *serviceClient) ObjectGetInit(context.Context, cid.ID, oid.ID, user.Signer, client.PrmObjectGet) (object.Object, *client.PayloadReader, error) {
	panic("unimplemented")
}

func (m *serviceClient) ObjectHead(context.Context, cid.ID, oid.ID, user.Signer, client.PrmObjectHead) (*object.Object, error) {
	panic("unimplemented")
}

func (m *serviceClient) SearchObjects(context.Context, cid.ID, object.SearchFilters, []string, string, neofscrypto.Signer, client.SearchObjectsOptions) ([]client.SearchResultItem, string, error) {
	panic("unimplemented")
}

func (m *serviceClient) AnnounceLocalTrust(context.Context, uint64, []reputation.Trust, client.PrmAnnounceLocalTrust) error {
	// TODO: interfaces are oversaturated. This will never be needed to server object PUT. Refactor this.
	panic("unimplemented")
}

func (m *serviceClient) AnnounceIntermediateTrust(context.Context, uint64, reputation.PeerToPeerTrust, client.PrmAnnounceIntermediateTrust) error {
	panic("unimplemented")
}

func (m *serviceClient) ForAnyGRPCConn(ctx context.Context, fn func(context.Context, *grpc.ClientConn) error) error {
	return fn(ctx, m.grpcConn)
}

type testPayloadStream Streamer

func (x *testPayloadStream) Write(p []byte) (int, error) {
	if err := (*Streamer)(x).SendChunk(new(PutChunkPrm).WithChunk(p)); err != nil {
		return 0, err
	}
	return len(p), nil
}

func (x *testPayloadStream) ReadFrom(r io.Reader) (int64, error) {
	return io.Copy(x, r)
}

func (x *testPayloadStream) Close() error {
	_, err := (*Streamer)(x).Close()
	return err
}

func (testPayloadStream) GetResult() client.ResObjectPut {
	return client.ResObjectPut{}
}

type testCluster struct {
	nodeServices      nodeServices
	nodeNetworks      []mockNetwork
	nodeSessions      []mockNodeSession
	nodeLocalStorages []inMemLocalStorage
}

func (x testCluster) allStoredObjects() [][]object.Object {
	var res [][]object.Object
	for i := range x.nodeLocalStorages {
		res = append(res, x.nodeLocalStorages[i].objs)
	}
	return res
}

func (x *testCluster) resetAllStoredObjects() {
	for i := range x.nodeLocalStorages {
		x.nodeLocalStorages[i].objs = nil
	}
}

type placementTestEnv struct {
	cluster   testCluster
	nodeLists [][]netmap.NodeInfo
}

func newPlacementTestEnv(t *testing.T, cnr container.Container, repRules []uint, ecRules []iec.Rule, withPostPlacement, withSessions bool) placementTestEnv {
	nodeCounts := make([]uint, len(repRules)+len(ecRules))
	for i := range nodeCounts {
		const cbf = 3
		if i < len(repRules) {
			nodeCounts[i] = repRules[i] * cbf
		} else {
			rule := ecRules[i-len(repRules)]
			nodeCounts[i] = uint(rule.DataPartNum+rule.ParityPartNum) * cbf
		}
	}

	nodeLists := allocNodes(nodeCounts)

	cluster := testCluster{
		nodeServices:      make(nodeServices, islices.TwoDimSliceElementCount(nodeLists)),
		nodeNetworks:      make([]mockNetwork, islices.TwoDimSliceElementCount(nodeLists)),
		nodeSessions:      make([]mockNodeSession, islices.TwoDimSliceElementCount(nodeLists)),
		nodeLocalStorages: make([]inMemLocalStorage, islices.TwoDimSliceElementCount(nodeLists)),
	}

	blankNodeState := mockNetwork{
		mockNodeState: mockNodeState{
			epoch: currentEpoch,
		},
		cnrNodes: mockContainerNodes{
			unsorted:  nodeLists,
			sorted:    nodeLists,
			repCounts: repRules,
			ecRules:   ecRules,
		},
	}

	var nodeIdx int
	for i := range nodeLists {
		for j := range nodeLists[i] {
			nodeSigner := neofscryptotest.Signer()
			nodeLists[i][j].SetPublicKey(nodeSigner.PublicKeyBytes)

			cluster.nodeNetworks[nodeIdx] = blankNodeState
			cluster.nodeNetworks[nodeIdx].localPub = nodeSigner.PublicKeyBytes

			if withSessions {
				cluster.nodeSessions[nodeIdx] = mockNodeSession{
					signer:    nodeSigner,
					expiresAt: cluster.nodeNetworks[nodeIdx].epoch + 1,
				}
			}

			keyStorage := objutil.NewKeyStorage(&nodeSigner.ECDSAPrivateKey, cluster.nodeSessions[nodeIdx], &cluster.nodeNetworks[i])
			opts := []Option{
				WithLogger(zaptest.NewLogger(t).With(zap.Int("node", nodeIdx))),
				WithSessionsCache(isessions.NewObjectSessionsCache(1)),
				WithKeyStorage(keyStorage),
				WithObjectStorage(&cluster.nodeLocalStorages[nodeIdx]),
				WithMaxSizeSource(mockMaxSize(maxObjectSize)),
				WithContainerSource(mockContainer(cnr)),
				WithNetworkState(&cluster.nodeNetworks[nodeIdx]),
				WithClientConstructor(cluster.nodeServices),
				WithSplitChainVerifier(mockSplitVerifier{}),
				WithTombstoneVerifier(mockTombstoneVerifier{}),
				WithPostPlacementReplicator(mockPostPlacementReplicator{}),
			}

			if withPostPlacement {
				opts[len(opts)-1] = WithPostPlacementReplicator(testPostPlacementReplicator{
					t:        t,
					services: cluster.nodeServices,
				})
			}

			cluster.nodeServices[nodeIdx] = newServiceClient(t, NewService(&cluster.nodeNetworks[nodeIdx], nil,
				quotas{math.MaxUint64, math.MaxUint64},
				&payments{},
				opts...,
			))

			nodeIdx++
		}
	}

	return placementTestEnv{
		cluster:   cluster,
		nodeLists: nodeLists,
	}
}

func nodeIndexForList(nodeLists [][]netmap.NodeInfo, localList int) int {
	if localList < 0 {
		return 0
	}

	var nodeIdx int
	for i := range nodeLists {
		nodeIdx += len(nodeLists[i])
		if i == localList {
			return nodeIdx - 1
		}
	}
	return 0
}

func newSignedRegularObject(t *testing.T, owner user.Signer, ownerID user.ID) object.Object {
	obj := *object.New(cidtest.ID(), ownerID)
	obj.SetPayload([]byte("Hello, world!"))
	obj.SetPayloadSize(uint64(len(obj.Payload())))
	obj.SetPayloadHomomorphicHash(checksum.New(checksum.TillichZemor, []byte("legacy TZ checksum"))) //nolint:staticcheck // this is a test
	obj.SetAttributes(
		object.NewAttribute("attr1", "val1"),
		object.NewAttribute("attr2", "val2"),
	)
	require.NoError(t, obj.SetVerificationFields(owner))
	return obj
}

func newSessionRegularObject(ownerID user.ID) object.Object {
	obj := *object.New(cidtest.ID(), ownerID)
	obj.SetPayload([]byte("Hello, world!"))
	obj.SetPayloadSize(uint64(len(obj.Payload())))
	obj.SetAttributes(
		object.NewAttribute("attr1", "val1"),
		object.NewAttribute("attr2", "val2"),
	)
	return obj
}

func newSessionTokenV2ForNode(t *testing.T, cluster testCluster, nodeLists [][]netmap.NodeInfo, localList int, owner user.Signer) *sessionv2.Token {
	sessionTokenV2 := newSessionTokenV2(t, cidtest.ID(), owner, nil, []sessionv2.Verb{sessionv2.VerbObjectPut})
	nodeIdx := nodeIndexForList(nodeLists, localList)
	pk := cluster.nodeSessions[nodeIdx].signer.ECDSAPrivateKey.PublicKey
	require.NoError(t, sessionTokenV2.SetSubjects([]sessionv2.Target{sessionv2.NewTargetUser(user.NewFromECDSAPublicKey(pk))}))
	require.NoError(t, sessionTokenV2.Sign(owner))
	return sessionTokenV2
}

func storeObjectWithSession(t *testing.T, c *serviceClient, obj object.Object, st *session.Object, st2 *sessionv2.Token) {
	require.NoError(t, putObjectWithSession(c, obj, st, st2))
}

func putObjectWithSession(c *serviceClient, obj object.Object, st *session.Object, st2 *sessionv2.Token) error {
	return putObjectWithSessionTTL(c, obj, st, st2, 2)
}

func putObjectWithSessionTTL(c *serviceClient, obj object.Object, st *session.Object, st2 *sessionv2.Token, ttl uint32) error {
	stream, err := c.svc.Put(context.Background())
	if err != nil {
		return fmt.Errorf("init stream: %w", err)
	}

	commonPrm := objutil.CommonPrmFromRequest(ttl, common.RequestTokens{
		Session:   st2,
		SessionV1: st,
	})

	ip := new(PutInitPrm).
		WithObject(obj.CutPayload()).
		WithCommonPrm(commonPrm)
	if err = stream.Init(ip); err != nil {
		return fmt.Errorf("put header: %w", err)
	}

	cp := new(PutChunkPrm).
		WithChunk(obj.Payload())
	if err = stream.SendChunk(cp); err != nil {
		return fmt.Errorf("put header: %w", err)
	}

	if _, err = stream.Close(); err != nil {
		return fmt.Errorf("close stream: %w", err)
	}

	return nil
}

func assertSplitChain(t *testing.T, limit, ln uint64, sessionToken *session.Object, sessionTokenV2 *sessionv2.Token, members []object.Object) object.Object {
	require.Len(t, members, splitMembersCount(limit, ln))

	// all
	for _, member := range members {
		assertObjectIntegrity(t, member, false)
		require.LessOrEqual(t, member.PayloadSize(), limit)
		if sessionToken != nil {
			require.Equal(t, sessionToken, member.SessionToken())
			require.Equal(t, sessionToken.Issuer(), member.Owner())
		}
		if sessionTokenV2 != nil {
			require.Equal(t, sessionTokenV2, member.SessionTokenV2())
			require.Equal(t, sessionTokenV2.OriginalIssuer(), member.Owner())
		}
		require.EqualValues(t, currentEpoch, member.CreationEpoch())
		require.Empty(t, member.Attributes())
		require.True(t, member.HasParent())
	}

	// payload chunks
	chunks, linker := members[:len(members)-1], members[len(members)-1]

	var gotPayload []byte
	for _, chunk := range chunks {
		require.Equal(t, object.TypeRegular, chunk.Type())

		gotPayload = append(gotPayload, chunk.Payload()...)
	}
	require.Len(t, gotPayload, int(ln))

	require.Zero(t, chunks[0].GetFirstID())
	require.Zero(t, chunks[0].GetPreviousID())
	for i := 1; i < len(chunks); i++ {
		require.Equal(t, chunks[0].GetID(), chunks[i].GetFirstID())
		require.Equal(t, chunks[i-1].GetID(), chunks[i].GetPreviousID())
	}

	// linker
	require.Equal(t, object.TypeLink, linker.Type())
	require.Equal(t, chunks[0].GetID(), linker.GetFirstID())
	require.Zero(t, linker.GetPreviousID())

	var link object.Link
	require.NoError(t, link.Unmarshal(linker.Payload()))
	linkItems := link.Objects()
	require.Len(t, linkItems, len(chunks))
	for i := range linkItems {
		require.Equal(t, chunks[i].GetID(), linkItems[i].ObjectID())
		require.EqualValues(t, chunks[i].PayloadSize(), linkItems[i].ObjectSize())
	}

	// parent
	firstParent := chunks[0].Parent()
	require.NotNil(t, firstParent)
	require.Zero(t, firstParent.PayloadSize())
	_, ok := firstParent.PayloadChecksum()
	require.False(t, ok)
	_, ok = firstParent.PayloadHomomorphicHash() //nolint:staticcheck // this is a test
	require.False(t, ok)
	require.Zero(t, firstParent.GetID())
	require.Zero(t, firstParent.Signature())

	lastParent := chunks[len(chunks)-1].Parent()
	require.NotNil(t, lastParent)
	require.Equal(t, lastParent, linker.Parent())

	for i := 1; i < len(chunks)-1; i++ {
		require.Nil(t, chunks[i].Parent())
	}

	var firstParentCp object.Object
	firstParent.CopyTo(&firstParentCp)
	firstParentCp.SetPayloadSize(lastParent.PayloadSize())
	if cs, ok := lastParent.PayloadChecksum(); ok {
		firstParentCp.SetPayloadChecksum(cs)
	}
	//nolint:staticcheck // this is a test and such objects are possible
	if cs, ok := lastParent.PayloadHomomorphicHash(); ok {
		firstParentCp.SetPayloadHomomorphicHash(cs)
	}
	firstParentCp.SetID(lastParent.GetID())
	firstParentCp.SetSignature(lastParent.Signature())
	require.Equal(t, firstParentCp, *lastParent)

	restored := *lastParent
	restored.SetPayload(gotPayload)

	return restored
}

func splitMembersCount(limit, ln uint64) int {
	if ln <= limit {
		return 1
	}
	res := ln/limit + 1 // + LINK
	if ln%limit != 0 {
		res++
	}
	return int(res)
}

func assertObjectIntegrity(t *testing.T, obj object.Object, unsignedObject bool) {
	if unsignedObject {
		require.NoError(t, obj.VerifyID())
		require.NoError(t, obj.VerifyPayloadChecksum())
	} else {
		require.NoError(t, obj.CheckVerificationFields())
	}

	require.NotNil(t, obj.Version())
	require.Equal(t, version.Current(), *obj.Version())

	require.NotZero(t, obj.GetContainerID())

	require.NotZero(t, obj.Owner())

	payload := obj.Payload()
	require.EqualValues(t, obj.PayloadSize(), len(payload))

	cs, ok := obj.PayloadChecksum()
	require.True(t, ok)
	require.Equal(t, checksum.SHA256, cs.Type())
	got := sha256.Sum256(payload)
	require.Equal(t, got[:], cs.Value())

	if cs, ok := obj.PayloadHomomorphicHash(); ok { //nolint:staticcheck // this is a test and such objects are possible
		require.Equal(t, checksum.TillichZemor, cs.Type())
		got := tz.Sum(payload)
		require.Equal(t, got[:], cs.Value())
	}

	require.Zero(t, obj.Children())

	require.Zero(t, obj.SplitID())
}

func checkAndGetObjectFromECParts(t *testing.T, limit uint64, rule iec.Rule, parts []object.Object) object.Object {
	require.Len(t, parts, int(rule.DataPartNum+rule.ParityPartNum))

	for _, part := range parts {
		assertObjectIntegrity(t, part, true)
		require.Zero(t, part.SessionToken())
		require.LessOrEqual(t, part.PayloadSize(), limit)
	}

	hdr := checkAndCutParentHeaderFromECPart(t, parts[0])

	for i := 1; i < len(parts); i++ {
		hdrI := checkAndCutParentHeaderFromECPart(t, parts[i])
		require.Equal(t, hdr, hdrI)
	}

	payload := checkAndGetPayloadFromECParts(t, hdr.PayloadSize(), rule, parts)

	res := hdr
	res.SetPayload(payload)

	return res
}

func checkAndGetPayloadFromECParts(t *testing.T, ln uint64, rule iec.Rule, parts []object.Object) []byte {
	var payloadParts [][]byte
	for i := range parts {
		payloadParts = append(payloadParts, parts[i].Payload())
	}

	if ln == 0 {
		require.Negative(t, slices.IndexFunc(payloadParts, func(e []byte) bool { return len(e) > 0 }))
		return nil
	}

	enc, err := reedsolomon.New(int(rule.DataPartNum), int(rule.ParityPartNum))
	require.NoError(t, err)

	ok, err := enc.Verify(payloadParts)
	require.NoError(t, err)
	require.True(t, ok)

	required := make([]bool, rule.DataPartNum+rule.ParityPartNum)
	for i := range rule.DataPartNum {
		required[i] = true
	}

	for lostCount := 1; lostCount <= int(rule.ParityPartNum); lostCount++ {
		for _, lostIdxs := range islices.IndexCombos(len(payloadParts), lostCount) {
			brokenParts := islices.NilTwoDimSliceElements(payloadParts, lostIdxs)
			require.NoError(t, enc.Reconstruct(brokenParts))
			require.Equal(t, payloadParts, brokenParts)

			brokenParts = islices.NilTwoDimSliceElements(payloadParts, lostIdxs)
			require.NoError(t, enc.ReconstructSome(brokenParts, required))
			require.Equal(t, payloadParts[:rule.DataPartNum], brokenParts[:rule.DataPartNum])
		}
	}

	for _, lostIdxs := range islices.IndexCombos(len(payloadParts), int(rule.ParityPartNum)+1) {
		require.Error(t, enc.Reconstruct(islices.NilTwoDimSliceElements(payloadParts, lostIdxs)))
		require.Error(t, enc.ReconstructSome(islices.NilTwoDimSliceElements(payloadParts, lostIdxs), required))
	}

	payload := slices.Concat(payloadParts[:rule.DataPartNum]...)

	require.GreaterOrEqual(t, uint64(len(payload)), ln)

	require.True(t, islices.AllZeros(payload[ln:]))

	return payload[:ln]
}

func checkAndCutParentHeaderFromECPart(t *testing.T, part object.Object) object.Object {
	par := part.Parent()
	require.NotNil(t, par)

	require.Equal(t, par.Version(), part.Version())
	require.Equal(t, par.GetContainerID(), part.GetContainerID())
	require.Equal(t, par.Owner(), part.Owner())
	require.Equal(t, par.CreationEpoch(), part.CreationEpoch())
	require.Equal(t, object.TypeRegular, part.Type())
	require.True(t, par.SessionToken() != nil || par.SessionTokenV2() != nil)

	return *par
}

func checkAndGetECPartInfo(t testing.TB, part object.Object) (int, int) {
	ruleIdxAttr := iobject.GetAttribute(part, "__NEOFS__EC_RULE_IDX")
	require.NotZero(t, ruleIdxAttr)
	ruleIdx, err := strconv.Atoi(ruleIdxAttr)
	require.NoError(t, err)
	require.True(t, ruleIdx >= 0)

	partIdxAttr := iobject.GetAttribute(part, "__NEOFS__EC_PART_IDX")
	require.NotZero(t, partIdxAttr)
	partIdx, err := strconv.Atoi(partIdxAttr)
	require.NoError(t, err)
	require.True(t, partIdx >= 0)

	return ruleIdx, partIdx
}

func checkAndCutSplitECObject(t *testing.T, ln uint64, sessionToken *session.Object, sessionTokenV2 *sessionv2.Token, rules []iec.Rule, nodeObjLists [][]object.Object) object.Object {
	splitPartCount := splitMembersCount(maxObjectSize, ln)

	var expectedCount int
	for i := range rules {
		expectedCount += int(rules[i].DataPartNum+rules[i].ParityPartNum) * splitPartCount
	}

	require.EqualValues(t, expectedCount, islices.TwoDimSliceElementCount(nodeObjLists))

	var splitParts []object.Object
	for range splitPartCount {
		splitPart := checkAndCutUnsplitECObject(t, rules, nodeObjLists)
		splitParts = append(splitParts, splitPart)
	}

	restoredObj := assertSplitChain(t, maxObjectSize, ln, sessionToken, sessionTokenV2, splitParts)

	return restoredObj
}

func checkAndCutUnsplitECObject(t *testing.T, rules []iec.Rule, nodeObjLists [][]object.Object) object.Object {
	ecParts := checkAndCutECPartsForRule(t, 0, rules[0], nodeObjLists)
	restoredObj := checkAndGetObjectFromECParts(t, maxObjectSize, rules[0], ecParts)

	for i := 1; i < len(rules); i++ {
		ecPartsI := checkAndCutECPartsForRule(t, i, rules[i], nodeObjLists)
		restoredObjI := checkAndGetObjectFromECParts(t, maxObjectSize, rules[i], ecPartsI)
		require.Equal(t, restoredObj, restoredObjI)
	}

	return restoredObj
}

func checkAndCutECPartsForRule(t *testing.T, ruleIdx int, rule iec.Rule, nodeObjLists [][]object.Object) []object.Object {
	var parts []object.Object

	for i := range rule.DataPartNum + rule.ParityPartNum {
		gotRuleIdx, partIdx := checkAndGetECPartInfo(t, nodeObjLists[i][0])
		require.EqualValues(t, ruleIdx, gotRuleIdx)
		require.EqualValues(t, i, partIdx)

		parts = append(parts, nodeObjLists[i][0])
		nodeObjLists[i] = nodeObjLists[i][1:]
	}

	return parts
}

func newSessionTokenV2(t *testing.T, cnrID cid.ID, owner user.Signer, nodes []mockNodeSession, verbs []sessionv2.Verb) *sessionv2.Token {
	var sessionTokenV2 sessionv2.Token
	sessionTokenV2.SetVersion(sessionv2.TokenCurrentVersion)

	currentTime := time.Now()
	sessionTokenV2.SetIat(currentTime)
	sessionTokenV2.SetNbf(currentTime)
	sessionTokenV2.SetExp(currentTime.Add(10 * time.Hour))
	ctx, err := sessionv2.NewContext(cnrID, verbs)
	require.NoError(t, err)
	require.NoError(t, sessionTokenV2.SetContexts([]sessionv2.Context{ctx}))

	if nodes != nil {
		for _, s := range nodes {
			require.NoError(t, sessionTokenV2.AddSubject(sessionv2.NewTargetUser(user.NewFromECDSAPublicKey(s.signer.ECDSAPrivateKey.PublicKey))))
		}

		require.NoError(t, sessionTokenV2.Sign(owner))
	}

	return &sessionTokenV2
}

func TestInitialPlacement(t *testing.T) {
	t.Run("REP", func(t *testing.T) {
		testCases := []struct {
			repRules     []uint
			initialRules []uint32
		}{
			{repRules: []uint{3}, initialRules: []uint32{2}},
			{repRules: []uint{3}, initialRules: []uint32{1}},
			{repRules: []uint{3, 3, 3}, initialRules: []uint32{1, 1, 1}},
			{repRules: []uint{3, 3, 3}, initialRules: []uint32{1, 0, 1}},
			{repRules: []uint{1, 2, 3}, initialRules: []uint32{1, 1, 1}},
		}

		t.Run("initial", func(t *testing.T) {
			for tcIdx, tc := range testCases {
				t.Run(strconv.Itoa(tcIdx), func(t *testing.T) {
					testInitialPlacementREP(t, tc.repRules, tc.initialRules)
				})
			}
		})

		t.Run("post-placement", func(t *testing.T) {
			for tcIdx, tc := range testCases {
				t.Run(strconv.Itoa(tcIdx), func(t *testing.T) {
					var ip netmap.InitialPlacementPolicy
					ip.SetReplicaLimits(tc.initialRules)

					testPostInitialPlacement(t, tc.repRules, ip, -1)
				})
			}
		})
	})

	t.Run("EC", func(t *testing.T) {
		testCases := []struct {
			ecRules      []iec.Rule
			initialRules []bool
		}{
			{ecRules: []iec.Rule{
				{DataPartNum: 3, ParityPartNum: 1},
				{DataPartNum: 2, ParityPartNum: 2},
			}, initialRules: []bool{false, true}},
			{ecRules: []iec.Rule{
				{DataPartNum: 3, ParityPartNum: 1},
				{DataPartNum: 2, ParityPartNum: 2},
				{DataPartNum: 1, ParityPartNum: 1},
			}, initialRules: []bool{true, true, false}},
		}

		t.Run("initial", func(t *testing.T) {
			for tcIdx, tc := range testCases {
				t.Run(strconv.Itoa(tcIdx), func(t *testing.T) {
					testInitialPlacementEC(t, tc.ecRules, tc.initialRules)
				})
			}
		})

		t.Run("post-placement", func(t *testing.T) {
			for tcIdx, tc := range testCases {
				t.Run(strconv.Itoa(tcIdx), func(t *testing.T) {
					repLimits := make([]uint32, len(tc.initialRules))
					for i := range tc.initialRules {
						if tc.initialRules[i] {
							repLimits[i] = 1
						}
					}

					var ip netmap.InitialPlacementPolicy
					ip.SetReplicaLimits(repLimits)

					testPostInitialPlacementEC(t, tc.ecRules, ip, 0)
				})
			}
		})
	})

	t.Run("MaxReplicas", func(t *testing.T) {
		testCases := []struct {
			repRules      []uint
			ecRules       []iec.Rule
			initialLimits []uint32
			maxReplicas   uint32
			localNum      int
			repNodes      map[int][]int
			ecLists       []int
		}{
			{
				repRules:      []uint{3, 3, 3},
				initialLimits: []uint32{1, 2, 1},
				maxReplicas:   3,
				repNodes:      map[int][]int{0: {0}, 1: {0, 1}},
			},
			{
				repRules:      []uint{3, 3, 3},
				initialLimits: []uint32{1, 2, 1},
				maxReplicas:   3,
				repNodes:      map[int][]int{0: {0}, 1: {0, 1}},
			},
			{
				repRules:      []uint{3, 3, 3},
				initialLimits: []uint32{2, 2, 2},
				maxReplicas:   3,
				localNum:      3,
				repNodes:      map[int][]int{0: {0}, 2: {0, 1}},
			},
			{
				ecRules: []iec.Rule{
					{DataPartNum: 3, ParityPartNum: 1},
					{DataPartNum: 2, ParityPartNum: 2},
					{DataPartNum: 2, ParityPartNum: 1},
				},
				initialLimits: []uint32{1, 0, 1},
				maxReplicas:   2,
				ecLists:       []int{0, 2},
			},
			{
				ecRules: []iec.Rule{
					{DataPartNum: 3, ParityPartNum: 1},
					{DataPartNum: 2, ParityPartNum: 2},
					{DataPartNum: 2, ParityPartNum: 1},
				},
				initialLimits: []uint32{1, 1, 1},
				maxReplicas:   1,
				localNum:      2,
				ecLists:       []int{1},
			},
		}

		t.Run("initial", func(t *testing.T) {
			for tcIdx, tc := range testCases {
				t.Run(strconv.Itoa(tcIdx), func(t *testing.T) {
					var ip netmap.InitialPlacementPolicy
					ip.SetReplicaLimits(tc.initialLimits)
					ip.SetMaxReplicas(tc.maxReplicas)
					ip.SetPreferLocal(tc.localNum > 0)

					testInitialPlacement(t, tc.repRules, tc.ecRules, ip, tc.localNum-1, tc.repNodes, tc.ecLists)
				})
			}
		})

		t.Run("post-placement", func(t *testing.T) {
			for tcIdx, tc := range testCases {
				t.Run(strconv.Itoa(tcIdx), func(t *testing.T) {
					var ip netmap.InitialPlacementPolicy
					ip.SetReplicaLimits(tc.initialLimits)
					ip.SetMaxReplicas(tc.maxReplicas)
					ip.SetPreferLocal(tc.localNum > 0)

					if len(tc.ecRules) > 0 {
						testPostInitialPlacementEC(t, tc.ecRules, ip, tc.localNum-1)
					} else {
						testPostInitialPlacement(t, tc.repRules, ip, tc.localNum-1)
					}
				})
			}
		})

		t.Run("EC rule failure", func(t *testing.T) {
			for _, tc := range []struct {
				name        string
				failedList  int
				maxReplicas uint32
				err         string
			}{
				{name: "after local rule", failedList: 0, maxReplicas: 3, err: "unreachable MaxReplicas: 1 of 3 replicas placed in total, aborted on rule #0"},
				{name: "local rule", failedList: 2, maxReplicas: 2},
			} {
				t.Run(tc.name, func(t *testing.T) {
					rule := iec.Rule{DataPartNum: 2, ParityPartNum: 1}
					ecRules := []iec.Rule{rule, rule, rule}

					var ip netmap.InitialPlacementPolicy
					ip.SetMaxReplicas(tc.maxReplicas)
					ip.SetPreferLocal(true)

					var pp netmap.PlacementPolicy
					pp.SetECRules([]netmap.ECRule{netmap.NewECRule(2, 1), netmap.NewECRule(2, 1), netmap.NewECRule(2, 1)})
					pp.SetInitial(ip)

					var cnr container.Container
					cnr.SetPlacementPolicy(pp)

					env := newPlacementTestEnv(t, cnr, nil, ecRules, false, true)
					nodeIdx := tc.failedList * len(env.nodeLists[0])
					for range env.nodeLists[tc.failedList] {
						env.cluster.nodeLocalStorages[nodeIdx].err = errors.New("cannot store object")
						nodeIdx++
					}

					creator := usertest.User()
					localList := len(env.nodeLists) - 1
					token := newSessionTokenV2ForNode(t, env.cluster, env.nodeLists, localList, creator)
					obj := newSessionRegularObject(creator.ID)

					err := putObjectWithSession(env.cluster.nodeServices[nodeIndexForList(env.nodeLists, localList)], obj, nil, token)
					if tc.err != "" {
						require.ErrorContains(t, err, tc.err)
					} else {
						require.NoError(t, err)
					}
				})
			}
		})
	})
}

func TestInitialPlacementECPartUsesPostPlacement(t *testing.T) {
	rule := iec.Rule{DataPartNum: 2, ParityPartNum: 1}
	totalParts := int(rule.DataPartNum + rule.ParityPartNum)

	parent := objecttest.Object()
	parent.SetPayload([]byte("payload for EC part post-placement"))

	partSigner := neofscryptotest.Signer()
	payloadParts, payloadHashes, err := iec.Encode(rule, parent.Payload())
	require.NoError(t, err)

	partIdx := 1
	partObj, err := formObjectForECPart(partSigner, parent, 0, partIdx, payloadParts, payloadHashes)
	require.NoError(t, err)

	nodes := []netmap.NodeInfo{
		netmaptest.NodeInfo(),
		netmaptest.NodeInfo(),
		netmaptest.NodeInfo(),
	}

	var ip netmap.InitialPlacementPolicy
	ip.SetReplicaLimits([]uint32{0})

	pp := new(capturePostPlacementReplicator)
	target := distributedTarget{
		obj:                     &partObj,
		containerNodes:          mockContainerNodes{sorted: [][]netmap.NodeInfo{nodes}, ecRules: []iec.Rule{rule}},
		ecPart:                  iec.PartInfo{RuleIndex: 0, Index: partIdx},
		initialPolicy:           &ip,
		postPlacementReplicator: pp,
	}

	require.NoError(t, target.saveObject(partObj, encodedObject{}))
	require.Equal(t, 1, pp.calls)
	require.Equal(t, partObj.GetID(), pp.obj.GetID())
	require.Equal(t, ecNodesForPart(nodes, partIdx, totalParts), pp.nodes)
}

func testInitialPlacementREP(t *testing.T, repRules []uint, initialRules []uint32) {
	creator := usertest.User()

	var ip netmap.InitialPlacementPolicy
	ip.SetReplicaLimits(initialRules)

	var pp netmap.PlacementPolicy
	pp.SetInitial(ip)

	var cnr container.Container
	cnr.SetPlacementPolicy(pp)

	env := newPlacementTestEnv(t, cnr, repRules, nil, false, false)
	obj := newSignedRegularObject(t, creator, creator.ID)

	storeObjectWithSession(t, env.cluster.nodeServices[0], obj, nil, nil)

	nodeObjLists := env.cluster.allStoredObjects()

	nodeIdx := 0
	for i := range env.nodeLists {
		for j := range env.nodeLists[i] {
			if j < int(initialRules[i]) {
				require.Len(t, nodeObjLists[nodeIdx], 1)
				require.Equal(t, nodeObjLists[nodeIdx][0], obj)
			} else {
				require.Empty(t, nodeObjLists[nodeIdx])
			}
			nodeIdx++
		}
	}
}

func testPostInitialPlacement(t *testing.T, repRules []uint, ip netmap.InitialPlacementPolicy, localList int) {
	creator := usertest.User()

	var pp netmap.PlacementPolicy
	pp.SetInitial(ip)

	var cnr container.Container
	cnr.SetPlacementPolicy(pp)

	env := newPlacementTestEnv(t, cnr, repRules, nil, true, false)
	nodeIdx := nodeIndexForList(env.nodeLists, localList)
	obj := newSignedRegularObject(t, creator, creator.ID)

	storeObjectWithSession(t, env.cluster.nodeServices[nodeIdx], obj, nil, nil)

	require.Eventually(t, func() bool {
		nodeObjLists := env.cluster.allStoredObjects()

		nodeIdx = 0
		for i := range env.nodeLists {
			for j := range env.nodeLists[i] {
				if j < int(repRules[i]) {
					if len(nodeObjLists[nodeIdx]) != 1 || !bytes.Equal(nodeObjLists[nodeIdx][0].Marshal(), obj.Marshal()) {
						return false
					}
				} else if len(nodeObjLists[nodeIdx]) != 0 {
					return false
				}
				nodeIdx++
			}
		}

		return true
	}, time.Second, 10*time.Millisecond)
}

func testInitialPlacementEC(t *testing.T, ecRules []iec.Rule, initialRules []bool) {
	creator := usertest.User()

	repLimits := make([]uint32, len(initialRules))
	for i := range initialRules {
		if initialRules[i] {
			repLimits[i] = 1
		}
	}

	var ip netmap.InitialPlacementPolicy
	ip.SetReplicaLimits(repLimits)

	cnrECRules := make([]netmap.ECRule, len(ecRules))
	for i := range ecRules {
		cnrECRules[i] = netmap.NewECRule(uint32(ecRules[i].DataPartNum), uint32(ecRules[i].ParityPartNum))
	}

	var pp netmap.PlacementPolicy
	pp.SetECRules(cnrECRules)
	pp.SetInitial(ip)

	var cnr container.Container
	cnr.SetPlacementPolicy(pp)
	env := newPlacementTestEnv(t, cnr, nil, ecRules, false, true)
	sessionTokenV2 := newSessionTokenV2ForNode(t, env.cluster, env.nodeLists, -1, creator)
	obj := newSessionRegularObject(creator.ID)

	var expectedECParent object.Object
	obj.CopyTo(&expectedECParent)
	attachECHashes(t, &expectedECParent, ecRules)

	storeObjectWithSession(t, env.cluster.nodeServices[0], obj, nil, sessionTokenV2)

	nodeObjLists := env.cluster.allStoredObjects()

	nodeIdx := 0
	for i := range env.nodeLists {
		if initialRules[i] {
			var parts []object.Object

			for j := range env.nodeLists[i] {
				if j < int(ecRules[i].DataPartNum+ecRules[i].ParityPartNum) {
					require.Len(t, nodeObjLists[nodeIdx], 1)

					gotRuleIdx, gotPartIdx := checkAndGetECPartInfo(t, nodeObjLists[nodeIdx][0])
					require.EqualValues(t, i, gotRuleIdx)
					require.EqualValues(t, j, gotPartIdx)

					parts = append(parts, nodeObjLists[nodeIdx][0])
				} else {
					require.Empty(t, nodeObjLists[nodeIdx])
				}
				nodeIdx++
			}

			restoredObj := checkAndGetObjectFromECParts(t, maxObjectSize, ecRules[i], parts)

			assertObjectIntegrity(t, restoredObj, false)
			require.Equal(t, expectedECParent.GetContainerID(), restoredObj.GetContainerID())
			require.Equal(t, sessionTokenV2, restoredObj.SessionTokenV2())
			require.Equal(t, sessionTokenV2.Issuer(), restoredObj.Owner())
			require.EqualValues(t, currentEpoch, restoredObj.CreationEpoch())
			require.Equal(t, object.TypeRegular, restoredObj.Type())
			require.Equal(t, expectedECParent.Attributes(), restoredObj.Attributes())
			require.False(t, restoredObj.HasParent())
			require.True(t, bytes.Equal(expectedECParent.Payload(), restoredObj.Payload()))

			continue
		}

		for range env.nodeLists[i] {
			require.Empty(t, nodeObjLists[nodeIdx])
			nodeIdx++
		}
	}
}

func testPostInitialPlacementEC(t *testing.T, ecRules []iec.Rule, ip netmap.InitialPlacementPolicy, localList int) {
	creator := usertest.User()

	cnrECRules := make([]netmap.ECRule, len(ecRules))
	for i := range ecRules {
		cnrECRules[i] = netmap.NewECRule(uint32(ecRules[i].DataPartNum), uint32(ecRules[i].ParityPartNum))
	}

	var pp netmap.PlacementPolicy
	pp.SetECRules(cnrECRules)
	pp.SetInitial(ip)

	var cnr container.Container
	cnr.SetPlacementPolicy(pp)
	env := newPlacementTestEnv(t, cnr, nil, ecRules, true, true)
	nodeIdx := nodeIndexForList(env.nodeLists, localList)
	sessionTokenV2 := newSessionTokenV2ForNode(t, env.cluster, env.nodeLists, localList, creator)
	obj := newSessionRegularObject(creator.ID)

	var expectedECParent object.Object
	obj.CopyTo(&expectedECParent)
	attachECHashes(t, &expectedECParent, ecRules)

	storeObjectWithSession(t, env.cluster.nodeServices[nodeIdx], obj, nil, sessionTokenV2)

	require.Eventually(t, func() bool {
		nodeObjLists := env.cluster.allStoredObjects()
		nodeOff := 0
		for i := range env.nodeLists {
			totalParts := int(ecRules[i].DataPartNum + ecRules[i].ParityPartNum)
			for j := range env.nodeLists[i] {
				nodeObjects := nodeObjLists[nodeOff+j]
				if j < totalParts {
					if len(nodeObjects) != 1 {
						return false
					}
				} else if len(nodeObjects) != 0 {
					return false
				}
			}
			nodeOff += len(env.nodeLists[i])
		}

		return true
	}, time.Second, 10*time.Millisecond)

	nodeObjLists := env.cluster.allStoredObjects()
	nodeIdx = 0
	for i := range env.nodeLists {
		var parts []object.Object

		for j := range env.nodeLists[i] {
			if j < int(ecRules[i].DataPartNum+ecRules[i].ParityPartNum) {
				require.Len(t, nodeObjLists[nodeIdx], 1)

				gotRuleIdx, gotPartIdx := checkAndGetECPartInfo(t, nodeObjLists[nodeIdx][0])
				require.EqualValues(t, i, gotRuleIdx)
				require.EqualValues(t, j, gotPartIdx)

				parts = append(parts, nodeObjLists[nodeIdx][0])
			} else {
				require.Empty(t, nodeObjLists[nodeIdx])
			}
			nodeIdx++
		}

		restoredObj := checkAndGetObjectFromECParts(t, maxObjectSize, ecRules[i], parts)

		assertObjectIntegrity(t, restoredObj, false)
		require.Equal(t, expectedECParent.GetContainerID(), restoredObj.GetContainerID())
		require.Equal(t, sessionTokenV2, restoredObj.SessionTokenV2())
		require.Equal(t, sessionTokenV2.Issuer(), restoredObj.Owner())
		require.EqualValues(t, currentEpoch, restoredObj.CreationEpoch())
		require.Equal(t, object.TypeRegular, restoredObj.Type())
		require.Equal(t, expectedECParent.Attributes(), restoredObj.Attributes())
		require.False(t, restoredObj.HasParent())
		require.True(t, bytes.Equal(expectedECParent.Payload(), restoredObj.Payload()))
	}
}

func testInitialPlacement(t *testing.T, repRules []uint, ecRules []iec.Rule, ip netmap.InitialPlacementPolicy, localList int, repNodes map[int][]int, ecLists []int) {
	creator := usertest.User()

	ecRulesP := make([]netmap.ECRule, len(ecRules))
	for i := range ecRules {
		ecRulesP[i].SetDataPartNum(uint32(ecRules[i].DataPartNum))
		ecRulesP[i].SetParityPartNum(uint32(ecRules[i].ParityPartNum))
	}

	var pp netmap.PlacementPolicy
	pp.SetECRules(ecRulesP)
	pp.SetInitial(ip)

	var cnr container.Container
	cnr.SetPlacementPolicy(pp)

	nodeCounts := make([]uint, len(repRules)+len(ecRules))
	for i := range nodeCounts {
		const cbf = 3 // default
		if i < len(repRules) {
			nodeCounts[i] = repRules[i] * cbf
		} else {
			rule := ecRules[i-len(repRules)]
			nodeCounts[i] = uint(rule.DataPartNum+rule.ParityPartNum) * cbf
		}
	}

	nodeLists := allocNodes(nodeCounts)

	cluster := testCluster{
		nodeServices:      make(nodeServices, islices.TwoDimSliceElementCount(nodeLists)),
		nodeNetworks:      make([]mockNetwork, islices.TwoDimSliceElementCount(nodeLists)),
		nodeSessions:      make([]mockNodeSession, islices.TwoDimSliceElementCount(nodeLists)),
		nodeLocalStorages: make([]inMemLocalStorage, islices.TwoDimSliceElementCount(nodeLists)),
	}

	blankNodeState := mockNetwork{
		mockNodeState: mockNodeState{
			epoch: currentEpoch,
		},
		cnrNodes: mockContainerNodes{
			unsorted:  nodeLists,
			sorted:    nodeLists,
			repCounts: repRules,
			ecRules:   ecRules,
		},
	}

	var nodeIdx int
	for i := range nodeLists {
		for j := range nodeLists[i] {
			nodeSigner := neofscryptotest.Signer()
			nodeLists[i][j].SetPublicKey(nodeSigner.PublicKeyBytes)

			cluster.nodeNetworks[nodeIdx] = blankNodeState
			cluster.nodeNetworks[nodeIdx].localPub = nodeSigner.PublicKeyBytes

			cluster.nodeSessions[nodeIdx] = mockNodeSession{
				signer:    nodeSigner,
				expiresAt: cluster.nodeNetworks[nodeIdx].epoch + 1,
			}

			cluster.nodeServices[nodeIdx] = newServiceClient(t, NewService(&cluster.nodeNetworks[nodeIdx], nil,
				quotas{math.MaxUint64, math.MaxUint64},
				&payments{},
				WithSessionsCache(isessions.NewObjectSessionsCache(1)),
				WithLogger(zaptest.NewLogger(t).With(zap.Int("node", nodeIdx))),
				WithKeyStorage(objutil.NewKeyStorage(&nodeSigner.ECDSAPrivateKey, cluster.nodeSessions[nodeIdx], &cluster.nodeNetworks[i])),
				WithObjectStorage(&cluster.nodeLocalStorages[nodeIdx]),
				WithMaxSizeSource(mockMaxSize(maxObjectSize)),
				WithContainerSource(mockContainer(cnr)),
				WithNetworkState(&cluster.nodeNetworks[nodeIdx]),
				WithClientConstructor(cluster.nodeServices),
				WithSplitChainVerifier(mockSplitVerifier{}),
				WithPostPlacementReplicator(mockPostPlacementReplicator{}),
				WithTombstoneVerifier(mockTombstoneVerifier{}),
			))

			nodeIdx++
		}
	}

	sessionTokenV2 := newSessionTokenV2(t, cidtest.ID(), creator, nil, []sessionv2.Verb{sessionv2.VerbObjectPut})

	nodeIdx = 0
	if localList >= 0 {
		for i := range nodeLists {
			nodeIdx += len(nodeLists[i])
			if i == localList {
				nodeIdx--
				break
			}
		}
	}

	pk := cluster.nodeSessions[nodeIdx].signer.ECDSAPrivateKey.PublicKey
	require.NoError(t, sessionTokenV2.SetSubjects([]sessionv2.Target{sessionv2.NewTargetUser(user.NewFromECDSAPublicKey(pk))}))
	require.NoError(t, sessionTokenV2.Sign(creator))

	obj := *object.New(cidtest.ID(), creator.ID)
	obj.SetPayload([]byte("Hello, world!"))
	obj.SetPayloadSize(uint64(len(obj.Payload())))
	obj.SetAttributes(
		object.NewAttribute("attr1", "val1"),
		object.NewAttribute("attr2", "val2"),
	)

	storeObjectWithSession(t, cluster.nodeServices[nodeIdx], obj, nil, sessionTokenV2)

	var expectedECParent object.Object
	obj.CopyTo(&expectedECParent)
	attachECHashes(t, &expectedECParent, ecRules)

	nodeObjLists := cluster.allStoredObjects()

	var nodeOff int
	for i := range nodeLists {
		if i < len(repRules) {
			for j := range nodeLists[i] {
				nodeIdx := nodeOff + j
				if slices.Contains(repNodes[i], j) {
					require.Len(t, nodeObjLists[nodeIdx], 1)
					storedObj := nodeObjLists[nodeIdx][0]
					assertObjectIntegrity(t, storedObj, false)
					require.Equal(t, obj.Payload(), storedObj.Payload())
					require.Equal(t, obj.Attributes(), storedObj.Attributes())
				} else {
					require.Empty(t, nodeObjLists[nodeIdx])
				}
			}
		} else {
			if slices.Contains(ecLists, i) {
				var parts []object.Object

				for j := range nodeLists[i] {
					nodeIdx := nodeOff + j
					if j < int(ecRules[i].DataPartNum+ecRules[i].ParityPartNum) {
						require.Len(t, nodeObjLists[nodeIdx], 1)

						gotRuleIdx, gotPartIdx := checkAndGetECPartInfo(t, nodeObjLists[nodeIdx][0])
						require.EqualValues(t, i, gotRuleIdx)
						require.EqualValues(t, j, gotPartIdx)

						parts = append(parts, nodeObjLists[nodeIdx][0])
					} else {
						require.Empty(t, nodeObjLists[nodeIdx])
					}
				}

				restoredObj := checkAndGetObjectFromECParts(t, maxObjectSize, ecRules[i], parts)

				assertObjectIntegrity(t, restoredObj, false)
				require.Equal(t, expectedECParent.GetContainerID(), restoredObj.GetContainerID())
				require.Equal(t, sessionTokenV2, restoredObj.SessionTokenV2())
				require.Equal(t, sessionTokenV2.Issuer(), restoredObj.Owner())
				require.EqualValues(t, currentEpoch, restoredObj.CreationEpoch())
				require.Equal(t, object.TypeRegular, restoredObj.Type())
				require.Equal(t, expectedECParent.Attributes(), restoredObj.Attributes())
				require.False(t, restoredObj.HasParent())
				require.True(t, bytes.Equal(expectedECParent.Payload(), restoredObj.Payload()))
			} else {
				for j := range nodeLists[i] {
					require.Empty(t, nodeObjLists[nodeOff+j])
				}
			}
		}

		nodeOff += len(nodeLists[i])
	}
}
