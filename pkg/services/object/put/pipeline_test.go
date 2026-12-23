package putsvc

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	"github.com/nspcc-dev/neofs-node/internal/testutil"
	"github.com/nspcc-dev/neofs-node/pkg/services/object/common"
	objutil "github.com/nspcc-dev/neofs-node/pkg/services/object/util"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	sessionv2 "github.com/nspcc-dev/neofs-sdk-go/session/v2"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/stretchr/testify/require"
)

type blockedChildStore struct {
	ObjectStorage
	first   chan struct{}
	release chan struct{}
	fail    bool
}

func (s *blockedChildStore) Put(ctx context.Context, obj *object.Object, bin []byte) error {
	if obj.Type() == object.TypeRegular && obj.Parent().GetFirstID().IsZero() {
		close(s.first)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.release:
		}
		if s.fail {
			return errors.New("first child failed")
		}
	}
	return s.ObjectStorage.Put(ctx, obj, bin)
}

func newECChildStream(t *testing.T, ctx context.Context, store *blockedChildStore) (*Streamer, *testCluster) {
	t.Helper()
	var ec netmap.ECRule
	ec.SetDataPartNum(3)
	ec.SetParityPartNum(1)
	var policy netmap.PlacementPolicy
	policy.SetECRules([]netmap.ECRule{ec})
	var cnr container.Container
	cnr.SetPlacementPolicy(policy)
	cluster := newTestClusterForRepPolicyWithContainer(t, 4, 0, 0, cnr)
	rule := iec.Rule{DataPartNum: 3, ParityPartNum: 1}
	for i := range cluster.nodeNetworks {
		nodes := &cluster.nodeNetworks[i].cnrNodes
		nodes.repCounts = nil
		nodes.ecRules = []iec.Rule{rule}
	}
	svc := cluster.nodeServices[0].svc
	store.ObjectStorage = svc.localStore
	store.first = make(chan struct{})
	store.release = make(chan struct{})
	svc.localStore = store
	owner := usertest.User()
	obj := object.New(cidtest.ID(), owner.UserID())
	token := newSessionTokenV2(t, obj.GetContainerID(), owner, cluster.nodeSessions, []sessionv2.Verb{sessionv2.VerbObjectPut})
	commonPrm := objutil.CommonPrmFromRequest(2, common.RequestTokens{Session: token})
	stream, err := svc.Put(ctx)
	require.NoError(t, err)
	require.NoError(t, stream.Init(new(PutInitPrm).WithObject(obj).WithCommonPrm(commonPrm)))

	return stream, cluster
}

func TestECChildPipeline(t *testing.T) {
	for _, tc := range []struct {
		name string
		fail bool
	}{
		{name: "success"},
		{name: "first child failed", fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			store := &blockedChildStore{fail: tc.fail}
			stream, cluster := newECChildStream(t, ctx, store)
			payload := testutil.RandByteSlice(5*maxObjectSize + 1)
			// The first child is blocked in storage. The slicer can still
			// receive the next full child and release the caller's buffer.
			buf := bytes.Clone(payload[:2*maxObjectSize])
			require.NoError(t, stream.SendChunk(new(PutChunkPrm).WithChunk(buf)))
			clear(buf)
			select {
			case <-store.first:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			close(store.release)
			err := stream.SendChunk(new(PutChunkPrm).WithChunk(payload[2*maxObjectSize:]))
			if tc.fail {
				require.ErrorIs(t, err, apistatus.ErrIncomplete)
				require.ErrorIs(t, stream.SendChunk(new(PutChunkPrm).WithChunk(payload[:1])), err)
				id, closeErr := stream.Close()
				require.ErrorIs(t, closeErr, err)
				require.Zero(t, id)
				for _, objs := range cluster.allStoredObjects() {
					for _, part := range objs {
						require.Equal(t, object.TypeRegular, part.Type())
						require.Zero(t, part.Parent().GetFirstID())
					}
				}
				require.True(t, stream.childBudget.TryAcquire(maxPendingChildBytes))
				return
			}
			require.NoError(t, err)
			id, err := stream.Close()
			require.NoError(t, err)

			rule := iec.Rule{DataPartNum: 3, ParityPartNum: 1}
			parts := make(map[oid.ID][]object.Object)
			var link object.Link
			for _, objs := range cluster.allStoredObjects() {
				for _, part := range objs {
					if part.Type() == object.TypeLink {
						require.Equal(t, id, part.GetParentID())
						require.NoError(t, link.Unmarshal(part.Payload()))
						continue
					}
					key := part.GetParentID()
					if parts[key] == nil {
						parts[key] = make([]object.Object, 4)
					}
					_, idx := checkAndGetECPartInfo(t, part)
					parts[key][idx] = part
				}
			}
			var got []byte
			for _, child := range link.Objects() {
				obj := checkAndGetObjectFromECParts(t, maxObjectSize, rule, parts[child.ObjectID()])
				got = append(got, obj.Payload()...)
			}
			require.Equal(t, payload, got)
			require.True(t, stream.childBudget.TryAcquire(maxPendingChildBytes))
		})
	}
}

func TestECChildPipelineDrain(t *testing.T) {
	chunk := new(PutChunkPrm).WithChunk(make([]byte, maxObjectSize+1))

	t.Run("failure before link", func(t *testing.T) {
		store := &blockedChildStore{fail: true}
		stream, cluster := newECChildStream(t, t.Context(), store)
		close(store.release)
		require.NoError(t, stream.SendChunk(chunk))
		id, err := stream.Close()
		require.ErrorIs(t, err, apistatus.ErrIncomplete)
		require.Zero(t, id)
		for _, objs := range cluster.allStoredObjects() {
			for _, part := range objs {
				require.Equal(t, object.TypeRegular, part.Type())
				require.Zero(t, part.Parent().GetFirstID())
			}
		}
		require.True(t, stream.childBudget.TryAcquire(maxPendingChildBytes))
	})

	t.Run("budget exhausted", func(t *testing.T) {
		store := &blockedChildStore{fail: true}
		stream, _ := newECChildStream(t, t.Context(), store)
		require.True(t, stream.childBudget.TryAcquire(maxPendingChildBytes))
		close(store.release)
		require.ErrorIs(t, stream.SendChunk(chunk), apistatus.ErrIncomplete)
	})

	t.Run("abandoned stream", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		store := new(blockedChildStore)
		stream, _ := newECChildStream(t, ctx, store)
		require.NoError(t, stream.SendChunk(chunk))
		select {
		case <-store.first:
		case <-time.After(10 * time.Second):
			t.Fatal("first child did not reach storage")
		}
		cancel()
		// A receive error aborts a PUT without calling Close.
		timeout, stop := context.WithTimeout(t.Context(), 10*time.Second)
		defer stop()
		require.NoError(t, stream.childBudget.Acquire(timeout, maxPendingChildBytes))
	})
}
