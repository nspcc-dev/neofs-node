package engine

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor/fstree"
	meta "github.com/nspcc-dev/neofs-node/pkg/local_object_storage/metabase"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/shard"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/shard/mode"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
)

func newEngineEvacuate(t *testing.T, shardNum int, objPerShard int) (*StorageEngine, []blobstor.ID, []*object.Object) {
	var (
		dir = t.TempDir()
		e   = New(
			WithLogger(zaptest.NewLogger(t)),
		)
		err error
		ids = make([]blobstor.ID, shardNum)
	)
	registerEngineCleanup(t, e)

	for i := range ids {
		ids[i], err = e.AddShard(
			shard.WithLogger(zaptest.NewLogger(t)),
			shard.WithBlobstor(fstree.New(
				fstree.WithPath(filepath.Join(dir, strconv.Itoa(i))),
				fstree.WithDepth(1)),
			),
			shard.WithMetaBaseOptions(
				meta.WithPath(filepath.Join(dir, fmt.Sprintf("%d.metabase", i))),
				meta.WithPermissions(0700),
				meta.WithEpochState(epochState{}),
				meta.WithMaxBatchDelay(time.Microsecond),
			))
		require.NoError(t, err)
	}
	require.NoError(t, e.Init())

	objects := make([]*object.Object, 0, objPerShard*len(ids))
	for i := 0; ; i++ {
		objects = append(objects, generateObjectWithCID(cidtest.ID()))

		err := e.Put(context.Background(), objects[i], nil)
		require.NoError(t, err)

		res, err := e.shards[ids[len(ids)-1].String()].List() // nolint:staticcheck
		require.NoError(t, err)
		if len(res) == objPerShard {
			break
		}
	}
	return e, ids, objects
}

func TestEvacuateShard(t *testing.T) {
	const objPerShard = 3

	e, ids, objects := newEngineEvacuate(t, 3, objPerShard)

	evacuateShardID := ids[2].String()

	checkHasObjects := func(t *testing.T) {
		for i := range objects {
			_, err := e.Get(context.Background(), objects[i].Address())
			require.NoError(t, err)
		}
	}

	checkHasObjects(t)

	t.Run("must be read-only", func(t *testing.T) {
		count, err := e.Evacuate(context.Background(), ids[2:3], false, nil)
		require.ErrorIs(t, err, shard.ErrMustBeReadOnly)
		require.Equal(t, 0, count)
	})

	require.NoError(t, e.shards[evacuateShardID].SetMode(mode.ReadOnly))

	count, err := e.Evacuate(context.Background(), ids[2:3], false, nil)
	require.NoError(t, err)
	require.Equal(t, objPerShard, count)

	// We check that all objects are available both before and after shard removal.
	// First case is a real-world use-case. It ensures that an object can be put in presence
	// of all metabase checks/marks.
	// Second case ensures that all objects are indeed moved and available.
	checkHasObjects(t)

	// Calling it again is OK, but all objects are already moved, so no new PUTs should be done.
	count, err = e.Evacuate(context.Background(), ids[2:3], false, nil)
	require.NoError(t, err)
	require.Equal(t, 0, count)

	checkHasObjects(t)

	require.NoError(t, e.shards[evacuateShardID].Close())
	e.mtx.Lock()
	delete(e.shards, evacuateShardID)
	e.mtx.Unlock()

	checkHasObjects(t)
}

func TestEvacuateShard_RemovedObject(t *testing.T) {
	for _, tc := range []struct {
		name   string
		remove func(*testing.T, *StorageEngine, *object.Object)
		err    error
	}{
		{name: "tombstone", err: apistatus.ErrObjectAlreadyRemoved,
			remove: func(t *testing.T, e *StorageEngine, obj *object.Object) {
				tomb := generateObjectWithCID(obj.GetContainerID())
				tomb.AssociateDeleted(obj.GetID())
				require.NoError(t, e.Put(context.Background(), tomb, nil))
			}},
		{name: "container", err: apistatus.ErrObjectNotFound,
			remove: func(t *testing.T, e *StorageEngine, obj *object.Object) {
				require.NoError(t, e.InhumeContainer(context.Background(), obj.GetContainerID()))
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, ids, objects := newEngineEvacuate(t, 2, 3)

			evacuated := e.shards[ids[1].String()]
			require.NoError(t, evacuated.SetMode(mode.ReadOnly))

			var (
				removed *object.Object
				onShard int
			)
			for _, obj := range objects {
				if _, err := evacuated.Get(obj.Address(), false); err == nil {
					onShard++
					removed = obj
				}
			}
			require.NotNil(t, removed)

			// The read-only shard misses the removal, the other one records it.
			tc.remove(t, e, removed)

			count, err := e.Evacuate(context.Background(), ids[1:], false, func(addr oid.Address, _ *object.Object) error {
				return fmt.Errorf("unexpected fault handler call for %s", addr)
			})
			require.NoError(t, err)
			require.Equal(t, onShard-1, count)

			_, err = e.shards[ids[0].String()].Get(removed.Address(), false)
			require.ErrorIs(t, err, tc.err)
		})
	}
}

func TestEvacuateNetwork(t *testing.T) {
	var errReplication = errors.New("handler error")

	acceptOneOf := func(objects []*object.Object, maxIter int) func(oid.Address, *object.Object) error {
		var n int
		return func(addr oid.Address, obj *object.Object) error {
			if n == maxIter {
				return errReplication
			}

			n++
			for i := range objects {
				if addr == objects[i].Address() {
					require.Equal(t, objects[i], obj)
					return nil
				}
			}
			require.FailNow(t, "handler was called with an unexpected object: %s", addr)
			panic("unreachable")
		}
	}

	t.Run("single shard", func(t *testing.T) {
		e, ids, objects := newEngineEvacuate(t, 1, 3)
		evacuateShardID := ids[0].String()

		require.NoError(t, e.shards[evacuateShardID].SetMode(mode.ReadOnly))

		count, err := e.Evacuate(context.Background(), ids[0:1], false, nil)
		require.ErrorIs(t, err, errMustHaveTwoShards)
		require.Equal(t, 0, count)

		count, err = e.Evacuate(context.Background(), ids[0:1], false, acceptOneOf(objects, 2))
		require.ErrorIs(t, err, errReplication)
		require.Equal(t, 2, count)
	})
	t.Run("multiple shards, evacuate one", func(t *testing.T) {
		e, ids, objects := newEngineEvacuate(t, 2, 3)

		require.NoError(t, e.shards[ids[0].String()].SetMode(mode.ReadOnly))
		require.NoError(t, e.shards[ids[1].String()].SetMode(mode.ReadOnly))

		count, err := e.Evacuate(context.Background(), ids[1:2], false, acceptOneOf(objects, 2))
		require.ErrorIs(t, err, errReplication)
		require.Equal(t, 2, count)

		t.Run("no errors", func(t *testing.T) {
			count, err := e.Evacuate(context.Background(), ids[1:2], false, acceptOneOf(objects, 3))
			require.NoError(t, err)
			require.Equal(t, 3, count)
		})
	})
	t.Run("multiple shards, evacuate many", func(t *testing.T) {
		e, ids, objects := newEngineEvacuate(t, 4, 5)
		evacuateIDs := ids[1:4]

		var totalCount int
		for _, id := range evacuateIDs {
			res, err := e.shards[id.String()].List() // nolint:staticcheck
			require.NoError(t, err)

			totalCount += len(res)
		}

		for i := range ids {
			require.NoError(t, e.shards[ids[i].String()].SetMode(mode.ReadOnly))
		}

		count, err := e.Evacuate(context.Background(), evacuateIDs, false, acceptOneOf(objects, totalCount-1))
		require.ErrorIs(t, err, errReplication)
		require.Equal(t, totalCount-1, count)

		t.Run("no errors", func(t *testing.T) {
			count, err = e.Evacuate(context.Background(), evacuateIDs, false, acceptOneOf(objects, totalCount))
			require.NoError(t, err)
			require.Equal(t, totalCount, count)
		})
	})
}
