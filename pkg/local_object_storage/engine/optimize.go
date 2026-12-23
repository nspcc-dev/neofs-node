package engine

import (
	"context"
	"errors"

	ierrors "github.com/nspcc-dev/neofs-node/internal/errors"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"go.uber.org/zap"
)

// OptimizeShardLocation moves an object to its most preferred shard according
// to HRW ordering by placementID and marks its copies on all other listed shards
// as redundant. placementID must be the parent ID for EC parts and the object's
// own ID otherwise. addr always identifies the physical object being moved.
//
// The source copies are marked only after the object is known to exist on the
// preferred shard. The operation therefore never removes the last local copy
// when the destination cannot accept the object. Nothing is done if the
// preferred shard is read-only: it cannot take the object, and a copy on it
// leaves the node with the shard, e.g. after an evacuation.
//
// It returns true if it copied the object to the preferred shard. It returns
// false when the object was already there.
//
// Returns an error if executions are blocked (see BlockExecution), no listed
// source shard contains the object, or optimization/marking fails.
func (e *StorageEngine) OptimizeShardLocation(_ context.Context, addr oid.Address, placementID oid.ID, shardIDs []string) (bool, error) {
	e.blockMtx.RLock()
	defer e.blockMtx.RUnlock()

	if e.blockErr != nil {
		return false, e.blockErr
	}
	if len(shardIDs) == 0 {
		return false, errShardNotFound
	}

	shards := e.sortedShards(placementID)
	if len(shards) == 0 {
		return false, errShardNotFound
	}

	target := shards[0]
	targetID := target.ID().String()
	if len(shardIDs) == 1 && shardIDs[0] == targetID {
		return false, nil
	}
	if target.GetMode().ReadOnly() {
		return false, nil
	}

	// The copy on the preferred shard is the one to keep. It can be marked as
	// redundant itself, to a copy on a shard that was preferred before.
	exists, err := target.UnmarkRedundant(addr)
	if err != nil && !errors.Is(err, apistatus.ErrObjectNotFound) {
		return false, err
	}

	moved := false
	if !exists {
		var (
			obj           *object.Object
			sourceShardID string
		)
		for _, sourceID := range shardIDs {
			if sourceID == targetID {
				continue
			}

			source := e.getShard(sourceID)
			if source.Shard == nil {
				continue
			}

			obj, err = source.Get(addr, false)
			if err == nil {
				sourceShardID = sourceID
				break
			}
			if !errors.Is(err, apistatus.ErrObjectNotFound) {
				return false, err
			}
		}
		if obj == nil {
			return false, apistatus.ObjectNotFound{}
		}

		err = e.putToShard(target, addr, obj, nil)
		if err != nil && !errors.Is(err, ierrors.ErrObjectExists) {
			return false, err
		}
		moved = err == nil
		if moved {
			e.log.Info("moved local object to preferred shard",
				zap.Stringer("object", addr),
				zap.String("source_shard", sourceShardID),
				zap.String("target_shard", targetID))
		}
	}

	if target.GetMode().ReadOnly() {
		return moved, nil
	}

	for _, sourceID := range shardIDs {
		if sourceID == targetID {
			continue
		}

		source := e.getShard(sourceID)
		if source.Shard == nil {
			continue
		}

		if err = source.MarkGarbage(addr.Container(), []oid.ID{addr.Object()}, GarbageMarkRedundant); err != nil {
			return false, err
		}
		e.log.Info("marked redundant local object copy",
			zap.Stringer("object", addr),
			zap.String("keeper_shard", targetID),
			zap.String("redundant_shard", sourceID))
	}

	return moved, nil
}
