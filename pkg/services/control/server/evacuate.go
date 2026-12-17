package control

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	"github.com/nspcc-dev/neofs-node/pkg/services/control"
	"github.com/nspcc-dev/neofs-node/pkg/services/replicator"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *Server) EvacuateShard(ctx context.Context, req *control.EvacuateShardRequest) (*control.EvacuateShardResponse, error) {
	err := s.isValidRequest(req)
	if err != nil {
		return nil, status.Error(codes.PermissionDenied, err.Error())
	}

	// check availability
	err = s.ready()
	if err != nil {
		return nil, err
	}

	shardIDs, err := s.getShardIDList(req.GetBody().GetShard_ID())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	count, err := s.storage.Evacuate(ctx, shardIDs, req.GetBody().GetIgnoreErrors(), s.replicate)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	resp := &control.EvacuateShardResponse{
		Body: &control.EvacuateShardResponse_Body{
			Count: uint32(count),
		},
	}

	err = SignMessage(s.key, resp)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return resp, nil
}

func (s *Server) replicate(addr oid.Address, obj *object.Object) error {
	cid := obj.GetContainerID()
	if cid.IsZero() {
		// Return nil to prevent situations where a shard can't be evacuated
		// because of a single bad/corrupted object.
		return nil
	}

	pl, err := s.placement.GetContainerPlacement(cid)
	if err != nil {
		return fmt.Errorf("can't build a list of container nodes: %w", err)
	}

	pi, isECPart := obj.GetECPartInfo()

	var nodes []netmap.NodeInfo

	if isECPart {
		ecRules := pl.ECRules
		ruleIdx := pi.RuleIndex()

		if ruleIdx >= uint32(len(ecRules)) { // covers non-EC container
			s.log.Error("rule index overflows total number of EC rules in part object", zap.Stringer("object", addr),
				zap.Uint32("ruleIdx", pi.RuleIndex()), zap.Int("totalRules", len(ecRules)))
			return nil // skip object
		}

		totalECParts := int(ecRules[ruleIdx].DataPartNum + ecRules[ruleIdx].ParityPartNum)
		partIdx := pi.PartIndex()

		if partIdx >= uint32(totalECParts) {
			s.log.Error("part index overflows total number of EC parts in part object", zap.Stringer("object", addr),
				zap.Uint32("partIdx", partIdx), zap.Int("totalParts", totalECParts))
			return nil // skip object
		}

		n := pl.NodeSets[ruleIdx]
		for i := range iec.NodeSequenceForPart(int(partIdx), totalECParts, len(n)) {
			if s.nodeState.IsLocalNodePublicKey(n[i].PublicKey()) {
				break
			}
			nodes = append(nodes, n[i])
		}
	} else {
		nodes = slices.Concat(pl.NodeSets...)
		bs := (*keys.PublicKey)(&s.key.PublicKey).Bytes()
		nodes = slices.DeleteFunc(nodes, func(info netmap.NodeInfo) bool {
			return bytes.Equal(info.PublicKey(), bs)
		})
	}

	var res replicatorResult
	var task replicator.Task
	task.SetObject(obj)
	task.SetObjectAddress(addr)
	task.SetCopiesNumber(1)
	task.SetNodes(nodes)
	s.replicator.HandleTask(context.TODO(), task, &res)

	if res.count == 0 {
		return errors.New("object was not replicated")
	}
	return nil
}

type replicatorResult struct {
	count int
}

// SubmitSuccessfulReplication implements the replicator.TaskResult interface.
func (r *replicatorResult) SubmitSuccessfulReplication(_ netmap.NodeInfo) {
	r.count++
}
