package getsvc

import (
	"context"
	"errors"

	inetmap "github.com/nspcc-dev/neofs-node/internal/netmap"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"go.uber.org/zap"
)

func (exec *execCtx) executeOnContainer() {
	exec.log.Debug("trying to execute in container...")

	addr := exec.address()

	nodeLists := exec.nodeLists
	primaryCounts := exec.repRules
	if nodeLists == nil {
		var err error
		nodeLists, primaryCounts, _, err = exec.svc.neoFSNet.GetNodesForObject(addr)
		if err != nil {
			exec.status = statusUndefined
			exec.err = err
			exec.log.Debug("failed to list storage nodes for the object", zap.Error(err))
			exec.logOtherError()
			return
		}
	}

	var localDone bool
	execLocal := func() bool {
		if localDone {
			return false
		}
		localDone = true
		return exec.executeLocal()
	}

	// try local node first if it is a primary holder
	for i, n := range primaryCounts {
		if inetmap.NodeSetContainsPublicKeyFunc(nodeLists[i][:n], exec.svc.neoFSNet.IsLocalNodePublicKey) {
			if execLocal() {
				return
			}
		}
	}

	ctx, cancel := context.WithCancel(exec.context())
	defer cancel()

	exec.status = statusUndefined
	mProcessedNodes := make(map[string]struct{})
	var maintenanceErr error
	var j, jLim uint
	primary := true

	for i := 0; i < len(primaryCounts); i++ { // do not use for-range!
		if primary {
			j, jLim = 0, primaryCounts[i]
		} else {
			j, jLim = primaryCounts[i], uint(len(nodeLists[i]))
		}

		for ; j < jLim; j++ {
			select {
			case <-ctx.Done():
				exec.log.Debug("interrupt placement iteration by context",
					zap.Error(ctx.Err()),
				)
				if exec.err == nil {
					exec.err = ctx.Err()
				}
				exec.logOtherError()
				return
			default:
			}

			bKey := nodeLists[i][j].PublicKey()
			strKey := string(bKey)
			if _, ok := mProcessedNodes[strKey]; ok {
				continue
			}

			if exec.svc.neoFSNet.IsLocalNodePublicKey(bKey) {
				if execLocal() {
					return
				}
				continue
			}

			mProcessedNodes[strKey] = struct{}{}

			// TODO: #1142 consider parallel execution
			// TODO: #1142 consider optimization: if status == SPLIT we can continue until
			//  we reach the best result - split info with linking object ID.
			if exec.processNode(nodeLists[i][j]) {
				exec.log.Debug("completing the operation")
				exec.analyzeContainerStatus()
				if exec.responseStarted || !errors.Is(exec.err, errNoLinkNoLastPart) {
					return
				}
			} else if errors.Is(exec.err, apistatus.ErrNodeUnderMaintenance) {
				maintenanceErr = exec.err
			}
		}

		if primary && i == len(primaryCounts)-1 {
			// switch to reserve nodes
			primary = false
			i = -1
		}
	}

	// Local node is not in the container now. But it can still store the object.
	// One scenario is when the container nodes have changed, the local node is no
	// longer in it, and the object hasn't migrated yet. To cover such cases, lookup
	// local storage as a last-ditch effort to find the object.
	if execLocal() || maintenanceErr == nil || exec.responseStarted {
		return
	}

	// No definite answer, and a node under maintenance may have the object.
	if exec.status == statusUndefined || exec.status == statusNotFound {
		exec.status = statusAPIResponse
		exec.err = maintenanceErr
	}
}
