package getsvc

import (
	"errors"

	inetmap "github.com/nspcc-dev/neofs-node/internal/netmap"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	"go.uber.org/zap"
)

func (exec *execCtx) processNode(info netmap.NodeInfo) bool {
	var nodeLog = inetmap.ZapEndpoints(info)

	exec.log.Debug("processing node...", nodeLog)

	remoteClient, err := exec.svc.clientCache.get(exec.context(), info)
	if err != nil {
		exec.status = statusUndefined
		exec.err = err
		exec.log.Debug("could not construct remote node client", zap.Error(err))
		return false
	}

	obj, reader, err := remoteClient.getObject(exec)

	var errSplitInfo *object.SplitInfoError

	switch {
	default:
		exec.status = statusUndefined
		exec.err = apistatus.ErrObjectNotFound

		exec.log.Debug("remote call failed", nodeLog, zap.Error(err))
	case err == nil:
		exec.status = statusOK
		exec.err = nil

		// both object and err are nil only if the original
		// request was forwarded to another node and the object
		// has already been streamed to the requesting party,
		// or it is a GETRANGEHASH forwarded request whose
		// response is not an object
		if obj != nil || reader != nil {
			exec.collectedHeader = obj
			exec.collectedReader = reader
			if !exec.collectOnly {
				exec.writeCollectedObject()
			}
		}
	case errors.Is(err, apistatus.ErrNodeUnderMaintenance):
		// says nothing about the object, other nodes may have it
		exec.status = statusUndefined
		exec.err = err
	case errors.Is(err, apistatus.Error) && !errors.Is(err, apistatus.ErrObjectNotFound):
		exec.status = statusAPIResponse
		exec.err = err
	case errors.As(err, &errSplitInfo):
		exec.status = statusVIRTUAL
		mergeSplitInfo(exec.splitInfo(), errSplitInfo.SplitInfo())
		exec.err = object.NewSplitInfoError(exec.infoSplit)
	}

	return exec.status != statusUndefined
}
