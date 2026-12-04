package deletesvc

import (
	"fmt"
	"strconv"
	"time"

	"github.com/nspcc-dev/neofs-sdk-go/object"
	"go.uber.org/zap"
)

func (exec *execCtx) executeLocal() {
	exec.log.Debug("forming tombstone structure...")

	ok := exec.formTombstone()
	if !ok {
		return
	}

	exec.log.Debug("tombstone structure successfully formed, saving...")

	exec.saveTombstone()
}

func (exec *execCtx) formTombstone() (ok bool) {
	tsLifetimeEpochs, tsLifetimeSeconds, err := exec.svc.netInfo.TombstoneLifetime()
	if err != nil {
		exec.status = statusUndefined
		exec.err = err

		exec.log.Debug("could not read tombstone lifetime config",
			zap.Error(err),
		)

		return false
	}

	// By default make local node the tombstone object owner.
	var owner = exec.svc.netInfo.LocalNodeID()

	tokenSession := exec.commonParameters().SessionToken()
	if tokenSession != nil {
		owner = tokenSession.Issuer()
	}

	exec.tombstoneObj = object.New(exec.containerID(), owner)

	if tsLifetimeSeconds > 0 {
		now := exec.prm.time.Now()
		err := exec.tombstoneObj.SetExpirationTime(now.Add(time.Duration(tsLifetimeSeconds) * time.Second))
		if err != nil {
			exec.status = statusUndefined
			exec.err = fmt.Errorf("setting timbstone expiration time ('%s' + %d seconds): %w",
				now, tsLifetimeSeconds, err)

			exec.log.Debug("setting tombstone expiration time",
				zap.Time("now", now),
				zap.Uint64("tsLifetime", tsLifetimeSeconds),
				zap.Error(err),
			)

			return false
		}
	} else {
		var a object.Attribute
		a.SetKey(object.AttributeExpirationEpoch) //nolint:staticcheck
		a.SetValue(strconv.FormatUint(exec.svc.netInfo.CurrentEpoch()+tsLifetimeEpochs, 10))
		exec.tombstoneObj.SetAttributes(a)
		exec.tombstoneObj.AssociateDeleted(exec.address().Object())
	}

	return true
}
