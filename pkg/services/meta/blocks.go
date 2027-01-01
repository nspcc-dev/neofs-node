package meta

import (
	"context"
	"time"

	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"go.uber.org/zap"
)

func (m *Meta) blockHandler(ctx context.Context, c *containerChain) {
	var prevBlockFetchTime time.Time
	for {
		if len(c.bCh) >= chainBuffSize-1 {
			c.l.Warn("block header buffer has been completely filled")
		}

		select {
		case <-ctx.Done():
			return
		case b := <-c.bCh:
			var (
				firstIteration     = prevBlockFetchTime.IsZero()
				blockReceivedAfter = time.Since(prevBlockFetchTime)
			)
			prevBlockFetchTime = time.Now()

			h := b.Hash()
			ind := b.Index
			c.l.Debug("received block", zap.Stringer("block hash", h), zap.Uint32("index", ind))

			c.height.Store(ind)

			if !firstIteration {
				m.metrics.newBlockFetchTime.Observe(blockReceivedAfter.Seconds())
			}
		}
	}
}

func (m *Meta) notificationHandler(ctx context.Context, c *containerChain) {
	magic := c.Magic()
	for {
		if len(c.evsCh) >= chainBuffSize-1 {
			c.l.Warn("notification buffer has been completely filled")
		}

		select {
		case <-ctx.Done():
			return
		case n := <-c.evsCh:
			switch n.Name {
			case objPutEvName:
				ev, err := parseObjNotification(*n)
				if err != nil {
					c.l.Error("invalid object notification received", zap.Stringer("tx", n.Container), zap.Error(err))
					continue
				}

				if ev.network != magic {
					c.l.Warn("skipping object notification with wrong magic number",
						zap.Stringer("tx", n.Container), zap.Uint32("expected", magic),
						zap.Uint32("got", ev.network))
					continue
				}

				if ev.cID != c.cnr {
					c.l.Warn("skipping object notification of another container",
						zap.Stringer("tx", n.Container), zap.Stringer("got", ev.cID))
					continue
				}

				addr := oid.NewAddress(ev.cID, ev.oID)
				m.notifier.notifyReceived(ctx, addr, c.height.Load())

				c.l.Debug("object notification successfully handled", zap.Stringer("tx", n.Container), zap.Stringer("address", addr))
			default:
				c.l.Debug("skip notification", zap.Stringer("tx", n.Container), zap.String("event name", n.Name))
				continue
			}
		}
	}
}
