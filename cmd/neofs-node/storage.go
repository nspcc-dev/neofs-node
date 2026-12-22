package main

import (
	"context"
	"time"

	"github.com/nspcc-dev/bbolt"
	engineconfig "github.com/nspcc-dev/neofs-node/cmd/neofs-node/config/engine"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor/fstree"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/engine"
	meta "github.com/nspcc-dev/neofs-node/pkg/local_object_storage/metabase"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/shard"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/writecache"
	"github.com/nspcc-dev/neofs-node/pkg/morph/event"
	"github.com/nspcc-dev/neofs-node/pkg/morph/event/netmap"
	getsvc "github.com/nspcc-dev/neofs-node/pkg/services/object/get"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"go.uber.org/zap"
)

func initLocalStorage(c *cfg) {
	ls := engine.New([]engine.Option{
		engine.WithErrorThreshold(uint32(c.appCfg.Storage.ShardROErrorThreshold)),
		engine.WithLogger(c.log),
		engine.WithIgnoreUninitedShards(c.appCfg.Storage.IgnoreUninitedShards),
		engine.WithContainersSource(c.cnrSrc),
		engine.WithMetrics(c.metricsCollector),
	}...)

	addNewEpochAsyncNotificationHandler(c, func(ev event.Event) {
		ls.HandleNewEpoch(ev.(netmap.NewEpoch).EpochNumber())
	})

	subscribeToContainerRemoval(c, func(id cid.ID, owner user.ID) {
		if owner.IsZero() {
			err := ls.InhumeContainer(context.TODO(), id)
			if err != nil {
				c.log.Warn("inhuming container after a chain event",
					zap.Stringer("cID", id), zap.Error(err))
			}
			return
		}
		c.log.Info("caught container removal, marking its local objects for GC...",
			zap.Stringer("container", id), zap.Stringer("owner", owner))

		if err := ls.InhumeContainer(context.TODO(), id); err != nil {
			c.log.Warn("failed to mark local objects from the removed container for GC",
				zap.Stringer("container", id), zap.Error(err))
			return
		}

		c.log.Info("successfully marked local objects from the removed container for GC",
			zap.Stringer("container", id))
	})

	// allocate memory for the service;
	// service will be created later
	c.cfgObject.getSvc = new(getsvc.Service)

	var shardsAttached int
	for _, optsWithMeta := range c.shardOpts() {
		id, err := ls.AddShard(optsWithMeta.shOpts...)
		if err != nil {
			c.log.Error("failed to attach shard to engine", zap.Error(err))
		} else {
			shardsAttached++
			c.log.Info("shard attached to engine", zap.Stringer("id", id))
		}
	}
	if shardsAttached == 0 {
		fatalOnErr(engineconfig.ErrNoShardConfigured)
	}

	c.cfgObject.cfgLocalStorage.localStorage = ls

	c.onShutdown(func() {
		c.log.Info("closing components of the storage engine...")

		err := ls.Close()
		if err != nil {
			c.log.Info("storage engine closing failure",
				zap.Error(err),
			)
		} else {
			c.log.Info("all components of the storage engine closed successfully")
		}
	})
}

type shardOptsWithID struct {
	configID string
	shOpts   []shard.Option
}

func (c *cfg) shardOpts() []shardOptsWithID {
	shards := make([]shardOptsWithID, 0, len(c.appCfg.Storage.ShardList))

	for _, shCfg := range c.appCfg.Storage.ShardList {
		var (
			wcMaxBatchSize      uint64
			wcMaxBatchCount     int
			wcMaxBatchThreshold uint64
		)
		var s blobstor.Storage
		sRead := shCfg.Blobstor
		switch sRead.Type {
		case fstree.Type:
			wcMaxBatchSize = uint64(sRead.CombinedSizeLimit)
			wcMaxBatchCount = sRead.CombinedCountLimit
			wcMaxBatchThreshold = uint64(sRead.CombinedSizeThreshold)
			s = fstree.New(
				fstree.WithLogger(c.log),
				fstree.WithReshapeProgressTracker(func(shardID string) fstree.ReshapeProgressTracker {
					return c.metricsCollector.NewReshapeProgressTracker(shardID)
				}),
				fstree.WithPath(sRead.Path),
				fstree.WithPerm(sRead.Perm),
				fstree.WithDepth(sRead.Depth),
				fstree.WithAllowDepthChange(sRead.AllowDepthChange),
				fstree.WithNoSync(*sRead.NoSync),
				fstree.WithSubtype(fstree.SubtypeBlobstor),
				fstree.WithCombinedCountLimit(sRead.CombinedCountLimit),
				fstree.WithCombinedSizeLimit(int(sRead.CombinedSizeLimit)),
				fstree.WithCombinedSizeThreshold(int(sRead.CombinedSizeThreshold)),
				fstree.WithCombinedWriteInterval(sRead.FlushInterval))
		default:
			// should never happen, that has already
			// been handled: when the config was read
		}

		var writeCacheOpts []writecache.Option
		if wcRead := shCfg.WriteCache; *wcRead.Enabled {
			writeCacheOpts = append(writeCacheOpts,
				writecache.WithPath(wcRead.Path),
				writecache.WithMaxCacheSize(uint64(wcRead.Capacity)),
				writecache.WithNoSync(*wcRead.NoSync),
				writecache.WithLogger(c.log),
				writecache.WithMaxFlushBatchSize(wcMaxBatchSize),
				writecache.WithMaxFlushBatchCount(wcMaxBatchCount),
				writecache.WithMaxFlushBatchThreshold(wcMaxBatchThreshold),
				writecache.WithMetrics(c.metricsCollector),
			)
		}

		var sh shardOptsWithID
		sh.configID = shCfg.ID()
		sh.shOpts = []shard.Option{
			shard.WithLogger(c.log),
			shard.WithMode(shCfg.Mode),
			shard.WithBlobstor(s),
			shard.WithMetaBaseOptions(
				meta.WithPath(shCfg.Metabase.Path),
				meta.WithPermissions(shCfg.Metabase.Perm),
				meta.WithMaxBatchSize(int(shCfg.Metabase.MaxBatchSize)),
				meta.WithMaxBatchDelay(shCfg.Metabase.MaxBatchDelay),
				meta.WithMinBatchDelay(shCfg.Metabase.MinBatchDelay),
				meta.WithSearchIterationLimit(uint64(*shCfg.Metabase.SearchIterationLimit)),
				meta.WithBoltDBOptions(&bbolt.Options{
					Timeout: time.Second,
				}),

				meta.WithLogger(c.log),
				meta.WithEpochState(c.cfgNetmap.state),
				meta.WithTimeSource(c.chainTime.Now),
				meta.WithContainers(containerPresenceChecker{src: c.cnrSrc}),
				meta.WithInitContext(c.ctx),
			),
			shard.WithWriteCache(*shCfg.WriteCache.Enabled),
			shard.WithWriteCacheOptions(writeCacheOpts...),
			shard.WithRemoverBatchSize(int(shCfg.GC.RemoverBatchSize)),
			shard.WithGCRemoverSleepInterval(shCfg.GC.RemoverSleepInterval),
			shard.WithContainerPayments(c.containerPayments),
		}

		shards = append(shards, sh)
	}

	return shards
}
