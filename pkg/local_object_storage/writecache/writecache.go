package writecache

import (
	"fmt"
	"io"
	"sync"

	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor/fstree"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/shard/mode"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"go.uber.org/zap"
)

// Info groups the information about write-cache.
type Info struct {
	// Full path to the write-cache.
	Path string
}

// Cache represents write-cache for objects.
type Cache interface {
	Get(address oid.Address) (*object.Object, error)
	// GetBytes reads object from the Cache by address into memory buffer in a
	// canonical NeoFS binary format. Returns [apistatus.ObjectNotFound] if object
	// is missing.
	GetBytes(oid.Address) ([]byte, error)
	// GetStream returns an object and a stream to read its payload.
	GetStream(oid.Address) (*object.Object, io.ReadCloser, error)
	GetRangeStream(addr oid.Address, rng blobstor.PayloadRange, readHeader bool) (*object.Object, uint64, io.ReadCloser, error)
	Head(oid.Address) (*object.Object, error)
	ReadHeader(oid.Address, []byte) (int, error)
	ReadObject(oid.Address, []byte) (int, io.ReadCloser, error)
	ReadPayloadRange(oid.Address, uint64, uint64, []byte, func([]byte) error) (io.ReadCloser, error)
	ReadObjectParts(buf []byte, addr oid.Address, rng blobstor.PayloadRange, interceptHeaderBinaryFn func([]byte) error) (int, io.ReadCloser, error)
	// Delete removes object referenced by the given oid.Address from the
	// Cache. Returns any error encountered that prevented the object to be
	// removed.
	//
	// Returns apistatus.ObjectNotFound if object is missing in the Cache.
	// Returns ErrReadOnly if the Cache is currently in the read-only mode.
	Delete(oid.Address) error
	Iterate(func(oid.Address, []byte) error, bool) error
	Put(oid.Address, *object.Object, []byte) error
	PutChunked(addr oid.Address, hdrBin []byte, payloadChunks [][]byte) error
	InitPut(addr oid.Address, headerLen uint64, payloadLen uint64, headerW io.WriterTo) (blobstor.PutStream, func(), error)
	SetMode(mode.Mode) error
	DumpInfo() Info
	Flush(bool) error

	Init(blobstor.ID) error
	Open(readOnly bool) error
	Close() error
	ObjectStatus(address oid.Address) (ObjectStatus, error)
}

type cache struct {
	options

	mode    mode.Mode
	modeMtx sync.RWMutex

	// flushErrCh is a channel for error handling while flushing.
	flushErrCh chan struct{}

	// flushCh is a channel with objects to flush.
	flushCh chan []oid.Address
	// flushObjs is a map with objects that are currently being processed by flusher.
	flushObjs sync.Map
	// flushLoadGates for workers, the length must always equal the number of workers.
	flushLoadGates []*loadGate
	// closeCh is close channel.
	closeCh chan struct{}
	// wg is a wait group for flush workers.
	wg sync.WaitGroup
	// fsTree contains big files stored directly on file-system.
	fsTree *fstree.FSTree
	// shardID is used to initialize FSTree after reopening it on a mode change.
	shardID blobstor.ID
	// initialized is set after the first FSTree initialization.
	initialized bool
}

// wcStorageType is used for write-cache operations logging.
const wcStorageType = "write-cache"

const (
	defaultMaxCacheSize = 1 << 30 // 1 GiB
)

// New creates new writecache instance.
func New(opts ...Option) Cache {
	c := &cache{
		flushCh:    make(chan []oid.Address),
		flushErrCh: make(chan struct{}, 1),
		mode:       mode.ReadWrite,

		options: options{
			log:          zap.NewNop(),
			metrics:      new(metricsWithID),
			maxCacheSize: defaultMaxCacheSize,
			objCounters: counters{
				objMap: make(map[oid.Address]uint64),
			},
			workersCount:           defaultWorkerCount,
			maxFlushBatchSize:      defaultMaxBatchSize,
			maxFlushBatchCount:     defaultMaxBatchCount,
			maxFlushBatchThreshold: defaultMaxBatchTreshold,
		},
	}

	for i := range opts {
		opts[i](&c.options)
	}
	c.objCounters.sizeChangedCallback = c.handleSizeCallback()

	return c
}

func (c *cache) DumpInfo() Info {
	return Info{
		Path: c.path,
	}
}

// Open opens the database.
func (c *cache) Open(readOnly bool) error {
	if err := c.openStore(readOnly); err != nil {
		return err
	}
	c.initialized = false

	// Opening after Close is done during maintenance mode,
	// thus we need to create a channel here.
	c.closeCh = make(chan struct{})

	c.modeMtx.Lock()
	if readOnly {
		c.mode = mode.ReadOnly
	} else {
		c.mode = mode.ReadWrite
	}
	c.modeMtx.Unlock()

	return nil
}

// Init runs necessary services. No-op in read-only mode.
func (c *cache) Init(id blobstor.ID) error {
	c.metrics.id = id.String()
	c.log = c.log.With(
		zap.String("substorage", wcStorageType),
		zap.Stringer("shard_id", id),
	)

	if err := c.fsTree.Init(id); err != nil {
		return fmt.Errorf("init FSTree: %w", err)
	}
	// initCounters invokes the size callback, so flush gates must be initialized first.
	c.initFlushLoadGates()
	if err := c.initCounters(); err != nil {
		return err
	}
	c.shardID = id
	c.initialized = true

	c.modeMtx.Lock()
	defer c.modeMtx.Unlock()

	if !c.readOnly() {
		c.runFlushLoop()
	}
	return nil
}

// Close stops services. Executes ObjectCounters.FlushAndClose op.
func (c *cache) Close() error {
	// Finish all in-progress operations.
	if err := c.SetMode(mode.ReadOnly); err != nil {
		return err
	}

	if c.closeCh != nil {
		close(c.closeCh)
	}
	c.wg.Wait()
	if c.closeCh != nil {
		c.closeCh = nil
	}
	if c.fsTree != nil {
		if err := c.fsTree.Close(); err != nil {
			return fmt.Errorf("close FSTree: %w", err)
		}
	}
	c.initialized = false

	return nil
}
