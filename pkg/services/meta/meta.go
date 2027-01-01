package meta

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/core/block"
	"github.com/nspcc-dev/neo-go/pkg/core/state"
	"github.com/nspcc-dev/neo-go/pkg/core/transaction"
	"github.com/nspcc-dev/neo-go/pkg/io"
	"github.com/nspcc-dev/neo-go/pkg/util"
	"github.com/nspcc-dev/neo-go/pkg/vm/emit"
	"github.com/nspcc-dev/neo-go/pkg/vm/opcode"
	"github.com/nspcc-dev/neo-go/pkg/vm/stackitem"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	metabase "github.com/nspcc-dev/neofs-node/pkg/local_object_storage/metabase"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"go.uber.org/zap"
)

const (
	// notificationBuffSize is a size of the task queue shared by all the chains.
	notificationBuffSize = 10000
	// chainBuffSize is a size of the block and notification buffers, every
	// chain has its own ones.
	chainBuffSize = 1000
)

var (
	// ErrDisabled is returned when metadata service is not configured.
	ErrDisabled = errors.New("metadata service is disabled")
	// ErrChainNotReady is returned when metadata chain of the container is
	// either not running or not synchronized yet.
	ErrChainNotReady = errors.New("metadata chain of the container is not ready")
)

type (
	// NeoFSNetwork describes current NeoFS storage network state.
	NeoFSNetwork interface {
		// Head returns actual object header from the NeoFS network (non-local
		// objects should also be returned). Missing, removed object statuses
		// must be reported according to API statuses from SDK.
		Head(context.Context, cid.ID, oid.ID) (object.Object, error)

		// IsMineWithMeta checks if the given container has meta enabled and current
		// node belongs to it.
		IsMineWithMeta(cid.ID, []byte) (bool, error)
	}

	// MetaChain describes metadata chain.
	MetaChain interface {
		// Magic must return metadata chain magic number.
		Magic() uint32
		// Synced must check whether the chain is synchronized with the network.
		Synced() bool
		// Height must return actual chain height.
		Height() uint32
		// AddTx must add transaction to the chain without blocking.
		AddTx(tx *transaction.Transaction) error
		// SubscribeForBlocks must subscribe for new block headers.
		// Block shouldbe sent to provided channel.
		SubscribeForBlocks(ch chan *block.Header)
		// SubscribeForNotifications must subscribe for new chain notifications.
		// Notifications should be sent to provided channel.
		SubscribeForNotifications(ch chan *state.ContainedNotificationEvent)
		// TransactionTestInvocation must validate transaction execution
		// without persisting it.
		TransactionTestInvocation(tx *transaction.Transaction) error
	}
)

func newNotifier(metaSvc *Meta) *objectNotifier {
	return &objectNotifier{
		metaSvc: metaSvc,
		subs:    make(map[oid.Address]objSubInfo),
	}
}

type objSubInfo struct {
	txH                      util.Uint256
	ch                       chan<- struct{}
	timeSubscriptionStarted  time.Time
	blockSubscriptionStarted uint32
	objHeader                object.Object
}

type objectNotifier struct {
	metaSvc *Meta

	m    sync.Mutex
	subs map[oid.Address]objSubInfo
}

func (on *objectNotifier) subscribe(o object.Object, ch chan<- struct{}, h util.Uint256) {
	var subBlock uint32
	if c := on.metaSvc.getChain(o.GetContainerID()); c != nil {
		subBlock = c.height.Load()
	}
	var (
		subTime = time.Now()
		addr    = o.Address()
	)

	on.m.Lock()
	defer on.m.Unlock()

	on.subs[addr] = objSubInfo{
		txH:                      h,
		ch:                       ch,
		timeSubscriptionStarted:  subTime,
		blockSubscriptionStarted: subBlock,
		objHeader:                o,
	}
}

func (on *objectNotifier) unsubscribe(addr oid.Address) {
	on.m.Lock()
	defer on.m.Unlock()

	delete(on.subs, addr)
}

func (on *objectNotifier) notifyReceived(ctx context.Context, addr oid.Address, currHeight uint32) {
	var (
		timeTook   time.Duration
		blocksTook uint32
	)

	on.m.Lock()

	sub, ok := on.subs[addr]
	if ok {
		close(sub.ch)
		delete(on.subs, addr)

		timeTook = time.Since(sub.timeSubscriptionStarted)
		blocksTook = currHeight - sub.blockSubscriptionStarted
	}

	on.m.Unlock()

	task := storageTask{addr: addr}
	if ok {
		task.o = &sub.objHeader
	}
	select {
	case on.metaSvc.taskQueue <- task:
	case <-ctx.Done():
		return
	}

	on.metaSvc.l.Debug("object notification received",
		zap.Stringer("addr", addr),
		zap.Duration("timeTook", timeTook),
		zap.Uint32("blocksTook", blocksTook),
		zap.String("txHash", sub.txH.StringLE()))
}

// containerChain is a metadata chain of a single container.
type containerChain struct {
	MetaChain
	cnr    cid.ID
	l      *zap.Logger
	height atomic.Uint32
	bCh    chan *block.Header
	evsCh  chan *state.ContainedNotificationEvent

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// Meta handles object meta information received from metadata chains and object
// storages. It must be created using [New].
type Meta struct {
	l       *zap.Logger
	metrics metrics

	net NeoFSNetwork

	chainsMtx sync.RWMutex
	chains    map[cid.ID]*containerChain

	batchFlushInterval time.Duration
	taskQueue          chan storageTask

	metabase *metabase.DB
	notifier *objectNotifier
}

// Parameters groups arguments for [New] call. Logger and Network
// must not be nil, path must not be empty.
type Parameters struct {
	Logger             *zap.Logger
	Path               string
	Network            NeoFSNetwork
	FlushBatchInterval time.Duration
}

func validatePrm(p Parameters) error {
	if p.Logger == nil {
		return errors.New("missing logger")
	}
	if p.Path == "" {
		return errors.New("empty metadata path")
	}
	if p.Network == nil {
		return errors.New("missing NeoFS network")
	}
	if p.FlushBatchInterval < 0 {
		return fmt.Errorf("invalid flush batch threshold: %d, must be non-negative", p.FlushBatchInterval)
	}

	return nil
}

// this is only neeeded to treat every object as a non-expired one in metabase
// GC routines do not relate to meta service directly.
type epochStateStub struct{}

func (e epochStateStub) CurrentEpoch() uint64 {
	return 0
}

// New makes [Meta] using [Parameters]. [metabase.DB] is created, opened and
// inited when called.
func New(p Parameters) (*Meta, error) {
	err := validatePrm(p)
	if err != nil {
		return nil, err
	}
	metaDB := metabase.New(
		metabase.WithPath(path.Join(p.Path, "metadataDB.bolt")),
		metabase.WithLogger(
			p.Logger.With(zap.String("component", "metadata storage"))),
		metabase.WithEpochState(epochStateStub{}),
	)
	err = metaDB.Open(false)
	if err != nil {
		_ = metaDB.Close()
		return nil, fmt.Errorf("failed to open metabase: %w", err)
	}
	var dbIDRaw [blobstor.IDSize]byte
	copy(dbIDRaw[:], "metadataobjectDB")
	dbID, err := blobstor.NewIDFromBytes(dbIDRaw[:])
	if err != nil {
		_ = metaDB.Close()
		panic(fmt.Errorf("failed to create metabase ID: %w", err))
	}
	err = metaDB.Init(dbID)
	if err != nil {
		_ = metaDB.Close()
		return nil, fmt.Errorf("failed to init metabase: %w", err)
	}

	var flushInterval = p.FlushBatchInterval
	if flushInterval == 0 {
		flushInterval = 10 * time.Millisecond
	}
	m := &Meta{
		l:                  p.Logger,
		net:                p.Network,
		chains:             make(map[cid.ID]*containerChain),
		taskQueue:          make(chan storageTask, notificationBuffSize),
		metabase:           metaDB,
		batchFlushInterval: flushInterval,
	}
	notifier := newNotifier(m)
	m.notifier = notifier

	m.addMetrics()

	return m, nil
}

// AddChain starts handling events of the container's metadata chain. It must be
// called when the chain is able to accept subscriptions, and before the first
// new block, otherwise some objects can be missed. See also [Meta.RemoveChain].
func (m *Meta) AddChain(cnr cid.ID, chain MetaChain) {
	ctx, cancel := context.WithCancel(context.Background())
	c := &containerChain{
		MetaChain: chain,
		cnr:       cnr,
		l:         m.l.With(zap.Stringer("cid", cnr)),
		bCh:       make(chan *block.Header, chainBuffSize),
		evsCh:     make(chan *state.ContainedNotificationEvent, chainBuffSize),
		cancel:    cancel,
	}
	c.height.Store(chain.Height())
	c.wg.Go(func() { m.blockHandler(ctx, c) })
	c.wg.Go(func() { m.notificationHandler(ctx, c) })

	m.chainsMtx.Lock()
	m.chains[cnr] = c
	m.chainsMtx.Unlock()

	// c.bCh and c.evsCh are never closed since the chain writes into them.
	chain.SubscribeForBlocks(c.bCh)
	chain.SubscribeForNotifications(c.evsCh)
}

// RemoveChain stops handling events of the chain passed to [Meta.AddChain]. The
// chain must be already stopped: it can hang if its events are not read.
func (m *Meta) RemoveChain(cnr cid.ID) {
	m.chainsMtx.Lock()
	c := m.chains[cnr]
	delete(m.chains, cnr)
	m.chainsMtx.Unlock()

	if c != nil {
		c.cancel()
		c.wg.Wait()
	}
}

// DeleteContainer deletes all the collected metadata of the container.
func (m *Meta) DeleteContainer(cnr cid.ID) error {
	return m.metabase.DeleteContainer(cnr)
}

func (m *Meta) getChain(cnr cid.ID) *containerChain {
	m.chainsMtx.RLock()
	defer m.chainsMtx.RUnlock()
	return m.chains[cnr]
}

func (m *Meta) readyChain(cnr cid.ID) (*containerChain, error) {
	if m == nil {
		return nil, ErrDisabled
	}
	c := m.getChain(cnr)
	if c == nil || !c.Synced() {
		return nil, ErrChainNotReady
	}
	return c, nil
}

// ChainState returns magic number and current height of the container's metadata
// chain. Returns [ErrChainNotReady] if the chain cannot be used now.
func (m *Meta) ChainState(cnr cid.ID) (magic uint32, height uint32, err error) {
	c, err := m.readyChain(cnr)
	if err != nil {
		return 0, 0, err
	}
	return c.Magic(), c.Height(), nil
}

// TransactionTestInvocation validates transaction in the container's metadata
// chain. Returns [ErrChainNotReady] if the chain cannot be used now.
func (m *Meta) TransactionTestInvocation(cnr cid.ID, tx *transaction.Transaction) error {
	c, err := m.readyChain(cnr)
	if err != nil {
		return err
	}
	return c.TransactionTestInvocation(tx)
}

// IndexedSignature is indexed signature, pointing at place of signature's
// public keys in a sorted (by these public keys) placement vector. It will be
// used as an optimized signatures check.
type IndexedSignature struct {
	Index     uint8
	Signature neofscrypto.Signature
}

// SubmitObjectPut sends transaction to the container's metadata chain. Returns
// [ErrChainNotReady] if the chain cannot be used now. Transaction must be
// completed excepting [transaction.Witness.InvocationScript] that will be
// filled using provided signatures. signatures must be a two two-dimensional
// array that corresponds to placement vectors for a container that tx was
// made for. Signature optimized sorting is not this func's responsibility.
func (m *Meta) SubmitObjectPut(cnr cid.ID, tx *transaction.Transaction, signatures [][]IndexedSignature) error {
	c, err := m.readyChain(cnr)
	if err != nil {
		return err
	}

	var (
		invokBuff = io.NewBufBinWriter()
		writer    = invokBuff.BinWriter
	)
	for _, signature := range slices.Backward(signatures) {
		vectorLen := len(signature)
		for j := vectorLen - 1; j >= 0; j-- {
			emit.Array(writer,
				stackitem.Make(signature[j].Index),             // singature's index
				stackitem.Make(signature[j].Signature.Value()), // signature
			)
		}
		emit.Int(writer, int64(vectorLen))
		emit.Opcodes(writer, opcode.PACK)
	}

	if invokBuff.Err != nil {
		panic(invokBuff.Err)
	}

	tx.Scripts[0].InvocationScript = invokBuff.Bytes()

	m.l.Debug("sending transaction to chain...", zap.String("txHash", tx.Hash().StringLE()))
	// TODO: add metric for this time or drop completly after performance is
	// stabilized
	now := time.Now()
	err = c.AddTx(tx)
	took := time.Since(now)
	m.l.Debug("sent transaction to chain", zap.String("txHash", tx.Hash().StringLE()), zap.Duration("took", took), zap.Error(err))

	return err
}

// Run starts storing metadata received from the chains. Must be called only on
// instances created with [New]. Blocked until context is done. Cancelling the
// context stops the service. All the chains must be removed by that time.
func (m *Meta) Run(ctx context.Context) error {
	m.storager(ctx, m.taskQueue)

	// m.taskQueue stays open: there is no harm in a late write to it.

	return m.metabase.Close()
}
