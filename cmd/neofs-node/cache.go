package main

import (
	"slices"
	"sync"
	"time"

	lru "github.com/hashicorp/golang-lru/v2"
	containercore "github.com/nspcc-dev/neofs-node/pkg/core/container"
	netmapcore "github.com/nspcc-dev/neofs-node/pkg/core/netmap"
	cntClient "github.com/nspcc-dev/neofs-node/pkg/morph/client/container"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/eacl"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/user"
)

type netValueReader[K comparable, V any] func(K) (V, error)

type valueWithTime[V any] struct {
	v V
	t time.Time
	// cached error in order to not repeat failed request for some time
	e error
}

// valueInProgress is a struct that contains
// values that are being fetched/updated.
type valueInProgress[V any] struct {
	m sync.RWMutex
	v V
	e error
}

// entity that provides TTL cache interface.
type ttlNetCache[K comparable, V any] struct {
	m       *sync.RWMutex             // protects progMap
	progMap map[K]*valueInProgress[V] // contains fetch-in-progress keys
	ttl     time.Duration

	sz int

	cache *lru.Cache[K, *valueWithTime[V]]

	netRdr netValueReader[K, V]
}

// complicates netValueReader with TTL caching mechanism.
func newNetworkTTLCache[K comparable, V any](sz int, ttl time.Duration, netRdr netValueReader[K, V]) ttlNetCache[K, V] {
	cache, err := lru.New[K, *valueWithTime[V]](sz)
	fatalOnErr(err)

	return ttlNetCache[K, V]{
		ttl:     ttl,
		sz:      sz,
		cache:   cache,
		netRdr:  netRdr,
		m:       &sync.RWMutex{},
		progMap: make(map[K]*valueInProgress[V]),
	}
}

func waitForUpdate[V any](vip *valueInProgress[V]) (V, error) {
	vip.m.RLock()
	defer vip.m.RUnlock()

	return vip.v, vip.e
}

// reads value by the key.
//
// updates the value from the network on cache miss or by TTL.
//
// returned value should not be modified.
func (c *ttlNetCache[K, V]) get(key K) (V, error) {
	val, ok := c.cache.Peek(key)
	if ok {
		if time.Since(val.t) < c.ttl {
			return val.v, val.e
		}

		c.cache.Remove(key)
	}

	c.m.RLock()
	valInProg, ok := c.progMap[key]
	c.m.RUnlock()

	if ok {
		return waitForUpdate(valInProg)
	}

	c.m.Lock()
	valInProg, ok = c.progMap[key]
	if ok {
		c.m.Unlock()
		return waitForUpdate(valInProg)
	}

	valInProg = &valueInProgress[V]{}
	valInProg.m.Lock()
	c.progMap[key] = valInProg

	c.m.Unlock()

	netVal, err := c.netRdr(key)
	c.set(key, netVal, err)

	valInProg.v = netVal
	valInProg.e = err
	valInProg.m.Unlock()

	c.m.Lock()
	delete(c.progMap, key)
	c.m.Unlock()

	return netVal, err
}

func (c *ttlNetCache[K, V]) set(k K, v V, e error) {
	c.cache.Add(k, &valueWithTime[V]{
		v: v,
		t: time.Now(),
		e: e,
	})
}

func (c *ttlNetCache[K, V]) remove(key K) {
	c.cache.Remove(key)
}

// reset removes every cached value.
func (c *ttlNetCache[K, V]) reset() {
	c.cache.Purge()
}

// entity that provides LRU cache interface.
type lruNetCache struct {
	mtx     sync.RWMutex
	netmaps []*netmap.NetMap
	size    int

	netRdr netValueReader[uint64, *netmap.NetMap]
}

// newNetworkLRUCache returns wrapper over netValueReader with LRU cache.
func newNetworkLRUCache(sz int, netRdr netValueReader[uint64, *netmap.NetMap]) *lruNetCache {
	return &lruNetCache{
		netmaps: make([]*netmap.NetMap, sz),
		netRdr:  netRdr,
		size:    sz,
	}
}

// reads value by the key.
//
// updates the value from the network on cache miss.
//
// returned value should not be modified.
func (c *lruNetCache) get(key uint64) (*netmap.NetMap, error) {
	var idx = int(key) % c.size

	c.mtx.RLock()
	var val = c.netmaps[idx]
	c.mtx.RUnlock()

	if val != nil && val.Epoch() == key {
		return val, nil
	}

	val, err := c.netRdr(key)
	if err != nil {
		return nil, err
	}

	if val != nil && len(val.Nodes()) != 0 {
		// cache only non-empty netmap
		c.mtx.Lock()
		c.netmaps[idx] = val
		c.mtx.Unlock()
	}

	return val, nil
}

// wrapper over TTL cache of values read from the network
// that implements container storage.
type ttlContainerStorage struct {
	tc ttlNetCache[cid.ID, container.Container]
}

func newCachedContainerStorage(v containercore.Source, ttl time.Duration) *ttlContainerStorage {
	const containerCacheSize = 100

	return &ttlContainerStorage{
		tc: newNetworkTTLCache[cid.ID, container.Container](containerCacheSize, ttl, func(key cid.ID) (container.Container, error) {
			return v.Get(key)
		}),
	}
}

func (s *ttlContainerStorage) handleChange(cnr cid.ID) {
	s.tc.remove(cnr)
}

func (s *ttlContainerStorage) handleCreation(cnr cid.ID) {
	s.tc.remove(cnr)
}

func (s *ttlContainerStorage) handleRemoval(cnr cid.ID) {
	s.tc.set(cnr, container.Container{}, apistatus.ContainerNotFound{})
}

// Get returns container value from the cache. If value is missing in the cache
// or expired, then it returns value from FS chain and updates the cache.
func (s *ttlContainerStorage) Get(cnr cid.ID) (container.Container, error) {
	return s.tc.get(cnr)
}

func (s *ttlContainerStorage) reset() {
	s.tc.reset()
}

func (s *ttlContainerStorage) resetContainer(id cid.ID) {
	s.tc.remove(id)
}

type ttlEACLStorage struct {
	tc ttlNetCache[cid.ID, eacl.Table]
}

func newCachedEACLStorage(v containercore.EACLSource, ttl time.Duration) *ttlEACLStorage {
	const eaclCacheSize = 100

	return &ttlEACLStorage{
		newNetworkTTLCache[cid.ID, eacl.Table](eaclCacheSize, ttl, func(key cid.ID) (eacl.Table, error) {
			return v.GetEACL(key)
		}),
	}
}

// GetEACL returns eACL value from the cache. If value is missing in the cache
// or expired, then it returns value from FS chain and updates cache.
func (s *ttlEACLStorage) GetEACL(cnr cid.ID) (eacl.Table, error) {
	return s.tc.get(cnr)
}

// InvalidateEACL removes cached eACL value.
func (s *ttlEACLStorage) InvalidateEACL(cnr cid.ID) {
	s.tc.remove(cnr)
}

func (s *ttlEACLStorage) reset() {
	s.tc.reset()
}

type lruNetmapSource struct {
	netState netmapcore.State

	cache *lruNetCache
}

func newCachedNetmapStorage(s netmapcore.State, v netmapcore.Source) *lruNetmapSource {
	const netmapCacheSize = 10

	return &lruNetmapSource{
		netState: s,
		cache: newNetworkLRUCache(netmapCacheSize, func(key uint64) (*netmap.NetMap, error) {
			return v.GetNetMapByEpoch(key)
		}),
	}
}

func (s *lruNetmapSource) NetMap() (*netmap.NetMap, error) {
	return s.getNetMapByEpoch(s.netState.CurrentEpoch())
}

func (s *lruNetmapSource) GetNetMapByEpoch(epoch uint64) (*netmap.NetMap, error) {
	return s.getNetMapByEpoch(epoch)
}

func (s *lruNetmapSource) getNetMapByEpoch(epoch uint64) (*netmap.NetMap, error) {
	val, err := s.cache.get(epoch)
	if err != nil {
		return nil, err
	}

	return val, nil
}

func (s *lruNetmapSource) Epoch() (uint64, error) {
	return s.netState.CurrentEpoch(), nil
}

// wrapper over TTL cache of values read from the network
// that implements container lister.
type ttlContainerLister struct {
	inner  ttlNetCache[string, *cacheItemContainerList]
	client *cntClient.Client
}

// value type for ttlNetCache used by ttlContainerLister.
type cacheItemContainerList struct {
	// protects list from concurrent add/remove ops
	mtx sync.RWMutex
	// actual list of containers owner by the particular user
	list []cid.ID
}

func newCachedContainerLister(c *cntClient.Client, ttl time.Duration) *ttlContainerLister {
	const containerListerCacheSize = 100

	lruCnrListerCache := newNetworkTTLCache(containerListerCacheSize, ttl, func(strID string) (*cacheItemContainerList, error) {
		var id *user.ID

		if strID != "" {
			id = new(user.ID)

			err := id.DecodeString(strID)
			if err != nil {
				return nil, err
			}
		}

		list, err := c.List(id)
		if err != nil {
			return nil, err
		}

		return &cacheItemContainerList{
			list: list,
		}, nil
	})

	return &ttlContainerLister{inner: lruCnrListerCache, client: c}
}

// List returns list of container IDs from the cache. If list is missing in the
// cache or expired, then it returns container IDs from FS chain and updates
// the cache.
func (s *ttlContainerLister) List(id *user.ID) ([]cid.ID, error) {
	if id == nil {
		return s.client.List(nil)
	}

	val, err := s.inner.get(id.EncodeToString())
	if err != nil {
		return nil, err
	}

	val.mtx.RLock()
	res := slices.Clone(val.list)
	val.mtx.RUnlock()

	return res, nil
}

// updates cached list of owner's containers: cnr is added if flag is true, otherwise it's removed.
// Concurrent calls can lead to some races:
//   - two parallel additions to missing owner's cache can lead to only one container to be cached
//   - async cache value eviction can lead to idle addition
//
// All described race cases aren't critical since cache values expire anyway, we just try
// to increase cache actuality w/o huge overhead on synchronization.
func (s *ttlContainerLister) update(owner user.ID, cnr cid.ID, add bool) {
	strOwner := owner.EncodeToString()

	vt, ok := s.inner.cache.Peek(strOwner)
	if !ok {
		// we could cache the single cnr but in this case we will disperse
		// with FS chain a lot
		return
	}

	if s.inner.ttl <= time.Since(vt.t) {
		return
	}

	item := vt.v

	item.mtx.Lock()
	{
		found := false

		for i := range item.list {
			if found = item.list[i] == cnr; found {
				if !add {
					item.list = append(item.list[:i], item.list[i+1:]...)
					// if list became empty we don't remove the value from the cache
					// since empty list is a correct value, and we don't want to insta
					// re-request it from FS chain
				}

				break
			}
		}

		if add && !found {
			item.list = append(item.list, cnr)
		}
	}
	item.mtx.Unlock()
}

func (s *ttlContainerLister) reset() {
	s.inner.reset()
}

type cachedIRFetcher singleValueTTLCache[[][]byte]

func newCachedIRFetcher(f func() ([][]byte, error)) *cachedIRFetcher {
	return &cachedIRFetcher{
		src: f,
	}
}

// InnerRingKeys returns cached list of Inner Ring keys. If keys are missing in
// the cache or expired, then it returns keys from FS chain and updates
// the cache.
func (f *cachedIRFetcher) InnerRingKeys() [][]byte {
	return (*singleValueTTLCache[[][]byte])(f).Value()
}

type ttlMaxObjectSizeCache singleValueTTLCache[uint64]

func (c *ttlMaxObjectSizeCache) MaxObjectSize() uint64 {
	return (*singleValueTTLCache[uint64])(c).Value()
}

func newCachedMaxObjectSizeSource(src func() (uint64, error)) *ttlMaxObjectSizeCache {
	return &ttlMaxObjectSizeCache{
		src: src,
	}
}

type singleValueTTLCache[T any] struct {
	mtx         sync.RWMutex
	lastUpdated time.Time
	lastValue   T
	src         func() (T, error)
}

func (c *singleValueTTLCache[T]) Value() T {
	const ttl = time.Second * 30

	c.mtx.RLock()
	prevUpdated := c.lastUpdated
	value := c.lastValue
	c.mtx.RUnlock()

	if time.Since(prevUpdated) < ttl {
		return value
	}

	c.mtx.Lock()
	if !c.lastUpdated.After(prevUpdated) {
		value, err := c.src()
		if err == nil {
			c.lastValue = value
			c.lastUpdated = time.Now()
		}
	}
	value = c.lastValue
	c.mtx.Unlock()

	return value
}

type ttlTombstoneLifetimeCache singleValueTTLCache[uint64]

func (c *ttlTombstoneLifetimeCache) TombstoneLifetime() uint64 {
	return (*singleValueTTLCache[uint64])(c).Value()
}

func newCachedTombstoneLifetimeSource(src func() (uint64, error)) *ttlTombstoneLifetimeCache {
	return &ttlTombstoneLifetimeCache{
		src: src,
	}
}
