package writecache

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nspcc-dev/neofs-node/internal/testutil"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor/fstree"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/shard/mode"
	"github.com/nspcc-dev/neofs-sdk-go/checksum"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	oidtest "github.com/nspcc-dev/neofs-sdk-go/object/id/test"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
)

type objectPair struct {
	addr oid.Address
	obj  *object.Object
}

func TestFlush(t *testing.T) {
	const (
		objCount = 4
		bigSize  = defaultMaxBatchTreshold
	)

	newCache := func(t *testing.T, opts ...Option) (Cache, blobstor.Storage) {
		wc, s := newCache(t, append(opts, WithLogger(zaptest.NewLogger(t)))...)

		// First set mode for blobstor to prevent background flushes.
		require.NoError(t, storageSetMode(s, mode.ReadOnly))

		return wc, s
	}

	putObjects := func(t *testing.T, c Cache) []objectPair {
		objects := make([]objectPair, objCount)
		for i := range objects {
			objects[i] = putObject(t, c, 1+(i%2)*bigSize)
		}
		return objects
	}

	check := func(t *testing.T, s blobstor.Storage, objects []objectPair) {
		for i := range objects {
			res, err := s.Get(objects[i].addr)
			require.NoError(t, err)
			require.Equal(t, objects[i].obj, res)
		}
	}

	t.Run("no errors", func(t *testing.T) {
		wc, ss := newCache(t)
		defer wc.Close()
		objects := putObjects(t, wc)

		require.NoError(t, storageSetMode(ss, mode.ReadWrite))

		for _, obj := range objects {
			_, err := wc.Get(obj.addr)
			require.NoError(t, err)
		}

		require.NoError(t, wc.Flush(false))

		check(t, ss, objects)
		require.Equal(t, wc.(*cache).objCounters.Size(), uint64(0))
		for _, obj := range objects {
			_, err := wc.Get(obj.addr)
			require.Error(t, err)
		}
	})

	t.Run("flush on moving to degraded mode", func(t *testing.T) {
		wc, s := newCache(t)
		defer wc.Close()
		objects := putObjects(t, wc)

		// Blobstor is read-only, so we expect en error from `flush` here.
		require.Error(t, wc.SetMode(mode.Degraded))

		// First move to read-only mode to close background workers.
		require.NoError(t, wc.SetMode(mode.ReadOnly))
		require.NoError(t, storageSetMode(s, mode.ReadWrite))

		require.NoError(t, wc.SetMode(mode.Degraded))

		check(t, s, objects)
	})

	t.Run("ignore errors", func(t *testing.T) {
		testIgnoreErrors := func(t *testing.T, f func(*cache)) {
			var errCount atomic.Uint32
			wc, s := newCache(t, WithReportErrorFunc(func(message string, err error) {
				errCount.Add(1)
			}))
			defer wc.Close()
			objects := putObjects(t, wc)
			f(wc.(*cache))

			require.NoError(t, wc.SetMode(mode.ReadOnly))
			require.NoError(t, storageSetMode(s, mode.ReadWrite))

			require.Equal(t, uint32(0), errCount.Load())
			require.Error(t, wc.Flush(false))
			require.True(t, errCount.Load() > 0)
			require.NoError(t, wc.Flush(true))

			check(t, s, objects)
		}
		t.Run("fs, read error", func(t *testing.T) {
			testIgnoreErrors(t, func(c *cache) {
				obj, data := newObject(t, 1)
				addr := obj.Address()

				err := c.fsTree.Put(addr, data)
				require.NoError(t, err)

				p := addr.Object().EncodeToString() + "." + addr.Container().EncodeToString()
				p = filepath.Join(c.fsTree.RootPath, p[:1], p[1:2], p[2:])

				_, err = os.Stat(p) // sanity check
				require.NoError(t, err)
				require.NoError(t, os.Chmod(p, 0))
			})
		})
	})
}

func TestFlushPerformance(t *testing.T) {
	t.Skip()
	objectCounts := []int{100, 1000}
	workerCounts := []int{1, 4, 16}

	for _, objCount := range objectCounts {
		for _, workerCount := range workerCounts {
			t.Run(fmt.Sprintf("objects=%d_workers=%d", objCount, workerCount), func(t *testing.T) {
				t.Parallel()
				wc, s := newCache(t, WithFlushWorkersCount(workerCount))
				defer wc.Close()

				require.NoError(t, storageSetMode(s, mode.ReadOnly))

				objects := make([]objectPair, objCount)
				for i := range objects {
					// some big objects and some small
					objects[i] = putObject(t, wc, 1+(i%2)*defaultMaxBatchTreshold)
				}
				for _, obj := range objects {
					_, err := wc.Get(obj.addr)
					require.NoError(t, err)
				}
				require.NoError(t, wc.Close())

				require.NoError(t, storageSetMode(s, mode.ReadWrite))

				require.NoError(t, wc.Open(false))
				require.NoError(t, wc.Init(blobstor.ID{}))
				start := time.Now()
				waitForFlush(t, wc, objects)
				duration := time.Since(start)

				for i := range objects {
					res, err := s.Get(objects[i].addr)
					require.NoError(t, err)
					require.Equal(t, objects[i].obj, res)
				}
				require.Equal(t, uint64(0), wc.(*cache).objCounters.Size())
				for _, obj := range objects {
					_, err := wc.Get(obj.addr)
					require.Error(t, err)
				}

				t.Logf("Flush took %v for %d objects with %d workers", duration, objCount, workerCount)
			})
		}
	}
}

func TestFlushErrorRetry(t *testing.T) {
	workerCounts := []int{1, 3, 16}

	for _, workerCount := range workerCounts {
		t.Run(fmt.Sprintf("worker=%d", workerCount), func(t *testing.T) {
			dir := t.TempDir()

			fsTree := fstree.New(
				fstree.WithPath(filepath.Join(dir, "fstree")),
				fstree.WithDepth(0))

			s := &mockWriter{full: true, Storage: NewModeAwareStorage(fsTree)}

			require.NoError(t, s.Open(false))
			require.NoError(t, s.Init(blobstor.ID{}))

			logger, logBuf := testutil.NewBufferedLogger(t, zap.DebugLevel)
			wc := New(WithPath(filepath.Join(dir, "writecache")),
				WithStorage(s),
				WithFlushWorkersCount(workerCount),
				WithLogger(logger))
			require.NoError(t, wc.Open(false))
			require.NoError(t, wc.Init(blobstor.ID{}))

			defer wc.Close()

			objects := make([]objectPair, 5)
			for i := range objects {
				objects[i] = putObject(t, wc, 1024)
			}

			start := time.Now()
			go func() {
				time.Sleep(2 * time.Second)
				s.SetFull(false) // Allow to put objects
			}()

			waitForFlush(t, wc, objects)
			duration := time.Since(start)

			for i := range objects {
				res, err := s.Get(objects[i].addr)
				require.NoError(t, err)
				require.Equal(t, objects[i].obj, res)
			}

			require.True(t, duration >= (defaultErrorDelay),
				"Flush completed too quickly (%v), expected at least %v retry delay",
				duration, defaultErrorDelay)

			logBuf.AssertContains(testutil.LogEntry{
				Level:   zap.WarnLevel,
				Message: "flush scheduler paused due to error",
				Fields: map[string]any{
					"component":  "WriteCache",
					"delay":      json.Number("10"),
					"shard_id":   "",
					"substorage": wcStorageType,
				},
			})
			logBuf.AssertContainsMsg(zap.ErrorLevel, "can't flush objects")

			require.Equal(t, uint64(0), wc.(*cache).objCounters.Size())
			t.Logf("Flush completed in %v after retrying", duration)
		})
	}
}

func TestFlushScheduler(t *testing.T) {
	wc, s := newCache(t)
	defer wc.Close()

	require.NoError(t, storageSetMode(s, mode.ReadWrite))

	objects := make([]objectPair, 2)
	objects[0] = putObject(t, wc, 1)
	objects[1] = putObject(t, wc, defaultMaxBatchTreshold+1)

	for _, obj := range objects {
		_, err := wc.Get(obj.addr)
		require.NoError(t, err)
	}
	require.NoError(t, wc.Close())

	require.NoError(t, storageSetMode(s, mode.ReadWrite))

	require.NoError(t, wc.Open(false))
	require.NoError(t, wc.Init(blobstor.ID{}))

	waitForFlush(t, wc, objects)

	for i := range objects {
		res, err := s.Get(objects[i].addr)
		require.NoError(t, err)
		require.Equal(t, objects[i].obj, res)
	}
	require.Equal(t, uint64(0), wc.(*cache).objCounters.Size())
	for _, obj := range objects {
		_, err := wc.Get(obj.addr)
		require.Error(t, err)
	}
}

func startFlushScheduler(t testing.TB, sizes []uint64, opts ...Option) (*cache, []oid.Address) {
	t.Helper()

	c := New(opts...).(*cache)
	c.closeCh = make(chan struct{})

	addrs := make([]oid.Address, len(sizes))
	for i, sz := range sizes {
		addrs[i] = oidtest.Address()
		c.objCounters.Add(addrs[i], sz)
	}

	c.wg.Go(c.flushScheduler)
	t.Cleanup(func() {
		select {
		case <-c.closeCh:
		default:
			close(c.closeCh)
		}
		c.wg.Wait()
	})

	return c, addrs
}

func flushObjsSlice(c *cache) []oid.Address {
	var res []oid.Address
	c.flushObjs.Range(func(k, _ any) bool {
		res = append(res, k.(oid.Address))
		return true
	})
	return res
}

func TestFlushSchedulerBatches(t *testing.T) {
	const threshold = defaultMaxBatchTreshold

	tests := []struct {
		name        string
		opts        []Option
		sizes       []uint64
		wantBatches [][]int
	}{
		{
			name:        "two large objects",
			sizes:       []uint64{threshold + 1, threshold + 2},
			wantBatches: [][]int{{0}, {1}},
		},
		{
			name:        "three large objects",
			sizes:       []uint64{threshold + 1, threshold + 2, threshold + 3},
			wantBatches: [][]int{{0}, {1}, {2}},
		},
		{
			name:        "small followed by two large objects",
			sizes:       []uint64{1, threshold + 1, threshold + 2},
			wantBatches: [][]int{{0}, {1}, {2}},
		},
		{
			name:        "max flush batch count 1",
			opts:        []Option{WithMaxFlushBatchCount(1)},
			sizes:       []uint64{1, 2, 3},
			wantBatches: [][]int{{0}, {1}, {2}},
		},
		{
			name:        "small objects exceeding max flush batch count",
			opts:        []Option{WithMaxFlushBatchCount(2)},
			sizes:       []uint64{1, 2, 3},
			wantBatches: [][]int{{0, 1}, {2}},
		},
		{
			name: "small objects exceeding max flush batch size",
			opts: []Option{
				WithMaxFlushBatchSize(10),
				WithMaxFlushBatchThreshold(100),
				WithMaxFlushBatchCount(10),
			},
			sizes:       []uint64{6, 7, 8},
			wantBatches: [][]int{{0, 1}, {2}},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, addrs := startFlushScheduler(t, tc.sizes, tc.opts...)

				for _, wantIdx := range tc.wantBatches {
					got := <-c.flushCh

					want := make([]oid.Address, len(wantIdx))
					for i, idx := range wantIdx {
						want[i] = addrs[idx]
					}
					require.Equal(t, want, got)

					for _, addr := range got {
						c.flushObjs.Delete(addr)
					}
				}

				synctest.Wait()
				select {
				case extra := <-c.flushCh:
					t.Fatalf("unexpected extra flush batch: %v", extra)
				default:
				}
				require.Empty(t, flushObjsSlice(c))
			})
		})
	}
}

func TestFlushSchedulerInterrupt(t *testing.T) {
	const threshold = defaultMaxBatchTreshold

	startBlockedPreFlush := func(t *testing.T) *cache {
		t.Helper()

		c, addrs := startFlushScheduler(t, []uint64{1, 2, threshold + 1})

		synctest.Wait()
		time.Sleep(defaultMaxBatchDelay)
		synctest.Wait()
		require.ElementsMatch(t, addrs[:2], flushObjsSlice(c))

		return c
	}

	t.Run("flushErrCh during pre-flush", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := startBlockedPreFlush(t)

			c.flushErrCh <- struct{}{}
			synctest.Wait()
			require.Empty(t, flushObjsSlice(c))
		})
	})

	t.Run("closeCh while blocked on send", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := startBlockedPreFlush(t)

			close(c.closeCh)
			c.wg.Wait()
			require.Empty(t, flushObjsSlice(c))
		})
	})
}

func TestDynamicFlushing(t *testing.T) {
	const (
		workersNumber = 10
		maxWCSize     = defaultMaxCacheSize

		minThreshold = maxWCSize / 10 // 10%
		maxThreshold = maxWCSize / 2  // 50%
		step         = (maxThreshold - minThreshold) / (workersNumber - 2)
	)
	var (
		takenSpace uint64
		l, lb      = testutil.NewBufferedLogger(t, zap.DebugLevel)

		testThresholds = make([]uint64, workersNumber-1)
		objects        []oid.Address

		addObject = func() oid.Address {
			obj := oidtest.Address()
			objects = append(objects, obj)
			return obj
		}
	)
	for i := range testThresholds {
		testThresholds[i] = minThreshold + step*uint64(i)
	}

	wcInterface, _ := newCache(t, WithLogger(l), WithFlushWorkersCount(workersNumber), WithMaxCacheSize(maxWCSize))
	wc := wcInterface.(*cache)

	// no thresholds beaten
	wc.objCounters.Add(addObject(), minThreshold-1)
	takenSpace += minThreshold - 1
	lb.AssertEmpty()

	var lEntriesExpected []testutil.LogEntry

	// thresholds are exceeded
	for i := range testThresholds {
		wc.objCounters.Add(addObject(), step)
		takenSpace += step

		newLogEntry := testutil.LogEntry{
			Level:   zapcore.DebugLevel,
			Message: "changing active flush workers number...",
			Fields: map[string]any{
				"component":  "WriteCache",
				"shard_id":   "",
				"substorage": "write-cache",
				"takenSize":  json.Number(strconv.FormatUint(takenSpace, 10)),
				"oldNumber":  json.Number(strconv.Itoa(i + 1)),
				"newNumber":  json.Number(strconv.Itoa(i + 2)),
			},
		}
		lEntriesExpected = append(lEntriesExpected, newLogEntry)

		newLogEntry = testutil.LogEntry{
			Level:   zapcore.DebugLevel,
			Message: "flush worker resumed",
			Fields: map[string]any{
				"component":  "WriteCache",
				"shard_id":   "",
				"substorage": "write-cache",
				"takenSize":  json.Number(strconv.FormatUint(takenSpace, 10)),
				"index":      json.Number(strconv.Itoa(i + 1)),
			},
		}
		lEntriesExpected = append(lEntriesExpected, newLogEntry)

		lb.AssertEqual(lEntriesExpected)
	}

	// storage is decreasing
	for i := range testThresholds {
		objToDrop := objects[len(objects)-1-i]

		wc.objCounters.Delete(objToDrop)
		takenSpace -= step

		newLogEntry := testutil.LogEntry{
			Level:   zapcore.DebugLevel,
			Message: "changing active flush workers number...",
			Fields: map[string]any{
				"component":  "WriteCache",
				"shard_id":   "",
				"substorage": "write-cache",
				"takenSize":  json.Number(strconv.FormatUint(takenSpace, 10)),
				"oldNumber":  json.Number(strconv.Itoa(len(testThresholds) + 1 - i)),
				"newNumber":  json.Number(strconv.Itoa(len(testThresholds) - i)),
			},
		}
		lEntriesExpected = append(lEntriesExpected, newLogEntry)

		newLogEntry = testutil.LogEntry{
			Level:   zapcore.DebugLevel,
			Message: "flush worker paused",
			Fields: map[string]any{
				"component":  "WriteCache",
				"shard_id":   "",
				"substorage": "write-cache",
				"takenSize":  json.Number(strconv.FormatUint(takenSpace, 10)),
				"index":      json.Number(strconv.Itoa(len(testThresholds) - i)),
			},
		}
		lEntriesExpected = append(lEntriesExpected, newLogEntry)

		lb.AssertEqual(lEntriesExpected)
	}
}

func waitForFlush(t *testing.T, wc Cache, objects []objectPair) {
	timeout := time.After(60 * time.Second)
	ticker := time.NewTicker(100 * time.Millisecond)

	for {
		select {
		case <-ticker.C:
			cachedCount := 0
			for _, obj := range objects {
				if _, err := wc.Get(obj.addr); err == nil {
					cachedCount++
				}
			}
			if cachedCount == 0 && wc.(*cache).objCounters.Size() == 0 {
				return
			}
		case <-timeout:
			cachedCount := 0
			for _, obj := range objects {
				if _, err := wc.Get(obj.addr); err == nil {
					cachedCount++
				}
			}
			t.Fatalf("Flush did not complete within 60 seconds, %d objects still cached, counter size: %d",
				cachedCount, wc.(*cache).objCounters.Size())
		}
	}
}

func putObject(t *testing.T, c Cache, size int) objectPair {
	obj, data := newObject(t, size)

	err := c.Put(obj.Address(), obj, data)
	require.NoError(t, err)

	return objectPair{obj.Address(), obj}
}

func newObject(t *testing.T, size int) (*object.Object, []byte) {
	obj := object.New(cidtest.ID(), usertest.ID())

	obj.SetID(oidtest.ID())
	obj.SetType(object.TypeRegular)
	obj.SetPayload(make([]byte, size))
	obj.SetPayloadChecksum(checksum.NewSHA256(sha256.Sum256(obj.Payload())))
	obj.SetPayloadHomomorphicHash(checksum.New(checksum.TillichZemor, []byte("legacy TZ checksum"))) //nolint:staticcheck // this is a test and such objects are possible

	return obj, obj.Marshal()
}

func storageSetMode(s blobstor.Storage, m mode.Mode) error {
	if ms, ok := s.(*ModeAwareStorage); ok {
		return ms.SetMode(m)
	}

	err := s.Close()
	if err == nil {
		if err = s.Open(m.ReadOnly()); err == nil {
			err = s.Init(blobstor.ID{})
		}
	}
	return err
}

type ModeAwareStorage struct {
	blobstor.Storage
	currentMode mode.Mode
}

func NewModeAwareStorage(s blobstor.Storage) *ModeAwareStorage {
	return &ModeAwareStorage{
		Storage: s,
	}
}

func (m *ModeAwareStorage) SetMode(newMode mode.Mode) error {
	if m.currentMode == newMode {
		return nil
	}

	err := m.Close()
	if err == nil {
		if err = m.Open(newMode.ReadOnly()); err == nil {
			err = m.Init(blobstor.ID{})
		}
	}

	m.currentMode = newMode
	return err
}

type mockWriter struct {
	blobstor.Storage
	mu   sync.Mutex
	full bool
}

func (x *mockWriter) Put(addr oid.Address, data []byte) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.full {
		return blobstor.ErrNoSpace
	}
	return x.Storage.Put(addr, data)
}

func (x *mockWriter) PutBatch(m map[oid.Address][]byte) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.full {
		return blobstor.ErrNoSpace
	}
	return x.Storage.PutBatch(m)
}

func (x *mockWriter) SetFull(full bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.full = full
}
