package policer

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	islices "github.com/nspcc-dev/neofs-node/internal/slices"
	"github.com/nspcc-dev/neofs-node/internal/testutil"
	objectcore "github.com/nspcc-dev/neofs-node/pkg/core/object"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/engine"
	"github.com/nspcc-dev/neofs-node/pkg/services/replicator"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	neofscryptotest "github.com/nspcc-dev/neofs-sdk-go/crypto/test"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	oidtest "github.com/nspcc-dev/neofs-sdk-go/object/id/test"
	objecttest "github.com/nspcc-dev/neofs-sdk-go/object/test"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
)

type storageListerWithDelay struct {
	ch chan struct{}

	m    sync.RWMutex
	objs []objectcore.AddressWithAttributes
	err  error

	onRead func()
}

func (s *storageListerWithDelay) setListResults(oo []objectcore.AddressWithAttributes, err error) {
	s.m.Lock()
	s.objs = oo
	s.err = err
	s.m.Unlock()
}

func (s *storageListerWithDelay) ListWithCursor(_ context.Context, u uint32, cursor *engine.Cursor, s2 ...string) ([]objectcore.AddressWithAttributes, *engine.Cursor, error) {
	<-s.ch
	s.m.RLock()
	objs, err := s.objs, s.err
	defer s.m.RUnlock()
	if s.onRead != nil {
		s.onRead()
	}
	return objs, cursor, err
}

func (s *storageListerWithDelay) Delete(_ context.Context, _ oid.Address, _ engine.GarbageMark) error {
	panic("do not call me")
}

func (s *storageListerWithDelay) OptimizeShardLocation(_ context.Context, _ oid.Address, _ oid.ID, _ []string) (bool, error) {
	panic("do not call me")
}

func (s *storageListerWithDelay) Put(_ context.Context, o *object.Object, i []byte) error {
	panic("do not call me")
}

func (s *storageListerWithDelay) DeleteExpiredSplitPart(context.Context, oid.Address) (bool, error) {
	panic("do not call me")
}

func (s *storageListerWithDelay) Head(_ context.Context, address oid.Address, b bool) (*object.Object, error) {
	panic("do not call me")
}

func (s *storageListerWithDelay) HeadECPart(_ context.Context, id cid.ID, id2 oid.ID, info iec.PartInfo) (object.Object, error) {
	panic("do not call me")
}

func (s *storageListerWithDelay) GetRange(_ context.Context, address oid.Address, u uint64, u2 uint64) ([]byte, error) {
	panic("do not call me")
}

func (s *storageListerWithDelay) GetECPartRange(ctx context.Context, cnr cid.ID, parent oid.ID, pi iec.PartInfo, rng blobstor.PayloadRange, readHeader bool) (*object.Object, uint64, io.ReadCloser, error) {
	panic("do not call me")
}

func TestConsistencyAndPlacement(t *testing.T) {
	t.Run("startup value", func(t *testing.T) {
		var (
			mockM     = &mockMetrics{}
			mockNet   = newMockNetwork()
			localNode = newTestLocalNode()
		)

		p := New(neofscryptotest.Signer(),
			WithReplicationCooldown(time.Hour),
			WithNetwork(mockNet),
			WithLogger(zap.NewNop()),
			WithMetrics(mockM),
		)
		p.localStorage = localNode

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		p.Run(ctx)

		require.Equal(t, false, mockM.consistency.Load())
		require.Equal(t, false, mockM.optimalPlacement.Load())
	})

	t.Run("metrics change", func(t *testing.T) {
		var (
			cnr      = cidtest.ID()
			objID    = oidtest.ID()
			objAddr  = oid.NewAddress(cnr, objID)
			localObj = objectcore.AddressWithAttributes{
				Address:    objAddr,
				Type:       object.TypeRegular,
				Attributes: make([]string, 4),
			}

			mockM         = &mockMetrics{}
			mockNet       = newMockNetwork()
			delayCh       = make(chan struct{})
			firstReadDone = make(chan struct{})
			localNode     = &storageListerWithDelay{ch: delayCh}
		)

		localNode.objs = []objectcore.AddressWithAttributes{localObj}
		localNode.onRead = sync.OnceFunc(func() {
			close(firstReadDone)
		})

		p := New(neofscryptotest.Signer(),
			WithReplicationCooldown(time.Millisecond),
			WithNetwork(mockNet),
			WithLogger(zap.NewNop()),
			WithMetrics(mockM),
		)
		p.localStorage = localNode

		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		go p.Run(ctx)

		require.Equal(t, false, mockM.consistency.Load())
		require.Equal(t, false, mockM.optimalPlacement.Load())
		delayCh <- struct{}{}
		<-firstReadDone
		require.Equal(t, false, mockM.consistency.Load())      // still not finished cycle
		require.Equal(t, false, mockM.optimalPlacement.Load()) // still not finished cycle

		localNode.setListResults(nil, engine.ErrEndOfListing)
		delayCh <- struct{}{}
		delayCh <- struct{}{}
		require.Eventually(t, func() bool {
			return mockM.consistency.Load() && mockM.optimalPlacement.Load()
		}, 3*time.Second, 50*time.Millisecond)
		require.EqualValues(t, 1, mockM.processedRep.Load())
		require.EqualValues(t, 0, mockM.processedEC.Load())
		require.GreaterOrEqual(t, mockM.cycleCount.Load(), uint64(1))

		delayCh <- struct{}{}
	})

	t.Run("misplaced replica don't affect consistency", func(t *testing.T) {
		nodes := testutil.Nodes(3)
		cnr := cidtest.ID()
		objID := oidtest.ID()
		addr := oid.NewAddress(cnr, objID)

		mockM := &mockMetrics{}
		mockM.SetPolicerConsistency(true)
		mockM.SetPolicerOptimalPlacement(true)

		mockNet := newMockNetwork()
		mockNet.pubKey = nodes[0].PublicKey()
		mockNet.inNetmap = true

		conns := newMockAPIConnections()
		conns.setHeadResult(nodes[1], addr, object.Object{}, apistatus.ErrObjectNotFound)
		conns.setHeadResult(nodes[2], addr, object.Object{}, nil)

		r := newTestReplicator(t)
		r.success = true

		p := New(neofscryptotest.Signer(),
			WithNetwork(mockNet),
			WithLogger(zap.NewNop()),
			WithMetrics(mockM),
		)
		p.apiConns = conns
		p.replicator = r

		plc := &processPlacementContext{
			object: objectcore.AddressWithAttributes{
				Address: addr,
				Type:    object.TypeRegular,
			},
			checkedNodes: newNodeCache(mockM),
		}

		p.processNodes(context.Background(), plc, nodes, 2)

		require.True(t, mockM.consistency.Load())
		require.False(t, mockM.optimalPlacement.Load())
		require.True(t, p.hadPlacementMismatch.Load())
		require.False(t, p.hadReplicaShortage.Load())
		require.EqualValues(t, 1, mockM.replicatedRep.Load())
		require.EqualValues(t, 0, mockM.replicatedEC.Load())

		var exp replicator.Task
		exp.SetObjectAddress(addr)
		exp.SetCopiesNumber(1)
		exp.SetNodes([]netmap.NodeInfo{nodes[1]})
		require.Equal(t, exp, r.task.Load().(replicator.Task))
	})

	t.Run("deleted objects are split by mode", func(t *testing.T) {
		localNode := newTestLocalNode()
		mockM := &mockMetrics{}
		p := New(neofscryptotest.Signer(), WithMetrics(mockM), WithLogger(zap.NewNop()))
		p.localStorage = localNode

		repAddr := oid.NewAddress(cidtest.ID(), oidtest.ID())
		ecAddr := oid.NewAddress(cidtest.ID(), oidtest.ID())

		p.dropRedundantLocalObject(context.Background(), repAddr, false)
		p.dropRedundantLocalObject(context.Background(), ecAddr, true)

		require.EqualValues(t, 1, mockM.deletedRep.Load())
		require.EqualValues(t, 1, mockM.deletedEC.Load())
	})
}

func TestPolicer_Run_RepDefault(t *testing.T) {
	for _, typ := range []object.Type{
		object.TypeRegular,
		object.TypeTombstone,
		object.TypeLock,
		object.TypeLink,
	} {
		t.Run(typ.String(), func(t *testing.T) {
			testDefaultREPWithType(t, typ)
		})
	}
}

func testDefaultREPWithType(t *testing.T, typ object.Type) {
	const defaultRep = 3
	const defaultCBF = 3
	nodes := testutil.Nodes(defaultRep * defaultCBF)
	cnr := cidtest.ID()
	objID := oidtest.ID()
	objAddr := oid.NewAddress(cnr, objID)
	broadcast := typ == object.TypeLock || typ == object.TypeLink || typ == object.TypeTombstone

	localObj := objectcore.AddressWithAttributes{
		Address:    objAddr,
		Type:       typ,
		Attributes: make([]string, 4),
	}

	t.Run("all OK", func(t *testing.T) {
		allOK := islices.RepeatElement(len(nodes), error(nil))
		t.Run("in container", func(t *testing.T) {
			t.Run("primary", func(t *testing.T) {
				for i := range defaultRep {
					testRepCheck(t, defaultRep, localObj, nodes, i, true, allOK, 0, false, nil)
				}
			})
			t.Run("backup", func(t *testing.T) {
				for i := defaultRep; i < len(nodes); i++ {
					logBuf := testRepCheck(t, defaultRep, localObj, nodes, i, true, allOK, 0, !broadcast, nil)
					if broadcast {
						continue
					}
					logBuf.AssertContains(testutil.LogEntry{
						Level: zap.InfoLevel, Message: "local replica of the object is redundant in the container, removing...", Fields: map[string]any{
							"component": "Object Policer",
							"object":    objAddr.String(),
						},
					})
				}
			})
		})
		t.Run("out container", func(t *testing.T) {
			t.Run("in netmap", func(t *testing.T) {
				logBuf := testRepCheck(t, defaultRep, localObj, nodes, -1, true, allOK, 0, true, nil)
				logBuf.AssertContains(testutil.LogEntry{
					Level: zap.InfoLevel, Message: "node outside the container, removing the replica so as not to violate the storage policy...", Fields: map[string]any{
						"component": "Object Policer",
						"object":    objAddr.String(),
					},
				})
			})
			t.Run("out netmap", func(t *testing.T) {
				logBuf := testRepCheck(t, defaultRep, localObj, nodes, -1, false, allOK, 0, false, nil)
				logBuf.AssertContains(testutil.LogEntry{
					Level: zap.InfoLevel, Message: "node is outside the network map, holding the replica...", Fields: map[string]any{
						"component": "Object Policer",
						"object":    objAddr.String(),
					},
				})
			})
		})
	})

	t.Run("all 404", func(t *testing.T) {
		allNotFound := islices.RepeatElement(len(nodes), error(apistatus.ErrObjectNotFound))
		t.Run("in container", func(t *testing.T) {
			expShortage := uint32(defaultRep - 1)
			if broadcast {
				expShortage = uint32(len(nodes) - 1)
			}
			t.Run("primary", func(t *testing.T) {
				for i := range defaultRep {
					testRepCheck(t, defaultRep, localObj, nodes, i, true, allNotFound, expShortage, false, slices.Delete(slices.Clone(nodes), i, i+1))
				}
			})
			t.Run("backup", func(t *testing.T) {
				for i := defaultRep; i < len(nodes); i++ {
					testRepCheck(t, defaultRep, localObj, nodes, i, true, allNotFound, expShortage, !broadcast, slices.Delete(slices.Clone(nodes), i, i+1))
				}
			})
		})
		t.Run("out container", func(t *testing.T) {
			expShortage := uint32(defaultRep)
			if broadcast {
				expShortage = uint32(len(nodes))
			}
			t.Run("in netmap", func(t *testing.T) {
				logBuf := testRepCheck(t, defaultRep, localObj, nodes, -1, true, allNotFound, expShortage, true, nodes)
				logBuf.AssertContains(testutil.LogEntry{
					Level: zap.InfoLevel, Message: "node outside the container, removing the replica so as not to violate the storage policy...", Fields: map[string]any{
						"component": "Object Policer",
						"object":    objAddr.String(),
					},
				})
			})
			t.Run("out netmap", func(t *testing.T) {
				testRepCheck(t, defaultRep, localObj, nodes, -1, false, allNotFound, expShortage, false, nodes)
			})
		})
	})

	t.Run("maintenance", func(t *testing.T) {
		errs := islices.RepeatElement(len(nodes), error(apistatus.ErrObjectNotFound))
		for i := range defaultRep {
			errs[i] = apistatus.ErrNodeUnderMaintenance
		}
		t.Run("in container", func(t *testing.T) {
			t.Run("primary", func(t *testing.T) {
				expShortage := uint32(0)
				if broadcast {
					expShortage = uint32(len(nodes)) - 3
				}

				for i := range defaultRep {
					var expCandidates []netmap.NodeInfo
					if broadcast {
						expCandidates = nodes[defaultRep:]
					}

					logBuf := testRepCheck(t, defaultRep, localObj, nodes, i, true, errs, expShortage, false, expCandidates)

					for j := range defaultRep {
						if j == i {
							continue
						}
						logBuf.AssertContains(testutil.LogEntry{
							Level: zap.DebugLevel, Message: "consider node under maintenance as OK", Fields: map[string]any{
								"component": "Object Policer",
								"node":      hex.EncodeToString(nodes[j].PublicKey()),
							},
						})
					}

					if broadcast {
						logBuf.AssertContains(testutil.LogEntry{
							Level: zap.DebugLevel, Message: "shortage of object copies detected", Fields: map[string]any{
								"component": "Object Policer",
								"object":    objAddr.String(),
								"shortage":  json.Number("6"),
							},
						})
						continue
					}

					logBuf.AssertContains(testutil.LogEntry{
						Level: zap.DebugLevel, Message: "some of the copies are stored on nodes under maintenance, save local copy", Fields: map[string]any{
							"component": "Object Policer",
							"count":     json.Number("2"),
						},
					})
				}
			})
			t.Run("backup", func(t *testing.T) {
				expShortage := uint32(0)
				if broadcast {
					expShortage = uint32(len(nodes)) - 4
				}

				for i := defaultRep; i < len(nodes); i++ {
					var expCandidates []netmap.NodeInfo
					if broadcast {
						expCandidates = slices.Delete(slices.Clone(nodes), i, i+1)
						expCandidates = expCandidates[defaultRep:]
					}

					logBuf := testRepCheck(t, defaultRep, localObj, nodes, i, true, errs, expShortage, false, expCandidates)

					for j := range defaultRep {
						logBuf.AssertContains(testutil.LogEntry{
							Level: zap.DebugLevel, Message: "consider node under maintenance as OK", Fields: map[string]any{
								"component": "Object Policer",
								"node":      hex.EncodeToString(nodes[j].PublicKey()),
							},
						})
					}

					if broadcast {
						logBuf.AssertContains(testutil.LogEntry{
							Level: zap.DebugLevel, Message: "shortage of object copies detected", Fields: map[string]any{
								"component": "Object Policer",
								"object":    objAddr.String(),
								"shortage":  json.Number("5"),
							},
						})
						continue
					}

					logBuf.AssertContains(testutil.LogEntry{
						Level: zap.DebugLevel, Message: "some of the copies are stored on nodes under maintenance, save local copy", Fields: map[string]any{
							"component": "Object Policer",
							"count":     json.Number("3"),
						},
					})
				}
			})
		})
		t.Run("out container", func(t *testing.T) {
			t.Run("in netmap", func(t *testing.T) {
				// Even though a genuine shortage exists and is
				// being replicated to real (confirmed-missing) candidates, some of
				// the shortage accounting still rests on unverified maintenance
				// nodes - the local backup copy must not be dropped just because
				// replication to the confirmed-missing nodes is in progress; it's
				// the only copy actually known to exist right now.
				expShortage := uint32(0)
				if broadcast {
					expShortage = uint32(len(nodes)) - 3
				}

				var expCandidates []netmap.NodeInfo
				if broadcast {
					expCandidates = nodes[defaultRep:]
				}

				logBuf := testRepCheck(t, defaultRep, localObj, nodes, -1, true, errs, expShortage, false, expCandidates)

				for j := range defaultRep {
					logBuf.AssertContains(testutil.LogEntry{
						Level: zap.DebugLevel, Message: "consider node under maintenance as OK", Fields: map[string]any{
							"component": "Object Policer",
							"node":      hex.EncodeToString(nodes[j].PublicKey()),
						},
					})
				}

				if broadcast {
					logBuf.AssertContains(testutil.LogEntry{
						Level: zap.DebugLevel, Message: "shortage of object copies detected", Fields: map[string]any{
							"component": "Object Policer",
							"object":    objAddr.String(),
							"shortage":  json.Number("6"),
						},
					})
				}

				logBuf.AssertContains(testutil.LogEntry{
					Level: zap.DebugLevel, Message: "some of the copies are stored on nodes under maintenance, save local copy", Fields: map[string]any{
						"component": "Object Policer",
						"count":     json.Number("3"),
					},
				})
			})
			t.Run("out netmap", func(t *testing.T) {
				expShortage := uint32(0)
				if broadcast {
					expShortage = uint32(len(nodes)) - 3
				}

				var expCandidates []netmap.NodeInfo
				if broadcast {
					expCandidates = nodes[defaultRep:]
				}

				logBuf := testRepCheck(t, defaultRep, localObj, nodes, -1, false, errs, expShortage, false, expCandidates)

				for j := range defaultRep {
					logBuf.AssertContains(testutil.LogEntry{
						Level: zap.DebugLevel, Message: "consider node under maintenance as OK", Fields: map[string]any{
							"component": "Object Policer",
							"node":      hex.EncodeToString(nodes[j].PublicKey()),
						},
					})
				}

				if broadcast {
					logBuf.AssertContains(testutil.LogEntry{
						Level: zap.DebugLevel, Message: "shortage of object copies detected", Fields: map[string]any{
							"component": "Object Policer",
							"object":    objAddr.String(),
							"shortage":  json.Number("6"),
						},
					})
					return
				}

				logBuf.AssertContains(testutil.LogEntry{
					Level: zap.DebugLevel, Message: "some of the copies are stored on nodes under maintenance, save local copy", Fields: map[string]any{
						"component": "Object Policer",
						"count":     json.Number("3"),
					},
				})
			})
		})

		// A reserve node under maintenance may have never held the object, so it
		// must not stand in for the replica of a primary node that does not respond.
		// The local copy is kept as with any node under maintenance. LOCK, LINK and
		// TOMBSTONE objects are expected on every node.
		t.Run("reserve node does not stand in for a primary one", func(t *testing.T) {
			errs := islices.RepeatElement(len(nodes), error(apistatus.ErrObjectNotFound))
			errs[0] = nil
			errs[1] = nil
			errs[2] = errors.New("transient network error")

			expShortage := uint32(1)
			if broadcast {
				expShortage = uint32(len(nodes)) - 3
			}

			for _, tc := range []struct {
				name     string
				localIdx int
			}{
				{name: "in container", localIdx: 0},
				{name: "out container", localIdx: -1},
			} {
				t.Run(tc.name, func(t *testing.T) {
					t.Run("status response", func(t *testing.T) {
						errs := slices.Clone(errs)
						errs[defaultRep] = apistatus.ErrNodeUnderMaintenance

						testRepCheck(t, defaultRep, localObj, nodes, tc.localIdx, true, errs, expShortage, false, slices.Clone(nodes)[defaultRep+1:])
					})
					t.Run("network map", func(t *testing.T) {
						nodes := slices.Clone(nodes)
						nodes[defaultRep].SetMaintenance()

						testRepCheck(t, defaultRep, localObj, nodes, tc.localIdx, true, errs, expShortage, false, slices.Clone(nodes)[defaultRep+1:])
					})
				})
			}
		})

		// Regression test: one primary under maintenance (unverified, optimistically
		// counted as a holder to avoid replication spam) and one primary
		// returning a transient, non-404, non-maintenance error (also
		// unverified, but doesn't even get counted as anything). With the
		// local node outside the container, neither primary is actually
		// confirmed to hold the object - the local copy is the only one
		// whose existence is known for certain. It must survive even though
		// shortage > 0 drives the code into the replication branch, and even
		// though a replication attempt (to the empty candidate list - the
		// transient-error node can't be identified as a holder *or* a
		// candidate) cannot provide any real guarantee either.
		t.Run("maintenance plus a transient error on another primary leaves the local copy intact", func(t *testing.T) {
			errs := islices.RepeatElement(len(nodes), error(apistatus.ErrObjectNotFound))
			errs[0] = apistatus.ErrNodeUnderMaintenance
			errs[1] = errors.New("transient network error")

			expShortage := uint32(defaultRep - 1)
			if broadcast {
				expShortage = uint32(len(nodes)) - 1
			}

			logBuf := testRepCheck(t, defaultRep, localObj, nodes, -1, true, errs, expShortage, false, slices.Clone(nodes)[2:])

			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.DebugLevel, Message: "consider node under maintenance as OK", Fields: map[string]any{
					"component": "Object Policer",
					"node":      hex.EncodeToString(nodes[0].PublicKey()),
				},
			})
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.ErrorLevel, Message: "receive object header to check policy compliance", Fields: map[string]any{
					"component": "Object Policer",
					"object":    objAddr.String(),
					"error":     "transient network error",
				},
			})
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.DebugLevel, Message: "some of the copies are stored on nodes under maintenance, save local copy", Fields: map[string]any{
					"component": "Object Policer",
					"count":     json.Number("1"),
				},
			})
		})
	})

	t.Run("various errors", func(t *testing.T) {
		t.Run("in container", func(t *testing.T) {
			t.Run("primary", func(t *testing.T) {
				errs := islices.RepeatElement(len(nodes), error(apistatus.ErrObjectNotFound))
				errs[0] = errors.New("non-status error")
				errs[1] = nil

				expShortage := uint32(1)
				if broadcast {
					expShortage = uint32(len(nodes)) - 2
				}

				logBuf := testRepCheck(t, defaultRep, localObj, nodes, 2, true, errs, expShortage, false, slices.Clone(nodes)[3:])
				e := testutil.LogEntry{
					Level:   zap.ErrorLevel,
					Message: "receive object header to check policy compliance",
					Fields: map[string]any{
						"component": "Object Policer",
						"object":    objAddr.String(),
						"error":     "non-status error",
					},
				}
				logBuf.AssertContains(e)

				errs[1] = apistatus.ErrServerInternal

				expShortage = 2
				if broadcast {
					expShortage = uint32(len(nodes)) - 1
				}

				logBuf = testRepCheck(t, defaultRep, localObj, nodes, defaultRep-1, true, errs, expShortage, false, slices.Clone(nodes)[defaultRep:])
				e.Fields["object"] = objAddr.String()
				logBuf.AssertContains(e)
				e.Fields["error"] = errs[1].Error()
				logBuf.AssertContains(e)
			})
			t.Run("backup", func(t *testing.T) {
				errs := islices.RepeatElement(len(nodes), error(apistatus.ErrObjectNotFound))
				errs[0] = errors.New("non-status error")
				errs[1] = nil
				errs[2] = nil

				expShortage := uint32(0)
				if broadcast {
					expShortage = uint32(len(nodes)) - 3
				}

				logBuf := testRepCheck(t, defaultRep, localObj, nodes, defaultRep, true, errs, expShortage, false, slices.Clone(nodes)[defaultRep+1:])
				e := testutil.LogEntry{
					Level:   zap.ErrorLevel,
					Message: "receive object header to check policy compliance",
					Fields: map[string]any{
						"component": "Object Policer",
						"object":    objAddr.String(),
						"error":     "non-status error",
					},
				}
				logBuf.AssertContains(e)

				errs[2] = apistatus.ErrObjectAlreadyRemoved

				expShortage = 1
				if broadcast {
					expShortage = uint32(len(nodes)) - 2
				}

				candidates := slices.Clone(nodes)[defaultRep:]
				candidates = slices.Delete(candidates, 1, 2)

				logBuf = testRepCheck(t, defaultRep, localObj, nodes, defaultRep+1, true, errs, expShortage, false, candidates)
				e.Fields["object"] = objAddr.String()
				logBuf.AssertContains(e)
				e.Fields["error"] = errs[2].Error()
				logBuf.AssertContains(e)
			})
		})
		t.Run("out container", func(t *testing.T) {
			t.Run("in netmap", func(t *testing.T) {
				errs := islices.RepeatElement(len(nodes), error(apistatus.ErrObjectNotFound))
				errs[0] = errors.New("non-status error")
				errs[1] = nil
				errs[2] = nil

				expShortage := uint32(1)
				if broadcast {
					expShortage = uint32(len(nodes)) - 2
				}

				logBuf := testRepCheck(t, defaultRep, localObj, nodes, -1, true, errs, expShortage, true, slices.Clone(nodes)[3:])
				e := testutil.LogEntry{
					Level:   zap.ErrorLevel,
					Message: "receive object header to check policy compliance",
					Fields: map[string]any{
						"component": "Object Policer",
						"object":    objAddr.String(),
						"error":     "non-status error",
					},
				}
				logBuf.AssertContains(e)

				errs[2] = apistatus.ErrServerInternal

				expShortage = uint32(2)
				if broadcast {
					expShortage = uint32(len(nodes)) - 1
				}

				logBuf = testRepCheck(t, defaultRep, localObj, nodes, -1, true, errs, expShortage, true, slices.Clone(nodes)[defaultRep:])
				e.Fields["object"] = objAddr.String()
				logBuf.AssertContains(e)
				e.Fields["error"] = errs[2].Error()
				logBuf.AssertContains(e)
			})
			t.Run("out netmap", func(t *testing.T) {
				errs := islices.RepeatElement(len(nodes), error(apistatus.ErrObjectNotFound))
				errs[0] = errors.New("non-status error")
				errs[1] = nil
				errs[2] = nil

				expShortage := uint32(1)
				if broadcast {
					expShortage = uint32(len(nodes)) - 2
				}

				logBuf := testRepCheck(t, defaultRep, localObj, nodes, -1, false, errs, expShortage, false, slices.Clone(nodes)[3:])
				e := testutil.LogEntry{
					Level:   zap.ErrorLevel,
					Message: "receive object header to check policy compliance",
					Fields: map[string]any{
						"component": "Object Policer",
						"object":    objAddr.String(),
						"error":     "non-status error",
					},
				}
				logBuf.AssertContains(e)

				errs[2] = apistatus.ErrServerInternal

				expShortage = uint32(2)
				if broadcast {
					expShortage = uint32(len(nodes)) - 1
				}

				logBuf = testRepCheck(t, defaultRep, localObj, nodes, -1, false, errs, expShortage, false, slices.Clone(nodes)[defaultRep:])
				e.Fields["object"] = objAddr.String()
				logBuf.AssertContains(e)
				e.Fields["error"] = errs[2].Error()
				logBuf.AssertContains(e)
			})
		})
	})

	t.Run("misplaced", func(t *testing.T) {
		if broadcast {
			// For LOCK/LINK shortage == len(nodes) so it never reaches 0 early
			return
		}

		t.Run("one misplaced primary / in container", func(t *testing.T) {
			// local=node[0], node[1]=404, node[2]=nil, rest=nil
			// misplacedCandidates=[node[1]]
			errs := islices.RepeatElement(len(nodes), error(nil))
			errs[1] = apistatus.ErrObjectNotFound

			expCandidates := []netmap.NodeInfo{nodes[1]}
			logBuf := testRepCheck(t, defaultRep, localObj, nodes, 0, true, errs, 1, false, expCandidates)
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.DebugLevel, Message: "misplaced object copies detected, replicating to primary nodes", Fields: map[string]any{
					"component": "Object Policer",
					"object":    objAddr.String(),
					"misplaced": json.Number("1"),
				},
			})
		})

		t.Run("two misplaced primaries / in container", func(t *testing.T) {
			// local=node[0], nodes[1]=404, nodes[2]=404, nodes[3]=nil, nodes[4]=nil
			// misplacedCandidates=[node[1], node[2]]
			errs := islices.RepeatElement(len(nodes), error(nil))
			errs[1] = apistatus.ErrObjectNotFound
			errs[2] = apistatus.ErrObjectNotFound

			expCandidates := []netmap.NodeInfo{nodes[1], nodes[2]}
			logBuf := testRepCheck(t, defaultRep, localObj, nodes, 0, true, errs, 2, false, expCandidates)
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.DebugLevel, Message: "misplaced object copies detected, replicating to primary nodes", Fields: map[string]any{
					"component": "Object Policer",
					"object":    objAddr.String(),
					"misplaced": json.Number("2"),
				},
			})
		})

		t.Run("one misplaced primary / out container", func(t *testing.T) {
			// local=-1 (not in nodes), nodes[0]=404, nodes[1]=nil, nodes[2]=nil
			// misplacedCandidates=[node[0]]
			errs := islices.RepeatElement(len(nodes), error(nil))
			errs[0] = apistatus.ErrObjectNotFound

			expCandidates := []netmap.NodeInfo{nodes[0]}
			logBuf := testRepCheck(t, defaultRep, localObj, nodes, -1, true, errs, 1, true, expCandidates)
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.DebugLevel, Message: "misplaced object copies detected, replicating to primary nodes", Fields: map[string]any{
					"component": "Object Policer",
					"object":    objAddr.String(),
					"misplaced": json.Number("1"),
				},
			})
		})
	})
}

func testRepCheck(t *testing.T, rep uint, localObj objectcore.AddressWithAttributes, nodes []netmap.NodeInfo, localIdx int, localInNM bool, headErrs []error,
	expShortage uint32, expRedundant bool, expCandidates []netmap.NodeInfo) *testutil.LogBuffer {
	require.Equal(t, len(nodes), len(headErrs))

	localNode := newTestLocalNode()
	localNode.objList = []objectcore.AddressWithAttributes{localObj}

	mockNet := newMockNetwork()
	mockNet.setObjectNodesRepResult(localObj.Address.Container(), localObj.Address.Object(), [][]netmap.NodeInfo{slices.Clone(nodes)}, rep)
	if localIdx >= 0 {
		mockNet.pubKey = nodes[localIdx].PublicKey()
		mockNet.inNetmap = true
	} else {
		mockNet.inNetmap = localInNM
	}

	conns := newMockAPIConnections()
	for i := range nodes {
		if i != localIdx {
			conns.setHeadResult(nodes[i], localObj.Address, object.Object{}, headErrs[i])
		}
	}

	r := newTestReplicator(t)
	r.success = true
	if expShortage > 0 {
		r.successfulCopies = expShortage
		r.onTask = func(_ replicator.Task, successfulNodes []netmap.NodeInfo) {
			for _, node := range successfulNodes {
				conns.setHeadResult(node, localObj.Address, object.Object{}, nil)
			}
		}
	}

	l, lb := testutil.NewBufferedLogger(t, zap.DebugLevel)
	p := New(neofscryptotest.Signer(),
		WithReplicationCooldown(50*time.Millisecond),
		WithNetwork(mockNet),
		WithLogger(l),
		WithMetrics(&mockMetrics{}),
	)
	p.localStorage = localNode
	p.apiConns = conns
	p.replicator = r

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		go p.Run(ctx)

		time.Sleep(time.Second)
		waitForPolicerResult(t, p, lb, mockNet, localNode, localObj.Address, expRedundant, expShortage > 0, r)
	})
	var taskV = r.task.Load()
	if expShortage > 0 {
		require.NotNil(t, taskV)

		var exp replicator.Task
		exp.SetObjectAddress(localObj.Address)
		exp.SetCopiesNumber(expShortage)
		exp.SetNodes(expCandidates)
		require.Equal(t, exp, taskV.(replicator.Task))
	} else {
		require.Nil(t, taskV)
	}

	if expRedundant {
		require.Equal(t, []oid.Address{localObj.Address}, localNode.deletedObjects())
	} else {
		require.Empty(t, localNode.deletedObjects())
	}

	return lb
}

func TestPolicer_Run_EC(t *testing.T) {
	const defaultCBF = 3
	cnr := cidtest.ID()
	partOID := oidtest.ID()
	parentOID := oidtest.OtherID(partOID)
	parentOIDAttr := string(parentOID[:])
	rule := iec.Rule{
		DataPartNum:   6,
		ParityPartNum: 3,
	}
	localObj := objectcore.AddressWithAttributes{
		Address:    oid.NewAddress(cnr, partOID),
		Type:       object.TypeRegular,
		Attributes: []string{"0", "5", parentOIDAttr, "0"},
	}

	nodes := testutil.Nodes(int(rule.DataPartNum+rule.ParityPartNum) * defaultCBF)
	allOK := islices.RepeatElement(len(nodes), error(nil))
	all404 := islices.RepeatElement(len(nodes), error(apistatus.ErrObjectNotFound))
	optimalOrder := []int{
		5, 14, 23,
		6, 15, 24,
		7, 16, 25,
		8, 17, 26,
		0, 9, 18,
		1, 10, 19,
		2, 11, 20,
		3, 12, 21,
		4, 13, 22,
	}

	t.Run("invalid EC attributes in local object", func(t *testing.T) {
		localObj := localObj

		for _, tc := range []struct {
			name    string
			ruleIdx string
			partIdx string
			err     string
		}{
			{name: "non-int rule index", ruleIdx: "not_an_int", partIdx: "34",
				err: `decode rule index: strconv.ParseUint: parsing "not_an_int": invalid syntax`},
			{name: "negative rule index", ruleIdx: "-12", partIdx: "34",
				err: `decode rule index: strconv.ParseUint: parsing "-12": invalid syntax`},
			{name: "rule index overflow", ruleIdx: "256", partIdx: "34",
				err: "rule index out of range"},
			{name: "non-int part index", ruleIdx: "12", partIdx: "not_an_int",
				err: `decode part index: strconv.ParseUint: parsing "not_an_int": invalid syntax`},
			{name: "negative part index", ruleIdx: "12", partIdx: "-34",
				err: `decode part index: strconv.ParseUint: parsing "-34": invalid syntax`},
			{name: "part index overflow", ruleIdx: "12", partIdx: "256",
				err: "part index out of range"},
			{name: "rule index without part index", ruleIdx: "12", partIdx: "",
				err: "rule index is set, part index is not"},
			{name: "part index without rule index", ruleIdx: "", partIdx: "34",
				err: "part index is set, rule index is not"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				localObj.Attributes = []string{tc.ruleIdx, tc.partIdx, parentOIDAttr, "0"}

				testECCheckWaitLog(t, rule, localObj, nodes, 0, allOK, testutil.LogEntry{
					Level: zap.ErrorLevel, Message: "failed to decode EC part info from attributes, skip object",
					Fields: map[string]any{"component": "Object Policer", "object": localObj.Address.String(), "error": tc.err},
				})
			})
		}
	})

	t.Run("invalid payload size attribute in local object", func(t *testing.T) {
		localObj := localObj
		localObj.Attributes = slices.Clone(localObj.Attributes)
		localObj.Attributes[3] = "not_an_int"

		testECCheckWaitLog(t, rule, localObj, nodes, 0, allOK, testutil.LogEntry{
			Level: zap.ErrorLevel, Message: "failed to decode local EC part payload size from attributes, skip object",
			Fields: map[string]any{"component": "Object Policer", "object": localObj.Address.String(), "value": "not_an_int",
				"error": `strconv.ParseUint: parsing "not_an_int": invalid syntax`},
		})
	})

	t.Run("invalid parent attribute in local object", func(t *testing.T) {
		localObj := localObj
		localObj.Attributes = slices.Clone(localObj.Attributes)
		localObj.Attributes[2] = string(testutil.RandByteSlice(31))

		mockNet := newMockNetwork()
		mockNet.setObjectNodesECResult(cnr, parentOID, [][]netmap.NodeInfo{nodes}, []iec.Rule{rule})

		testECCheckWithNetworkAndShortage(t, mockNet, localObj, nodes, 0, allOK, false, nil, false, 0, testutil.LogEntry{
			Level: zap.ErrorLevel, Message: "received EC parent OID with unexpected len from local storage, skip object",
			Fields: map[string]any{"component": "Object Policer", "object": localObj.Address.String(), "len": json.Number("31")},
		})
	})

	t.Run("EC part in non-EC container", func(t *testing.T) {
		mockNet := newMockNetwork()
		mockNet.setObjectNodesRepResult(localObj.Address.Container(), parentOID, [][]netmap.NodeInfo{nodes}, 3)

		logBuf := testECCheckWithNetwork(t, mockNet, localObj, nodes, 0, allOK, true, nil)
		logBuf.AssertContains(testutil.LogEntry{
			Level: zap.InfoLevel, Message: "object with EC attributes in container without EC rules detected, deleting",
			Fields: map[string]any{"component": "Object Policer", "object": localObj.Address.String(),
				"ruleIdx": json.Number(localObj.Attributes[0]), "partIdx": json.Number(localObj.Attributes[1])},
		})
	})

	t.Run("part violates EC policy", func(t *testing.T) {
		t.Run("no EC attributes", func(t *testing.T) {
			localObj := localObj
			localObj.Attributes = []string{"", "", parentOIDAttr, "0"}

			logBuf := testECCheck(t, rule, localObj, nodes, 0, allOK, true, nil)
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.InfoLevel, Message: "object with lacking EC attributes detected, deleting",
				Fields: map[string]any{"component": "Object Policer", "object": localObj.Address.String()},
			})
		})
		t.Run("too big rule index", func(t *testing.T) {
			localObj := localObj
			localObj.Attributes = slices.Clone(localObj.Attributes)
			localObj.Attributes[0] = "1"

			logBuf := testECCheck(t, rule, localObj, nodes, 0, allOK, true, nil)
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.WarnLevel, Message: "local object with invalid EC rule index detected, deleting",
				Fields: map[string]any{"component": "Object Policer", "object": localObj.Address.String(),
					"ruleIdx": json.Number("1"), "totalRules": json.Number("1")},
			})
		})
		t.Run("too big part index", func(t *testing.T) {
			rule := iec.Rule{DataPartNum: 17, ParityPartNum: 4}
			localObj := localObj
			localObj.Attributes = slices.Clone(localObj.Attributes)
			localObj.Attributes[1] = "21"

			logBuf := testECCheck(t, rule, localObj, nodes, 0, allOK, true, nil)
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.WarnLevel, Message: "local object with invalid EC part index detected, deleting",
				Fields: map[string]any{"component": "Object Policer", "object": localObj.Address.String(), "rule": "17/4",
					"partIdx": json.Number("21")},
			})
		})
	})

	t.Run("local node is optimal", func(t *testing.T) {
		logBuf := testECCheck(t, rule, localObj, nodes, 5, all404, false, nil)
		logBuf.AssertContains(testutil.LogEntry{
			Level: zap.DebugLevel, Message: "local node is optimal for EC part, hold",
			Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
				"rule": "6/3", "partIdx": json.Number("5")},
		})
	})

	t.Run("kept part is rebalanced locally", func(t *testing.T) {
		localObj := localObj
		localObj.ShardIDs = []string{"source"}

		logBuf := testECCheck(t, rule, localObj, nodes, 5, all404, false, nil)
		logBuf.AssertContainsMsg(zap.InfoLevel, "optimized local object shard location")
	})

	t.Run("found on more optimal node", func(t *testing.T) {
		errs := slices.Clone(all404)
		errs[5] = nil

		logBuf := testECCheck(t, rule, localObj, nodes, 6, errs, true, nil)
		logBuf.AssertContains(testutil.LogEntry{
			Level: zap.InfoLevel, Message: "EC part header successfully received from more optimal node, drop",
			Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
				"rule": "6/3", "partIdx": json.Number("5"), "node": []any{"localhost:10010", "localhost:10011"}},
		})
	})

	t.Run("remote part does not trigger local relocation", func(t *testing.T) {
		localObj := localObj
		localObj.ShardIDs = []string{"source"}
		errs := slices.Clone(all404)
		errs[5] = nil

		logBuf := testECCheck(t, rule, localObj, nodes, 6, errs, true, nil)
		logBuf.AssertNotContainsMsg(zap.InfoLevel, "optimized local object shard location")
	})

	t.Run("not found on more optimal node", func(t *testing.T) {
		candidates := islices.CollectIndex(nodes, optimalOrder[:len(optimalOrder)-1]...)

		t.Run("move failure", func(t *testing.T) {
			logBuf := testECCheck(t, rule, localObj, nodes, optimalOrder[len(optimalOrder)-1], all404, false, candidates)
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.InfoLevel, Message: "local node is suboptimal for EC part, moving to more optimal node...",
				Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
					"rule": "6/3", "partIdx": json.Number("5"), "candidateNum": json.Number("26")},
			})
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.InfoLevel, Message: "failed to move EC part to more optimal node, hold",
				Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
					"rule": "6/3", "partIdx": json.Number("5"), "candidateNum": json.Number("26")},
			})
		})

		logBuf := testECCheck(t, rule, localObj, nodes, optimalOrder[len(optimalOrder)-1], all404, true, candidates)
		logBuf.AssertContains(testutil.LogEntry{
			Level: zap.InfoLevel, Message: "local node is suboptimal for EC part, moving to more optimal node...",
			Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(), "rule": "6/3",
				"partIdx": json.Number("5"), "candidateNum": json.Number("26")},
		})
		logBuf.AssertContains(testutil.LogEntry{
			Level: zap.InfoLevel, Message: "EC part successfully moved to more optimal node, drop",
			Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(), "rule": "6/3",
				"partIdx": json.Number("5"), "newHolder": []any{"localhost:10010", "localhost:10011"}},
		})
	})

	t.Run("maintenance", func(t *testing.T) {
		errs := slices.Clone(all404)
		errs[optimalOrder[len(optimalOrder)-3]] = apistatus.ErrNodeUnderMaintenance

		t.Run("moved", func(t *testing.T) {
			errs := slices.Clone(errs)
			errs[optimalOrder[len(optimalOrder)-2]] = nil

			logBuf := testECCheck(t, rule, localObj, nodes, optimalOrder[len(optimalOrder)-1], errs, true, nil)
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.InfoLevel, Message: "failed to receive EC part header from more optimal node due to its maintenance, continue",
				Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
					"rule": "6/3", "partIdx": json.Number("5"), "node": []any{"localhost:10008", "localhost:10009"}},
			})
		})

		t.Run("in netmap", func(t *testing.T) {
			maintIdx := optimalOrder[len(optimalOrder)-3]
			maintNodes := slices.Clone(nodes)
			maintNodes[maintIdx].SetMaintenance()

			errs := slices.Clone(all404)
			errs[maintIdx] = errors.New("connection refused")

			logBuf := testECCheck(t, rule, localObj, maintNodes, optimalOrder[len(optimalOrder)-1], errs, false, nil)
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.InfoLevel, Message: "failed to receive EC part header from more optimal node due to its maintenance, continue",
				Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
					"rule": "6/3", "partIdx": json.Number("5"), "node": []any{"localhost:10008", "localhost:10009"}},
			})
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.InfoLevel, Message: "more optimal node for EC part is under maintenance, hold",
				Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
					"rule": "6/3", "partIdx": json.Number("5")},
			})
		})

		logBuf := testECCheck(t, rule, localObj, nodes, optimalOrder[len(optimalOrder)-1], errs, false, nil)
		logBuf.AssertContains(testutil.LogEntry{
			Level: zap.InfoLevel, Message: "failed to receive EC part header from more optimal node due to its maintenance, continue",
			Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
				"rule": "6/3", "partIdx": json.Number("5"), "node": []any{"localhost:10008", "localhost:10009"}},
		})
	})

	t.Run("various errors", func(t *testing.T) {
		otherErrs := []error{
			errors.New("some error"),
			apistatus.ErrServerInternal,
			apistatus.ErrWrongMagicNumber,
			apistatus.ErrSignatureVerification,
			apistatus.ErrObjectAccessDenied,
			apistatus.ErrObjectAlreadyRemoved,
			apistatus.ErrContainerNotFound,
			apistatus.ErrSessionTokenExpired,
		}

		errs := slices.Clone(all404)
		for i := range otherErrs {
			errs[optimalOrder[i]] = otherErrs[i]
		}

		checkErrsLog := func(logBuf *testutil.LogBuffer) {
			for i := range otherErrs {
				logBuf.AssertContains(testutil.LogEntry{
					Level: zap.InfoLevel, Message: "failed to receive EC part header from more optimal node, exclude",
					Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(), "rule": "6/3",
						"partIdx": json.Number("5"), "error": otherErrs[i].Error()},
				})
			}
		}

		holderField := []any{"localhost:10050", "localhost:10051"}

		testWithInContainer := func(t *testing.T, inCnr bool) {
			candidates := islices.CollectIndex(nodes, optimalOrder[len(otherErrs):]...)
			localIdx := -1
			candidateNum := len(nodes) - len(otherErrs)
			if inCnr {
				localIdx = optimalOrder[len(optimalOrder)-1]
				candidates = candidates[:len(candidates)-1]
				candidateNum--
			}

			candidateNumField := json.Number(strconv.Itoa(candidateNum))

			t.Run("drop", func(t *testing.T) {
				errs := slices.Clone(errs)
				errs[optimalOrder[len(otherErrs)]] = nil

				logBuf := testECCheck(t, rule, localObj, nodes, localIdx, errs, true, nil)
				checkErrsLog(logBuf)
				logBuf.AssertContains(testutil.LogEntry{
					Level: zap.InfoLevel, Message: "EC part header successfully received from more optimal node, drop",
					Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
						"rule": "6/3", "partIdx": json.Number("5"), "node": holderField},
				})
			})

			t.Run("move failure", func(t *testing.T) {
				logBuf := testECCheck(t, rule, localObj, nodes, localIdx, errs, false, candidates)
				checkErrsLog(logBuf)
				logBuf.AssertContains(testutil.LogEntry{
					Level: zap.InfoLevel, Message: "local node is suboptimal for EC part, moving to more optimal node...",
					Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
						"rule": "6/3", "partIdx": json.Number("5"), "candidateNum": candidateNumField},
				})
				logBuf.AssertContains(testutil.LogEntry{
					Level: zap.InfoLevel, Message: "failed to move EC part to more optimal node, hold",
					Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
						"rule": "6/3", "partIdx": json.Number("5"), "candidateNum": candidateNumField},
				})
			})

			logBuf := testECCheck(t, rule, localObj, nodes, localIdx, errs, true, candidates)
			checkErrsLog(logBuf)
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.InfoLevel, Message: "local node is suboptimal for EC part, moving to more optimal node...",
				Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
					"rule": "6/3", "partIdx": json.Number("5"), "candidateNum": candidateNumField},
			})
			logBuf.AssertContains(testutil.LogEntry{
				Level: zap.InfoLevel, Message: "EC part successfully moved to more optimal node, drop",
				Fields: map[string]any{"component": "Object Policer", "cid": cnr.String(), "partOID": partOID.String(),
					"rule": "6/3", "partIdx": json.Number("5"), "newHolder": holderField},
			})
		}

		t.Run("in container", func(t *testing.T) {
			testWithInContainer(t, true)
		})
		t.Run("out container", func(t *testing.T) {
			testWithInContainer(t, false)
		})
	})

	t.Run("parts restoration", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			ecRules      []iec.Rule
			healthyParts []int
			// part whose primary node is marked in the network map and does not answer
			maintenance *iec.PartInfo
		}{
			{
				name: "direct",
				ecRules: []iec.Rule{
					{DataPartNum: 6, ParityPartNum: 2},
					{DataPartNum: 4, ParityPartNum: 1},
				},
				healthyParts: []int{5, 5},
			},
			{
				name: "recursive",
				ecRules: []iec.Rule{
					{DataPartNum: 5, ParityPartNum: 2},
					{DataPartNum: 3, ParityPartNum: 2},
					{DataPartNum: 2, ParityPartNum: 1},
				},
				healthyParts: []int{4, 2, 3},
			},
			{
				name: "maintenance in the other rule",
				ecRules: []iec.Rule{
					{DataPartNum: 6, ParityPartNum: 2},
					{DataPartNum: 4, ParityPartNum: 1},
				},
				healthyParts: []int{5, 5},
				maintenance:  &iec.PartInfo{RuleIndex: 1, Index: 0},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var totalNodesNeed uint8
				for _, ecRule := range tc.ecRules {
					totalNodesNeed += ecRule.DataPartNum + ecRule.ParityPartNum
				}
				nodes := testutil.Nodes(int(totalNodesNeed))
				nodesPlacement := make([][]netmap.NodeInfo, len(tc.ecRules))
				off := 0
				for i, ecRule := range tc.ecRules {
					n := int(ecRule.DataPartNum + ecRule.ParityPartNum)
					nodesPlacement[i] = nodes[off : off+n]
					off += n
				}

				const parentSize = 4 << 10
				var (
					parent, ecChain = generateECChain(t, parentSize, tc.ecRules)
					parentAddr      = parent.Address()
					cID             = parentAddr.Container()
					parentOID       = parentAddr.Object()
				)

				const localObjectECIdx = 0
				localObjectPartIdx := tc.healthyParts[0] - 1
				localObj := objectcore.AddressWithAttributes{
					Address: oid.NewAddress(cID, ecChain[localObjectECIdx][localObjectPartIdx].GetID()),
					Type:    object.TypeRegular,
					Attributes: []string{
						strconv.Itoa(localObjectECIdx), strconv.Itoa(localObjectPartIdx), string(parentOID[:]),
						strconv.FormatUint(ecChain[localObjectECIdx][localObjectPartIdx].PayloadSize(), 10),
					},
				}
				localNode := newTestLocalNode()
				localNode.objList = []objectcore.AddressWithAttributes{localObj}
				localNode.obj = ecChain[localObjectECIdx][localObjectPartIdx]
				localNode.setECPartResult(t, localNode.obj)

				mockNet := newMockNetwork()
				mockNet.setObjectNodesECResult(localObj.Address.Container(), parentOID, nodesPlacement, tc.ecRules)
				mockNet.pubKey = nodesPlacement[localObjectECIdx][localObjectPartIdx].PublicKey()
				conns := newMockAPIConnections()

				var droppedObjects []object.Object
				for ruleIdx, objs := range ecChain {
					for partIdx, obj := range objs {
						node := nodesPlacement[ruleIdx][partIdx]
						switch {
						case tc.maintenance != nil && *tc.maintenance == iec.PartInfo{RuleIndex: ruleIdx, Index: partIdx}:
							nodesPlacement[ruleIdx][partIdx].SetMaintenance()
							conns.setHeadResult(node, parentAddr, object.Object{}, errors.New("connection refused"))
						case partIdx < tc.healthyParts[ruleIdx]:
							conns.setHeadResult(node, parentAddr, obj, nil)
							conns.setRangeResult(node, parentAddr, uint8(ruleIdx), uint8(partIdx), obj.Payload(), nil)
						default:
							droppedObjects = append(droppedObjects, obj)
							conns.setHeadResult(node, parentAddr, object.Object{}, error(apistatus.ErrObjectNotFound))
							conns.setRangeResult(node, parentAddr, uint8(ruleIdx), uint8(partIdx), nil, apistatus.ErrObjectNotFound)
						}
					}
				}

				r := newTestReplicator(t)
				r.success = true
				var (
					m                sync.Mutex
					restoredObjectsM = make(map[oid.Address]object.Object)
				)
				r.onTask = func(task replicator.Task, _ []netmap.NodeInfo) {
					obj := *task.Object()
					// Clone payload because the policer reuses its scratch buffer across recursive rule restores.
					obj.SetPayload(slices.Clone(obj.Payload()))
					addr := obj.Address()

					m.Lock()
					restoredObjectsM[addr] = obj
					m.Unlock()
				}

				p := New(neofscryptotest.Signer(),
					WithReplicationCooldown(50*time.Millisecond),
					WithNetwork(mockNet),
					WithLogger(zaptest.NewLogger(t)),
					WithMetrics(&mockMetrics{}),
				)
				p.localStorage = localNode
				p.apiConns = conns
				p.replicator = r

				synctest.Test(t, func(t *testing.T) {
					ctx, cancel := context.WithCancel(context.Background())
					t.Cleanup(cancel)
					go p.Run(ctx)

					time.Sleep(time.Second)
					require.NotNil(t, r.task.Load())

					require.Greater(t, mockNet.totalGetNodesCalls(), uint64(0))

					synctest.Wait()

					m.Lock()
					restoredObjects := slices.Collect(maps.Values(restoredObjectsM))
					m.Unlock()

					require.Len(t, restoredObjects, len(droppedObjects))
					require.ElementsMatch(t, restoredObjects, droppedObjects)
				})
			})
		}
	})

	t.Run("cross-rule restoration recursion", func(t *testing.T) {
		const (
			partNumber        = 2
			parityNumber      = 1
			totalPartsPerRule = partNumber + parityNumber
		)

		ecRules := []iec.Rule{
			{DataPartNum: partNumber, ParityPartNum: parityNumber},
			{DataPartNum: partNumber, ParityPartNum: parityNumber},
			{DataPartNum: partNumber, ParityPartNum: parityNumber},
		}

		parent := objecttest.Object()
		parent.ResetRelations()
		parent.SetPayload(testutil.RandByteSlice(6))
		parent.SetPayloadSize(6)
		parentAddr := parent.Address()

		nodes := make([][]netmap.NodeInfo, len(ecRules))
		conns := newMockAPIConnections()
		for ruleIdx := range ecRules {
			nodes[ruleIdx] = testutil.Nodes(totalPartsPerRule)
			for partIdx, node := range nodes[ruleIdx] {
				// every part of every rule is unavailable, so every rule is
				// insufficient (0 healthy parts, 2 required).
				conns.setRangeResult(node, parentAddr, uint8(ruleIdx), uint8(partIdx), nil, apistatus.ErrObjectNotFound)
			}
		}

		p := New(neofscryptotest.Signer(),
			WithNetwork(newMockNetwork()),
			WithLogger(zaptest.NewLogger(t)),
			WithMetrics(&mockMetrics{}),
		)
		p.apiConns = conns

		// no infinite recuirsion
		_, err := p.fetchObjectFromECRule(t.Context(), nil, nodes, parent, ecRules, 0, 0)
		require.ErrorContains(t, err, "all EC rules were tried")
	})

	for _, typ := range []object.Type{
		object.TypeTombstone,
		object.TypeLock,
		object.TypeLink,
	} {
		t.Run(typ.String(), func(t *testing.T) {
			localObj := localObj
			localObj.Type = typ
			localObj.Attributes = make([]string, 3)

			for localIdx := -1; localIdx < len(nodes); localIdx++ {
				mockNet := newMockNetwork()
				mockNet.setObjectNodesECResult(cnr, partOID, [][]netmap.NodeInfo{slices.Clone(nodes)}, []iec.Rule{rule})
				if localIdx >= 0 {
					mockNet.pubKey = nodes[localIdx].PublicKey()
				}

				expShortage := uint32(len(nodes))
				expShortageStr := strconv.FormatUint(uint64(expShortage), 10)
				expCandidates := nodes
				if localIdx >= 0 {
					expShortage--
					expShortageStr = strconv.FormatUint(uint64(expShortage), 10)
					expCandidates = slices.Clone(nodes)
					expCandidates = slices.Delete(expCandidates, localIdx, localIdx+1)
				}

				logBuf := testECCheckWithNetworkAndShortage(t, mockNet, localObj, nodes, localIdx, all404, false, expCandidates, true, expShortage)
				logBuf.AssertContains(testutil.LogEntry{
					Level: zap.DebugLevel, Message: "shortage of object copies detected", Fields: map[string]any{
						"component": "Object Policer",
						"object":    localObj.Address.String(),
						"shortage":  json.Number(expShortageStr),
					},
				})
			}
		})
	}
}

func newECMockNetwork(t *testing.T, rules []iec.Rule, localObj objectcore.AddressWithAttributes, nodes []netmap.NodeInfo, localIdx int) *mockNetwork {
	require.Len(t, localObj.Attributes, 4)

	var sortOID oid.ID
	if localObj.Attributes[0] == "" && localObj.Attributes[1] == "" {
		sortOID = localObj.Address.Object()
	} else {
		require.Len(t, localObj.Attributes[2], oid.Size)
		sortOID = oid.ID([]byte(localObj.Attributes[2]))
	}

	mockNet := newMockNetwork()
	mockNet.setObjectNodesECResult(localObj.Address.Container(), sortOID, [][]netmap.NodeInfo{slices.Clone(nodes)}, rules)
	if localIdx >= 0 {
		mockNet.pubKey = nodes[localIdx].PublicKey()
	}

	return mockNet
}

func testECCheck(t *testing.T, rule iec.Rule, localObj objectcore.AddressWithAttributes, nodes []netmap.NodeInfo, localIdx int, headErrs []error, expRedundant bool, expCandidates []netmap.NodeInfo) *testutil.LogBuffer {
	mockNet := newECMockNetwork(t, []iec.Rule{rule}, localObj, nodes, localIdx)
	return testECCheckWithNetwork(t, mockNet, localObj, nodes, localIdx, headErrs, expRedundant, expCandidates)
}

func testECCheckWaitLog(t *testing.T, rule iec.Rule, localObj objectcore.AddressWithAttributes, nodes []netmap.NodeInfo, localIdx int, headErrs []error, exp testutil.LogEntry) {
	mockNet := newECMockNetwork(t, []iec.Rule{rule}, localObj, nodes, localIdx)
	testECCheckWithNetworkAndShortage(t, mockNet, localObj, nodes, localIdx, headErrs, false, nil, false, 0, exp)
}

func testECCheckWithNetwork(t *testing.T, mockNet *mockNetwork, localObj objectcore.AddressWithAttributes, nodes []netmap.NodeInfo,
	localIdx int, headErrs []error, expRedundant bool, expCandidates []netmap.NodeInfo) *testutil.LogBuffer {
	expShortage := uint32(0)
	if len(expCandidates) > 0 {
		expShortage = 1
	}

	return testECCheckWithNetworkAndShortage(t, mockNet, localObj, nodes, localIdx, headErrs, expRedundant, expCandidates, expRedundant, expShortage)
}

func testECCheckWithNetworkAndShortage(t *testing.T, mockNet *mockNetwork, localObj objectcore.AddressWithAttributes, nodes []netmap.NodeInfo,
	localIdx int, headErrs []error, expRedundant bool, expCandidates []netmap.NodeInfo, repSuccess bool, expShortage uint32, waitLog ...testutil.LogEntry) *testutil.LogBuffer {
	require.Equal(t, len(nodes), len(headErrs))

	localNode := newTestLocalNode()
	localNode.objList = []objectcore.AddressWithAttributes{localObj}

	conns := newMockAPIConnections()
	for i := range nodes {
		if i != localIdx {
			conns.setHeadResult(nodes[i], localObj.Address, object.Object{}, headErrs[i])
		}
	}

	r := newTestReplicator(t)
	r.success = repSuccess
	if repSuccess && expShortage > 0 {
		r.successfulCopies = expShortage
		r.onTask = func(_ replicator.Task, successfulNodes []netmap.NodeInfo) {
			for _, node := range successfulNodes {
				conns.setHeadResult(node, localObj.Address, object.Object{}, nil)
			}
		}
	}

	l, lb := testutil.NewBufferedLogger(t, zap.DebugLevel)
	p := New(neofscryptotest.Signer(),
		WithReplicationCooldown(50*time.Millisecond), // any huge time to cancel process repeat
		WithNetwork(mockNet),
		WithLogger(l),
		WithMetrics(&mockMetrics{}),
	)
	p.localStorage = localNode
	p.apiConns = conns
	p.replicator = r

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		go p.Run(ctx)

		var expLog *testutil.LogEntry
		if len(waitLog) > 0 {
			expLog = &waitLog[0]
		}

		time.Sleep(time.Second)
		waitForPolicerResult(t, p, lb, mockNet, localNode, localObj.Address, expRedundant, len(expCandidates) > 0, r, expLog)
		synctest.Wait()
	})
	var taskV = r.task.Load()
	if len(expCandidates) > 0 {
		require.NotNil(t, taskV)

		var exp replicator.Task
		exp.SetObjectAddress(localObj.Address)
		exp.SetCopiesNumber(expShortage)
		exp.SetNodes(expCandidates)
		require.Equal(t, exp, taskV.(replicator.Task))
	} else {
		require.Nil(t, taskV)
	}

	for _, node := range nodes {
		if node.IsMaintenance() {
			require.False(t, conns.wasAsked(node, localObj.Address), "node under maintenance in netmap must not be asked")
		}
	}

	if expRedundant {
		require.Equal(t, []oid.Address{localObj.Address}, localNode.deletedObjects())
	} else {
		require.Empty(t, localNode.deletedObjects())
	}

	return lb
}

func TestPolicer_OptimizeLocalShardLocation(t *testing.T) {
	t.Run("single copy", func(t *testing.T) {
		cnr := cidtest.ID()
		objID := oidtest.ID()
		addr := oid.NewAddress(cnr, objID)
		nodes := testutil.Nodes(2)

		localObj := objectcore.AddressWithAttributes{
			Address:    addr,
			Type:       object.TypeRegular,
			Attributes: make([]string, 4),
			ShardIDs:   []string{"source"},
		}

		localNode := newTestLocalNode()
		mockM := &mockMetrics{}
		localNode.optimizeShardLocation = func(got oid.Address, placementID oid.ID, shardIDs []string) (bool, error) {
			require.Equal(t, addr, got)
			require.Equal(t, objID, placementID)
			require.Equal(t, []string{"source"}, shardIDs)
			localNode.delMtx.Lock()
			localNode.delByShard[addr] = []string{"source"}
			localNode.delMtx.Unlock()
			return true, nil
		}

		mockNet := newMockNetwork()
		mockNet.pubKey = nodes[0].PublicKey()
		mockNet.setObjectNodesRepResult(cnr, objID, [][]netmap.NodeInfo{nodes}, 1)

		p := New(neofscryptotest.Signer(),
			WithNetwork(mockNet),
			WithLogger(zap.NewNop()),
			WithMetrics(mockM),
		)
		p.localStorage = localNode

		p.processObject(context.Background(), localObj)

		require.Empty(t, localNode.deletedObjects())
		require.Equal(t, []string{"source"}, localNode.deletedShardCopies(addr))
		require.EqualValues(t, 1, mockM.relocated.Load())
	})

	t.Run("EC part", func(t *testing.T) {
		rules := []iec.Rule{{DataPartNum: 1, ParityPartNum: 1}}
		parent, parts := generateECChain(t, 1024, rules)
		parentID := parent.GetID()
		addr := parts[0][0].Address()
		localObj := objectcore.AddressWithAttributes{
			Address:    addr,
			Type:       object.TypeRegular,
			Attributes: []string{"0", "0", string(parentID[:]), strconv.FormatUint(parts[0][0].PayloadSize(), 10)},
			ShardIDs:   []string{"source"},
		}
		localNode := newTestLocalNode()
		localNode.optimizeShardLocation = func(got oid.Address, placementID oid.ID, shardIDs []string) (bool, error) {
			require.Equal(t, addr, got)
			require.Equal(t, parentID, placementID)
			require.NotEqual(t, addr.Object(), placementID)
			require.Equal(t, []string{"source"}, shardIDs)
			return true, nil
		}
		nodes := testutil.Nodes(2)
		mockNet := newECMockNetwork(t, rules, localObj, nodes, 0)
		conns := newMockAPIConnections()
		conns.setHeadResult(nodes[1], parent.Address(), parts[0][1], nil)
		mockM := &mockMetrics{}
		p := New(neofscryptotest.Signer(), WithNetwork(mockNet), WithLogger(zap.NewNop()), WithMetrics(mockM))
		p.localStorage = localNode
		p.apiConns = conns

		p.processObject(context.Background(), localObj)

		require.EqualValues(t, 1, mockM.relocated.Load())
		require.Empty(t, localNode.deletedObjects())
	})

	t.Run("duplicates", func(t *testing.T) {
		cnr := cidtest.ID()
		objID := oidtest.ID()
		addr := oid.NewAddress(cnr, objID)
		nodes := testutil.Nodes(2)

		localObj := objectcore.AddressWithAttributes{
			Address:    addr,
			Type:       object.TypeRegular,
			Attributes: make([]string, 4),
			ShardIDs:   []string{"source", "target"},
		}

		localNode := newTestLocalNode()
		localNode.optimizeShardLocation = func(got oid.Address, placementID oid.ID, shardIDs []string) (bool, error) {
			require.Equal(t, addr, got)
			require.Equal(t, objID, placementID)
			require.Equal(t, []string{"source", "target"}, shardIDs)
			return false, nil // the preferred shard already contains the object
		}

		mockNet := newMockNetwork()
		mockNet.pubKey = nodes[0].PublicKey()
		mockNet.setObjectNodesRepResult(cnr, objID, [][]netmap.NodeInfo{nodes}, 1)

		p := New(neofscryptotest.Signer(),
			WithNetwork(mockNet),
			WithLogger(zap.NewNop()),
		)
		p.localStorage = localNode

		p.processObject(context.Background(), localObj)
	})

	t.Run("broadcast", func(t *testing.T) {
		for _, typ := range []object.Type{object.TypeTombstone, object.TypeLock, object.TypeLink} {
			t.Run(typ.String(), func(t *testing.T) {
				cnr := cidtest.ID()
				objID := oidtest.ID()
				addr := oid.NewAddress(cnr, objID)
				nodes := testutil.Nodes(2)

				localObj := objectcore.AddressWithAttributes{
					Address:    addr,
					Type:       typ,
					Attributes: make([]string, 4),
					ShardIDs:   []string{"A", "B"},
				}

				localNode := newTestLocalNode()
				localNode.optimizeShardLocation = func(oid.Address, oid.ID, []string) (bool, error) {
					t.Fatal("OptimizeShardLocation must not be called for broadcast objects")
					return false, nil
				}

				mockNet := newMockNetwork()
				mockNet.pubKey = nodes[0].PublicKey()
				mockNet.setObjectNodesRepResult(cnr, objID, [][]netmap.NodeInfo{nodes}, 1)
				conns := newMockAPIConnections()
				conns.setHeadResult(nodes[1], addr, object.Object{}, nil)

				p := New(neofscryptotest.Signer(),
					WithNetwork(mockNet),
					WithLogger(zap.NewNop()),
				)
				p.localStorage = localNode
				p.apiConns = conns

				p.processObject(context.Background(), localObj)

				require.Empty(t, localNode.deletedObjects())
				require.Empty(t, localNode.deletedShardCopies(addr))
			})
		}
	})
}

func waitForPolicerResult(t *testing.T, p *Policer, lb *testutil.LogBuffer, mockNet *mockNetwork, localNode *testLocalNode, addr oid.Address, expRedundant bool, expectTask bool, r *testReplicator, waitLog ...*testutil.LogEntry) {
	t.Helper()

	var expLog *testutil.LogEntry
	if len(waitLog) > 0 {
		expLog = waitLog[0]
	}

	if expRedundant {
		require.Equal(t, []oid.Address{addr}, localNode.deletedObjects())
		return
	}

	if expectTask {
		require.NotNil(t, r.task.Load())
		return
	}

	if expLog != nil {
		require.True(t, lb.Contains(*expLog))
		return
	}

	require.Greater(t, mockNet.totalGetNodesCalls(), uint64(0))
}

type testReplicator struct {
	t                *testing.T
	task             atomic.Value
	success          bool
	successfulCopies uint32
	onTask           func(replicator.Task, []netmap.NodeInfo)
}

func newTestReplicator(t *testing.T) *testReplicator {
	return &testReplicator{
		t: t,
	}
}

func (x *testReplicator) HandleTask(ctx context.Context, task replicator.Task, r replicator.TaskResult) {
	require.NotNil(x.t, ctx)
	require.NotNil(x.t, r)

	nodes := task.Nodes()

	var successfulNodes []netmap.NodeInfo
	if x.success && len(nodes) > 0 {
		copies := x.successfulCopies
		if copies == 0 {
			copies = 1
		}
		if copies > uint32(len(nodes)) {
			copies = uint32(len(nodes))
		}

		successfulNodes = append(successfulNodes, nodes[:copies]...)
		for i := range successfulNodes {
			r.SubmitSuccessfulReplication(successfulNodes[i])
		}
	}
	if x.onTask != nil {
		x.onTask(task, successfulNodes)
	}

	// Ignore the callback when comparing tasks.
	task.SetObjectFilter(nil)
	// Prevent collisions on subsequent iterations
	_ = x.task.CompareAndSwap(nil, task)
}

type testLocalNode struct {
	objList   []objectcore.AddressWithAttributes
	obj       object.Object
	objECRule int
	objECPart int
	headObj   *object.Object

	preserveExpiredPart bool
	expiredPartErr      error

	delMtx                sync.RWMutex
	del                   map[oid.Address]struct{}
	delByShard            map[oid.Address][]string
	optimizeShardLocation func(oid.Address, oid.ID, []string) (bool, error)
}

func (x *testLocalNode) setECPartResult(t *testing.T, obj object.Object) {
	attrs := obj.Attributes()
	rule, err := strconv.ParseInt(attrs[0].Value(), 10, 64)
	require.NoError(t, err)
	part, err := strconv.ParseInt(attrs[1].Value(), 10, 64)
	require.NoError(t, err)

	x.obj = obj
	x.objECRule = int(rule)
	x.objECPart = int(part)
}

func newTestLocalNode() *testLocalNode {
	return &testLocalNode{
		del:        make(map[oid.Address]struct{}),
		delByShard: make(map[oid.Address][]string),
	}
}

type mockNetwork struct {
	pubKey []byte

	inNetmap bool
	epoch    uint64

	mtx            sync.RWMutex
	getNodes       map[getNodesKey]getNodesValue
	getNodesCalled map[getNodesKey]uint64
}

func (x *mockNetwork) CurrentEpoch() uint64 { return x.epoch }

func newMockNetwork() *mockNetwork {
	return &mockNetwork{
		getNodes:       make(map[getNodesKey]getNodesValue),
		getNodesCalled: make(map[getNodesKey]uint64),
	}
}

type mockMetrics struct {
	consistency      atomic.Bool
	optimalPlacement atomic.Bool
	cycleCount       atomic.Uint64
	processedRep     atomic.Uint64
	processedEC      atomic.Uint64
	replicatedRep    atomic.Uint64
	replicatedEC     atomic.Uint64
	deletedRep       atomic.Uint64
	deletedEC        atomic.Uint64
	relocated        atomic.Uint64
}

func (m *mockMetrics) SetPolicerConsistency(b bool) {
	m.consistency.Store(b)
}

func (m *mockMetrics) SetPolicerOptimalPlacement(b bool) {
	m.optimalPlacement.Store(b)
}

func (m *mockMetrics) IncPolicerCycleCount() {
	m.cycleCount.Add(1)
}

func (m *mockMetrics) IncPolicerObjectProcessed(isEC bool) {
	if isEC {
		m.processedEC.Add(1)
		return
	}
	m.processedRep.Add(1)
}

func (m *mockMetrics) IncPolicerObjectReplicated(isEC bool) {
	if isEC {
		m.replicatedEC.Add(1)
		return
	}
	m.replicatedRep.Add(1)
}

func (m *mockMetrics) IncPolicerObjectDeleted(isEC bool) {
	if isEC {
		m.deletedEC.Add(1)
		return
	}
	m.deletedRep.Add(1)
}

func (m *mockMetrics) IncPolicerObjectRelocated() {
	m.relocated.Add(1)
}

func (x *mockNetwork) IsLocalNodePublicKey(key []byte) bool {
	return bytes.Equal(key, x.pubKey)
}

func (x *mockNetwork) IsLocalNodeInNetmap() bool {
	return x.inNetmap
}

func (x *mockNetwork) PublicKey() []byte {
	return x.pubKey
}

func (x *testLocalNode) ListWithCursor(_ context.Context, _ uint32, c *engine.Cursor, _ ...string) ([]objectcore.AddressWithAttributes, *engine.Cursor, error) {
	if len(x.objList) == 0 {
		return nil, nil, engine.ErrEndOfListing
	}

	x.delMtx.RLock()
	withoutDel := make([]objectcore.AddressWithAttributes, 0, len(x.objList))
	for _, obj := range x.objList {
		if _, ok := x.del[obj.Address]; !ok {
			withoutDel = append(withoutDel, obj)
		}
	}
	x.delMtx.RUnlock()

	if len(withoutDel) == 0 {
		return nil, nil, engine.ErrEndOfListing
	}

	if c == nil {
		lastObj := withoutDel[len(withoutDel)-1]
		return withoutDel, engine.NewCursor(lastObj.Address.Container(), lastObj.Address.Object()), nil
	}
	cursorAddr := oid.NewAddress(c.ContainerID(), c.ObjectID())
	res := make([]objectcore.AddressWithAttributes, 0, len(withoutDel))
	for _, obj := range withoutDel {
		if obj.Address.Compare(cursorAddr) > 0 {
			res = append(res, obj)
		}
	}

	if len(res) == 0 {
		return nil, nil, engine.ErrEndOfListing
	}
	return res, engine.NewCursor(res[len(res)-1].Address.Container(), res[len(res)-1].Address.Object()), nil
}

func (x *testLocalNode) deletedObjects() []oid.Address {
	x.delMtx.RLock()
	res := slices.Collect(maps.Keys(x.del))
	x.delMtx.RUnlock()
	return res
}

func (x *testLocalNode) deletedShardCopies(addr oid.Address) []string {
	x.delMtx.RLock()
	res := slices.Clone(x.delByShard[addr])
	x.delMtx.RUnlock()
	return res
}

func (x *testLocalNode) DeleteExpiredSplitPart(ctx context.Context, addr oid.Address) (bool, error) {
	if x.expiredPartErr != nil {
		return false, x.expiredPartErr
	}
	if x.preserveExpiredPart {
		return false, nil
	}
	return true, x.Delete(ctx, addr, engine.GarbageMarkDefault)
}

func (x *testLocalNode) Delete(_ context.Context, addr oid.Address, _ engine.GarbageMark) error {
	x.delMtx.Lock()
	x.del[addr] = struct{}{}
	x.delMtx.Unlock()
	return nil
}

func (x *testLocalNode) Put(_ context.Context, _ *object.Object, _ []byte) error {
	return nil
}

func (x *testLocalNode) Head(_ context.Context, _ oid.Address, _ bool) (*object.Object, error) {
	if x.headObj != nil {
		return x.headObj, nil
	}
	return &object.Object{}, nil
}

func (x *testLocalNode) HeadECPart(_ context.Context, cID cid.ID, oID oid.ID, pi iec.PartInfo) (object.Object, error) {
	if pi.RuleIndex != x.objECRule || pi.Index != x.objECPart {
		return object.Object{}, apistatus.ErrObjectNotFound
	}
	if x.obj.Address().Compare(oid.NewAddress(cID, oID)) == 0 {
		return *x.obj.CutPayload(), nil
	}

	return object.Object{}, apistatus.ErrObjectNotFound
}

func (x *testLocalNode) GetRange(_ context.Context, addr oid.Address, off uint64, ln uint64) ([]byte, error) {
	panic("unimplemented")
}

func (x *testLocalNode) GetECPartRange(ctx context.Context, cnr cid.ID, parent oid.ID, pi iec.PartInfo, rng blobstor.PayloadRange, readHeader bool) (*object.Object, uint64, io.ReadCloser, error) {
	if pi.RuleIndex != x.objECRule || pi.Index != x.objECPart {
		return nil, 0, nil, apistatus.ErrObjectNotFound
	}
	if x.obj.Parent().Address().Compare(oid.NewAddress(cnr, parent)) == 0 {
		var data = x.obj.Payload()
		data = data[rng.First:rng.Second]
		if rng.First == 0 && rng.Second == 0 {
			data = x.obj.Payload()
		}

		return nil, 0, io.NopCloser(bytes.NewReader(data)), nil
	}

	return nil, 0, nil, apistatus.ErrObjectNotFound
}

func (x *testLocalNode) OptimizeShardLocation(_ context.Context, addr oid.Address, placementID oid.ID, shardIDs []string) (bool, error) {
	if x.optimizeShardLocation != nil {
		return x.optimizeShardLocation(addr, placementID, shardIDs)
	}

	x.delMtx.Lock()
	x.delByShard[addr] = append(x.delByShard[addr], shardIDs...)
	x.delMtx.Unlock()
	return len(shardIDs) > 0, nil
}

type getNodesKey struct {
	cnr cid.ID
	obj oid.ID
}

type getNodesValue struct {
	nodes    [][]netmap.NodeInfo
	repRules []uint
	ecRules  []iec.Rule
}

func newGetNodesKey(cnr cid.ID, obj oid.ID) getNodesKey {
	return getNodesKey{
		cnr: cnr,
		obj: obj,
	}
}

func (x *mockNetwork) setObjectNodesRepResult(cnr cid.ID, obj oid.ID, nodes [][]netmap.NodeInfo, rep uint) {
	x.mtx.Lock()
	x.getNodes[newGetNodesKey(cnr, obj)] = getNodesValue{
		nodes:    nodes,
		repRules: []uint{rep},
	}
	x.mtx.Unlock()
}

func (x *mockNetwork) setObjectNodesECResult(cnr cid.ID, obj oid.ID, nodes [][]netmap.NodeInfo, rules []iec.Rule) {
	x.mtx.Lock()
	x.getNodes[newGetNodesKey(cnr, obj)] = getNodesValue{
		nodes:   nodes,
		ecRules: rules,
	}
	x.mtx.Unlock()
}

func (x *mockNetwork) GetNodesForObject(addr oid.Address) ([][]netmap.NodeInfo, []uint, []iec.Rule, error) {
	key := newGetNodesKey(addr.Container(), addr.Object())
	x.mtx.Lock()
	x.getNodesCalled[key]++
	v, ok := x.getNodes[key]
	x.mtx.Unlock()
	if !ok {
		return nil, nil, nil, errors.New("[test] unexpected policy requested")
	}

	return v.nodes, v.repRules, v.ecRules, nil
}

func (x *mockNetwork) totalGetNodesCalls() uint64 {
	x.mtx.RLock()
	defer x.mtx.RUnlock()

	var res uint64
	for _, v := range x.getNodesCalled {
		res += v
	}
	return res
}

type connObjectKey struct {
	pubKey string
	obj    oid.Address
}

func newConnKey(node netmap.NodeInfo, objAddr oid.Address) connObjectKey {
	return connObjectKey{
		pubKey: string(node.PublicKey()),
		obj:    objAddr,
	}
}

type rngReq struct {
	connObjectKey
	rule uint8
	part uint8
}
type rngResult struct {
	data []byte
	err  error
}

type headResult struct {
	hdr object.Object
	err error
}

type mockAPIConnections struct {
	lock     sync.RWMutex
	head     map[connObjectKey]headResult
	getRange map[rngReq]rngResult
	asked    map[connObjectKey]struct{}
}

func (x *mockAPIConnections) setHeadResult(node netmap.NodeInfo, addrRequested oid.Address, obj object.Object, err error) {
	x.lock.Lock()
	defer x.lock.Unlock()
	x.head[newConnKey(node, addrRequested)] = headResult{
		hdr: obj,
		err: err,
	}
}

func (x *mockAPIConnections) setRangeResult(node netmap.NodeInfo, addr oid.Address, ruleIdx, part uint8, data []byte, err error) {
	x.lock.Lock()
	defer x.lock.Unlock()
	x.getRange[rngReq{
		connObjectKey: newConnKey(node, addr),
		rule:          ruleIdx,
		part:          part,
	}] = rngResult{
		data: data,
		err:  err,
	}
}

func (x *mockAPIConnections) headObject(_ context.Context, node netmap.NodeInfo, addr oid.Address, _ bool, pi iec.PartInfo) (object.Object, error) {
	key := newConnKey(node, addr)
	x.lock.Lock()
	x.asked[key] = struct{}{}
	v, ok := x.head[key]
	x.lock.Unlock()
	if !ok {
		return object.Object{}, errors.New("[test] unexpected conn/object accessed")
	}
	attrs := v.hdr.Attributes()
	if len(attrs) == 0 {
		return v.hdr, v.err
	}
	ecRule, err := strconv.ParseInt(attrs[0].Value(), 10, 8)
	if err != nil {
		return object.Object{}, fmt.Errorf("[test] unexpected object EC rule attr value: %s", attrs[0].Value())
	}
	ecPart, err := strconv.ParseInt(attrs[1].Value(), 10, 8)
	if err != nil {
		return object.Object{}, fmt.Errorf("[test] unexpected object EC part attr value: %s", attrs[1].Value())
	}
	if int(ecRule) != pi.RuleIndex || int(ecPart) != pi.Index {
		return object.Object{}, apistatus.ErrObjectNotFound
	}

	return v.hdr, v.err
}

func (x *mockAPIConnections) GetRange(_ context.Context, node netmap.NodeInfo, cID cid.ID, oID oid.ID, off uint64, ln uint64, pi iec.PartInfo) (io.ReadCloser, error) {
	key := newConnKey(node, oid.NewAddress(cID, oID))
	x.lock.Lock()
	defer x.lock.Unlock()
	x.asked[key] = struct{}{}
	v, ok := x.getRange[rngReq{
		connObjectKey: key,
		rule:          uint8(pi.RuleIndex),
		part:          uint8(pi.Index),
	}]
	if !ok {
		return nil, errors.New("[test] unexpected object range accessed")
	}

	data := v.data[off:ln]
	if off == 0 && ln == 0 {
		data = v.data
	}

	return io.NopCloser(bytes.NewReader(data)), v.err
}

func (x *mockAPIConnections) wasAsked(node netmap.NodeInfo, addr oid.Address) bool {
	x.lock.RLock()
	defer x.lock.RUnlock()
	_, ok := x.asked[newConnKey(node, addr)]
	return ok
}

func newMockAPIConnections() *mockAPIConnections {
	return &mockAPIConnections{
		head:     make(map[connObjectKey]headResult),
		getRange: make(map[rngReq]rngResult),
		asked:    make(map[connObjectKey]struct{}),
	}
}

func generateECChain(t *testing.T, parentSize uint64, rules []iec.Rule) (object.Object, [][]object.Object) {
	parent := objecttest.Object()
	parent.ResetRelations()
	data := testutil.RandByteSlice(parentSize)
	parent.SetPayload(data)
	parent.SetPayloadSize(parentSize)

	res := make([][]object.Object, 0, len(rules))
	for ruleIdx, rule := range rules {
		parts, _, err := iec.Encode(rule, data)
		require.NoError(t, err)

		ruleObjs := make([]object.Object, 0, len(parts))
		for i, partBytes := range parts {
			partObj, err := iec.FormObjectForECPart(nil, parent, partBytes, iec.PartInfo{
				RuleIndex: ruleIdx,
				Index:     i,
			})
			require.NoError(t, err)

			ruleObjs = append(ruleObjs, partObj)
		}
		res = append(res, ruleObjs)
	}

	return parent, res
}

// checkECParts sizes a buffer from the EC parent payload size declared in a
// part header received from another container member. With a 2/1 rule, one
// healthy remote part and one missing part, the restoration path is reached
// and the buffer allocated; a size exceeding what the locally stored part
// implies must be rejected before that.
func TestPolicer_checkECParts_BoundsParentPayloadSize(t *testing.T) {
	// Overflows int when multiplied by totalParts, so an unbounded allocation
	// panics deterministically instead of trying to reserve the memory.
	const oversized = math.MaxUint64 / 2

	rule := iec.Rule{DataPartNum: 2, ParityPartNum: 1}
	totalParts := int(rule.DataPartNum + rule.ParityPartNum)

	// The bound processECPart derives from the part this node stores.
	const localPartLen = 1 << 20
	maxParentSz := uint64(localPartLen) * uint64(rule.DataPartNum)

	cnr := cidtest.ID()
	parent := oidtest.ID()
	parentAddr := oid.NewAddress(cnr, parent)
	nodes := testutil.Nodes(totalParts)

	// Part 1 is served by nodes[1] and carries the oversized parent header;
	// part 2 is missing everywhere, so missingIdx is non-empty and the
	// allocation downstream is reached. Part 0 is local.
	newRemotePart := func(parentSz uint64) object.Object {
		var parentHdr object.Object
		parentHdr.SetID(parent)
		parentHdr.SetPayloadSize(parentSz)

		var hdr object.Object
		var attrRule, attrPart object.Attribute
		attrRule.SetKey(object.AttributeECRuleIndex)
		attrRule.SetValue("0")
		attrPart.SetKey(object.AttributeECPartIndex)
		attrPart.SetValue("1")
		hdr.SetAttributes(attrRule, attrPart)
		hdr.SetParent(&parentHdr) // derives the parent ID from the header
		// must match ceil(parentSz/DataPartNum), or the part is rejected first
		hdr.SetPayloadSize((parentSz + uint64(rule.DataPartNum) - 1) / uint64(rule.DataPartNum))
		return hdr
	}

	newPolicer := func(t *testing.T, parentSz uint64) (*Policer, *testutil.LogBuffer) {
		mockNet := newMockNetwork()
		mockNet.setObjectNodesECResult(cnr, parent, [][]netmap.NodeInfo{nodes}, []iec.Rule{rule})
		mockNet.pubKey = nodes[0].PublicKey()

		conns := newMockAPIConnections()
		conns.setHeadResult(nodes[1], parentAddr, newRemotePart(parentSz), nil)
		conns.setHeadResult(nodes[2], parentAddr, object.Object{}, error(apistatus.ErrObjectNotFound))

		l, lb := testutil.NewBufferedLogger(t, zap.DebugLevel)
		p := New(neofscryptotest.Signer(),
			WithNetwork(mockNet),
			WithLogger(l),
			WithHeadTimeout(time.Second),
			WithMetrics(&mockMetrics{}),
		)
		p.localStorage = newTestLocalNode()
		p.apiConns = conns

		return p, lb
	}

	const rejected = "EC parent payload size declared by peer rejected"

	t.Run("oversized size declared by a peer", func(t *testing.T) {
		p, lb := newPolicer(t, oversized)

		require.NotPanics(t, func() {
			p.checkECParts(context.Background(), cnr, parent, rule, 0, 0, oidtest.ID(), maxParentSz)
		})
		lb.AssertContainsMsg(zap.ErrorLevel, rejected)
	})

	// The accepted path runs on into restoration, which TestPolicer_Run_EC
	// covers with real part sizes; the bound itself is checked below.
	t.Run("boundary", func(t *testing.T) {
		require.NoError(t, checkParentPayloadSize(maxParentSz, maxParentSz))
		require.Error(t, checkParentPayloadSize(maxParentSz+1, maxParentSz))
	})
}

// The 1/1 rule is the only one reaching the local parent-header fallback in
// checkECParts: the local part is never HEADed in the loop and the remote one
// is unreachable, so the parent size comes from local storage. PUT validates
// only a part's own payload size, not the size its embedded parent header
// declares, so that value is not bounded either and must be checked too.
func TestPolicer_checkECParts_BoundsParentPayloadSizeReadLocally(t *testing.T) {
	const oversized = math.MaxUint64 / 2

	rule := iec.Rule{DataPartNum: 1, ParityPartNum: 1}
	maxParentSz := uint64(1<<20) * uint64(rule.DataPartNum)
	cnr := cidtest.ID()
	parent := oidtest.ID()
	nodes := testutil.Nodes(int(rule.DataPartNum + rule.ParityPartNum))

	mockNet := newMockNetwork()
	mockNet.setObjectNodesECResult(cnr, parent, [][]netmap.NodeInfo{nodes}, []iec.Rule{rule})
	mockNet.pubKey = nodes[0].PublicKey()

	conns := newMockAPIConnections()
	conns.setHeadResult(nodes[1], oid.NewAddress(cnr, parent), object.Object{}, error(apistatus.ErrObjectNotFound))

	var localParent object.Object
	localParent.SetID(parent)
	localParent.SetPayloadSize(oversized)

	local := newTestLocalNode()
	local.headObj = &localParent

	l, lb := testutil.NewBufferedLogger(t, zap.DebugLevel)
	p := New(neofscryptotest.Signer(),
		WithNetwork(mockNet),
		WithLogger(l),
		WithHeadTimeout(time.Second),
		WithMetrics(&mockMetrics{}),
	)
	p.localStorage = local
	p.apiConns = conns

	require.NotPanics(t, func() {
		p.checkECParts(context.Background(), cnr, parent, rule, 0, 0, oidtest.ID(), maxParentSz)
	})
	lb.AssertContainsMsg(zap.ErrorLevel, "EC parent payload size read locally rejected")
}

func TestPolicer_checkECParts_Maintenance(t *testing.T) {
	// Four nodes, the policer is nodes[0] with part 0.
	for _, tc := range []struct {
		name string
		rule iec.Rule
		// the node in maintenance
		node int
		// marked in the network map and not answering; answers with the status otherwise
		inNetmap bool
		// the only other part that is found, and the node that has it
		part, holder int
		// the part to be re-created on its primary node, 0 if none
		restored int
	}{
		{name: "primary node, in netmap", rule: iec.Rule{DataPartNum: 2, ParityPartNum: 1}, node: 2, inNetmap: true, part: 1, holder: 1},
		{name: "primary node, status response", rule: iec.Rule{DataPartNum: 2, ParityPartNum: 1}, node: 2, part: 1, holder: 1},
		// nodes[3] follows nodes[2] in the sequence of part 2
		{name: "primary node, in netmap, part on a fallback node", rule: iec.Rule{DataPartNum: 2, ParityPartNum: 1}, node: 2, inNetmap: true, part: 2, holder: 3, restored: 1},
		{name: "primary node, status response, part on a fallback node", rule: iec.Rule{DataPartNum: 2, ParityPartNum: 1}, node: 2, part: 2, holder: 3, restored: 1},
		{name: "fallback node, in netmap", rule: iec.Rule{DataPartNum: 2, ParityPartNum: 1}, node: 3, inNetmap: true, part: 1, holder: 1, restored: 2},
		{name: "fallback node, status response", rule: iec.Rule{DataPartNum: 2, ParityPartNum: 1}, node: 3, part: 1, holder: 1, restored: 2},
		// nodes[3] is the primary node of part 3
		{name: "primary node of another part, in netmap", rule: iec.Rule{DataPartNum: 2, ParityPartNum: 2}, node: 3, inNetmap: true, part: 1, holder: 1, restored: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent, ecChain := generateECChain(t, 4<<10, []iec.Rule{tc.rule})
			parentAddr := parent.Address()
			cnr := parentAddr.Container()
			parentOID := parentAddr.Object()
			parts := ecChain[0]

			nodes := testutil.Nodes(4)
			maintenanceErr := error(apistatus.ErrNodeUnderMaintenance)
			if tc.inNetmap {
				nodes[tc.node].SetMaintenance()
				maintenanceErr = errors.New("connection refused")
			}

			localNode := newTestLocalNode()
			localNode.setECPartResult(t, parts[0])

			mockNet := newMockNetwork()
			mockNet.setObjectNodesECResult(cnr, parentOID, [][]netmap.NodeInfo{nodes}, []iec.Rule{tc.rule})
			mockNet.pubKey = nodes[0].PublicKey()

			conns := newMockAPIConnections()
			for _, node := range nodes[1:] {
				conns.setHeadResult(node, parentAddr, object.Object{}, apistatus.ErrObjectNotFound)
			}
			conns.setHeadResult(nodes[tc.holder], parentAddr, parts[tc.part], nil)
			conns.setRangeResult(nodes[tc.holder], parentAddr, 0, uint8(tc.part), parts[tc.part].Payload(), nil)
			conns.setHeadResult(nodes[tc.node], parentAddr, object.Object{}, maintenanceErr)

			var (
				mtx      sync.Mutex
				restored []object.Object
				offered  []netmap.NodeInfo
				targets  []netmap.NodeInfo
			)
			r := newTestReplicator(t)
			r.success = true
			r.onTask = func(task replicator.Task, successfulNodes []netmap.NodeInfo) {
				mtx.Lock()
				restored = append(restored, *task.Object())
				offered = append(offered, task.Nodes()...)
				targets = append(targets, successfulNodes...)
				mtx.Unlock()
			}

			p := New(neofscryptotest.Signer(),
				WithNetwork(mockNet),
				WithLogger(zaptest.NewLogger(t)),
				WithHeadTimeout(time.Second),
				WithMetrics(&mockMetrics{}),
			)
			p.localStorage = localNode
			p.apiConns = conns
			p.replicator = r

			maxParentSz := parts[0].PayloadSize() * uint64(tc.rule.DataPartNum)
			p.checkECParts(context.Background(), cnr, parentOID, tc.rule, 0, 0, parts[0].GetID(), maxParentSz)

			if tc.restored != 0 {
				require.Equal(t, []object.Object{parts[tc.restored]}, restored)
				require.Equal(t, []netmap.NodeInfo{nodes[tc.restored]}, targets)
			} else {
				require.Empty(t, restored)
			}
			require.Equal(t, tc.restored != 0, p.hadReplicaShortage.Load())
			if tc.inNetmap {
				require.False(t, conns.wasAsked(nodes[tc.node], parentAddr), "node under maintenance in netmap must not be asked")
				require.NotContains(t, offered, nodes[tc.node], "node under maintenance in netmap must not be offered a part")
			}
		})
	}
}
