package sidechain

import (
	"encoding/json"
	"errors"
	"maps"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	metachaincore "github.com/nspcc-dev/neofs-node/pkg/core/metachain"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

const testFSChainMagic = 15405

// testNetwork is a state of the FS chain and events from [Manager].
type testNetwork struct {
	mtx     sync.Mutex
	listErr error
	cnrs    map[cid.ID]struct{}
	removed map[cid.ID]struct{}

	active  map[cid.ID]struct{}
	deleted map[cid.ID]struct{}
}

func (n *testNetwork) set(f func()) {
	n.mtx.Lock()
	defer n.mtx.Unlock()
	f()
}

func newTestNetwork(ids ...cid.ID) *testNetwork {
	n := &testNetwork{
		cnrs:    make(map[cid.ID]struct{}),
		removed: make(map[cid.ID]struct{}),
		active:  make(map[cid.ID]struct{}),
		deleted: make(map[cid.ID]struct{}),
	}
	for _, id := range ids {
		n.cnrs[id] = struct{}{}
	}
	return n
}

func startTestManager(t *testing.T, n *testNetwork, dir string, committee keys.PublicKeys, seeds ...string) *Manager {
	m, err := NewManager(ManagerParams{
		Logger:       zap.NewNop(),
		Path:         dir,
		Address:      "127.0.0.1:0",
		FSChainMagic: testFSChainMagic,
		Protocol:     metachaincore.ProtocolParams{Committee: committee, Seeds: seeds},
		Containers: func() (map[cid.ID]struct{}, error) {
			n.mtx.Lock()
			defer n.mtx.Unlock()
			return maps.Clone(n.cnrs), n.listErr
		},
		ContainerRemoved: func(id cid.ID) (bool, error) {
			n.mtx.Lock()
			defer n.mtx.Unlock()
			_, ok := n.removed[id]
			return ok, nil
		},
		OnStart:  func(id cid.ID, _ *SideChain) { n.set(func() { n.active[id] = struct{}{} }) },
		OnStop:   func(id cid.ID) { n.set(func() { delete(n.active, id) }) },
		OnRemove: func(id cid.ID) error { n.set(func() { n.deleted[id] = struct{}{} }); return nil },
	})
	require.NoError(t, err)
	m.Start()
	return m
}

func requireChains(t *testing.T, m *Manager, ids ...cid.ID) {
	require.Eventually(t, func() bool {
		l := m.List()
		if len(l) != len(ids) {
			return false
		}
		got := make(map[cid.ID]struct{})
		for _, c := range l {
			got[c.Container] = struct{}{}
		}
		for _, id := range ids {
			if _, ok := got[id]; !ok {
				return false
			}
		}
		return true
	}, 10*time.Second, 5*time.Millisecond)
}

func testCommittee(t *testing.T) keys.PublicKeys {
	k, err := keys.NewPrivateKey()
	require.NoError(t, err)
	return keys.PublicKeys{k.PublicKey()}
}

func TestManager(t *testing.T) {
	var (
		ids       = cidtest.IDs(3)
		dir       = t.TempDir()
		n         = newTestNetwork(ids[:2]...)
		committee = testCommittee(t)
		m         = startTestManager(t, n, dir, committee)
		chainDir  = func(id cid.ID) string { return filepath.Join(dir, id.EncodeToString()) }
	)
	requireChains(t, m, ids[:2]...)
	for _, c := range m.List() {
		require.Equal(t, metachaincore.Magic(testFSChainMagic, c.Container), c.Magic)
		require.True(t, c.Synced) // no seeds
	}

	// failure must not affect running chains
	n.set(func() { n.listErr = errors.New("any error") })
	m.Update()
	require.Never(t, func() bool { return len(m.List()) != 2 }, 100*time.Millisecond, 10*time.Millisecond)

	// new container
	n.set(func() { n.listErr = nil; n.cnrs[ids[2]] = struct{}{} })
	m.Update()
	requireChains(t, m, ids...)

	// node left the container, data is kept
	n.set(func() { delete(n.cnrs, ids[0]) })
	m.Update()
	requireChains(t, m, ids[1:]...)
	require.DirExists(t, chainDir(ids[0]))

	// removed container
	n.set(func() { delete(n.cnrs, ids[1]); n.removed[ids[1]] = struct{}{} })
	m.Update()
	requireChains(t, m, ids[2])
	require.Eventually(t, func() bool {
		_, err := os.Stat(chainDir(ids[1]))
		return errors.Is(err, os.ErrNotExist)
	}, 10*time.Second, 5*time.Millisecond)
	n.set(func() {
		require.Equal(t, map[cid.ID]struct{}{ids[1]: {}}, n.deleted)
		require.Equal(t, map[cid.ID]struct{}{ids[2]: {}}, n.active)
	})
	require.DirExists(t, chainDir(ids[0]))

	m.Stop()
	require.Empty(t, n.active)
	require.Empty(t, m.List())

	// restart, one of the containers is removed in the meantime
	n.removed[ids[0]] = struct{}{}
	m = startTestManager(t, n, dir, committee)
	defer m.Stop()
	requireChains(t, m, ids[2])
	require.Eventually(t, func() bool {
		_, err := os.Stat(chainDir(ids[0]))
		return errors.Is(err, os.ErrNotExist)
	}, 10*time.Second, 5*time.Millisecond)
}

// Every chain must find its peer although all of them use the same address.
func TestManagerSharedAddress(t *testing.T) {
	ids := cidtest.IDs(5)
	committee := testCommittee(t)

	seed := startTestManager(t, newTestNetwork(ids...), t.TempDir(), committee)
	defer seed.Stop()
	requireChains(t, seed, ids...)

	// one of the containers is not served by the seed
	alone := cidtest.OtherID(ids...)
	m := startTestManager(t, newTestNetwork(append(ids, alone)...), t.TempDir(), committee, listenAddress(t, seed))
	defer m.Stop()
	requireChains(t, m, append(ids, alone)...)
	require.Eventually(t, func() bool {
		for _, c := range m.List() {
			if c.Container != alone && (!c.Synced || c.Peers != 1) {
				return false
			}
		}
		return true
	}, 20*time.Second, 50*time.Millisecond)
	for _, c := range m.List() {
		if c.Container == alone {
			require.False(t, c.Synced)
		}
	}
}

func listenAddress(t *testing.T, m *Manager) string {
	m.mtx.RLock()
	defer m.mtx.RUnlock()
	for _, c := range m.chains {
		port, err := c.netServer.Port(nil)
		require.NoError(t, err)
		return (&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(port)}).String()
	}
	t.Fatal("no chains")
	return ""
}

func TestManagerCallRPC(t *testing.T) {
	id := cidtest.ID()
	m := startTestManager(t, newTestNetwork(id), t.TempDir(), testCommittee(t))
	requireChains(t, m, id)

	call := func(method, params string) (res struct {
		Result json.RawMessage
		Error  *struct{ Code int }
	}) {
		b, err := m.CallRPC(t.Context(), id, method, []byte(params))
		require.NoError(t, err)
		require.NoError(t, json.Unmarshal(b, &res))
		return res
	}
	res := call("getblockcount", "")
	require.Nil(t, res.Error)
	require.Equal(t, "1", string(res.Result))
	res = call("getblock", "[0, true]")
	require.Nil(t, res.Error)
	require.Contains(t, string(res.Result), `"index":0`)
	require.NotNil(t, call("unknown", "[]").Error)

	_, err := m.CallRPC(t.Context(), id, "getblock", []byte("{}"))
	require.ErrorContains(t, err, "not a JSON array")
	_, err = m.CallRPC(t.Context(), id, "subscribe", []byte(`["block_added"]`))
	require.ErrorContains(t, err, "not supported")
	_, err = m.CallRPC(t.Context(), cidtest.OtherID(id), "getblockcount", nil)
	require.ErrorIs(t, err, ErrChainNotFound)

	c := m.chains[id]
	m.Stop()
	_, err = c.CallRPC(t.Context(), "getblockcount", nil)
	require.ErrorIs(t, err, ErrStopped)
	require.ErrorIs(t, c.AddTx(nil), ErrStopped)
	require.ErrorIs(t, c.TransactionTestInvocation(nil), ErrStopped)
}
