package shard

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"testing"

	iec "github.com/nspcc-dev/neofs-node/internal/ec"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	meta "github.com/nspcc-dev/neofs-node/pkg/local_object_storage/metabase"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/shard/mode"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/writecache"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"github.com/stretchr/testify/require"
)

func newSimpleTestShard(_ testing.TB, bs blobstor.Storage, mb metabase, wc writecache.Cache, opts ...Option) *Shard {
	sh := &Shard{
		cfg: &cfg{
			useWriteCache: wc != nil,
			blobStor:      bs,
		},
		writeCache:    wc,
		metaBaseIface: mb,
	}

	for _, opt := range opts {
		opt(sh.cfg)
	}

	return sh
}

type resolveECPartKey struct {
	cnr    cid.ID
	parent oid.ID
	pi     iec.PartInfo
}

type resolveECPartValue struct {
	id  oid.ID
	err error
}

type resolveECPartWithLenValue struct {
	id  oid.ID
	ln  uint64
	err error
}

type mockMetabase struct {
	unimplementedMetabase
	resolveECPart        map[resolveECPartKey]resolveECPartValue
	resolveECPartWithLen map[resolveECPartKey]resolveECPartWithLenValue
}

func (x *mockMetabase) ResolveECPart(cnr cid.ID, parent oid.ID, pi iec.PartInfo) (oid.ID, error) {
	val, ok := x.resolveECPart[resolveECPartKey{
		cnr:    cnr,
		parent: parent,
		pi:     pi,
	}]
	if !ok {
		return oid.ID{}, errors.New("[test] unexpected part requested")
	}
	return val.id, val.err
}

func (x *mockMetabase) ResolveECPartWithPayloadLen(cnr cid.ID, parent oid.ID, pi iec.PartInfo) (oid.ID, uint64, error) {
	val, ok := x.resolveECPartWithLen[resolveECPartKey{
		cnr:    cnr,
		parent: parent,
		pi:     pi,
	}]
	if !ok {
		return oid.ID{}, 0, errors.New("[test] unexpected part requested")
	}
	return val.id, val.ln, val.err
}

type getStreamValue struct {
	obj object.Object
	rc  io.ReadSeekCloser
	err error
}

type nopReadSeekCloser struct {
	io.ReadSeeker
}

func (nopReadSeekCloser) Close() error { return nil }

type headValue struct {
	hdr object.Object
	err error
}

type getRangeStreamValue struct {
	hdr *object.Object
	pld []byte
	rc  io.ReadCloser
	err error
}

type mockBLOBStore struct {
	unimplementedBLOBStore
	getStream      map[oid.Address]getStreamValue
	head           map[oid.Address]headValue
	getRangeStream map[oid.Address]getRangeStreamValue
}

func (x *mockBLOBStore) GetStream(addr oid.Address) (*object.Object, io.ReadSeekCloser, error) {
	val, ok := x.getStream[addr]
	if !ok {
		return nil, nil, errors.New("[test] unexpected object requested")
	}
	if val.rc != nil {
		return val.obj.CutPayload(), val.rc, nil
	}
	return val.obj.CutPayload(), nopReadSeekCloser{bytes.NewReader(val.obj.Payload())}, val.err
}

func (x *mockBLOBStore) ReadObjectParts(buf []byte, addr oid.Address, rng blobstor.PayloadRange, interceptHeaderBinaryFn func([]byte) error) (int, io.ReadCloser, error) {
	if rng.IsSet() {
		panic("unimplemented range")
	}
	if interceptHeaderBinaryFn != nil {
		panic("unimplemented header binary interception")
	}
	val, ok := x.getStream[addr]
	if !ok {
		return 0, nil, errors.New("[test] unexpected object requested")
	}
	if val.rc != nil {
		return copy(buf, val.obj.CutPayload().Marshal()), val.rc, nil
	}
	b := val.obj.Marshal()
	n := val.obj.HeaderLen()
	return copy(buf, b[:n]), io.NopCloser(bytes.NewReader(b[n:])), val.err
}

func (x *mockBLOBStore) Head(addr oid.Address) (*object.Object, error) {
	val, ok := x.head[addr]
	if !ok {
		return nil, errors.New("[test] unexpected object requested")
	}
	return &val.hdr, val.err
}

func (x *mockBLOBStore) ReadHeader(addr oid.Address, buf []byte) (int, error) {
	val, ok := x.head[addr]
	if !ok {
		return 0, errors.New("[test] unexpected object requested")
	}
	if val.err != nil {
		return 0, val.err
	}
	return copy(buf, val.hdr.Marshal()), nil
}

func (x *mockBLOBStore) GetRangeStream(addr oid.Address, rng blobstor.PayloadRange, readHeader bool) (*object.Object, uint64, io.ReadCloser, error) {
	val, ok := x.getRangeStream[addr]
	if !ok {
		return nil, 0, nil, fmt.Errorf("[test] unexpected object requested %s", addr)
	}
	if val.err != nil {
		return nil, 0, nil, val.err
	}

	pldLen := uint64(len(val.pld))
	off, ln, err := rng.Resolve(pldLen)
	if err != nil {
		return nil, 0, nil, err
	}
	if pldLen == 0 {
		return readRangeHeader(val.hdr, readHeader), 0, val.rc, nil
	}

	return readRangeHeader(val.hdr, readHeader), pldLen, io.NopCloser(bytes.NewReader(val.pld[off:][:ln])), nil
}

func readRangeHeader(hdr *object.Object, read bool) *object.Object {
	if read {
		return hdr
	}
	return nil
}

type mockWriteCache struct {
	unimplementedWriteCache
	getStream      map[oid.Address]getStreamValue
	head           map[oid.Address]headValue
	getRangeStream map[oid.Address]getRangeStreamValue
}

func (x *mockWriteCache) GetStream(addr oid.Address) (*object.Object, io.ReadCloser, error) {
	val, ok := x.getStream[addr]
	if !ok {
		return nil, nil, errors.New("[test] unexpected object requested")
	}
	if val.rc != nil {
		return val.obj.CutPayload(), val.rc, nil
	}
	return val.obj.CutPayload(), io.NopCloser(bytes.NewReader(val.obj.Payload())), val.err
}

func (x *mockWriteCache) ReadObjectParts(buf []byte, addr oid.Address, rng blobstor.PayloadRange, interceptHeaderBinaryFn func([]byte) error) (int, io.ReadCloser, error) {
	if rng.IsSet() {
		panic("unimplemented range")
	}
	if interceptHeaderBinaryFn != nil {
		panic("unimplemented header binary interception")
	}
	val, ok := x.getStream[addr]
	if !ok {
		return 0, nil, errors.New("[test] unexpected object requested")
	}
	if val.rc != nil {
		return copy(buf, val.obj.CutPayload().Marshal()), val.rc, nil
	}
	b := val.obj.Marshal()
	n := val.obj.HeaderLen()
	return copy(buf, b[:n]), io.NopCloser(bytes.NewReader(b[n:])), val.err
}

func (x *mockWriteCache) Head(addr oid.Address) (*object.Object, error) {
	val, ok := x.head[addr]
	if !ok {
		return nil, errors.New("[test] unexpected object requested")
	}
	return &val.hdr, val.err
}

func (x *mockWriteCache) ReadHeader(addr oid.Address, buf []byte) (int, error) {
	val, ok := x.head[addr]
	if !ok {
		return 0, errors.New("[test] unexpected object requested")
	}
	if val.err != nil {
		return 0, val.err
	}
	return copy(buf, val.hdr.Marshal()), nil
}

func (x *mockWriteCache) GetRangeStream(addr oid.Address, rng blobstor.PayloadRange, readHeader bool) (*object.Object, uint64, io.ReadCloser, error) {
	val, ok := x.getRangeStream[addr]
	if !ok {
		return nil, 0, nil, errors.New("[test] unexpected object requested")
	}
	if val.err != nil {
		return nil, 0, nil, val.err
	}

	pldLen := uint64(len(val.pld))
	off, ln, err := rng.Resolve(pldLen)
	if err != nil {
		return nil, 0, nil, err
	}
	if pldLen == 0 {
		return readRangeHeader(val.hdr, readHeader), 0, val.rc, nil
	}

	return readRangeHeader(val.hdr, readHeader), pldLen, io.NopCloser(bytes.NewReader(val.pld[off:][:ln])), nil
}

type unimplementedBLOBStore struct{}

func (unimplementedBLOBStore) Open(bool) error {
	panic("unimplemented")
}

func (unimplementedBLOBStore) Init(blobstor.ID) error {
	panic("unimplemented")
}

func (unimplementedBLOBStore) Close() error {
	panic("unimplemented")
}

func (unimplementedBLOBStore) Type() string {
	panic("unimplemented")
}

func (unimplementedBLOBStore) Path() string {
	panic("unimplemented")
}

func (unimplementedBLOBStore) ShardID() blobstor.ID {
	panic("unimplemented")
}

func (unimplementedBLOBStore) GetBytes(oid.Address) ([]byte, error) {
	panic("unimplemented")
}

func (unimplementedBLOBStore) Get(oid.Address) (*object.Object, error) {
	panic("unimplemented")
}

func (unimplementedBLOBStore) GetStream(oid.Address) (*object.Object, io.ReadSeekCloser, error) {
	panic("unimplemented")
}

func (unimplementedBLOBStore) GetRangeStream(oid.Address, blobstor.PayloadRange, bool) (*object.Object, uint64, io.ReadCloser, error) {
	panic("unimplemented")
}

func (unimplementedBLOBStore) ReadPayloadRange(oid.Address, uint64, uint64, []byte, func([]byte) error) (io.ReadCloser, error) {
	panic("unimplemented")
}

func (unimplementedBLOBStore) Head(oid.Address) (*object.Object, error) {
	panic("unimplemented")
}

func (unimplementedBLOBStore) ReadHeader(oid.Address, []byte) (int, error) {
	panic("unimplemented")
}

func (unimplementedBLOBStore) ReadObject(oid.Address, []byte) (int, io.ReadCloser, error) {
	panic("unimplemented")
}

func (unimplementedBLOBStore) Exists(oid.Address) (bool, error) {
	panic("unimplemented")
}

func (unimplementedBLOBStore) Put(oid.Address, []byte) error {
	panic("unimplemented")
}

func (unimplementedBLOBStore) PutChunked(oid.Address, []byte, [][]byte) error {
	panic("unimplemented")
}

func (unimplementedBLOBStore) InitPut(oid.Address, uint64, uint64, io.WriterTo) (blobstor.PutStream, func(), error) {
	panic("unimplemented")
}

func (unimplementedBLOBStore) PutBatch(map[oid.Address][]byte) error {
	panic("unimplemented")
}

func (unimplementedBLOBStore) Delete(oid.Address) error {
	panic("unimplemented")
}

func (unimplementedBLOBStore) Iterate(func(oid.Address, []byte) error, func(oid.Address, error) error) error {
	panic("unimplemented")
}

func (unimplementedBLOBStore) IterateAddresses(func(oid.Address) error, bool) error {
	panic("unimplemented")
}

func (unimplementedBLOBStore) ReadObjectParts([]byte, oid.Address, blobstor.PayloadRange, func([]byte) error) (int, io.ReadCloser, error) {
	panic("unimplemented")
}

type unimplementedWriteCache struct{}

func (unimplementedWriteCache) Get(oid.Address) (*object.Object, error) {
	panic("unimplemented")
}

func (unimplementedWriteCache) GetBytes(oid.Address) ([]byte, error) {
	panic("unimplemented")
}

func (unimplementedWriteCache) GetStream(oid.Address) (*object.Object, io.ReadCloser, error) {
	panic("unimplemented")
}

func (unimplementedWriteCache) GetRangeStream(oid.Address, blobstor.PayloadRange, bool) (*object.Object, uint64, io.ReadCloser, error) {
	panic("unimplemented")
}

func (unimplementedWriteCache) ReadPayloadRange(oid.Address, uint64, uint64, []byte, func([]byte) error) (io.ReadCloser, error) {
	panic("unimplemented")
}

func (unimplementedWriteCache) Head(oid.Address) (*object.Object, error) {
	panic("unimplemented")
}

func (unimplementedWriteCache) ReadHeader(oid.Address, []byte) (int, error) {
	panic("unimplemented")
}

func (unimplementedWriteCache) ReadObject(oid.Address, []byte) (int, io.ReadCloser, error) {
	panic("unimplemented")
}

func (unimplementedWriteCache) Delete(oid.Address) error {
	panic("unimplemented")
}

func (unimplementedWriteCache) Iterate(func(oid.Address, []byte) error, bool) error {
	panic("unimplemented")
}

func (unimplementedWriteCache) Put(oid.Address, *object.Object, []byte) error {
	panic("unimplemented")
}

func (unimplementedWriteCache) PutChunked(oid.Address, []byte, [][]byte) error {
	panic("unimplemented")
}

func (unimplementedWriteCache) InitPut(oid.Address, uint64, uint64, io.WriterTo) (blobstor.PutStream, func(), error) {
	panic("unimplemented")
}

func (unimplementedWriteCache) SetMode(mode.Mode) error {
	panic("unimplemented")
}

func (unimplementedWriteCache) DumpInfo() writecache.Info {
	panic("unimplemented")
}

func (unimplementedWriteCache) Flush(bool) error {
	panic("unimplemented")
}

func (unimplementedWriteCache) Init(blobstor.ID) error {
	panic("unimplemented")
}

func (unimplementedWriteCache) Open(bool) error {
	panic("unimplemented")
}

func (unimplementedWriteCache) Close() error {
	panic("unimplemented")
}

func (unimplementedWriteCache) ReadObjectParts([]byte, oid.Address, blobstor.PayloadRange, func([]byte) error) (int, io.ReadCloser, error) {
	panic("unimplemented")
}

func (unimplementedWriteCache) ObjectStatus(oid.Address) (writecache.ObjectStatus, error) {
	panic("unimplemented")
}

type unimplementedMetabase struct{}

func (unimplementedMetabase) ResolveECPart(cid.ID, oid.ID, iec.PartInfo) (oid.ID, error) {
	panic("unimplemented")
}

func (unimplementedMetabase) ResolveECPartWithPayloadLen(cid.ID, oid.ID, iec.PartInfo) (oid.ID, uint64, error) {
	panic("unimplemented")
}

func (unimplementedMetabase) PutCounted(*object.Object) (meta.CountersDiff, error) {
	panic("unimplemented")
}

type unimplementedMetricsWriter struct{}

func (unimplementedMetricsWriter) SetObjectCounter(string, uint64) {
	panic("unimplemented")
}

func (unimplementedMetricsWriter) AddToObjectCounter(string, int) {
	panic("unimplemented")
}

func (unimplementedMetricsWriter) AddToContainerSize(string, int64) {
	panic("unimplemented")
}

func (unimplementedMetricsWriter) AddToPayloadSize(int64) {
	panic("unimplemented")
}

func (unimplementedMetricsWriter) IncObjectCounter(string) {
	panic("unimplemented")
}

func (unimplementedMetricsWriter) DecObjectCounter(string) {
	panic("unimplemented")
}

func (unimplementedMetricsWriter) SetShardID(string) {
	panic("unimplemented")
}

func (unimplementedMetricsWriter) SetReadonly(bool) {
	panic("unimplemented")
}

func assertUnlockedMode(t *testing.T, sh *Shard) {
	require.True(t, sh.m.TryLock())
	sh.m.Unlock()
}
