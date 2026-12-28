//go:build linux

package fstree

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	islices "github.com/nspcc-dev/neofs-node/internal/slices"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/util/logicerr"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"go.uber.org/zap"
	"golang.org/x/sys/unix"
)

const iovMax = 1024 // $ getconf IOV_MAX

var (
	errIncompleteLinuxWrite = errors.New("incomplete unix write")
)

type linuxWriter struct {
	root   string
	perm   uint32
	flags  int
	bFlags int
	noSync bool

	combinedCountLimit    int
	combinedSizeLimit     int
	combinedSizeThreshold int
	combinedWriteInterval time.Duration

	batchLock sync.Mutex
	batch     *syncBatch
}

type syncBatch struct {
	lock     sync.Mutex
	fd       int
	procname string
	cnt      int
	size     int
	noSync   bool
	timer    *time.Timer
	ready    chan struct{}
	err      error
}

func syncFS(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if err = unix.Syncfs(int(f.Fd())); err != nil {
		return fmt.Errorf("sync %q filesystem: %w", path, err)
	}
	return nil
}

func newSpecificWriter(t *FSTree) writer {
	flags := unix.O_WRONLY | unix.O_TMPFILE | unix.O_CLOEXEC
	bFlags := flags
	if !t.noSync {
		flags |= unix.O_DSYNC
	}
	fd, err := unix.Open(t.RootPath, flags, uint32(t.Permissions))
	if err != nil {
		t.log.Warn("optimized batching writer is disabled", zap.Error(err))
		return nil // Which means that OS-specific writeData can't be created and FSTree should use the generic one.
	}
	_ = unix.Close(fd) // Don't care about error.
	w := &linuxWriter{
		root:   t.RootPath,
		perm:   uint32(t.Permissions),
		flags:  flags,
		bFlags: bFlags,
		noSync: t.noSync,

		combinedCountLimit:    t.combinedCountLimit,
		combinedSizeLimit:     t.combinedSizeLimit,
		combinedSizeThreshold: t.combinedSizeThreshold,
		combinedWriteInterval: t.combinedWriteInterval,
	}
	return w
}

func (w *linuxWriter) newSyncBatch() (*syncBatch, error) {
	sb, err := w.createBatch()
	if err != nil {
		return nil, err
	}
	sb.lock.Lock()
	sb.timer = time.AfterFunc(w.combinedWriteInterval, sb.sync)
	sb.ready = make(chan struct{})
	return sb, nil
}

func (w *linuxWriter) createBatch() (*syncBatch, error) {
	fd, err := unix.Open(w.root, w.bFlags, w.perm)
	if err != nil {
		return nil, err
	}
	sb := &syncBatch{
		fd:       fd,
		procname: "/proc/self/fd/" + strconv.FormatUint(uint64(fd), 10),
		noSync:   w.noSync,
	}
	return sb, nil
}

func (b *syncBatch) sync() {
	b.lock.Lock()
	defer b.lock.Unlock()

	select {
	case <-b.ready:
		return
	default:
	}
	b.intSync()
}

func (b *syncBatch) intSync() {
	var err error

	if b.err == nil && !b.noSync {
		err = unix.Fdatasync(b.fd)
		if err != nil {
			b.err = err
		}
	}

	err = unix.Close(b.fd)
	if b.err == nil && err != nil {
		b.err = err
	}
	if b.ready != nil {
		close(b.ready)
	}
	if b.timer != nil {
		_ = b.timer.Stop() // True is stopped, but false is "AfterFunc already running".
	}
}

func (b *syncBatch) wait() error {
	<-b.ready
	return b.err
}

func (b *syncBatch) write(id oid.ID, p string, dataChunks [][]byte) error {
	var (
		err  error
		pref [combinedDataOff]byte
	)

	dataLen := islices.TwoDimSliceElementCount(dataChunks)
	if uint64(dataLen) > math.MaxUint32 {
		return fmt.Errorf("data len %d overflows uint32", dataLen)
	}

	pref[0] = combinedPrefix
	copy(pref[combinedIDOff:], id[:])
	binary.BigEndian.PutUint32(pref[combinedLengthOff:], uint32(dataLen))

	var n int
	for iovs := range slices.Chunk(slices.Concat([][]byte{pref[:]}, dataChunks), iovMax) {
		n2, err := unix.Writev(b.fd, iovs)
		n += n2
		if err != nil {
			b.err = err
			b.intSync()
			return err
		}
	}
	if n != len(pref)+dataLen {
		b.err = errors.New("incomplete write")
		b.intSync()
		return b.err
	}
	b.size += n
	b.cnt++
	err = unix.Linkat(unix.AT_FDCWD, b.procname, unix.AT_FDCWD, p, unix.AT_SYMLINK_FOLLOW)
	if err != nil {
		if errors.Is(err, unix.EEXIST) {
			// https://github.com/nspcc-dev/neofs-node/issues/2563
			return nil
		}
		b.err = err
		b.intSync()
		return b.err
	}
	return nil
}

func (w *linuxWriter) finalize() error {
	w.batchLock.Lock()
	defer w.batchLock.Unlock()
	if w.batch != nil {
		w.batch.sync()
		w.batch = nil
	}
	return nil
}

type linuxFileWriteStream struct {
	targetPath string
	fd         int // negative when aborted
	noSync     bool
}

func newLinuxFileWriteStream(targetPath string, fd int, noSync bool) *linuxFileWriteStream {
	return &linuxFileWriteStream{
		targetPath: targetPath,
		fd:         fd,
		noSync:     noSync,
	}
}

func (x *linuxFileWriteStream) Write(p []byte) (int, error) {
	if x.fd < 0 {
		return 0, logicerr.ErrStreamAborted
	}
	n, err := linuxWrite(x.fd, p)
	if err != nil {
		x.fd = -1
		return n, convertLinuxError(err)
	}
	return n, nil
}

func (x *linuxFileWriteStream) WriteBuffers(bs [][]byte) (int, error) {
	if x.fd < 0 {
		return 0, logicerr.ErrStreamAborted
	}
	n, err := linuxWriteBuffers(x.fd, bs)
	if err != nil {
		x.fd = -1
		return n, convertLinuxError(err)
	}
	return n, nil
}

func (x *linuxFileWriteStream) Close() error {
	if x.fd < 0 {
		return logicerr.ErrStreamAborted
	}
	fd := x.fd
	x.fd = -1
	if !x.noSync {
		if err := unix.Fdatasync(fd); err != nil {
			_ = unix.Close(fd)
			return convertLinuxError(err)
		}
	}
	err := linuxLinkatAndClose(fd, x.targetPath)
	return convertLinuxError(err)
}

func (x *linuxFileWriteStream) abort() {
	if x.fd < 0 {
		return
	}
	fd := x.fd
	x.fd = -1
	_ = unix.Close(fd)
}

func (w *linuxWriter) initWriteData(filePath string) (blobstor.PutStream, func(), error) {
	fd, err := w.openFile(w.bFlags)
	if err != nil {
		return nil, nil, convertLinuxError(err)
	}

	stream := newLinuxFileWriteStream(filePath, fd, w.noSync)
	return stream, stream.abort, nil
}

func (w *linuxWriter) writeData(id oid.ID, p string, dataChunks [][]byte) error {
	dataLen := islices.TwoDimSliceElementCount(dataChunks)

	var err error
	if dataLen > w.combinedSizeThreshold || w.combinedCountLimit < 2 {
		err = w.writeFile(p, dataChunks)
	} else {
		err = w.writeCombinedFile(id, p, dataChunks)
	}
	return convertLinuxError(err)
}

func convertLinuxError(err error) error {
	if errors.Is(err, unix.ENOSPC) {
		return blobstor.ErrNoSpace
	}
	return err
}

func (w *linuxWriter) writeCombinedFile(id oid.ID, p string, dataChunks [][]byte) error {
	var err error
	var sb *syncBatch

	w.batchLock.Lock()
	if w.batch == nil {
		w.batch, err = w.newSyncBatch()
		sb = w.batch
	} else {
		sb = w.batch
		sb.lock.Lock()
		select {
		case <-sb.ready:
			sb.lock.Unlock()
			w.batch, err = w.newSyncBatch()
			sb = w.batch
		default:
		}
	}
	if err != nil {
		return err
	}
	err = sb.write(id, p, dataChunks)
	if err == nil && sb.cnt >= w.combinedCountLimit || sb.size >= w.combinedSizeLimit {
		sb.intSync()
	}
	sb.lock.Unlock()
	w.batchLock.Unlock()
	if err != nil {
		return err
	}
	return sb.wait()
}

func (w *linuxWriter) writeFile(p string, dataChunks [][]byte) error {
	fd, err := w.openFile(w.flags)
	if err != nil {
		return err
	}

	_, err = linuxWriteBuffers(fd, dataChunks)
	if err != nil {
		return err
	}
	return linuxLinkatAndClose(fd, p)
}

func (w *linuxWriter) openFile(mode int) (int, error) {
	fd, err := unix.Open(w.root, mode, w.perm)
	if err != nil {
		return 0, fmt.Errorf("unix open: %w", err)
	}
	return fd, nil
}

func linuxWrite(fd int, data []byte) (int, error) {
	n, err := unix.Write(fd, data)
	if err != nil {
		_ = unix.Close(fd)
		return n, newLinuxWriteError(err)
	}
	if n != len(data) {
		_ = unix.Close(fd)
		return n, errIncompleteLinuxWrite
	}
	return n, nil
}

func linuxWriteBuffers(fd int, bs [][]byte) (int, error) {
	var n int
	for iovs := range slices.Chunk(bs, iovMax) {
		n2, err := unix.Writev(fd, iovs)
		n += n2
		if err != nil {
			_ = unix.Close(fd)
			return n, newLinuxWriteError(err)
		}
	}
	var dataLen int
	for i := range bs {
		dataLen += len(bs[i])
	}
	if n != dataLen {
		_ = unix.Close(fd)
		return n, errIncompleteLinuxWrite
	}
	return n, nil
}

func newLinuxWriteError(cause error) error {
	return fmt.Errorf("unix write: %w", cause)
}

func linuxLinkatAndClose(fd int, newPath string) error {
	tmpPath := "/proc/self/fd/" + strconv.FormatUint(uint64(fd), 10)
	err := unix.Linkat(unix.AT_FDCWD, tmpPath, unix.AT_FDCWD, newPath, unix.AT_SYMLINK_FOLLOW)
	if err != nil && !errors.Is(err, unix.EEXIST) { // https://github.com/nspcc-dev/neofs-node/issues/2563
		_ = unix.Close(fd)
		return fmt.Errorf("unix linkat: %w", err)
	}
	err = unix.Close(fd)
	if err != nil {
		return fmt.Errorf("unix close: %w", err)
	}
	return nil
}

func (w *linuxWriter) writeBatch(objs []writeDataUnit) error {
	sb, err := w.createBatch()
	if err != nil {
		return fmt.Errorf("create batch: %w", err)
	}

	for _, obj := range objs {
		err = sb.write(obj.id, obj.path, obj.dataChunks)
		if err != nil {
			return fmt.Errorf("write object: %w", err)
		}
	}

	sb.intSync()
	return sb.err
}
