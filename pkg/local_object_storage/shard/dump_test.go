package shard_test

import (
	"crypto/rand"
	"encoding/binary"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor/fstree"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/shard"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/shard/mode"
	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/writecache"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	objecttest "github.com/nspcc-dev/neofs-sdk-go/object/id/test"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
)

func TestDump(t *testing.T) {
	t.Run("without write-cache", func(t *testing.T) {
		testDump(t, 10, false)
	})
	t.Run("with write-cache", func(t *testing.T) {
		// Put a bit more objects to write-cache to facilitate race-conditions.
		testDump(t, 100, true)
	})
}

func testDump(t *testing.T, objCount int, hasWriteCache bool) {
	const (
		wcSmallObjectSize = 1024          // 1 KiB, goes to write-cache memory
		wcBigObjectSize   = 4 * 1024      // 4 KiB, goes to write-cache FSTree
		bsSmallObjectSize = 10 * 1024     // 10 KiB
		bsBigObjectSize   = 1024*1024 + 1 // > 1 MiB, goes to FSTree
	)

	var sh *shard.Shard
	if !hasWriteCache {
		sh = newShard(t, false)
	} else {
		sh = newCustomShard(t, t.TempDir(), true,
			[]writecache.Option{
				writecache.WithLogger(zaptest.NewLogger(t)),
			})
	}
	defer releaseShard(sh, t)

	out := filepath.Join(t.TempDir(), "dump")
	f, err := os.Create(out)
	require.NoError(t, err)

	t.Run("must be read-only", func(t *testing.T) {
		_, err := sh.Dump(f, false)
		require.NoError(t, f.Close())
		require.ErrorIs(t, err, shard.ErrMustBeReadOnly)
	})

	require.NoError(t, sh.SetMode(mode.ReadOnly))

	outEmpty := out + ".empty"
	f, err = os.Create(outEmpty)
	require.NoError(t, err)

	res, err := sh.Dump(f, false)
	require.NoError(t, f.Close())
	require.NoError(t, err)
	require.Equal(t, 0, res)
	require.NoError(t, sh.SetMode(mode.ReadWrite))

	// Approximate object header size.
	const headerSize = 400

	objects := make([]*object.Object, objCount)
	for i := range objCount {
		cnr := cidtest.ID()
		var size int
		switch i % 6 {
		case 0, 1:
			size = wcSmallObjectSize - headerSize
		case 2, 3:
			size = bsSmallObjectSize - headerSize
		case 4:
			size = wcBigObjectSize - headerSize
		default:
			size = bsBigObjectSize - headerSize
		}
		data := make([]byte, size)
		_, _ = rand.Read(data)
		obj := generateObjectWithPayload(cnr, data)
		objects[i] = obj

		err := sh.Put(objects[i], nil)
		require.NoError(t, err)
	}

	require.NoError(t, sh.SetMode(mode.ReadOnly))

	f, err = os.Create(out)
	require.NoError(t, err)
	res, err = sh.Dump(f, false)
	require.NoError(t, f.Close())
	require.NoError(t, err)
	require.Equal(t, objCount, res)

	t.Run("restore", func(t *testing.T) {
		sh := newShard(t, false)
		defer releaseShard(sh, t)

		t.Run("empty dump", func(t *testing.T) {
			count, failed, err := restoreFile(t, sh, outEmpty, false)
			require.NoError(t, err)
			require.Equal(t, 0, count)
			require.Equal(t, 0, failed)
		})

		t.Run("invalid file", func(t *testing.T) {
			t.Run("invalid magic", func(t *testing.T) {
				out := out + ".wrongmagic"
				require.NoError(t, os.WriteFile(out, []byte{0, 0, 0, 0}, os.ModePerm))

				count, failed, err := restoreFile(t, sh, out, false)
				require.ErrorIs(t, err, shard.ErrInvalidMagic)
				require.Equal(t, 0, count)
				require.Equal(t, 0, failed)
			})

			fileData, err := os.ReadFile(out)
			require.NoError(t, err)

			t.Run("incomplete size", func(t *testing.T) {
				out := out + ".wrongsize"
				fileData := append(fileData, 1)
				require.NoError(t, os.WriteFile(out, fileData, os.ModePerm))

				count, failed, err := restoreFile(t, sh, out, false)
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
				require.Equal(t, objCount, count)
				require.Equal(t, 0, failed)
			})
			t.Run("incomplete object data", func(t *testing.T) {
				out := out + ".wrongsize"
				fileData := append(fileData, 1, 0, 0, 0)
				require.NoError(t, os.WriteFile(out, fileData, os.ModePerm))

				count, failed, err := restoreFile(t, sh, out, false)
				require.ErrorIs(t, err, io.EOF)
				require.Equal(t, objCount, count)
				require.Equal(t, 0, failed)
			})
			t.Run("invalid object", func(t *testing.T) {
				out := out + ".wrongobj"
				fileData := append(fileData, 1, 0, 0, 0, 0xFF, 4, 0, 0, 0, 1, 2, 3, 4)
				require.NoError(t, os.WriteFile(out, fileData, os.ModePerm))

				count, failed, err := restoreFile(t, sh, out, false)
				require.Error(t, err)
				require.Equal(t, objCount, count)
				require.Equal(t, 0, failed)

				t.Run("skip errors", func(t *testing.T) {
					sh := newCustomShard(t, filepath.Join(t.TempDir(), "ignore"), false, nil)
					t.Cleanup(func() { require.NoError(t, sh.Close()) })

					count, failed, err := restoreFile(t, sh, out, true)
					require.NoError(t, err)
					require.Equal(t, objCount, count)
					require.Equal(t, 2, failed)
				})
			})
		})

		t.Run("must allow write", func(t *testing.T) {
			require.NoError(t, sh.SetMode(mode.ReadOnly))

			count, failed, err := restoreFile(t, sh, out, false)
			require.ErrorIs(t, err, shard.ErrReadOnlyMode)
			require.Equal(t, 0, count)
			require.Equal(t, 0, failed)
		})

		require.NoError(t, sh.SetMode(mode.ReadWrite))

		checkRestore(t, sh, out, nil, objects)
	})
}

func TestStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sh1 := newCustomShard(t, filepath.Join(t.TempDir(), "shard1"), false, nil)
		defer releaseShard(sh1, t)

		sh2 := newCustomShard(t, filepath.Join(t.TempDir(), "shard2"), false, nil)
		defer releaseShard(sh2, t)

		const objCount = 5
		objects := make([]*object.Object, objCount)
		for i := range objCount {
			cnr := cidtest.ID()
			obj := generateObjectWithCID(cnr)
			objects[i] = obj

			err := sh1.Put(objects[i], nil)
			require.NoError(t, err)
		}

		require.NoError(t, sh1.SetMode(mode.ReadOnly))

		r, w := io.Pipe()
		finish := make(chan struct{})

		go func() {
			res, err := sh1.Dump(w, false)
			require.NoError(t, err)
			require.Equal(t, objCount, res)
			require.NoError(t, w.Close())
			close(finish)
		}()

		checkRestore(t, sh2, "", r, objects)
		synctest.Wait()
		select {
		case <-finish:
		default:
			t.Error("didn't finish")
		}
	})
}

func restoreFile(t *testing.T, sh *shard.Shard, path string, ignoreErrors bool) (int, int, error) {
	f, err := os.Open(path)
	require.NoError(t, err)
	count, failed, err := sh.Restore(f, ignoreErrors)
	f.Close()
	return count, failed, err
}

func checkRestore(t *testing.T, sh *shard.Shard, path string, r io.Reader, objects []*object.Object) {
	var (
		count  int
		err    error
		failed int
	)

	if r == nil {
		count, failed, err = restoreFile(t, sh, path, false)
	} else {
		count, failed, err = sh.Restore(r, false)
	}
	require.NoError(t, err)
	require.Equal(t, len(objects), count)
	require.Equal(t, 0, failed)

	for i := range objects {
		res, err := sh.Get(objects[i].Address(), false)
		require.NoError(t, err)
		require.Equal(t, objects[i], res)
	}
}

func TestDumpIgnoreErrors(t *testing.T) {
	const (
		wcSmallObjectSize = 512 // goes to write-cache memory

		objCount   = 10
		headerSize = 400
	)

	dir := t.TempDir()
	bsPath := filepath.Join(dir, "blob")
	sOpts := []shard.Option{
		shard.WithBlobstor(fstree.New(
			fstree.WithPath(bsPath),
			fstree.WithDepth(1)),
		),
	}
	wcPath := filepath.Join(dir, "writecache")
	wcOpts := []writecache.Option{
		writecache.WithPath(wcPath),
	}
	sh := newCustomShard(t, dir, true, wcOpts, sOpts...)
	defer releaseShard(sh, t)

	for i := range objCount {
		size := (wcSmallObjectSize << (i % 4)) - headerSize
		obj := generateObjectWithPayload(cidtest.ID(), make([]byte, size))
		require.NoError(t, sh.Put(obj, nil))
	}

	require.NoError(t, sh.SetMode(mode.ReadOnly))

	checkDump := func(t *testing.T, expectedErr error) {
		t.Helper()

		_, err := sh.Dump(io.Discard, false)
		require.ErrorIs(t, err, expectedErr)

		f, err := os.Create(filepath.Join(t.TempDir(), "out.dump"))
		require.NoError(t, err)
		res, err := sh.Dump(f, true)
		require.NoError(t, f.Close())
		require.NoError(t, err)
		require.Equal(t, objCount, res)
	}

	writeFSTreeFile := func(t *testing.T, root string, depth int, addr string, data []byte, perm os.FileMode) {
		t.Helper()

		parts := make([]string, 0, depth+1)
		parts = append(parts, root)
		for range depth {
			parts = append(parts, addr[:1])
			addr = addr[1:]
		}
		dirName := filepath.Join(parts...)
		require.NoError(t, os.MkdirAll(dirName, os.ModePerm))

		filePath := filepath.Join(dirName, addr)
		require.NoError(t, os.WriteFile(filePath, data, perm))
		t.Cleanup(func() {
			require.NoError(t, os.Remove(filePath))
		})
	}

	t.Run("blobstor malformed combined file", func(t *testing.T) {
		objID := objecttest.ID()
		addr := objID.EncodeToString() + "." + cidtest.ID().EncodeToString()

		// Truncated combined-object file: 0x7f prefix, version 0, object ID, length.
		var malformed [2 + 32 + 4 + 1]byte
		malformed[0] = 0x7f
		copy(malformed[2:], objID[:])
		binary.BigEndian.PutUint32(malformed[2+len(objID):], 10)

		writeFSTreeFile(t, bsPath, 1, addr, malformed[:], os.ModePerm)
		checkDump(t, io.ErrUnexpectedEOF)
	})

	t.Run("blobstor unreadable file", func(t *testing.T) {
		addr := objecttest.ID().EncodeToString() + "." + cidtest.ID().EncodeToString()
		writeFSTreeFile(t, bsPath, 1, addr, nil, 0)
		checkDump(t, fs.ErrPermission)
	})

	t.Run("blobstor unreadable dir", func(t *testing.T) {
		badDir := filepath.Join(bsPath, "ZZ")
		require.NoError(t, os.Mkdir(badDir, 0))
		t.Cleanup(func() {
			require.NoError(t, os.Chmod(badDir, os.ModePerm))
			require.NoError(t, os.Remove(badDir))
		})
		checkDump(t, fs.ErrPermission)
	})

	t.Run("write-cache unreadable file", func(t *testing.T) {
		addr := objecttest.ID().EncodeToString() + "." + cidtest.ID().EncodeToString()
		writeFSTreeFile(t, wcPath, 2, addr, nil, 0)
		checkDump(t, fs.ErrPermission)
	})
}
