package getsvc

import (
	"bytes"
	"errors"
	"io"
	"sync/atomic"
	"testing"

	igrpc "github.com/nspcc-dev/neofs-node/internal/grpc"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type chunkLenRecorder struct {
	lens []int
}

func (r *chunkLenRecorder) WriteChunk(p []byte) error {
	r.lens = append(r.lens, len(p))
	return nil
}

func TestStreamChunkSize(t *testing.T) {
	var rec chunkLenRecorder
	payload := make([]byte, 2*igrpc.DefaultChunkSize+1)
	require.NoError(t, copyPayloadStream(&rec, bytes.NewReader(payload)))
	require.Equal(t, []int{igrpc.DefaultChunkSize, igrpc.DefaultChunkSize, 1}, rec.lens)

	require.EqualValues(t, igrpc.DefaultChunkSize, calcECRangeBufferLen(2*igrpc.DefaultChunkSize, 0, 0, 1, 1))
}

func BenchmarkExecCtxSetLoggerProduction(b *testing.B) {
	l, err := zap.NewProduction()
	require.NoError(b, err)
	require.NotEqual(b, l.Level(), zap.DebugLevel)

	var c execCtx

	for b.Loop() {
		c.setLogger(l)
	}
}

type recordingChunkStreamWriter struct {
	writeChunkCalls  int
	writeStreamCalls int
	buf              bytes.Buffer
	streamFn         func(io.Reader) (uint64, error)
}

func (w *recordingChunkStreamWriter) WriteHeader(*object.Object) error { return nil }

func (w *recordingChunkStreamWriter) WriteChunk(p []byte) error {
	w.writeChunkCalls++
	w.buf.Write(p)
	return nil
}

func (w *recordingChunkStreamWriter) WriteChunkStream(r io.Reader) (uint64, error) {
	w.writeStreamCalls++
	if w.streamFn != nil {
		return w.streamFn(r)
	}
	n, err := io.Copy(&w.buf, r)
	return uint64(n), err
}

func countBufferPoolGets(t testing.TB) *atomic.Int64 {
	t.Helper()
	var gets atomic.Int64
	oldNew := bufferPool.New
	bufferPool.New = nil
	for bufferPool.Get() != nil {
	}
	bufferPool.New = func() any {
		gets.Add(1)
		return oldNew()
	}
	t.Cleanup(func() {
		bufferPool.New = oldNew
	})
	return &gets
}

func TestAsChunkStreamWriter(t *testing.T) {
	t.Run("non-streaming and nil writers", func(t *testing.T) {
		var nilChild *directChildWriter
		for _, tc := range []struct {
			name string
			w    ChunkWriter
		}{
			{name: "nil", w: nil},
			{name: "typed-nil directChildWriter", w: nilChild},
			{name: "observer wrapping nil", w: chunkWriteObserver{onWrite: func() {}}},
			{name: "SimpleObjectWriter", w: NewSimpleObjectWriter()},
			{name: "chunkLenRecorder", w: &chunkLenRecorder{}},
			{name: "nested non-streaming", w: chunkWriteObserver{ChunkWriter: newDirectChildWriter(&chunkLenRecorder{})}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				sw, onWrite, ok := asChunkStreamWriter(tc.w)
				require.False(t, ok)
				require.Nil(t, sw)
				require.Nil(t, onWrite)
			})
		}
	})

	t.Run("bare ChunkStreamWriter", func(t *testing.T) {
		target := &recordingChunkStreamWriter{}
		sw, onWrite, ok := asChunkStreamWriter(target)
		require.True(t, ok)
		require.Same(t, target, sw)
		require.Nil(t, onWrite)
	})

	t.Run("nested chunkWriteObserver and directChildWriter chain callbacks", func(t *testing.T) {
		target := &recordingChunkStreamWriter{}
		var order []string
		wrapped := chunkWriteObserver{
			ChunkWriter: newDirectChildWriter(chunkWriteObserver{
				ChunkWriter: newDirectChildWriter(chunkWriteObserver{
					ChunkWriter: target,
				}),
				onWrite: func() { order = append(order, "inner") },
			}),
			onWrite: func() { order = append(order, "outer") },
		}

		sw, onWrite, ok := asChunkStreamWriter(wrapped)
		require.True(t, ok)
		require.Same(t, target, sw)
		require.NotNil(t, onWrite)

		onWrite()
		require.Equal(t, []string{"inner", "outer"}, order)
	})
}

func TestCopyPayloadStreamDispatch(t *testing.T) {
	t.Run("dispatches through nested wrappers without bufferPool", func(t *testing.T) {
		poolGets := countBufferPoolGets(t)
		payload := []byte("streamed split payload")
		target := &recordingChunkStreamWriter{}
		var observed int
		w := chunkWriteObserver{
			ChunkWriter: newDirectChildWriter(target),
			onWrite:     func() { observed++ },
		}

		require.NoError(t, copyPayloadStream(w, bytes.NewReader(payload)))
		require.Equal(t, 1, target.writeStreamCalls)
		require.Zero(t, target.writeChunkCalls)
		require.Equal(t, payload, target.buf.Bytes())
		require.Equal(t, 1, observed)
		require.Zero(t, poolGets.Load())

		n, err := copyPayloadStreamBuffer(w, bytes.NewReader(payload), nil)
		require.NoError(t, err)
		require.EqualValues(t, len(payload), n)
		require.Equal(t, 2, target.writeStreamCalls)
		require.Zero(t, target.writeChunkCalls)
		require.Equal(t, 2, observed)
		require.Zero(t, poolGets.Load())
	})

	t.Run("onWrite fires on partial stream error when n > 0", func(t *testing.T) {
		streamErr := errors.New("mid-stream failure")
		target := &recordingChunkStreamWriter{
			streamFn: func(io.Reader) (uint64, error) {
				return 64, streamErr
			},
		}
		var observed int
		w := chunkWriteObserver{
			ChunkWriter: newDirectChildWriter(target),
			onWrite:     func() { observed++ },
		}

		err := copyPayloadStream(w, bytes.NewReader([]byte("ignored")))
		require.ErrorIs(t, err, streamErr)
		require.Equal(t, 1, observed)

		n, err := copyPayloadStreamBuffer(w, bytes.NewReader([]byte("ignored")), nil)
		require.ErrorIs(t, err, streamErr)
		require.EqualValues(t, 64, n)
		require.Equal(t, 2, observed)
	})

	t.Run("onWrite does not fire when n == 0", func(t *testing.T) {
		zeroErr := errors.New("failed before writing")
		for _, tc := range []struct {
			name string
			err  error
		}{
			{name: "empty stream"},
			{name: "error before write", err: zeroErr},
		} {
			t.Run(tc.name, func(t *testing.T) {
				target := &recordingChunkStreamWriter{
					streamFn: func(io.Reader) (uint64, error) {
						return 0, tc.err
					},
				}
				var observed int
				w := chunkWriteObserver{
					ChunkWriter: target,
					onWrite:     func() { observed++ },
				}

				n, err := copyPayloadStreamBuffer(w, bytes.NewReader(nil), nil)
				require.Equal(t, tc.err, err)
				require.Zero(t, n)
				require.Zero(t, observed)
			})
		}
	})

	t.Run("falls back to WriteChunk for non-streaming writers", func(t *testing.T) {
		payload := []byte("fallback payload")

		simple := NewSimpleObjectWriter()
		var simpleObserved int
		err := copyPayloadStream(chunkWriteObserver{
			ChunkWriter: newDirectChildWriter(simple),
			onWrite:     func() { simpleObserved++ },
		}, bytes.NewReader(payload))
		require.NoError(t, err)
		require.Equal(t, payload, simple.Object().Payload())
		require.Equal(t, 1, simpleObserved)

		var rec chunkLenRecorder
		n, err := copyPayloadStreamBuffer(&rec, bytes.NewReader(payload), make([]byte, 5))
		require.NoError(t, err)
		require.EqualValues(t, len(payload), n)
		require.Equal(t, []int{5, 5, 5, 1}, rec.lens)
	})
}
