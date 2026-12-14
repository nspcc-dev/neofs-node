package getsvc

import (
	"bytes"
	"testing"

	igrpc "github.com/nspcc-dev/neofs-node/internal/grpc"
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
