package getsvc

import (
	"sync"

	igrpc "github.com/nspcc-dev/neofs-node/internal/grpc"
)

var bufferPool = sync.Pool{
	New: func() any {
		b := make([]byte, igrpc.DefaultChunkSize)
		return &b
	},
}
