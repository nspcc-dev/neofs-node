package grpc

// DefaultChunkSize is the expected payload chunk length for gRPC streams,
// leaving headroom for framing headers to fit within 256 KiB buffers.
const DefaultChunkSize = 254 << 10
