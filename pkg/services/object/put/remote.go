package putsvc

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	clientcore "github.com/nspcc-dev/neofs-node/pkg/core/client"
	"github.com/nspcc-dev/neofs-node/pkg/services/object/util"
	"github.com/nspcc-dev/neofs-sdk-go/client"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	neofsecdsa "github.com/nspcc-dev/neofs-sdk-go/crypto/ecdsa"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	protoencoding "github.com/nspcc-dev/neofs-sdk-go/proto/encoding"
	protoobject "github.com/nspcc-dev/neofs-sdk-go/proto/object"
	"github.com/nspcc-dev/neofs-sdk-go/proto/protobuf"
	protorefs "github.com/nspcc-dev/neofs-sdk-go/proto/refs"
	protostatus "github.com/nspcc-dev/neofs-sdk-go/proto/status"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"google.golang.org/grpc"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/encoding/protowire"
)

// RemoteSender represents utility for
// sending an object to a remote host.
type RemoteSender struct {
	keyStorage *util.KeyStorage

	clientConstructor ClientConstructor
}

const maxReplicateV2PayloadChunkLen = 256 << 10

func putObjectToNode(ctx context.Context, nodeInfo netmap.NodeInfo, obj *object.Object,
	keyStorage *util.KeyStorage, clientConstructor ClientConstructor, commonPrm *util.CommonPrm) error {
	var opts client.PrmObjectPutInit
	opts.MarkLocal()

	key, err := keyStorage.GetKey(nil)
	if err != nil {
		return fmt.Errorf("could not receive local node's private key: %w", err)
	}

	if tokV2 := commonPrm.SessionTokenV2(); tokV2 != nil {
		// For V2 tokens, the key is stored as the subjects
		if keyForSession, err := keyStorage.GetKeyBySubjects(tokV2.Subjects()); err == nil {
			key = keyForSession
		}
		opts.WithinSessionV2(*tokV2)
	} else if tok := commonPrm.SessionToken(); tok != nil {
		authUser, err := tok.AuthUser()
		if err != nil {
			return fmt.Errorf("could not get session auth user: %w", err)
		}
		key, err = keyStorage.GetKey(&authUser)
		if err != nil {
			return fmt.Errorf("could not receive private key: %w", err)
		}
		opts.WithinSession(*tok)
	}

	c, err := clientConstructor.Get(ctx, nodeInfo)
	if err != nil {
		return fmt.Errorf("could not create SDK client %s: %w", addressLogString(nodeInfo), err)
	}

	if bt := commonPrm.BearerToken(); bt != nil {
		opts.WithBearerToken(*bt)
	}

	w, err := c.ObjectPutInit(ctx, *obj, user.NewAutoIDSigner(*key), opts)
	if err != nil {
		return fmt.Errorf("could not put object to %s: init object writing on client: %w", addressLogString(nodeInfo), err)
	}

	_, err = w.Write(obj.Payload())
	if err != nil {
		return fmt.Errorf("could not put object to %s: write object payload into stream: %w", addressLogString(nodeInfo), err)
	}

	err = w.Close()
	if err != nil {
		if ce, ok := c.(interface {
			ReportError(error)
		}); ok {
			ce.ReportError(err)
		}
		return fmt.Errorf("could not put object to %s: finish object stream: %w", addressLogString(nodeInfo), err)
	}

	return nil
}

// NewRemoteSender creates, initializes and returns new RemoteSender instance.
func NewRemoteSender(keyStorage *util.KeyStorage, cons ClientConstructor) *RemoteSender {
	return &RemoteSender{
		keyStorage:        keyStorage,
		clientConstructor: cons,
	}
}

// ReplicateObjectToNode copies binary-encoded NeoFS object from the given
// [io.ReadSeeker] into local storage of the node described by specified
// [netmap.NodeInfo].
func (s *RemoteSender) ReplicateObjectToNode(ctx context.Context, id oid.ID, src io.ReadSeeker, nodeInfo netmap.NodeInfo) error {
	key, err := s.keyStorage.GetKey(nil)
	if err != nil {
		return fmt.Errorf("fetch local node's private key: %w", err)
	}

	c, err := s.clientConstructor.Get(ctx, nodeInfo)
	if err != nil {
		return fmt.Errorf("init NeoFS API client of the remote node: %w", err)
	}

	_, err = c.ReplicateObject(ctx, id, src, (*neofsecdsa.Signer)(key), false)
	if err != nil {
		return fmt.Errorf("copy object using NeoFS API client of the remote node: %w", err)
	}

	return nil
}

func sendReplicationRequestToNode(ctx context.Context, conn clientcore.MultiAddressClient, req []byte) ([]byte, error) {
	var res []byte
	return res, conn.ForAnyGRPCConn(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		// this will be changed during NeoFS API Go deprecation. Code most likely be
		// placed in SDK
		var resp protoobject.ReplicateResponse
		err := conn.Invoke(ctx, protoobject.ObjectService_Replicate_FullMethodName, mem.SliceBuffer(req), &resp, grpc.ForceCodecV2(protobuf.BufferedCodec{}))
		if err != nil {
			return newAPICallError(protoobject.ObjectService_Replicate_FullMethodName, err)
		}
		res, err = replicationResultFromResponse(&resp)
		return err
	})
}

func encodeReplicateV2InitRequest(signer neofscrypto.Signer, id oid.ID, hdr []byte, signObjectMeta bool) (mem.BufferSlice, *[]byte, error) {
	sig, err := signer.Sign(id[:])
	if err != nil {
		return nil, nil, fmt.Errorf("sign object ID: %w", err)
	}

	pubKey := neofscrypto.PublicKeyBytes(signer.Public())
	sigScheme := signer.Scheme()

	sigLen := protorefs.CalculateSignatureLength(pubKey, sig, sigScheme)

	suffixLen := protoencoding.SizeEmbeddedLENField(protoobject.FieldReplicateV2RequestInitSignature, sigLen)
	suffixLen += protoencoding.SizeBool(protoobject.FieldReplicateV2RequestInitSignObject, signObjectMeta)

	hdrPrefixLen := protoencoding.SizeVarint(protoobject.FieldReplicateV2RequestInitObject, len(hdr))

	initLen := hdrPrefixLen + len(hdr) + suffixLen

	prefixLen := protoencoding.SizeVarint(protoobject.FieldReplicateV2RequestInit, initLen) + hdrPrefixLen

	initReqBufItem := defaultGRPCBufferPool.Get(prefixLen + suffixLen)

	initReqBuf := *initReqBufItem

	off := protoencoding.WriteTagAndLength(initReqBuf, protoobject.FieldReplicateV2RequestInit, initLen)
	off += protoencoding.WriteTagAndLength(initReqBuf[off:], protoobject.FieldReplicateV2RequestInitObject, len(hdr))

	writeSigFn := func(buf []byte) int {
		return protorefs.WriteSignature(buf, pubKey, sig, sigScheme)
	}
	off += protoencoding.WriteMessageField(initReqBuf[off:], protoobject.FieldReplicateV2RequestInitSignature, sigLen, writeSigFn)
	protoencoding.MarshalToBool(initReqBuf[off:], protoobject.FieldReplicateV2RequestInitSignObject, signObjectMeta)

	return mem.BufferSlice{
		mem.SliceBuffer(initReqBuf[:prefixLen]),
		mem.SliceBuffer(hdr),
		mem.SliceBuffer(initReqBuf[prefixLen:]),
	}, initReqBufItem, nil
}

type replicateV2InitRequest struct {
	bufferSlice mem.BufferSlice
	poolItem    *[]byte
	encodeError error
}

// Must not be called concurrently.
func (x *replicateV2InitRequest) reset() {
	if x.bufferSlice == nil {
		return
	}
	defaultGRPCBufferPool.Put(x.poolItem)
	x.bufferSlice = nil
	x.encodeError = nil
}

func (x *replicateV2InitRequest) encodeLocked(signer neofscrypto.Signer, id oid.ID, hdr []byte, signMeta bool) (mem.BufferSlice, error) {
	if x.bufferSlice != nil || x.encodeError != nil {
		return x.bufferSlice, x.encodeError
	}

	x.bufferSlice, x.poolItem, x.encodeError = encodeReplicateV2InitRequest(signer, id, hdr, signMeta)
	if x.encodeError != nil {
		return nil, x.encodeError
	}

	return x.bufferSlice, nil
}

func (x *replicateV2InitRequest) encode(mtx *sync.RWMutex, signer neofscrypto.Signer, id oid.ID, hdr []byte, signMeta bool) (mem.BufferSlice, error) {
	if mtx == nil {
		return x.encodeLocked(signer, id, hdr, signMeta)
	}

	mtx.RLock()
	if bs := x.bufferSlice; bs != nil {
		mtx.RUnlock()
		return bs, nil
	}
	if err := x.encodeError; err != nil {
		mtx.RUnlock()
		return nil, err
	}
	mtx.RUnlock()

	mtx.Lock()
	defer mtx.Unlock()

	return x.encodeLocked(signer, id, hdr, signMeta)
}

func (t *distributedTarget) replicateV2(ctx context.Context, reqMtx *sync.RWMutex, req *replicateV2InitRequest, id oid.ID, hdr []byte, payload []byte, conn clientcore.MultiAddressClient) ([]byte, error) {
	initReqBuffers, err := req.encode(reqMtx, t.localNodeSigner, id, hdr, t.metainfoConsistencyAttr != "")
	if err != nil {
		return nil, err
	}

	return sendReplicationV2RequestToNode(ctx, conn, initReqBuffers, payload)
}

func sendReplicationV2RequestToNode(ctx context.Context, conn clientcore.MultiAddressClient, initReqBuffers mem.BufferSlice, payload []byte) ([]byte, error) {
	var res []byte

	err := conn.ForAnyGRPCConn(ctx, func(ctx context.Context, conn *grpc.ClientConn) error {
		stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true}, protoobject.ObjectService_ReplicateV2_FullMethodName,
			grpc.ForceCodecV2(protobuf.BufferedCodec{}),
		)
		if err != nil {
			return newAPICallError(protoobject.ObjectService_ReplicateV2_FullMethodName, err)
		}

		err = stream.SendMsg(initReqBuffers)
		if err != nil {
			return fmt.Errorf("send initial request: %w", err)
		}

		for chunk := range slices.Chunk(payload, maxReplicateV2PayloadChunkLen) {
			prefixLen := 1 + protowire.SizeVarint(uint64(len(chunk)))

			prefixBufItem := defaultGRPCBufferPool.Get(prefixLen)
			prefixBuf := *prefixBufItem

			prefixBuf[0] = protobuf.TagBytes2
			binary.PutUvarint(prefixBuf[1:], uint64(len(chunk)))

			err = stream.SendMsg(mem.BufferSlice{mem.NewBuffer(prefixBufItem, defaultGRPCBufferPool), mem.SliceBuffer(chunk)})
			if err != nil {
				if errors.Is(err, io.EOF) {
					res, err = replicationV2ResultFromStream(stream)
					return err
				}
				return fmt.Errorf("send chunk request: %w", err)
			}
		}

		err = stream.CloseSend()
		if err != nil {
			return fmt.Errorf("close stream: %w", err)
		}

		res, err = replicationV2ResultFromStream(stream)
		return err
	})

	return res, err
}

func newAPICallError(method string, cause error) error {
	return fmt.Errorf("API transport (op=%s): %w", method, cause)
}

func replicationV2ResultFromStream(stream grpc.ClientStream) ([]byte, error) {
	var resp protoobject.ReplicateV2Response

	err := stream.RecvMsg(&resp)
	if err != nil {
		return nil, fmt.Errorf("receive message from stream: %w", err)
	}

	return handleReplicationResultFromResponse(resp.Status, resp.ObjectSignature)
}

func replicationResultFromResponse(m *protoobject.ReplicateResponse) ([]byte, error) {
	return handleReplicationResultFromResponse(m.GetStatus(), m.GetObjectSignature())
}

func handleReplicationResultFromResponse(st *protostatus.Status, sig []byte) ([]byte, error) {
	err := apistatus.ToError(st)
	if err == nil {
		return sig, nil
	}
	if errors.Is(err, apistatus.ErrIncomplete) {
		// Replication stores one replica; a partial result does not confirm it.
		return nil, errors.New("unexpected replication status: " + err.Error())
	}
	return nil, err
}
