package getsvc

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"io"

	"github.com/nspcc-dev/neofs-node/pkg/local_object_storage/blobstor"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	"go.uber.org/zap"
)

type statusError struct {
	status int
	err    error
}

type execCtx struct {
	svc *Service

	ctx context.Context

	prm          rangePrm
	payloadRange blobstor.PayloadRange

	statusError

	infoSplit *object.SplitInfo

	// If debug level is enabled, all messages also include info about processing request.
	log *zap.Logger

	collectedHeader *object.Object
	collectedReader io.ReadCloser

	curOff uint64

	head bool

	// range assembly (V1 split) helpers
	lastChildID    oid.ID
	lastChildRange object.Range

	nodeLists [][]netmap.NodeInfo
	repRules  []uint

	// responseStarted is set to true after the first response bytes are
	// successfully written. If an error occurs after that, the stream is
	// already corrupted and no retry should be attempted.
	responseStarted bool

	localGetBuffer               []byte
	submitLocalGetStreamFn       SubmitStreamFunc
	interceptLocalHeaderBinaryFn func([]byte) error

	headTransportFn      HeadTransportFunc
	submitHeadResponseFn SubmitHeadResponseFunc

	getTransportFn GetTransportFunc

	payloadOnly bool
	recheckEACL bool

	// collectOnly keeps one fetched stream and skips writing/assembly.
	// Virtual children are reported to the caller, not assembled recursively.
	collectOnly bool

	// collectDst receives collectOnly result from Service.get.
	collectDst *collectResult
}

type collectResult struct {
	hdr *object.Object
	rc  io.ReadCloser
}

type execOption func(*execCtx)

const (
	statusUndefined int = iota
	statusOK
	statusVIRTUAL
	statusAPIResponse
	statusNotFound
)

func headOnly(transportFn HeadTransportFunc, submitResponseFn SubmitHeadResponseFunc) execOption {
	return func(c *execCtx) {
		c.head = true
		c.headTransportFn = transportFn
		c.submitHeadResponseFn = submitResponseFn
	}
}

func withPayloadRange(r *object.Range) execOption {
	return func(c *execCtx) {
		if r == nil {
			c.payloadRange = blobstor.PayloadRange{}
			return
		}
		c.payloadRange = blobstor.NewPayloadRange(r.GetOffset(), r.GetLength())
	}
}

func withPayloadRangePrm(r blobstor.PayloadRange) execOption {
	return func(c *execCtx) {
		c.payloadRange = r
	}
}

func withPayloadOnly(v bool) execOption {
	return func(c *execCtx) {
		c.payloadOnly = v
	}
}

func withEACLRecheck(v bool) execOption {
	return func(c *execCtx) {
		c.recheckEACL = v
	}
}

func withLogger(l *zap.Logger) execOption {
	return func(ctx *execCtx) {
		ctx.log = l
	}
}

func withCollectOnlyResult(dst *collectResult) execOption {
	return func(ctx *execCtx) {
		ctx.collectOnly = true
		ctx.collectDst = dst
	}
}

func withPreSortedContainerNodes(nodeLists [][]netmap.NodeInfo, repRules []uint) execOption {
	return func(ctx *execCtx) {
		ctx.nodeLists = nodeLists
		ctx.repRules = repRules
	}
}

func withLocalGetBuffer(buf []byte, submitStreamFn SubmitStreamFunc, interceptHeaderBinaryFn func([]byte) error) execOption {
	return func(ctx *execCtx) {
		ctx.localGetBuffer = buf
		ctx.submitLocalGetStreamFn = submitStreamFn
		ctx.interceptLocalHeaderBinaryFn = interceptHeaderBinaryFn
	}
}

func withGetTransportFunc(f GetTransportFunc) execOption {
	return func(ctx *execCtx) {
		ctx.getTransportFn = f
	}
}

func (exec *execCtx) setLogger(l *zap.Logger) {
	if l.Level() != zap.DebugLevel {
		exec.log = l
		return
	}

	reqFields := []zap.Field{
		zap.Stringer("address", exec.address()),
		zap.Bool("raw", exec.isRaw()),
		zap.Bool("local", exec.isLocal()),
		zap.Bool("with session", exec.prm.common.SessionToken() != nil),
		zap.Bool("with bearer", exec.prm.common.BearerToken() != nil),
	}

	switch {
	case exec.headOnly():
		reqFields = append(reqFields, zap.String("request", "HEAD"))
	case exec.hasPayloadRange():
		reqFields = append(reqFields, zap.String("request", "GET_RANGE"))
		if rng := exec.ctxRange(); rng != nil {
			reqFields = append(reqFields, zap.String("original range", prettyRange(rng)))
		}
	default:
		reqFields = append(reqFields, zap.String("request", "GET"))
	}

	exec.log = l.With(reqFields...)
}

func (exec execCtx) context() context.Context {
	return exec.ctx
}

func (exec execCtx) isLocal() bool {
	return exec.prm.common.LocalOnly()
}

func (exec execCtx) isRaw() bool {
	return exec.prm.raw
}

func (exec execCtx) address() oid.Address {
	return exec.prm.addr
}

// isChild checks if reading object is a parent of the given object.
// Object without reference to the parent, or with a zero parent object ID, is
// considered a child: such headers do not prove a different parent and upper
// level logic is responsible for selecting the requested object.
func (exec execCtx) isChild(obj *object.Object) bool {
	par := obj.Parent()
	if par == nil {
		return true
	}

	parAddr := par.Address()
	return parAddr.Object().IsZero() || equalAddresses(exec.address(), parAddr)
}

func (exec execCtx) key() (*ecdsa.PrivateKey, error) {
	if exec.prm.signerKey != nil {
		// the key has already been requested and
		// cached in the previous operations
		return exec.prm.signerKey, nil
	}

	key, err := exec.svc.keyStore.GetKey(nil)
	if err != nil {
		return nil, err
	}
	if tokV2 := exec.prm.common.SessionTokenV2(); tokV2 != nil {
		// For V2 tokens, the key is stored as the subjects
		if keyForSession, err := exec.svc.keyStore.GetKeyBySubjects(tokV2.Subjects()); err == nil {
			key = keyForSession
		} else if exec.svc.nnsResolver != nil {
			nodeUser := user.NewFromECDSAPublicKey(key.PublicKey)
			ok, authErr := tokV2.AssertAuthority(nodeUser, exec.svc.nnsResolver)
			if authErr != nil {
				return nil, fmt.Errorf("assert authority for session v2 token: %w", authErr)
			}
			if !ok {
				return nil, fmt.Errorf("session v2 token authority assertion failed")
			}
			// node key is already in key
		} else {
			return nil, fmt.Errorf("get key for session v2 token: %w", err)
		}
	} else if tok := exec.prm.common.SessionToken(); tok != nil {
		authUser, err := tok.AuthUser()
		if err != nil {
			return nil, fmt.Errorf("could not get session auth user: %w", err)
		}
		key, err = exec.svc.keyStore.GetKey(&authUser)
		if err != nil {
			return nil, err
		}
	}

	return key, nil
}

func (exec *execCtx) canAssemble() bool {
	return !exec.isRaw() && !exec.headOnly()
}

func (exec *execCtx) splitInfo() *object.SplitInfo {
	return exec.infoSplit
}

func (exec *execCtx) containerID() cid.ID {
	return exec.address().Container()
}

func (exec *execCtx) ctxRange() *object.Range {
	if exec.payloadRange.Mode != blobstor.PayloadRangeModeOffsetLength {
		return nil
	}
	off, ln := exec.payloadRange.First, exec.payloadRange.Second
	rng := object.NewRange()
	rng.SetOffset(off)
	rng.SetLength(ln)
	return rng
}

func (exec *execCtx) hasPayloadRange() bool {
	return exec.payloadRange.IsSet()
}

func (exec *execCtx) resolvePayloadRange() bool {
	if !exec.hasPayloadRange() {
		return true
	}
	if !exec.ensureCollectedHeader() {
		return false
	}

	resolved, err := exec.payloadRange.Resolved(exec.collectedHeader.PayloadSize())
	if err != nil {
		exec.status = statusAPIResponse
		exec.err = err
		return false
	}
	exec.payloadRange = resolved
	return true
}

func (exec *execCtx) headOnly() bool {
	return exec.head
}

// childFetchCtx is an immutable snapshot used by prefetch goroutines.
type childFetchCtx struct {
	svc *Service

	prm rangePrm
	cnr cid.ID

	payloadOnly bool

	log *zap.Logger
}

func (exec *execCtx) childFetchCtx() childFetchCtx {
	return childFetchCtx{
		svc: exec.svc,

		prm: exec.prm,
		cnr: exec.containerID(),

		payloadOnly: exec.payloadOnly,

		log: exec.log,
	}
}

// fetchChildStream fetches a single physical child stream. Virtual children are
// returned as statusVIRTUAL for the caller to handle.
func (c childFetchCtx) fetchChildStream(ctx context.Context, id oid.ID, rng *object.Range) (*object.Object, io.ReadCloser, statusError) {
	log := c.log
	if rng != nil {
		log = log.With(zap.String("child range", prettyRange(rng)))
	}

	p := c.prm
	// keep concurrent fetches race-free
	if p.common != nil {
		common := *p.common
		common.WithLocalOnly(false)
		p.common = &common
	}
	p.SetRange(rng)
	p.addr.SetContainer(c.cnr)
	p.addr.SetObject(id)

	var res collectResult
	se := c.svc.get(ctx, p.commonPrm,
		withPayloadRange(rng),
		withPayloadOnly(c.payloadOnly),
		withLogger(log),
		withCollectOnlyResult(&res),
	)
	if se.status != statusOK {
		return res.hdr, nil, se
	}

	if res.rc == nil {
		var payload []byte
		if res.hdr != nil {
			payload = res.hdr.Payload()
		}
		res.rc = io.NopCloser(bytes.NewReader(payload))
	}

	return res.hdr, res.rc, se
}

// copyChild fetches child object payload and streams it directly into current exec writer.
// Returns true if full payload (or requested range) was successfully written and, if requested, header validated.
func (exec *execCtx) copyChild(id oid.ID, rng *object.Range, withHdr bool) bool {
	log := exec.log
	if rng != nil {
		log = log.With(zap.String("child range", prettyRange(rng)))
	}

	childWriter := newDirectChildWriter(exec.prm.objWriter)

	p := exec.prm
	// keep concurrent fetches race-free
	if p.common != nil {
		c := *p.common
		c.WithLocalOnly(false)
		p.common = &c
	}
	p.objWriter = childWriter
	p.SetRange(rng)
	p.addr.SetContainer(exec.containerID())
	p.addr.SetObject(id)

	exec.statusError = exec.svc.get(exec.context(), p.commonPrm,
		withPayloadRange(rng),
		withPayloadOnly(exec.payloadOnly),
		withEACLRecheck(exec.recheckEACL),
		withLogger(log),
	)

	hdr := childWriter.hdr
	ok := exec.status == statusOK

	if ok && withHdr {
		if hdr == nil {
			exec.status = statusUndefined
			exec.err = errWrongChildHeader
			exec.log.Debug("missing child object header")
			return false
		}
		if !exec.isChild(hdr) {
			exec.status = statusUndefined
			exec.err = errWrongChildHeader
			exec.log.Debug("parent address in child object differs")
		}
	}

	return ok
}

func (exec *execCtx) headChild(id oid.ID) (*object.Object, bool) {
	p := exec.prm
	p.common = p.common.WithLocalOnly(false)
	p.addr.SetContainer(exec.containerID())
	p.addr.SetObject(id)

	prm := HeadPrm{
		commonPrm: p.commonPrm,
	}

	w := NewSimpleObjectWriter()
	prm.SetHeaderWriter(w)

	err := exec.svc.Head(exec.context(), prm)

	if err == nil {
		child := w.Object()

		if !exec.isChild(child) {
			exec.status = statusUndefined

			exec.log.Debug("parent address in child object differs")
		} else {
			exec.status = statusOK
			exec.err = nil
		}

		return child, true
	}
	exec.status = statusUndefined
	exec.err = err

	exec.log.Debug("could not get child object header",
		zap.Stringer("child ID", id),
		zap.Error(err),
	)

	return nil, false
}

func mergeSplitInfo(dst, src *object.SplitInfo) {
	if last := src.GetLastPart(); !last.IsZero() {
		dst.SetLastPart(last)
	}

	if link := src.GetLink(); !link.IsZero() {
		dst.SetLink(link)
	}

	if first := src.GetFirstPart(); !first.IsZero() {
		dst.SetFirstPart(first)
	}

	if splitID := src.SplitID(); splitID != nil {
		dst.SetSplitID(splitID)
	}
}

func (exec *execCtx) ensureCollectedHeader() bool {
	if exec.collectedHeader == nil {
		exec.status = statusUndefined
		exec.err = errors.New("missing object header")

		exec.log.Debug("could not write header",
			zap.Error(exec.err),
		)
		return false
	}
	return true
}

func (exec *execCtx) writeCollectedHeader() bool {
	// TODO: some payload-only paths can skip header collection, can be optimized.
	if !exec.ensureCollectedHeader() {
		return false
	}

	hdr := exec.collectedHeader.CutPayload()
	if exec.payloadOnly {
		if v, ok := exec.prm.objWriter.(HeaderValidator); ok {
			err := v.ValidateHeader(hdr)
			if err != nil {
				exec.err = err
				if errors.Is(err, apistatus.Error) {
					exec.status = statusAPIResponse
				} else {
					exec.status = statusUndefined
				}

				exec.log.Debug("could not validate header",
					zap.Error(err),
				)
				return false
			}
		}
		exec.status = statusOK
		exec.err = nil
		return true
	}

	err := exec.prm.objWriter.WriteHeader(hdr)

	if err == nil {
		exec.responseStarted = true
		exec.status = statusOK
		exec.err = nil
	} else {
		exec.status = statusUndefined
		exec.err = err

		exec.log.Debug("could not write header",
			zap.Error(err),
		)
	}

	return exec.status == statusOK
}

func (exec *execCtx) writeObjectPayload(obj *object.Object, reader io.ReadCloser) bool {
	if exec.headOnly() {
		return true
	}

	var err error
	if reader != nil {
		defer func() {
			err := reader.Close()
			if err != nil {
				exec.log.Debug("error while closing payload reader", zap.Error(err))
			}
		}()
		err = copyPayloadStream(chunkWriteObserver{
			ChunkWriter: exec.prm.objWriter,
			onWrite: func() {
				exec.responseStarted = true
			},
		}, reader)
	} else {
		err = exec.prm.objWriter.WriteChunk(obj.Payload())
		if err == nil && len(obj.Payload()) > 0 {
			exec.responseStarted = true
		}
	}

	if err == nil {
		exec.status = statusOK
		exec.err = nil
	} else {
		exec.status = statusUndefined
		exec.err = err

		exec.log.Debug("could not write payload chunk",
			zap.Error(err),
		)
	}

	return err == nil
}

func copyObject(w ObjectWriter, obj object.Object) error {
	if err := w.WriteHeader(&obj); err != nil {
		return fmt.Errorf("write header: %w", err)
	}

	if err := w.WriteChunk(obj.Payload()); err != nil {
		return fmt.Errorf("write payload: %w", err)
	}

	return nil
}

func copyObjectStream(w ObjectWriter, h object.Object, r io.Reader) error {
	if err := w.WriteHeader(&h); err != nil {
		return fmt.Errorf("write header: %w", err)
	}

	return copyPayloadStream(w, r)
}

// copyPayloadStream writes payload from stream to writer.
func copyPayloadStream(w ChunkWriter, r io.Reader) error {
	if sw, onWrite, ok := asChunkStreamWriter(w); ok {
		_, err := writeChunkStream(sw, onWrite, r)
		return err
	}

	buf := bufferPool.Get()
	defer bufferPool.Put(buf)

	_, err := copyPayloadStreamBuffer(w, r, *buf.(*[]byte))
	return err
}

func asChunkStreamWriter(w ChunkWriter) (ChunkStreamWriter, func(), bool) {
	var onWrite func()
	for {
		switch v := w.(type) {
		case chunkWriteObserver:
			onWrite = chainOnWrite(onWrite, v.onWrite)
			w = v.ChunkWriter
		case *directChildWriter:
			if v == nil {
				return nil, nil, false
			}
			w = v.ChunkWriter
		default:
			sw, ok := w.(ChunkStreamWriter)
			if !ok {
				return nil, nil, false
			}
			return sw, onWrite, true
		}
	}
}

func chainOnWrite(outer, inner func()) func() {
	if inner == nil {
		return outer
	}
	if outer == nil {
		return inner
	}
	return func() {
		inner()
		outer()
	}
}

func writeChunkStream(sw ChunkStreamWriter, onWrite func(), r io.Reader) (uint64, error) {
	n, err := sw.WriteChunkStream(r)
	if n > 0 && onWrite != nil {
		onWrite()
	}
	return n, err
}

type chunkWriteObserver struct {
	ChunkWriter
	onWrite func()
}

func (w chunkWriteObserver) WriteChunk(p []byte) error {
	if err := w.ChunkWriter.WriteChunk(p); err != nil {
		return err
	}
	if len(p) > 0 && w.onWrite != nil {
		w.onWrite()
	}
	return nil
}

// returns number of written bytes. Returns errResponseStreamFailure on w failure.
func copyPayloadStreamBuffer(w ChunkWriter, r io.Reader, buf []byte) (uint64, error) {
	if sw, onWrite, ok := asChunkStreamWriter(w); ok {
		return writeChunkStream(sw, onWrite, r)
	}

	for done := uint64(0); ; {
		n, err := r.Read(buf)
		if n > 0 {
			if writeErr := w.WriteChunk(buf[:n]); writeErr != nil {
				return done, fmt.Errorf("%w: %w", ErrResponseStreamFailure, writeErr)
			}
			done += uint64(n)
		}

		if errors.Is(err, io.EOF) {
			return done, nil
		}
		if err != nil {
			return done, fmt.Errorf("read next payload chunk: %w", err)
		}
	}
}

func (exec *execCtx) writeCollectedObject() {
	if ok := exec.writeCollectedHeader(); ok {
		exec.writeObjectPayload(exec.collectedHeader, exec.collectedReader)
	} else if exec.collectedReader != nil {
		if err := exec.collectedReader.Close(); err != nil {
			exec.log.Debug("error while closing payload reader", zap.Error(err))
		}
	}
}

// disableForwarding removes request forwarding closure from common
// parameters, so it won't be inherited in new execution contexts.
func (exec *execCtx) disableForwarding() {
	exec.getTransportFn = nil
	exec.headTransportFn = nil
}
