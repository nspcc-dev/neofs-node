package putsvc

import (
	"io"

	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	"golang.org/x/sync/semaphore"
)

// ecPipeline lets the slicer prepare one child while placing its predecessor.
// Only the stream goroutine swaps targets. Each target owns its EC buffers.
type ecPipeline struct {
	*distributedTarget
	spare   *distributedTarget
	budget  *semaphore.Weighted
	pending <-chan error
}

func (p *ecPipeline) prepare(hdr *object.Object, r io.Reader) error {
	select {
	case err := <-p.pending:
		p.pending = nil
		if err != nil {
			return err
		}
	default:
	}
	return p.modifyECParentObject(hdr, r)
}

func (p *ecPipeline) wait() error {
	if p == nil || p.pending == nil {
		return nil
	}
	err := <-p.pending
	p.pending = nil
	return err
}

func (p *ecPipeline) Close() (oid.ID, error) {
	t := p.distributedTarget
	// Only preparation may overlap. A failed placement must not leave
	// any parts of the next child in storage.
	if err := p.wait(); err != nil {
		t.resetECParts()
		return oid.ID{}, err
	}
	if p.spare == nil || len(t.encodedECParts) == 0 {
		return t.Close()
	}

	// Bound the total encoded payload in background placements per service.
	// Under load keep the synchronous path instead of queuing more work.
	parts := t.encodedECParts[0]
	size := int64(len(parts)) * int64(len(parts[0]))
	if !p.budget.TryAcquire(size) {
		return t.Close()
	}

	// The slicer still owns the header, including the first child's parent.
	// Payload bytes are already private to the target.
	id := t.obj.GetID()
	var hdr object.Object
	t.obj.CopyTo(&hdr)
	t.obj = &hdr
	p.distributedTarget, p.spare = p.spare, t
	// A failed receive can abandon the stream without calling Close.
	done := make(chan error, 1)
	p.pending = done
	go func() {
		_, err := t.Close()
		p.budget.Release(size)
		done <- err
	}()
	return id, nil
}
