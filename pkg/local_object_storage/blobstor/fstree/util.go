package fstree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"math"

	objectwire "github.com/nspcc-dev/neofs-node/internal/object"
	iprotobuf "github.com/nspcc-dev/neofs-sdk-go/proto/protobuf"
)

type nopReadCloser struct{}

func (nopReadCloser) Read([]byte) (int, error) { return 0, io.EOF }

func (nopReadCloser) Seek(int64, int) (int64, error) { return 0, io.EOF }

func (nopReadCloser) Close() error { return nil }

func checkTooBigRange(off, ln uint64) error {
	if off > math.MaxInt64 || ln > math.MaxInt64 { // 8 exabytes, amply
		return fmt.Errorf("range overflowing int64 is not supported by this server: off=%d,len=%d", off, ln)
	}
	return nil
}

type payloadReadSeekCloser struct {
	reader io.ReadSeekCloser
	pos    int64
}

func newPayloadReadSeekCloser(reader io.ReadSeekCloser) *payloadReadSeekCloser {
	return &payloadReadSeekCloser{reader: reader}
}

func (p *payloadReadSeekCloser) Read(b []byte) (int, error) {
	n, err := p.reader.Read(b)
	p.pos += int64(n)
	return n, err
}

func (p *payloadReadSeekCloser) Seek(offset int64, whence int) (int64, error) {
	var skip int64
	switch whence {
	case io.SeekStart:
		if offset < p.pos {
			return p.pos, fmt.Errorf("seek position %d is before current payload position %d", offset, p.pos)
		}
		skip = offset - p.pos
	case io.SeekCurrent:
		if offset < 0 {
			return p.pos, fmt.Errorf("negative seek offset %d", offset)
		}
		skip = offset
	case io.SeekEnd:
		return p.pos, fmt.Errorf("seeking from payload end is not supported")
	default:
		return p.pos, fmt.Errorf("invalid seek whence %d", whence)
	}

	if _, err := p.reader.Seek(skip, io.SeekCurrent); err != nil {
		return p.pos, fmt.Errorf("seek payload stream: %w", err)
	}
	p.pos += skip

	return p.pos, nil
}

func (p *payloadReadSeekCloser) Close() error {
	return p.reader.Close()
}

type prefixedReadSeekCloser struct {
	prefix *bytes.Reader
	rest   io.ReadSeekCloser
}

func newPrefixedReadSeekCloser(prefix []byte, f io.ReadSeekCloser) *prefixedReadSeekCloser {
	return &prefixedReadSeekCloser{prefix: bytes.NewReader(prefix), rest: f}
}

func (p *prefixedReadSeekCloser) Read(b []byte) (int, error) {
	var (
		prefBytes = min(len(b), p.prefix.Len())
		n         int
	)

	if prefBytes > 0 {
		k, _ := p.prefix.Read(b[:prefBytes]) // io.EOF can't happen because of prefBytes and bytes.Reader can't have other errors.
		n = k
	}

	k, err := p.rest.Read(b[prefBytes:])
	n += k
	return n, err
}

// Seek supports SeekCurrent and positive offsets only, allowing to skip some data.
func (p *prefixedReadSeekCloser) Seek(offset int64, whence int) (int64, error) {
	if whence != io.SeekCurrent || offset < 0 {
		panic("wrong prefixed reader seek")
	}
	var skipBytes = min(int64(p.prefix.Len()), offset)

	_, err := p.prefix.Seek(skipBytes, whence)
	if err != nil {
		return 0, fmt.Errorf("seeking bytes: %w", err)
	}

	return p.rest.Seek(offset-skipBytes, whence)
}

func (p *prefixedReadSeekCloser) Close() error {
	return p.rest.Close()
}

type limitedFileReader struct {
	io.ReadSeekCloser
	limit int64
}

func (l *limitedFileReader) Read(b []byte) (int, error) {
	if l.limit <= 0 {
		return 0, io.EOF
	}
	if int64(len(b)) > l.limit {
		b = b[:int(l.limit)]
	}
	n, err := l.ReadSeekCloser.Read(b)
	l.limit -= int64(n)
	return n, err
}

// Seek supports SeekCurrent and positive offsets only, allowing to skip some data.
func (l *limitedFileReader) Seek(offset int64, whence int) (int64, error) {
	if whence != io.SeekCurrent || offset < 0 {
		panic("wrong limited reader seek")
	}
	if offset > l.limit {
		return 0, io.EOF
	}
	_, err := l.ReadSeekCloser.Seek(offset, whence)
	if err == nil {
		l.limit -= offset
	}
	return 0, err
}

func makePayloadTag(payloadLen uint64) []byte {
	payloadTagLen := objectwire.CalculatePayloadFieldTagLength(payloadLen)
	payloadTag := make([]byte, payloadTagLen)
	payloadTag[0] = iprotobuf.TagBytes4
	if n := binary.PutUvarint(payloadTag[1:], payloadLen); n != payloadTagLen-1 {
		panic(fmt.Errorf("calculated %d varint bytes for %d but written %d", payloadTagLen-1, payloadTagLen, n))
	}
	return payloadTag
}
