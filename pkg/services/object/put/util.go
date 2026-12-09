package putsvc

import (
	"crypto/sha256"
	"fmt"
	"io"
	"slices"
	"strings"

	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/netmap"
	"github.com/nspcc-dev/neofs-sdk-go/object"
)

var emptyDataSHA256Hash = sha256.Sum256(nil)

func localNodeInSets(n NeoFSNetwork, ss [][]netmap.NodeInfo) bool {
	return slices.ContainsFunc(ss, func(s []netmap.NodeInfo) bool {
		return localNodeInSet(n, s)
	})
}

func localNodeInSet(n NeoFSNetwork, nodes []netmap.NodeInfo) bool {
	return slices.ContainsFunc(nodes, func(node netmap.NodeInfo) bool {
		return n.IsLocalNodePublicKey(node.PublicKey())
	})
}

func newCompletionError(cause error, incomplete bool) error {
	if incomplete {
		var inc = new(apistatus.Incomplete)
		inc.SetMessage(cause.Error())
		return inc
	}

	return cause
}

func addressLogString(ni netmap.NodeInfo) string {
	return strings.Join(slices.Collect(ni.NetworkEndpoints()), ", ")
}

type bytesWriterTo []byte

func (x bytesWriterTo) WriteTo(w io.Writer) (int64, error) {
	n, err := w.Write(x)
	return int64(n), err
}

func concatPayloadChunksIntoObject(header *object.Object, chunks [][]byte) {
	if len(chunks) == 0 {
		return
	}

	if len(chunks) == 1 {
		header.SetPayload(chunks[0])
		return
	}

	header.SetPayload(slices.Concat(chunks...))
}

func newNonEmptyPayloadError(objType object.Type) error {
	return newBadRequestError(fmt.Sprintf("non-empty payload of object of %s type", objType))
}

func wrapBadRequestError(cause error) error {
	return newBadRequestError(cause.Error())
}

func newBadRequestError(cause string) error {
	var res apistatus.BadRequest
	res.SetMessage(cause)
	return res
}
