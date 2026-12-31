package container

import (
	"testing"

	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	embeddedcontracts "github.com/nspcc-dev/neofs-contract/contracts"
	fschaincontracts "github.com/nspcc-dev/neofs-node/pkg/morph/contracts"
	"github.com/stretchr/testify/require"
)

func TestParsePutReportStatisticsMethod(t *testing.T) {
	var (
		cID     = make([]byte, 32)
		nodeKey = make([]byte, 33)
	)
	cID[0] = 1
	nodeKey[0] = 2

	ev, err := ParsePutReport(newTestNotaryEvent(t, fschaincontracts.PutStatisticsContainerReportMethod,
		cID, int64(4096), int64(12), nodeKey))
	require.NoError(t, err)

	rep, ok := ev.(Report)
	require.True(t, ok)
	require.Equal(t, cID, rep.CID)
	require.Equal(t, int64(4096), rep.StorageSize)
	require.Equal(t, int64(12), rep.ObjectsNumber)
	require.Equal(t, nodeKey, rep.NodeKey)
	require.NotNil(t, rep.NotaryRequest)
}

func TestParsePutReportMatchesStatisticsContract(t *testing.T) {
	cs, err := embeddedcontracts.GetFS()
	require.NoError(t, err)

	for _, c := range cs {
		if c.Manifest.Name != "NeoFS Statistics" {
			continue
		}
		for _, m := range c.Manifest.ABI.Methods {
			if m.Name != fschaincontracts.PutStatisticsContainerReportMethod {
				continue
			}

			args := make([]any, len(m.Parameters))
			for i, p := range m.Parameters {
				if p.Type == smartcontract.IntegerType {
					args[i] = int64(1)
				} else {
					args[i] = []byte{1}
				}
			}
			_, err := ParsePutReport(newTestNotaryEvent(t, m.Name, args...))
			require.NoError(t, err)
			return
		}
		t.Fatalf("method %s not found in statistics contract manifest", fschaincontracts.PutStatisticsContainerReportMethod)
	}
	t.Fatal("statistics contract not found")
}
