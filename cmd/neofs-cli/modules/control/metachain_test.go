package control

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEncodeRPCParams(t *testing.T) {
	b, err := encodeRPCParams(nil)
	require.NoError(t, err)
	require.Equal(t, `[]`, string(b))

	b, err = encodeRPCParams([]string{"123", "true", "0xabc", `"456"`, `[{"a":1}]`})
	require.NoError(t, err)
	require.JSONEq(t, `[123, true, "0xabc", "456", [{"a":1}]]`, string(b))
}
