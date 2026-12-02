package accounting

import (
	"math/big"
	"testing"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	protoaccounting "github.com/nspcc-dev/neofs-sdk-go/proto/accounting"
	protosession "github.com/nspcc-dev/neofs-sdk-go/proto/session"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

type mockTimeProvider struct{}

func (mockTimeProvider) Now() time.Time {
	return time.Now()
}

type testContract struct {
	balances map[user.ID]*big.Int
	decimal  uint32
}

func (t testContract) Decimals() (uint32, error) {
	return t.decimal, nil
}

func (t testContract) BalanceOf(id user.ID) (*big.Int, error) {
	b := t.balances[id]
	return b, nil
}

func TestServerRequestsWithoutSignature(t *testing.T) {
	const (
		magicNumber = 4827
		balance     = 389775
		decimals    = 8
	)
	var (
		ctx          = t.Context()
		usr          = usertest.ID()
		contractImpl = testContract{
			decimal: decimals,
			balances: map[user.ID]*big.Int{
				usr: big.NewInt(balance),
			},
		}
	)

	nodeKey, err := keys.NewPrivateKey()
	require.NoError(t, err)

	svc := New(&nodeKey.PrivateKey, magicNumber, contractImpl, mockTimeProvider{})

	t.Run("GetBalance", func(t *testing.T) {
		req := &protoaccounting.BalanceRequest{
			Body: &protoaccounting.BalanceRequest_Body{
				OwnerId: usr.ProtoMessage(),
			},
			MetaHeader: &protosession.RequestMetaHeader{
				ValidUntilTime: uint64(time.Now().Add(time.Minute).Unix()),
				Version:        version.Current().ProtoMessage(),
			},
			VerifyHeader: nil, // no signatures at all
		}

		resp, err := svc.Balance(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		require.True(t, proto.Equal(resp, &protoaccounting.BalanceResponse{
			Body: &protoaccounting.BalanceResponse_Body{
				Balance: &protoaccounting.Decimal{
					Value:     balance,
					Precision: decimals,
				},
			},
			MetaHeader: &protosession.ResponseMetaHeader{},
		}))
	})
}
