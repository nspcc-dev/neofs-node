package secretsharing

import (
	"crypto/ecdsa"
	"crypto/hpke"
	"errors"
	"fmt"

	"github.com/drand/kyber/util/random"
	"github.com/nspcc-dev/neo-go/pkg/util"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
	"github.com/smartcontractkit/tdh2/go/tdh2/lib/group/nist"
	"github.com/smartcontractkit/tdh2/go/tdh2/tdh2"
)

// ShareIssuer issues partial decryptions using one private share.
type ShareIssuer struct {
	Committee Committee
	Share     *tdh2.PrivateShare
}

// Validate checks that the participant's private share matches its committee.
func (i ShareIssuer) Validate() error {
	pub, err := i.Committee.key()
	if err != nil {
		return err
	}
	if i.Share == nil || i.Share.Index() < 0 || i.Share.Index() >= int(i.Committee.Size) {
		return errors.New("invalid private share")
	}

	// Prove the private share matches its verification key using a fresh local ciphertext.
	var zero [tdh2.InputSize]byte
	probe, err := tdh2.Encrypt(pub, zero[:], zero[:], random.New())
	if err != nil {
		return fmt.Errorf("encrypt private share self-check: %w", err)
	}
	share, err := probe.Decrypt(nist.NewP256(), i.Share, random.New())
	if err != nil {
		return fmt.Errorf("decrypt private share self-check: %w", err)
	}
	if err := tdh2.VerifyShare(pub, probe, share); err != nil {
		return fmt.Errorf("private share does not match committee public key: %w", err)
	}
	return nil
}

// EncryptResponse computes and encrypts the participant's contribution for a
// request. The caller must verify the live record policy before broadcasting.
func (i ShareIssuer) EncryptResponse(genesis util.Uint256, contract util.Uint160, record contractrpc.ThresholdRecord, requestID util.Uint256, request ShareRequest) ([]byte, error) {
	committeeKey, err := i.Committee.key()
	if err != nil {
		return nil, err
	}
	capsule, err := recordCapsule(record, i.Committee, request.Record, committeeKey)
	if err != nil {
		return nil, err
	}
	pub := request.PublicKey
	info := chainShareContext(genesis, contract, record, requestID, request.Record, pub)
	share, err := capsule.Decrypt(nist.NewP256(), i.Share, random.New())
	if err != nil {
		return nil, err
	}
	if err := tdh2.VerifyShare(committeeKey, capsule, share); err != nil {
		return nil, err
	}
	data, err := share.Marshal()
	if err != nil {
		return nil, err
	}
	recipient, err := (*ecdsa.PublicKey)(pub).ECDH()
	if err != nil {
		return nil, err
	}
	pk, err := hpke.NewDHKEMPublicKey(recipient)
	if err != nil {
		return nil, err
	}
	return hpke.Seal(pk, hpke.HKDFSHA256(), hpke.AES256GCM(), info, data)
}
