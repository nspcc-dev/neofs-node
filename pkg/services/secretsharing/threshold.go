package secretsharing

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/util"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
	"github.com/smartcontractkit/tdh2/go/tdh2/tdh2easy"
)

// Committee is public configuration. A new key or composition must use a new epoch.
type Committee struct {
	Epoch     uint64
	Threshold uint8
	Size      uint8
	PublicKey []byte
}

// Commitment pins the exact configuration to the record on chain.
func (c Committee) Commitment() [32]byte {
	encoded, _ := json.Marshal(c)
	return sha256.Sum256(encoded)
}

func (c Committee) key() (*tdh2easy.PublicKey, error) {
	if c.Epoch == 0 || c.Threshold < 2 || c.Threshold > c.Size || len(c.PublicKey) == 0 {
		return nil, errors.New("invalid committee")
	}
	var pk tdh2easy.PublicKey
	if err := pk.Unmarshal(c.PublicKey); err != nil {
		return nil, fmt.Errorf("decode committee key: %w", err)
	}
	return &pk, nil
}

// MakeCapsule wraps the record's data key for later threshold issuance.
func MakeCapsule(c Committee, id ID, key DataKey) ([]byte, error) {
	pub, err := c.key()
	if err != nil {
		return nil, err
	}
	capsule, err := tdh2easy.EncryptWithLabel(pub, key[:], capsuleLabel(c, id))
	if err != nil {
		return nil, err
	}
	return capsule.Marshal()
}

func capsuleLabel(c Committee, id ID) [32]byte {
	pin := c.Commitment()
	return digestParts("NeoFS threshold capsule v1", pin[:], id[:])
}

func recordCapsule(s contractrpc.ThresholdRecord, c Committee, id ID, pub *tdh2easy.PublicKey) (*tdh2easy.Ciphertext, error) {
	if s.Committee != c.Commitment() {
		return nil, errors.New("committee commitment mismatch")
	}
	return parseCapsule(c, id, pub, s.Capsule)
}

func parseCapsule(c Committee, id ID, pub *tdh2easy.PublicKey, capsule []byte) (*tdh2easy.Ciphertext, error) {
	var ciphertext tdh2easy.Ciphertext
	if err := ciphertext.UnmarshalVerify(capsule, pub); err != nil {
		return nil, fmt.Errorf("verify capsule: %w", err)
	}
	if ciphertext.Label() != capsuleLabel(c, id) {
		return nil, errors.New("capsule label mismatch")
	}
	return &ciphertext, nil
}

func digestParts(domain string, parts ...[]byte) [32]byte {
	h := sha256.New()
	h.Write([]byte(domain))
	h.Write([]byte{0})
	for _, part := range parts { // all parts have fixed lengths within each domain
		h.Write(part)
	}
	return [32]byte(h.Sum(nil))
}

func chainShareContext(genesis util.Uint256, contract util.Uint160, record contractrpc.ThresholdRecord, requestID util.Uint256, id ID, pub *keys.PublicKey) []byte {
	capsuleHash := sha256.Sum256(record.Capsule)
	ciphertextHash := sha256.Sum256(record.Ciphertext)
	info := digestParts("NeoFS on-chain share response v1", genesis[:], contract[:], requestID[:], id[:],
		record.Committee[:], capsuleHash[:], ciphertextHash[:], pub.Bytes())
	return info[:]
}
