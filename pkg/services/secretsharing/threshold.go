package secretsharing

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/drand/kyber/util/random"
	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
	"github.com/smartcontractkit/tdh2/go/tdh2/tdh2"
)

// Committee holds the public threshold configuration and key.
type Committee struct {
	Epoch     uint64
	Threshold uint8
	Size      uint8
	PublicKey []byte
}

// ReadActiveCommittee reads and validates the active committee descriptor.
func ReadActiveCommittee(reader *contractrpc.ContractReader) (Committee, error) {
	active, err := reader.GetActiveCommittee()
	if err != nil {
		return Committee{}, err
	}
	pin := sha256.Sum256(active.Descriptor)
	if !bytes.Equal(active.Commitment, pin[:]) {
		return Committee{}, errors.New("invalid active committee commitment")
	}
	var c Committee
	if err := json.Unmarshal(active.Descriptor, &c); err != nil {
		return Committee{}, fmt.Errorf("decode active committee: %w", err)
	}
	if c.Epoch != 1 || c.Commitment() != pin {
		return Committee{}, errors.New("unexpected DKG descriptor")
	}
	if _, err := c.key(); err != nil {
		return Committee{}, err
	}
	return c, nil
}

// Commitment pins the exact configuration to the record on chain.
func (c Committee) Commitment() [32]byte {
	encoded, _ := json.Marshal(c)
	return sha256.Sum256(encoded)
}

func (c Committee) key() (*tdh2.PublicKey, error) {
	if c.Epoch == 0 || c.Size == 0 || int(c.Threshold) != smartcontract.GetDefaultHonestNodeCount(int(c.Size)) || len(c.PublicKey) == 0 {
		return nil, errors.New("invalid committee")
	}
	var pk tdh2.PublicKey
	if err := pk.Unmarshal(c.PublicKey); err != nil {
		return nil, fmt.Errorf("decode committee key: %w", err)
	}
	return &pk, nil
}

// MakeCapsule encrypts the record's data key to the committee.
func MakeCapsule(c Committee, id ID, key DataKey) ([]byte, error) {
	pub, err := c.key()
	if err != nil {
		return nil, err
	}
	label := capsuleLabel(c, id)
	capsule, err := tdh2.Encrypt(pub, key[:], label[:], random.New())
	if err != nil {
		return nil, err
	}
	return capsule.Marshal()
}

func capsuleLabel(c Committee, id ID) [32]byte {
	pin := c.Commitment()
	return digestParts("NeoFS threshold capsule v1", pin[:], id[:])
}

func recordCapsule(s contractrpc.ThresholdRecord, c Committee, id ID, pub *tdh2.PublicKey) (*tdh2.Ciphertext, error) {
	if s.Committee != c.Commitment() {
		return nil, errors.New("committee commitment mismatch")
	}
	return parseCapsule(c, id, pub, s.Capsule)
}

func parseCapsule(c Committee, id ID, pub *tdh2.PublicKey, capsule []byte) (*tdh2.Ciphertext, error) {
	var ciphertext tdh2.Ciphertext
	if err := ciphertext.Unmarshal(capsule); err != nil {
		return nil, fmt.Errorf("decode capsule: %w", err)
	}
	if err := ciphertext.Verify(pub); err != nil {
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
