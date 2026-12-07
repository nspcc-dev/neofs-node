package secretsharing

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"

	"github.com/nspcc-dev/neo-go/pkg/util"
	contractrpc "github.com/nspcc-dev/neofs-contract/rpc/secretsharing"
)

// ID identifies a record before encryption and publication.
type ID [16]byte

// DataKey is the AES-256 key. Only its threshold capsule goes on-chain.
type DataKey [32]byte

const ciphertextContext = "neofs-secretsharing/v1/ciphertext\x00"

// NewRecordID generates a publication nonce and derives its issuer-bound ID.
func NewRecordID(issuer util.Uint160) (nonce [16]byte, id ID) {
	rand.Read(nonce[:])
	return nonce, ID(contractrpc.RecordID(issuer, nonce))
}

// Encrypt generates a data key and encrypts the secret for id locally.
func Encrypt(id ID, secret []byte) (DataKey, []byte, error) {
	var key DataKey
	rand.Read(key[:])
	aead, err := dataAEAD(&key)
	if err != nil {
		return DataKey{}, nil, err
	}
	return key, aead.Seal(nil, nil, secret, dataContext(id)), nil
}

// decrypt authenticates and decrypts a record with its unwrapped data key.
func decrypt(id ID, key *DataKey, ciphertext []byte) ([]byte, error) {
	aead, err := dataAEAD(key)
	if err != nil {
		return nil, err
	}
	return aead.Open(nil, nil, ciphertext, dataContext(id))
}

func dataAEAD(key *DataKey) (cipher.AEAD, error) {
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

func dataContext(id ID) []byte {
	return append([]byte(ciphertextContext), id[:]...)
}
