package secretsharing

import (
	"crypto/hpke"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/nspcc-dev/neo-go/pkg/util"
	sharing "github.com/nspcc-dev/neofs-node/pkg/services/secretsharing"
	"github.com/smartcontractkit/tdh2/go/tdh2/tdh2"
)

const participantVersion = 1

type participant struct {
	Version   byte
	Genesis   util.Uint256
	Contract  util.Uint160
	Signer    util.Uint160
	Session   util.Uint256
	Committee sharing.Committee
	Share     []byte // HPKE ciphertext for the IR signing key.
}

// shareContext returns the HPKE context that binds the share to the file metadata.
func (p *participant) shareContext() []byte {
	pin := p.Committee.Commitment()
	info := append([]byte("NeoFS IR participant share\x00"), p.Version)
	info = append(info, p.Genesis[:]...)
	info = append(info, p.Contract[:]...)
	info = append(info, p.Signer[:]...)
	info = append(info, p.Session[:]...)
	return append(info, pin[:]...)
}

// persist durably saves the encrypted private share.
func (r *Processor) persist(id util.Uint256, issuer sharing.ShareIssuer) error {
	data, err := issuer.Share.Marshal()
	if err != nil {
		return err
	}
	defer clear(data)
	saved := participant{
		Version: participantVersion, Genesis: r.genesis, Contract: r.hash,
		Signer: r.signer, Session: id, Committee: issuer.Committee,
	}
	saved.Share, err = hpke.Seal(r.storageKey.PublicKey(), hpke.HKDFSHA256(), hpke.AES256GCM(), saved.shareContext(), data)
	if err != nil {
		return fmt.Errorf("encrypt participant share: %w", err)
	}
	dir := filepath.Dir(r.path)
	f, err := os.CreateTemp(dir, ".dkg-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(saved)
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(f.Name(), r.path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// load returns the share for the given session, or nil if no matching share exists.
func (r *Processor) load(id util.Uint256, index int) (*sharing.ShareIssuer, error) {
	const maxFileSize = 64 << 10 // Public descriptor plus the local share and chain binding.
	f, err := os.Open(r.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 || info.Size() > maxFileSize {
		return nil, errors.New("expected a private regular participant file of at most 64 KiB")
	}
	var saved participant
	dec := json.NewDecoder(io.LimitReader(f, maxFileSize))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&saved); err != nil {
		return nil, fmt.Errorf("decode participant file: %w", err)
	}
	defer clear(saved.Share)
	if saved.Version != participantVersion {
		return nil, fmt.Errorf("unsupported participant file version %d", saved.Version)
	}
	if saved.Genesis != r.genesis || saved.Contract != r.hash || saved.Signer != r.signer {
		return nil, errors.New("participant file belongs to a different chain, contract or signer")
	}
	data, err := hpke.Open(r.storageKey, hpke.HKDFSHA256(), hpke.AES256GCM(), saved.shareContext(), saved.Share)
	if err != nil {
		return nil, fmt.Errorf("decrypt participant share: %w", err)
	}
	defer clear(data)
	if saved.Session != id {
		return nil, nil
	}
	issuer := &sharing.ShareIssuer{Committee: saved.Committee, Share: new(tdh2.PrivateShare)}
	if err := issuer.Share.Unmarshal(data); err != nil {
		return nil, err
	}
	if issuer.Share.Index() != index {
		issuer.Share.Clear()
		return nil, errors.New("participant share index mismatch")
	}
	if err := issuer.Validate(); err != nil {
		issuer.Share.Clear()
		return nil, err
	}
	return issuer, nil
}
