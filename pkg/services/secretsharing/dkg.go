package secretsharing

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/cloudflare/circl/group"
	"github.com/drand/kyber"
	"github.com/drand/kyber/group/nist"
	"github.com/drand/kyber/share"
	"github.com/drand/kyber/share/dkg"
	"github.com/drand/kyber/sign/schnorr"
	"github.com/nspcc-dev/neo-go/pkg/smartcontract"
	"github.com/nspcc-dev/neo-go/pkg/util"
	tdhnist "github.com/smartcontractkit/tdh2/go/tdh2/lib/group/nist"
	"github.com/smartcontractkit/tdh2/go/tdh2/tdh2"
)

const (
	pointSize     = 65                  // Uncompressed P-256.
	dealSize      = pointSize + 32 + 16 // ECIES point, encrypted scalar and GCM tag.
	signatureSize = pointSize + 32      // Schnorr point and scalar.
)

// DKG holds one participant's private, single-use state. Each round consumes
// the previous round's confirmed packets in roster order, including our own.
// A failed round aborts the attempt; retransmit cached bytes, never rerun it.
type DKG struct {
	index     int
	size      int
	cfg       dkg.Config
	generator *dkg.DistKeyGenerator
	own       []byte
}

// NewDKG initializes a participant with a fresh session key.
func NewDKG(genesis util.Uint256, contract util.Uint160, id util.Uint256, index, size int) (*DKG, error) {
	if size <= 0 || size > math.MaxUint8 {
		return nil, errors.New("invalid DKG size")
	}
	if index < 0 || index >= size {
		return nil, errors.New("invalid DKG index")
	}
	suite := nist.NewBlakeSHA256P256()
	nonce := digestParts("NeoFS DKG v1", genesis.BytesBE(), contract.BytesBE(), id.BytesBE())
	secret := suite.Scalar().Pick(suite.RandomStream())
	key, err := suite.Point().Mul(secret, nil).MarshalBinary()
	if err != nil {
		return nil, err
	}
	return &DKG{index: index, size: size, own: key, cfg: dkg.Config{
		Suite: suite, Longterm: secret, Threshold: smartcontract.GetDefaultHonestNodeCount(size), FastSync: true,
		Nonce: nonce[:], Auth: schnorr.NewScheme(suite),
	}}, nil
}

// Packet returns the last outgoing packet, initially the public key.
func (d *DKG) Packet() []byte { return bytes.Clone(d.own) }

func (d *DKG) checkPackets(packets [][]byte) error {
	if len(packets) != d.size || !bytes.Equal(packets[d.index], d.own) {
		return errors.New("incomplete DKG round or mismatched local packet")
	}
	return nil
}

func (d *DKG) point(b []byte) (kyber.Point, error) {
	if len(b) != pointSize || b[0] != 4 {
		return nil, errors.New("invalid P-256 point encoding")
	}
	p := d.cfg.Suite.Point()
	if err := p.UnmarshalBinary(b); err != nil {
		return nil, err
	}
	if p.Equal(d.cfg.Suite.Point().Null()) {
		return nil, errors.New("identity point in DKG")
	}
	return p, nil
}

func (d *DKG) bundleSize() int {
	return d.cfg.Threshold*pointSize + (d.size-1)*dealSize + signatureSize
}

// Deals prepares the outgoing commitments and encrypted contributions.
func (d *DKG) Deals(keys [][]byte) error {
	if err := d.checkPackets(keys); err != nil {
		return err
	}
	for i, key := range keys {
		p, err := d.point(key)
		if err != nil {
			return fmt.Errorf("DKG key %d: %w", i, err)
		}
		for _, n := range d.cfg.NewNodes {
			if n.Public.Equal(p) {
				return errors.New("duplicate DKG public key")
			}
		}
		d.cfg.NewNodes = append(d.cfg.NewNodes, dkg.Node{Index: uint32(i), Public: p})
	}
	gen, err := dkg.NewDistKeyHandler(&d.cfg)
	if err != nil {
		return err
	}
	bundle, err := gen.Deals()
	if err != nil {
		return err
	}
	payload := make([]byte, 0, d.bundleSize())
	for _, p := range bundle.Public {
		b, err := p.MarshalBinary()
		if err != nil {
			return err
		}
		payload = append(payload, b...)
	}
	for _, deal := range bundle.Deals {
		payload = append(payload, deal.EncryptedShare...)
	}
	d.generator = gen
	d.own = append(payload, bundle.Signature...)
	return nil
}

func (d *DKG) decodeDeals(index int, payload []byte) (*dkg.DealBundle, error) {
	if len(payload) != d.bundleSize() {
		return nil, errors.New("invalid DKG bundle size")
	}
	b := &dkg.DealBundle{DealerIndex: uint32(index), SessionID: d.cfg.Nonce}
	for range d.cfg.Threshold {
		p, err := d.point(payload[:pointSize])
		if err != nil {
			return nil, err
		}
		b.Public = append(b.Public, p)
		payload = payload[pointSize:]
	}
	// Kyber keeps the dealer's own contribution locally, so it has no wire slot.
	for i := range d.size {
		if i == index {
			continue
		}
		b.Deals = append(b.Deals, dkg.Deal{ShareIndex: uint32(i), EncryptedShare: payload[:dealSize:dealSize]})
		payload = payload[dealSize:]
	}
	b.Signature = payload
	return b, dkg.VerifyPacketSignature(&d.cfg, b)
}

// Response verifies the deals and signs only unanimous success. Complaints
// abort this ceremony; never send a justification containing plaintext shares.
func (d *DKG) Response(packets [][]byte) error {
	if err := d.checkPackets(packets); err != nil {
		return err
	}
	bundles := make([]*dkg.DealBundle, d.size)
	for i, p := range packets {
		b, err := d.decodeDeals(i, p)
		if err != nil {
			return fmt.Errorf("dealer %d: %w", i, err)
		}
		bundles[i] = b
	}
	resp, err := d.generator.ProcessDeals(bundles)
	if err != nil {
		return err
	}
	if resp == nil || len(resp.Responses) != d.size {
		return errors.New("incomplete DKG response")
	}
	for _, r := range resp.Responses {
		if r.Status != dkg.Success {
			return fmt.Errorf("DKG complaint against dealer %d", r.DealerIndex)
		}
	}
	d.own = resp.Signature
	return nil
}

// Finish verifies the responses and derives the local TDH2 share and committee key.
func (d *DKG) Finish(packets [][]byte) (ShareIssuer, error) {
	if err := d.checkPackets(packets); err != nil {
		return ShareIssuer{}, err
	}
	responses := make([]*dkg.ResponseBundle, d.size)
	for i, sig := range packets {
		ack := &dkg.ResponseBundle{ShareIndex: uint32(i), SessionID: d.cfg.Nonce, Signature: sig}
		for j := range d.size {
			ack.Responses = append(ack.Responses, dkg.Response{DealerIndex: uint32(j), Status: dkg.Success})
		}
		if err := dkg.VerifyPacketSignature(&d.cfg, ack); err != nil {
			return ShareIssuer{}, fmt.Errorf("DKG response %d: %w", i, err)
		}
		responses[i] = ack
	}
	result, justification, err := d.generator.ProcessResponses(responses)
	if err != nil {
		return ShareIssuer{}, err
	}
	if justification != nil || result == nil || len(result.QUAL) != d.size || len(result.Key.Commits) != d.cfg.Threshold || result.Key.Share.I != d.index {
		return ShareIssuer{}, errors.New("incomplete DKG result")
	}
	for i, n := range result.QUAL {
		if n.Index != uint32(i) || !n.Public.Equal(d.cfg.NewNodes[i].Public) {
			return ShareIssuer{}, errors.New("DKG roster mismatch")
		}
	}
	return d.issuer(result.Key)
}

// The TDH2 library exposes no constructors for imported keys. Use its wire
// format, evaluating the public polynomial at the same i+1 indices as Kyber.
func (d *DKG) issuer(key *dkg.DistKeyShare) (ShareIssuer, error) {
	poly := share.NewPubPoly(d.cfg.Suite, nil, key.Commits)
	h, err := key.Public().MarshalBinary()
	if err != nil {
		return ShareIssuer{}, err
	}
	bar := group.P256.HashToElement(h, []byte("NeoFS-DKG-v1-TDH2-P256_XMD:SHA-256_SSWU_RO_"))
	gBar, err := bar.MarshalBinary()
	if err != nil {
		return ShareIssuer{}, err
	}
	verification := make([][]byte, d.size)
	for i := range verification {
		verification[i], err = poly.Eval(i).V.MarshalBinary()
		if err != nil {
			return ShareIssuer{}, err
		}
	}
	name := tdhnist.NewP256().String()
	public, err := json.Marshal(struct {
		Group  string
		GBar   []byte `json:"G_bar"`
		H      []byte
		HArray [][]byte
	}{name, gBar, h, verification})
	if err != nil {
		return ShareIssuer{}, err
	}
	v, err := key.Share.V.MarshalBinary()
	if err != nil {
		return ShareIssuer{}, err
	}
	defer clear(v)
	private, err := json.Marshal(struct {
		Group string
		Index int
		V     []byte
	}{name, key.Share.I, v})
	if err != nil {
		return ShareIssuer{}, err
	}
	defer clear(private)
	issuer := ShareIssuer{Committee: Committee{Epoch: 1, Threshold: uint8(d.cfg.Threshold), Size: uint8(d.size), PublicKey: public}, Share: new(tdh2.PrivateShare)}
	if err := issuer.Share.Unmarshal(private); err != nil {
		return ShareIssuer{}, err
	}
	if err := issuer.Validate(); err != nil {
		issuer.Share.Clear()
		return ShareIssuer{}, err
	}
	return issuer, nil
}
