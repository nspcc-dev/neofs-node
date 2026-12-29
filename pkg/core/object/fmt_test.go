package objectcore

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/nspcc-dev/neo-go/pkg/crypto/keys"
	"github.com/nspcc-dev/neofs-node/internal/chaintime"
	icrypto "github.com/nspcc-dev/neofs-node/internal/crypto"
	isessions "github.com/nspcc-dev/neofs-node/internal/sessions"
	"github.com/nspcc-dev/neofs-node/internal/testutil"
	"github.com/nspcc-dev/neofs-sdk-go/checksum"
	apistatus "github.com/nspcc-dev/neofs-sdk-go/client/status"
	"github.com/nspcc-dev/neofs-sdk-go/container"
	cid "github.com/nspcc-dev/neofs-sdk-go/container/id"
	cidtest "github.com/nspcc-dev/neofs-sdk-go/container/id/test"
	neofscrypto "github.com/nspcc-dev/neofs-sdk-go/crypto"
	neofsecdsa "github.com/nspcc-dev/neofs-sdk-go/crypto/ecdsa"
	"github.com/nspcc-dev/neofs-sdk-go/object"
	oid "github.com/nspcc-dev/neofs-sdk-go/object/id"
	oidtest "github.com/nspcc-dev/neofs-sdk-go/object/id/test"
	objecttest "github.com/nspcc-dev/neofs-sdk-go/object/test"
	"github.com/nspcc-dev/neofs-sdk-go/session"
	sessiontest "github.com/nspcc-dev/neofs-sdk-go/session/test"
	"github.com/nspcc-dev/neofs-sdk-go/user"
	usertest "github.com/nspcc-dev/neofs-sdk-go/user/test"
	"github.com/nspcc-dev/neofs-sdk-go/version"
	"github.com/stretchr/testify/require"
)

func blankValidObject(signer user.Signer) *object.Object {
	return object.New(cidtest.ID(), signer.UserID())
}

// returns an object which is valid when signed by the resulting signer.
func minUnsignedObject(t testing.TB) (object.Object, usertest.UserSigner) {
	usr := usertest.User()

	var obj = object.New(cidtest.ID(), usr.ID)
	require.NoError(t, obj.CalculateAndSetID())

	return *obj, usr
}

type testNetState struct {
	epoch uint64
}

func (s testNetState) CurrentEpoch() uint64 {
	return s.epoch
}

type testLockSource struct {
	m map[oid.Address]bool
}

func (t testLockSource) IsLocked(_ context.Context, address oid.Address) (bool, error) {
	return t.m[address], nil
}

type tombstoneVerifier struct {
}

func (t2 tombstoneVerifier) VerifyTombStoneWithoutPayload(ctx context.Context, t object.Object) error {
	return nil
}

func (t2 tombstoneVerifier) VerifyTomb(_ context.Context, _ cid.ID, _ object.Tombstone) error {
	return nil
}

func TestFormatValidator_Validate(t *testing.T) {
	const curEpoch = 13

	cnrs := newMockContainers()
	registerContainer := func(id cid.ID) {
		cnrs.setContainer(id, container.Container{}) // any
	}

	ls := testLockSource{
		m: make(map[oid.Address]bool),
	}

	v := NewFormatValidator(nil, nil, cnrs,
		WithSessionTokensCache(isessions.NewObjectSessionsCache(1)),
		WithNetState(testNetState{
			epoch: curEpoch,
		}),
		WithLockSource(ls),
		WithTombVerifier(tombstoneVerifier{}),
	)

	ownerKey, err := keys.NewPrivateKey()
	require.NoError(t, err)

	t.Run("nil input", func(t *testing.T) {
		require.Error(t, v.Validate(context.Background(), nil, true, true))
	})

	t.Run("storage group", func(t *testing.T) {
		obj := new(object.Object)
		obj.SetType(object.TypeStorageGroup) //nolint:staticcheck // Deprecated, but that's exactly the test.
		obj.SetContainerID(cidtest.ID())

		require.Error(t, v.Validate(context.Background(), obj, false, true))
		require.Error(t, v.Validate(context.Background(), obj, true, true))
	})

	t.Run("invalid identifier", func(t *testing.T) {
		t.Run("missing", func(t *testing.T) {
			obj := smallECDSASHA512
			obj.ResetID()
			require.ErrorIs(t, v.Validate(context.Background(), &obj, false, true), errNilID)
		})
		t.Run("wrong", func(t *testing.T) {
			registerContainer(wrongIDECDSASHA512.GetContainerID())
			require.EqualError(t, v.Validate(context.Background(), &wrongIDECDSASHA512, false, true), "could not validate header fields: invalid identifier: incorrect object identifier")
		})
	})

	t.Run("nil container identifier", func(t *testing.T) {
		obj := new(object.Object)
		obj.SetID(oidtest.ID())

		require.ErrorIs(t, v.Validate(context.Background(), obj, true, true), errNilCID)
	})

	t.Run("invalid signature", func(t *testing.T) {
		t.Run("unsigned", func(t *testing.T) {
			obj, _ := minUnsignedObject(t)
			registerContainer(obj.GetContainerID())
			require.EqualError(t, v.Validate(context.Background(), &obj, false, true), "authenticate: missing signature")
		})
		t.Run("too big verification script", func(t *testing.T) {
			obj, _ := minUnsignedObject(t)
			registerContainer(obj.GetContainerID())
			sig := neofscrypto.NewSignatureFromRawKey(0, testutil.RandByteSlice(1025), testutil.RandByteSlice(1024))
			obj.SetSignature(&sig)
			require.EqualError(t, v.Validate(context.Background(), &obj, false, true), "authenticate: verification script len 1025 overflows limit 1024")
		})
		t.Run("too big invocation script", func(t *testing.T) {
			obj, _ := minUnsignedObject(t)
			registerContainer(obj.GetContainerID())
			sig := neofscrypto.NewSignatureFromRawKey(0, testutil.RandByteSlice(1024), testutil.RandByteSlice(1025))
			obj.SetSignature(&sig)
			require.EqualError(t, v.Validate(context.Background(), &obj, false, true), "authenticate: invocation script len 1025 overflows limit 1024")
		})
		t.Run("too big invocation script", func(t *testing.T) {
			obj := getUnsignedObject()
			sig := neofscrypto.NewSignatureFromRawKey(0, testutil.RandByteSlice(1024), testutil.RandByteSlice(1025))
			obj.SetSignature(&sig)
			require.EqualError(t, icrypto.AuthenticateObject(obj, nil, nil, nil), "invocation script len 1025 overflows limit 1024")
		})
		t.Run("unsupported scheme", func(t *testing.T) {
			obj, signer := minUnsignedObject(t)

			sigBytes, err := signer.Sign(obj.GetID().Marshal())
			require.NoError(t, err)
			sig := neofscrypto.NewSignature(4, signer.Public(), sigBytes)
			obj.SetSignature(&sig)

			registerContainer(obj.GetContainerID())

			require.EqualError(t, v.Validate(context.Background(), &obj, false, true), "authenticate: unsupported scheme 4")
		})
		t.Run("wrong scheme", func(t *testing.T) {
			obj, signer := minUnsignedObject(t)

			sigBytes, err := signer.RFC6979.Sign(obj.GetID().Marshal())
			require.NoError(t, err)
			sig := neofscrypto.NewSignature(neofscrypto.ECDSA_WALLETCONNECT, signer.Public(), sigBytes)
			obj.SetSignature(&sig)

			registerContainer(obj.GetContainerID())

			require.EqualError(t, v.Validate(context.Background(), &obj, false, true), "authenticate: scheme ECDSA_RFC6979_SHA256_WALLET_CONNECT: signature mismatch")
		})
		t.Run("invalid public key", func(t *testing.T) {
			obj, signer := minUnsignedObject(t)
			sigBytes, err := signer.Sign(obj.GetID().Marshal())
			require.NoError(t, err)
			sig := neofscrypto.NewSignatureFromRawKey(signer.Scheme(), signer.PublicKeyBytes, sigBytes)

			for _, tc := range []struct {
				name, err string
				changePub func([]byte) []byte
			}{
				{name: "nil", err: "EOF", changePub: func([]byte) []byte { return nil }},
				{name: "empty", err: "EOF", changePub: func([]byte) []byte { return []byte{} }},
				{name: "undersize", err: "unexpected EOF", changePub: func(k []byte) []byte { return k[:len(k)-1] }},
				{name: "oversize", err: "extra data", changePub: func(k []byte) []byte { return append(k, 1) }},
				{name: "prefix 0", err: "point at infinity is not a valid key", changePub: func(k []byte) []byte { return []byte{0x00} }},
				{name: "prefix 1", err: "invalid prefix 1", changePub: func(k []byte) []byte { return []byte{0x01} }},
				{name: "prefix 4", err: "EOF", changePub: func(k []byte) []byte { return []byte{0x04} }},
				{name: "prefix 5", err: "invalid prefix 5", changePub: func(k []byte) []byte { return []byte{0x05} }},
			} {
				t.Run(tc.name, func(t *testing.T) {
					pub := slices.Clone(signer.PublicKeyBytes)
					sig.SetPublicKeyBytes(tc.changePub(pub))
					obj.SetSignature(&sig)

					registerContainer(obj.GetContainerID())

					require.EqualError(t, v.Validate(context.Background(), &obj, false, true), "authenticate: scheme ECDSA_SHA512: decode public key: "+tc.err)
				})
			}
		})
		t.Run("mismatch", func(t *testing.T) {
			for _, tc := range []struct {
				scheme neofscrypto.Scheme
				object object.Object
			}{
				{scheme: neofscrypto.ECDSA_SHA512, object: smallECDSASHA512},
				{scheme: neofscrypto.ECDSA_DETERMINISTIC_SHA256, object: smallECDSARFC6979},
				{scheme: neofscrypto.ECDSA_WALLETCONNECT, object: smallECDSAWalletConnect},
			} {
				t.Run(tc.scheme.String(), func(t *testing.T) {
					sig := tc.object.Signature()
					require.NotNil(t, sig)
					validSig := sig.Value()
					for i := range validSig {
						cp := slices.Clone(validSig)
						cp[i]++
						newSig := neofscrypto.NewSignatureFromRawKey(sig.Scheme(), sig.PublicKeyBytes(), cp)
						tc.object.SetSignature(&newSig)
						require.EqualError(t, v.Validate(context.Background(), &tc.object, false, true), fmt.Sprintf("authenticate: scheme %s: signature mismatch", tc.scheme))
					}
				})
			}
		})
	})

	t.Run("correct w/ session token", func(t *testing.T) {
		signer := user.NewAutoIDSignerRFC6979(ownerKey.PrivateKey)

		obj := object.New(cidtest.ID(), signer.UserID())
		tok := sessiontest.Object()
		tok.SetAuthKey((*neofsecdsa.PublicKey)(&ownerKey.PrivateKey.PublicKey))
		require.NoError(t, tok.Sign(signer))
		obj.SetSessionToken(&tok)

		require.NoError(t, obj.SetIDWithSignature(signer))

		registerContainer(obj.GetContainerID())

		require.NoError(t, v.Validate(context.Background(), obj, false, true))
	})

	t.Run("incorrect session token", func(t *testing.T) {
		signer := user.NewAutoIDSignerRFC6979(ownerKey.PrivateKey)

		obj := object.New(cidtest.ID(), signer.UserID())
		tok := sessiontest.ObjectSigned(signer)
		obj.SetSessionToken(&tok)

		t.Run("wrong signature", func(t *testing.T) {
			require.NoError(t, obj.SetIDWithSignature(signer))

			obj.SetSignature(&neofscrypto.Signature{})
			require.Error(t, v.Validate(context.Background(), obj, false, true))
		})

		t.Run("wrong owner", func(t *testing.T) {
			obj.SetOwner(user.ID{})

			require.NoError(t, obj.SetIDWithSignature(signer))
			require.Error(t, v.Validate(context.Background(), obj, false, true))
		})

		t.Run("wrong signer", func(t *testing.T) {
			wrongOwner, err := keys.NewPrivateKey()
			require.NoError(t, err)

			wrongSigner := user.NewAutoIDSignerRFC6979(wrongOwner.PrivateKey)

			require.NoError(t, obj.SetIDWithSignature(wrongSigner))
			require.Error(t, v.Validate(context.Background(), obj, false, true))
		})

		t.Run("signed not by issuer", func(t *testing.T) {
			sessionSubj := usertest.User()
			otherUser := usertest.User()

			var st session.Object
			st.SetAuthKey(sessionSubj.Public())
			st.SetIssuer(sessionSubj.ID)

			sig, err := otherUser.Sign(st.SignedData())
			require.NoError(t, err)
			st.AttachSignature(neofscrypto.NewSignature(otherUser.Scheme(), otherUser.Public(), sig))

			obj := blankValidObject(sessionSubj)
			obj.SetSessionToken(&st)
			require.NoError(t, obj.CalculateAndSetID())
			require.NoError(t, obj.Sign(sessionSubj))

			registerContainer(obj.GetContainerID())

			err = v.Validate(context.Background(), obj, false, true)
			require.EqualError(t, err, "authenticate: session token: issuer mismatches signature")
		})
	})

	t.Run("correct w/o session token", func(t *testing.T) {
		signer := user.NewAutoIDSigner(ownerKey.PrivateKey)
		obj := blankValidObject(signer)

		require.NoError(t, obj.SetIDWithSignature(signer))

		registerContainer(obj.GetContainerID())

		require.NoError(t, v.Validate(context.Background(), obj, false, true))
	})

	t.Run("legacy split fields", func(t *testing.T) {
		ctx := context.Background()
		signer := usertest.User()
		for _, field := range []struct {
			name string
			set  func(*object.Object)
		}{
			{"split_id", func(obj *object.Object) { obj.SetSplitID(object.NewSplitID()) }},
			{"children", func(obj *object.Object) { obj.SetChildren(oidtest.ID()) }},
		} {
			t.Run(field.name, func(t *testing.T) {
				obj := blankValidObject(signer)
				registerContainer(obj.GetContainerID())
				field.set(obj)
				for _, ver := range []version.Version{version.New(2, 28), version.New(2, 29), version.New(2, 30)} {
					t.Run(ver.String(), func(t *testing.T) {
						obj.SetVersion(&ver)
						require.NoError(t, obj.SetIDWithSignature(signer))
						for _, allowAllVersions := range []bool{false, true} {
							err := v.Validate(ctx, obj, false, allowAllVersions)
							if ver.Minor() < 29 {
								require.NoError(t, err)
							} else {
								require.ErrorContains(t, err, "v1 split fields are forbidden since API version 2.29")
							}
						}
					})
				}
			})
		}

		t.Run("parent header", func(t *testing.T) {
			parent := blankValidObject(signer)
			ver := version.New(2, 29)
			parent.SetVersion(&ver)
			parent.SetChildren(oidtest.ID())
			require.NoError(t, parent.SetIDWithSignature(signer))
			registerContainer(parent.GetContainerID())

			part := object.New(parent.GetContainerID(), signer.UserID())
			part.SetParent(parent)
			part.SetParentID(parent.GetID())
			require.NoError(t, part.SetIDWithSignature(signer))
			require.ErrorContains(t, v.Validate(ctx, part, false, false), "v1 split fields are forbidden since API version 2.29")
		})
	})

	t.Run("expiration", func(t *testing.T) {
		t.Run("split parts with expired parent", func(t *testing.T) {
			for _, split := range []string{"V1", "V2"} {
				for _, expiration := range []string{"epoch", "time"} {
					t.Run(split+"/"+expiration, func(t *testing.T) {
						signer := usertest.User()
						parent := blankValidObject(signer)
						if expiration == "epoch" {
							parent.SetExpirationEpoch(curEpoch - 1) //nolint:staticcheck // Cover legacy epoch expiration.
						} else {
							require.NoError(t, parent.SetExpirationTime(time.Unix(100, 0)))
						}
						require.NoError(t, parent.SetIDWithSignature(signer))
						cnrs := newMockContainers()
						cnrs.setContainer(parent.GetContainerID(), container.Container{})
						v := NewFormatValidator(nil, nil, cnrs,
							WithNetState(testNetState{epoch: curEpoch}),
							WithTimeSource(func() time.Time { return time.Unix(101, 0) }),
							WithLockSource(testLockSource{m: make(map[oid.Address]bool)}),
						)
						require.ErrorIs(t, v.Validate(context.Background(), parent, false, true), errExpired)

						for _, withParent := range []bool{false, true} {
							t.Run(fmt.Sprintf("parentHeader=%t", withParent), func(t *testing.T) {
								part := object.New(parent.GetContainerID(), signer.UserID())
								part.SetPreviousID(oidtest.ID())
								if split == "V1" {
									ver := version.New(2, 28)
									part.SetVersion(&ver)
									part.SetSplitID(object.NewSplitID())
								} else {
									part.SetFirstID(oidtest.ID())
								}
								if withParent {
									part.SetParent(parent)
									part.SetParentID(parent.GetID())
								}
								require.NoError(t, part.SetIDWithSignature(signer))
								err := v.Validate(context.Background(), part, false, true)
								if withParent {
									require.ErrorIs(t, err, errExpired)
								} else {
									require.NoError(t, err)
								}
							})
						}
					})
				}
			}
		})

		t.Run("time", func(t *testing.T) {
			var clock chaintime.AtomicChainTimeProvider
			ls := testLockSource{m: make(map[oid.Address]bool)}
			v := NewFormatValidator(nil, nil, nil,
				WithTimeSource(clock.Now), WithLockSource(ls), WithNetState(testNetState{epoch: 13}))
			obj := blankValidObject(usertest.User())
			obj.SetID(oidtest.ID())
			require.NoError(t, obj.SetExpirationTime(time.Unix(100, 0)))
			for _, ms := range []uint64{99000, 100000, 100999} {
				clock.Set(ms)
				require.NoError(t, v.checkExpiration(context.Background(), *obj, true))
			}
			clock.Set(101000)
			require.ErrorIs(t, v.checkExpiration(context.Background(), *obj, false), errExpired)
			ls.m[obj.Address()] = true
			require.NoError(t, v.checkExpiration(context.Background(), *obj, true))

			for _, epoch := range []string{"0", "13", "invalid"} {
				obj.SetAttributes(object.NewAttribute(object.AttributeExpirationEpoch, epoch)) //nolint:staticcheck // Test mutually exclusive expiration formats.
				require.ErrorContains(t, v.checkExpiration(context.Background(), *obj, false), "mutually exclusive")
			}
			obj.ResetExpirationTime()
			obj.SetAttributes()
			require.NoError(t, v.checkExpiration(context.Background(), *obj, false))
			require.ErrorIs(t, v.checkExpiration(context.Background(), *obj, true), ErrNoExpiration)
		})

		t.Run("zero time", func(t *testing.T) {
			signer := usertest.User()
			obj := blankValidObject(signer)
			obj.SetID(oidtest.ID())
			msg := obj.ProtoMessage()
			msg.Header.ExpirationTime = new(uint64)
			require.NoError(t, obj.FromProtoMessage(msg))
			ver := version.Current()
			obj.SetVersion(&ver)
			obj.CalculateAndSetPayloadChecksum()
			require.NoError(t, obj.SetIDWithSignature(signer))
			cnrs := newMockContainers()
			cnrs.setContainer(obj.GetContainerID(), container.Container{})
			ls := testLockSource{m: make(map[oid.Address]bool)}
			v := NewFormatValidator(nil, nil, cnrs,
				WithTimeSource(func() time.Time { return time.Unix(100, 0) }), WithLockSource(ls))
			for _, tc := range []struct {
				name   string
				locked bool
			}{
				{name: "unlocked"},
				{name: "locked", locked: true},
			} {
				t.Run(tc.name, func(t *testing.T) {
					ls.m[obj.Address()] = tc.locked
					require.ErrorContains(t, v.Validate(context.Background(), obj, false, false), "non-positive expiration time 0")
				})
			}
		})

		t.Run("system object time", func(t *testing.T) {
			for _, typ := range []object.Type{object.TypeLock, object.TypeTombstone} {
				t.Run(typ.String(), func(t *testing.T) {
					obj := blankValidObject(usertest.User())
					if typ == object.TypeLock {
						obj.AssociateLocked(oidtest.ID())
					} else {
						obj.AssociateDeleted(oidtest.ID())
					}
					cnrs := newMockContainers()
					cnrs.setContainer(obj.GetContainerID(), container.Container{})
					v := NewFormatValidator(nil, nil, cnrs,
						WithTimeSource(func() time.Time { return time.Unix(100, 0) }))
					require.ErrorIs(t, v.Validate(context.Background(), obj, true, true), ErrNoExpiration)
					require.NoError(t, obj.SetExpirationTime(time.Unix(100, 0)))
					require.NoError(t, v.Validate(context.Background(), obj, true, true))
				})
			}
		})

		fn := func(val string) *object.Object {
			signer := user.NewAutoIDSigner(ownerKey.PrivateKey)
			obj := blankValidObject(signer)

			var a object.Attribute
			a.SetKey(object.AttributeExpirationEpoch) //nolint:staticcheck
			a.SetValue(val)

			obj.SetAttributes(a)

			require.NoError(t, obj.SetIDWithSignature(signer))

			registerContainer(obj.GetContainerID())

			return obj
		}

		t.Run("invalid attribute value", func(t *testing.T) {
			val := "text"
			err := v.Validate(context.Background(), fn(val), false, true)
			require.Error(t, err)
		})

		t.Run("expired object", func(t *testing.T) {
			val := strconv.FormatUint(curEpoch-1, 10)
			obj := fn(val)

			t.Run("non-locked", func(t *testing.T) {
				err := v.Validate(context.Background(), obj, false, true)
				require.ErrorIs(t, err, errExpired)
			})

			t.Run("locked", func(t *testing.T) {
				var addr oid.Address
				oID := obj.GetID()
				cID := obj.GetContainerID()

				addr.SetContainer(cID)
				addr.SetObject(oID)
				ls.m[addr] = true

				err := v.Validate(context.Background(), obj, false, true)
				require.NoError(t, err)
			})
		})

		t.Run("alive object", func(t *testing.T) {
			val := strconv.FormatUint(curEpoch, 10)
			err := v.Validate(context.Background(), fn(val), true, true)
			require.NoError(t, err)
		})
	})

	t.Run("attributes", func(t *testing.T) {
		t.Run("duplication", func(t *testing.T) {
			signer := user.NewAutoIDSigner(ownerKey.PrivateKey)
			obj := blankValidObject(signer)

			var a1 object.Attribute
			a1.SetKey("key1")
			a1.SetValue("val1")

			var a2 object.Attribute
			a2.SetKey("key2")
			a2.SetValue("val2")

			obj.SetAttributes(a1, a2)

			err := v.checkAttributes(obj)
			require.NoError(t, err)

			a2.SetKey(a1.Key())
			obj.SetAttributes(a1, a2)

			err = v.checkAttributes(obj)
			require.Equal(t, errDuplAttr, err)
		})

		t.Run("empty value", func(t *testing.T) {
			signer := user.NewAutoIDSigner(ownerKey.PrivateKey)
			obj := blankValidObject(signer)

			var a object.Attribute
			a.SetKey("key")

			obj.SetAttributes(a)

			err := v.checkAttributes(obj)
			require.Equal(t, errEmptyAttrVal, err)
		})

		t.Run("zero byte", func(t *testing.T) {
			objWithAttr := func(k, v string) *object.Object {
				obj := blankValidObject(usertest.User())
				obj.SetAttributes(
					object.NewAttribute("valid key", "valid value"),
					object.NewAttribute(k, v),
				)
				registerContainer(obj.GetContainerID())
				return obj
			}
			t.Run("in key", func(t *testing.T) {
				obj := objWithAttr("k\x00y", "value")
				require.EqualError(t, v.Validate(context.Background(), obj, true, true), "invalid attributes: invalid attribute #1: invalid key: illegal zero byte")
				obj.SetID(oidtest.ID())
				require.EqualError(t, v.Validate(context.Background(), obj, false, true), "invalid attributes: invalid attribute #1: invalid key: illegal zero byte")
			})
			t.Run("in value", func(t *testing.T) {
				obj := objWithAttr("key", "va\x00ue")
				require.EqualError(t, v.Validate(context.Background(), obj, true, true), "invalid attributes: invalid attribute #1: invalid value: illegal zero byte")
				obj.SetID(oidtest.ID())
				require.EqualError(t, v.Validate(context.Background(), obj, false, true), "invalid attributes: invalid attribute #1: invalid value: illegal zero byte")
			})
		})
	})

	t.Run("split", func(t *testing.T) {
		t.Run("nesting limit exceeded", func(t *testing.T) {
			chain := getParentChain(t, maxObjectNestingLevel+2) // one exceeds and one is a child
			child := chain[len(chain)-1]

			registerContainer(child.GetContainerID())

			require.EqualError(t, v.Validate(context.Background(), &child, true, true), "max object nesting level 2 overflow")
		})

		t.Run("nesting is ok", func(t *testing.T) {
			chain := getParentChain(t, maxObjectNestingLevel+1) // one exceeds and one is a child
			child := chain[len(chain)-1]

			registerContainer(child.GetContainerID())

			require.NoError(t, v.Validate(context.Background(), &child, true, true))
		})
	})

	for _, tc := range []struct {
		scheme neofscrypto.Scheme
		object object.Object
	}{
		{scheme: neofscrypto.ECDSA_SHA512, object: smallECDSASHA512},
		{scheme: neofscrypto.ECDSA_DETERMINISTIC_SHA256, object: smallECDSARFC6979},
		{scheme: neofscrypto.ECDSA_WALLETCONNECT, object: smallECDSAWalletConnect},
	} {
		t.Run(tc.scheme.String(), func(t *testing.T) {
			require.NoError(t, v.Validate(context.Background(), &tc.object, false, true))
		})
	}
}

func getParentChain(t *testing.T, nesting int) []object.Object {
	var (
		signer   neofscrypto.Signer
		parChain []object.Object
		cID      = cidtest.ID()
	)
	pk, err := keys.NewPrivateKey()
	require.NoError(t, err)
	signer = neofsecdsa.SignerRFC6979(pk.PrivateKey)
	owner := user.NewFromECDSAPublicKey(pk.PrivateKey.PublicKey)

	for i := range nesting {
		o := objecttest.Object()

		o.SetOwner(owner)
		o.SetSessionToken(nil)
		o.SetContainerID(cID)
		o.ResetRelations()
		o.SetType(object.TypeRegular)
		if i != 0 {
			o.SetParent(&parChain[i-1])
		}
		err = o.SetIDWithSignature(signer)
		require.NoError(t, err)

		err := o.CalculateAndSetID()
		require.NoError(t, err)

		parChain = append(parChain, o)
	}

	child := &parChain[len(parChain)-1]
	child.SetFirstID(oidtest.ID())
	child.SetPreviousID(oidtest.ID())

	return parChain
}

type testSplitVerifier struct {
}

func (t *testSplitVerifier) VerifySplit(ctx context.Context, cID cid.ID, firstID oid.ID, hdr object.Object, chunks [][]byte) error {
	return nil
}

func TestLinkObjectSplitV2(t *testing.T) {
	verifier := new(testSplitVerifier)
	cnrID := cidtest.ID()

	cnrs := newMockContainers()
	cnrs.setContainer(cnrID, container.Container{}) // any

	v := NewFormatValidator(nil, nil, cnrs,
		WithSplitVerifier(verifier),
	)

	ownerKey, err := keys.NewPrivateKey()
	require.NoError(t, err)

	signer := user.NewAutoIDSigner(ownerKey.PrivateKey)
	obj := blankValidObject(signer)
	obj.SetContainerID(cnrID)
	obj.SetParent(new(object.Object))
	obj.SetSplitID(object.NewSplitID())
	obj.SetFirstID(oidtest.ID())

	t.Run("V1 split, first is set", func(t *testing.T) {
		legacy := *obj
		ver := version.New(2, 28)
		legacy.SetVersion(&ver)
		require.ErrorContains(t, v.Validate(context.Background(), &legacy, true, true), "first object ID is set")
	})

	t.Run("V2 split", func(t *testing.T) {
		t.Run("link object without finished parent", func(t *testing.T) {
			obj.ResetRelations()
			obj.SetParent(new(object.Object))
			obj.SetFirstID(oidtest.ID())
			obj.SetType(object.TypeLink)

			require.ErrorContains(t, v.Validate(context.Background(), obj, true, true), "incorrect link object's parent header")
		})

		t.Run("middle child does not have previous object ID", func(t *testing.T) {
			obj.ResetRelations()
			obj.SetParent(new(object.Object))
			obj.SetFirstID(oidtest.ID())
			obj.SetType(object.TypeRegular)

			require.ErrorContains(t, v.Validate(context.Background(), obj, true, true), "middle part does not have previous object ID")
		})
	})
}

func TestVersion(t *testing.T) {
	cnrID := cidtest.ID()

	obj := objecttest.Object()
	obj.ResetRelations()
	obj.SetType(object.TypeRegular)
	obj.CutPayload()
	obj.SetContainerID(cnrID)

	verifier := new(testSplitVerifier)

	cnrs := newMockContainers()
	cnrs.setContainer(cnrID, container.Container{})

	v := NewFormatValidator(nil, nil, cnrs, WithSplitVerifier(verifier))

	t.Run("Replication", func(t *testing.T) {
		vers := version.New(2, 17)
		obj.SetVersion(&vers)

		require.NoError(t, v.Validate(context.Background(), &obj, true, true))
	})

	t.Run("PUT", func(t *testing.T) {
		t.Run("2.18-", func(t *testing.T) {
			vers := version.New(2, 17)
			obj.SetVersion(&vers)

			require.Error(t, v.Validate(context.Background(), &obj, true, false), "invalid version for a non-replicated object")
		})

		t.Run("2.18+", func(t *testing.T) {
			vers := version.New(2, 18)
			obj.SetVersion(&vers)

			require.NoError(t, v.Validate(context.Background(), &obj, true, true))

			vers = version.New(2, 100)
			obj.SetVersion(&vers)

			require.NoError(t, v.Validate(context.Background(), &obj, true, true))
		})
	})
}

// set in init.
var (
	smallECDSASHA512        object.Object
	smallECDSARFC6979       object.Object
	smallECDSAWalletConnect object.Object

	wrongIDECDSASHA512 object.Object
)

var (
	// ECDSA private key used in tests.
	// privECDSA = ecdsa.PrivateKey{
	// 	PublicKey: ecdsa.PublicKey{
	// 		Curve: elliptic.P256(),
	// 		X: new(big.Int).SetBytes([]byte{206, 67, 193, 231, 254, 180, 127, 78, 101, 154, 23, 161, 134, 77, 122, 34, 234, 85,
	// 			149, 44, 32, 223, 244, 140, 28, 194, 76, 214, 239, 121, 174, 40}),
	// 		Y: new(big.Int).SetBytes([]byte{170, 190, 155, 176, 31, 11, 4, 14, 103, 210, 53, 0, 73, 46, 81, 129, 163, 217, 81, 51, 111,
	// 			135, 223, 253, 48, 104, 240, 197, 122, 37, 197, 78}),
	// 	},
	// 	D: new(big.Int).SetBytes([]byte{185, 97, 226, 151, 175, 3, 234, 11, 168, 211, 53, 141, 136, 102, 100, 222, 73, 174, 234, 157,
	// 		139, 192, 66, 145, 13, 173, 12, 120, 22, 134, 52, 180}),
	// }
	// corresponds to the private key.
	pubECDSA = []byte{2, 206, 67, 193, 231, 254, 180, 127, 78, 101, 154, 23, 161, 134, 77, 122, 34, 234, 85, 149, 44, 32, 223,
		244, 140, 28, 194, 76, 214, 239, 121, 174, 40}
	// corresponds to pubECDSA.
	ownerECDSA = user.ID{53, 57, 243, 96, 136, 255, 217, 227, 204, 13, 243, 228, 109, 31, 226, 226, 236, 62, 13, 190, 156, 135, 252, 236, 8}
)

func getUnsignedObject() object.Object {
	const typ = 523555632
	const creationEpoch = 10734578609111205341
	ver := version.New(123, 456)
	cnr := cid.ID{61, 208, 16, 128, 106, 78, 90, 196, 156, 65, 180, 142, 62, 137, 245, 242, 69, 250, 212, 176, 35, 114, 239, 114, 53,
		231, 19, 14, 46, 67, 163, 155}
	payload := []byte("Hello, world!")
	payloadLen := uint64(len(payload))

	var obj object.Object
	obj.SetVersion(&ver)
	obj.SetContainerID(cnr)
	obj.SetOwner(ownerECDSA)
	obj.SetCreationEpoch(creationEpoch)
	obj.SetPayloadSize(payloadLen)
	obj.SetType(typ)
	obj.SetAttributes(
		object.NewAttribute("2958922649728181678", "13190161871171818625"),
		object.NewAttribute("15660925904602412174", "67216741819241411480"),
	)

	obj.SetPayload(payload)
	obj.CalculateAndSetPayloadChecksum()
	obj.SetPayloadHomomorphicHash(checksum.New(checksum.TillichZemor, []byte{0, 0, 1, 66, 73, 241, 7, 149, 192, 36, 14, 221, 202, 138, 110, 191, 0, 0, 1, 201, 196, 220, 152, 176, 23, 253, 146, 173, 98, 151, 156, 140, 0, 0, 0, 141, 148, 205, 152, 164, 87, 185, 131, 233, 55, 131, 141, 205, 0, 0, 0, 219, 200, 104, 158, 117, 199, 221, 137, 37, 173, 13, 247, 39})) //nolint:staticcheck // this is a test and such objects are possible

	obj.SetID(oid.ID{231, 249, 6, 213, 114, 154, 74, 74, 49, 179, 107, 109, 34, 56, 68, 54, 226, 226, 16, 54, 217, 41, 138, 188, 245,
		97, 133, 227, 199, 159, 163, 21}) // header checksum

	return obj
}

func init() {
	smallECDSASHA512 = getUnsignedObject()
	smallECDSASHA512Sig := neofscrypto.NewSignatureFromRawKey(neofscrypto.ECDSA_SHA512, pubECDSA, []byte{
		4, 155, 202, 63, 77, 61, 145, 168, 242, 244, 233, 217, 104, 177, 168, 238, 60, 245, 248, 110, 173, 244, 253, 25, 106, 241,
		155, 255, 146, 133, 58, 142, 37, 252, 48, 246, 71, 183, 118, 139, 122, 51, 167, 225, 52, 172, 144, 76, 79, 208, 210, 66, 118,
		141, 198, 206, 220, 180, 57, 5, 105, 179, 58, 21, 255,
	})
	smallECDSASHA512.SetSignature(&smallECDSASHA512Sig)

	smallECDSARFC6979 = getUnsignedObject()
	smallECDSARFC6979Sig := neofscrypto.NewSignatureFromRawKey(neofscrypto.ECDSA_DETERMINISTIC_SHA256, pubECDSA, []byte{
		86, 187, 47, 50, 36, 253, 213, 202, 229, 147, 51, 192, 54, 230, 52, 223, 69, 50, 136, 141, 103, 119, 72, 251, 86, 44, 224,
		46, 3, 225, 37, 71, 43, 190, 33, 99, 64, 218, 92, 80, 215, 40, 144, 165, 208, 139, 51, 212, 223, 109, 82, 209, 167, 66, 147,
		198, 168, 41, 160, 93, 93, 30, 195, 230,
	})
	smallECDSARFC6979.SetSignature(&smallECDSARFC6979Sig)

	smallECDSAWalletConnect = getUnsignedObject()
	smallECDSAWalletConnectSig := neofscrypto.NewSignatureFromRawKey(neofscrypto.ECDSA_WALLETCONNECT, pubECDSA, []byte{
		226, 1, 51, 87, 97, 60, 78, 234, 198, 247, 158, 205, 143, 163, 146, 100, 46, 146, 77, 86, 91, 102, 74, 235, 138, 12, 46, 59, 33,
		166, 149, 7, 185, 247, 253, 2, 12, 45, 33, 53, 59, 200, 255, 137, 115, 101, 29, 165, 127, 14, 178, 130, 34, 43, 65, 232, 9, 180,
		164, 37, 91, 103, 137, 183, 250, 198, 162, 23, 131, 43, 36, 243, 142, 150, 255, 142, 219, 254, 19, 130,
	})
	smallECDSAWalletConnect.SetSignature(&smallECDSAWalletConnectSig)

	wrongIDECDSASHA512 = getUnsignedObject()
	wrongIDECDSASHA512.SetID(oid.ID{5, 104, 41, 144, 139, 252, 213, 27, 84, 108, 178, 104, 182, 49, 128, 141, 144, 15, 139, 244, 204,
		2, 226, 103, 252, 111, 14, 47, 71, 26, 84, 74})
	wrongIDECDSASHA512Sig := neofscrypto.NewSignatureFromRawKey(neofscrypto.ECDSA_SHA512, pubECDSA, []byte{
		4, 92, 245, 104, 184, 113, 204, 219, 76, 50, 55, 231, 229, 25, 199, 232, 194, 230, 88, 219, 156, 61, 221, 243, 74, 88, 150,
		85, 95, 199, 11, 131, 175, 86, 51, 244, 175, 158, 60, 199, 156, 162, 222, 54, 26, 244, 39, 18, 169, 149, 139, 15, 210, 215, 34, 0,
		12, 176, 88, 229, 163, 246, 39, 240, 109,
	})
	wrongIDECDSASHA512.SetSignature(&wrongIDECDSASHA512Sig)
}

type mockContainers struct {
	m map[cid.ID]container.Container
}

func newMockContainers() *mockContainers {
	return &mockContainers{
		m: make(map[cid.ID]container.Container),
	}
}

func (x *mockContainers) setContainer(id cid.ID, cnr container.Container) {
	x.m[id] = cnr
}

func (x *mockContainers) Get(id cid.ID) (container.Container, error) {
	cnr, ok := x.m[id]
	if !ok {
		return container.Container{}, apistatus.ErrContainerNotFound
	}

	return cnr, nil
}
