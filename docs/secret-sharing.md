# Threshold secret sharing

Members of a Neo Name Service (NNS) group can recover a secret without contacting
its publisher. Newly admitted members can read existing, unexpired records without
republishing them. The `secretsharing` contract coordinates all exchanges on the
FS chain. Private key shares stay on the Inner Ring (IR) nodes.

## How it works

The examples below assume seven Alphabet members. Recovery requires shares
from more than two thirds of the committee.

1. **Setup (7 of 7).** With `secret_sharing.enabled`, Alphabet members automatically
   submit committee signatures for `startDKG` via FS-chain Notary. Four of seven
   signatures start distributed key generation (DKG). All seven IRs must verify
   the exchange and save their encrypted shares before confirming the common key.
   No trusted dealer is needed.
2. **Publication.** The publisher encrypts the secret with a random AES-256-GCM
   key and wraps that key using TDH2 on P-256. `CreateThreshold` stores both
   ciphertexts, the group name, its current owner and the record deadline.
3. **Recovery (5 of 7).** A member signs a `RequestShare` transaction. Each IR
   rechecks authorization and calls `SubmitShare` with a partial decryption
   encrypted to the recipient using HPKE. The recipient verifies five distinct
   contributions, recovers the data key and decrypts the secret locally.

A share request expires five minutes after it is recorded on-chain, or when
the record expires, whichever comes first. Replies are best-effort: IRs neither
replay missed events nor track inclusion. If recovery times out and the record
is still valid, submit a new `RequestShare`. Requests are not rate-limited;
each can cost every IR GAS.

## Automatic initialization

FS-chain autodeployment installs secretsharing and registers it in NNS. Without
autodeploy, the contract must already be registered before enabling the service.
Enable `secret_sharing` on all Alphabet nodes, fund the FS-chain proxy and each
IR's single account with GAS, and fund each IR's Notary deposit. DKG starts
automatically.

The DKG deadline is ten minutes from the block that anchors the signing attempt.
Each IR saves its share before confirming. A restart before that point can stall
the ceremony until expiry. IRs retry expired ceremonies automatically but do not
replace an active committee.

## Security and trust assumptions

- **The recovery threshold protects the data key, not governance.** In a
  seven-member committee, five IRs can decrypt without NNS approval, but four can start
  DKG or upgrade the secret sharing and NNS contracts. The protocol trusts FS-chain
  governance, contract execution and accurate, up-to-date RPC responses.
- **The group owner controls access.** Use a dedicated NNS name with a multisig
  owner and no delegated admin. The contract checks that the owner still matches
  the one recorded at publication.
- **Revocation is not retroactive.** Removing a member blocks new authorizations,
  but cannot recall secrets or responses already issued or in flight. Transaction
  arguments remain public even if execution fails or contract storage is pruned.
  Compromise of a recipient's long-term key can expose past responses.
- **Protect each share independently.** With `secret_sharing.enabled`, each IR
  encrypts its private share with HPKE to its single-account public key before
  writing `<node.persistent_state.path>.secret-sharing`. The committee and chain
  metadata remain public. Recovery after a restart requires the same private key.
  Back up the share file and wallet separately; keep the share file when
  resetting IR state. There is no resharing or key rotation. In a seven-member
  committee, losing three shares or their keys prevents recovery.
