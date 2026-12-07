# Control service

## Overview

The control service is an administrative gRPC API exposed by both Storage Nodes
(`neofs-node`) and Inner Ring nodes (`neofs-ir`). It is used for local node
health checks, maintenance and status transitions, storage engine and shard
management, and Inner Ring notary operations.

The service is disabled by default and starts only when `control.grpc.endpoint`
is configured. It is not affected by `SIGHUP` (see [sighup.md](./sighup.md));
changing its configuration requires restarting the node.

## Security

The control service is strictly a **local** administrative interface and **must
only be bound to a local loopback interface** (such as `localhost` or
`127.0.0.1`).

- **No replay protection:** Requests are authenticated with an `ECDSA_SHA512`
  signature over the serialized request body only. Requests contain no nonce,
  timestamp, epoch, or expiration, so any captured signed request remains valid
  and can be replayed indefinitely. **Adding replay protection is not planned.**
- **Plaintext transport:** The control gRPC server listens on plaintext TCP with
  no TLS support.
- **No network exposure:** Do not bind the control service to a non-loopback
  interface or expose it over a network, even behind firewall rules. If remote
  administration is needed, connect to the host over a secure channel (for
  example, SSH) and run `neofs-cli control` locally, or forward the loopback
  port over an SSH tunnel.

## Configuration and authorization

Enable the control service by setting `control.grpc.endpoint` to a loopback
address. Leaving `grpc.endpoint` empty disables the service.

Every request must be signed by a key in the server's allowlist. The node's own
public key (from its configured wallet) is always authorized, even when
`control.authorized_keys` is empty. Additional hex-encoded compressed 33-byte
public keys can be listed in `control.authorized_keys`:

```yaml
control:
  authorized_keys:
    - 035839e45d472a3b7769a2a1bd7d54c4ccd4943c3b40f547870e83a8fcbfb3ce11
    - 028f42cfcb74499d7b15b35d9bff260a1c8d27de4f446a627406a382d8961486d6
  grpc:
    endpoint: 127.0.0.1:8090
```

Equivalent environment variables:

| Parameter                 | Storage Node (`neofs-node`)     | Inner Ring (`neofs-ir`)            |
|---------------------------|---------------------------------|------------------------------------|
| `control.grpc.endpoint`   | `NEOFS_CONTROL_GRPC_ENDPOINT`   | `NEOFS_IR_CONTROL_GRPC_ENDPOINT`   |
| `control.authorized_keys` | `NEOFS_CONTROL_AUTHORIZED_KEYS` | `NEOFS_IR_CONTROL_AUTHORIZED_KEYS` |

See [storage-node-configuration.md](./storage-node-configuration.md#control-section)
and the example configuration files:
- Node configs: [node.yaml](../config/example/node.yaml), [ir.yaml](../config/example/ir.yaml)
- CLI control configs: [node-control.yaml](../config/example/node-control.yaml), [ir-control.yaml](../config/example/ir-control.yaml)

## Usage

Use `neofs-cli control` (see [cli.md](./cli.md#7-control-node-control) and
[neofs-cli control](./cli-commands/neofs-cli_control.md)) to send signed
requests to the local control endpoint. Common flags are `--endpoint` (local
control address), `-w`/`--wallet` (and `--address` for non-default wallet
accounts), and `-c`/`--config` (to load endpoint and wallet settings from a
config file such as `node-control.yaml` or `ir-control.yaml`):

```shell
# Storage Node health check
neofs-cli control healthcheck --endpoint localhost:8090 -w /path/to/wallet.json

# Inner Ring node health check (requires --ir)
neofs-cli control healthcheck --ir --endpoint localhost:8090 -w /path/to/wallet.json

# Using a dedicated CLI control config file
neofs-cli -c /etc/neofs/storage/control.yml control healthcheck
```

### Storage Node operations

- **Health check:** [`neofs-cli control healthcheck`](./cli-commands/neofs-cli_control_healthcheck.md) — check application health and network map status.
- **Network map status and maintenance:** [`neofs-cli control set-status`](./cli-commands/neofs-cli_control_set-status.md) — switch the node between `online`, `offline`, and `maintenance` (see [maintenance.md](./maintenance.md)).
- **Shard management:** [`neofs-cli control shards`](./cli-commands/neofs-cli_control_shards.md) — list shards, change [shard modes](./shard-modes.md) (`set-mode`), dump/restore shard data (`dump`, `restore`), evacuate a shard (`evacuate`), and flush write-cache (`flush-cache`).
- **Object operations:** [`neofs-cli control object`](./cli-commands/neofs-cli_control_object.md) (`list`, `status`, `revive`) and [`neofs-cli control drop-objects`](./cli-commands/neofs-cli_control_drop-objects.md) — inspect, revive, or immediately remove local objects.

### Inner Ring operations

- **Health check:** [`neofs-cli control healthcheck --ir`](./cli-commands/neofs-cli_control_healthcheck.md) — check Inner Ring application health.
- **Notary requests:** [`neofs-cli control notary`](./cli-commands/neofs-cli_control_notary.md) (`list`, `request`, `sign`) — list, submit, and sign notary requests on the Inner Ring node.
