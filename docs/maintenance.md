# Maintenance mode of storage nodes

## Overview

Storage nodes turn to maintenance mode (MM) while internal procedures are required
to troubleshoot storage service issues. Data on MM nodes MAY be temporarily
unavailable depending on the procedures carried out at the site. Such nodes stay
in the network map and in the placement of objects; the sections below describe
how they differ from fully functional ones. Nodes independently carry out the
procedure for turning on and off the MM.

## Reflection in the network map

To globally notify the network about the start of maintenance procedures, the node
MAY set the corresponding state in the network map.

To switch the node to MM via the local [control service](./control-service.md), exec:
```shell
$ neofs-cli control set-status --status maintenance
```

To stop the maintenance, use the same command with the `online` state.

Note that the node starts maintenance instantly, while the network map state is changed
asynchronously: Inner Ring receives switch requests and updates the state of the candidate node for the
next network map. The change will take effect no earlier than the next epoch
in which a new version of the network map is released. If the command could not
send its request, a node that is in the network map has changed its own state
all the same and announces it with its next heartbeat.

Until then other nodes treat the node as an online one: if it is switched off,
its replicas can be recreated like those of a failed node. Before switching the
node off, wait until the network map shows the new state: `neofs-cli netmap
nodeinfo` shows it for the node itself, `neofs-cli netmap snapshot` for all
nodes. The same applies when the maintenance is stopped.

A restarted node that is in the network map takes the MM state from its
candidate record in the Netmap contract, which can have a command that the
network map does not show yet: a node in the MM state denies object operations
after the restart. If the record cannot be read, the node goes by the network
map. A restart before the Inner Ring has processed the request can still undo
the command, and a node that registers again at start leaves the MM state (see
below).

The network map keeps the MM state for as long as the node sends heartbeats. A
node that is switched off is removed from the network map like any other one,
once it has been silent for the number of epochs set as the cleanup threshold of
the Netmap contract: with the default of 3, a node whose last heartbeat was in
epoch N is removed with epoch N+4 (0 turns the removal off; the epoch duration
is a network setting in seconds). From then on requests to a container whose
placement policy the remaining nodes cannot satisfy fail, also for objects that
these nodes store, until enough nodes are in the network map again. A node
still serves its own objects to requests with TTL 1.

The contract adds a node as online only: a node that registers again leaves the
MM state. It does so when its attributes change (the version and the storage
capacity are among them), at start or on a configuration reload, when it starts
with other addresses than the network map has for it, and after it was removed
(a running node registers again by itself).

A node receives no storage payment for the epochs in which the network map
shows it in the MM state.

## Object service

Nodes under maintenance MAY fail operations of the NeoFS Object API. The node
maintained in the current repository denies object operations with dedicated
status `NODE_UNDER_MAINTENANCE`, but still stores what other nodes send to it:
- any object that a container node replicates to it;
- signed tombstones and locks sent to it with TTL 1, which is how a node outside
  the container delivers them.

So a running MM-node keeps receiving object removals. A removal that did not
reach it (the node was switched off or restarted at that moment, or its shards
did not accept writes) is not sent again while the maintenance lasts. After the
maintenance other nodes replicate it to the node, which has to happen before
its tombstone expires (see the `TombstoneLifetime` network setting): objects
deleted meanwhile can come back with a storage that returns later. Note that a
removal is not applied later to a shard that was read-only while another shard
of the node stored the tombstone.

Other nodes pass over a node that responds with this status. A read is served by
the remaining container nodes and fails with `OBJECT_NOT_FOUND` if they cannot
serve it; a search result can be marked as incomplete.

Requests in progress are not waited for: an object that is being written
through the node when the maintenance starts is refused with its next message.

Maintenance does not stop the background processes of the node itself (policer,
garbage collector). Use [shard modes](./shard-modes.md) to protect its storage
from changes. A mode set with `neofs-cli control shards set-mode` is replaced by
the configured one on a configuration reload or a restart.

## Data replication

Data persistence after node maintenance is expected but not guaranteed.
In the basic case, the data replication mechanism would create backup replicas
of objects that should be stored on the MM-node. To reduce network load and
data operations, replicas on MM-nodes are a priori considered correct. For as
long as the network map shows the MM state, such a node is not asked, the
replicas and EC parts that belong on it are not recreated, and additional
replicas on other nodes are kept.

A running MM-node still receives new objects from the other container nodes. An
object with a single replica can therefore be unavailable until the maintenance
ends. Nothing limits the number of MM-nodes: an object that the remaining nodes
cannot serve is unavailable for that time.
