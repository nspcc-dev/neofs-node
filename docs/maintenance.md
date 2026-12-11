# Maintenance mode of storage nodes

## Overview

Storage nodes turn to maintenance mode (MM) while internal procedures are required
to troubleshoot storage service issues. Data on MM nodes MAY be temporarily
unavailable depending on the procedures carried out at the site. Otherwise, such
nodes do not differ from fully functional ones. Nodes independently carry out
the procedure for turning on and off the MM.

## Reflection in the network map

To globally notify the network about the start of maintenance procedures, the node
MAY set the corresponding state in the network map.

To switch the node to MM via the local [control service](./control-service.md), exec:
```shell
$ neofs-cli control set-status --status maintenance
```

To stop the maintenance, use the same command but with any other supported state.

Note that the node starts maintenance instantly, while the network map state is changed
asynchronously: Inner Ring receives switch requests and updates the state of the candidate node for the
next network map. The change will take effect no earlier than the next epoch
in which a new version of the network map is released.

The network map keeps the MM state for as long as the node sends heartbeats. A
node that is switched off is removed from the network map like any other one,
once it has been silent for the number of epochs set as the cleanup threshold of
the Netmap contract (3 by default). The contract adds a node as online only: a
node that registers again leaves the MM state. It does so when its attributes
change (the version and the storage capacity are among them), at start or on a
configuration reload, when it starts with other addresses than the network map
has for it, and after it was removed.

## Object service

Nodes under maintenance MAY fail operations of the NeoFS Object API. The node
maintained in the current repository denies object operations with dedicated
status `NODE_UNDER_MAINTENANCE`, but still stores what other nodes send to it:
- any object that a container node replicates to it;
- tombstones and locks that a node outside the container sends to it.

So a running MM-node keeps receiving object removals. A node that is switched
off, or whose shards do not accept writes, does not: removals reach it when it
is online again, for as long as their tombstones exist (see the
`TombstoneLifetime` network setting). If its storage returns later than that,
objects deleted meanwhile come back with it.

Other nodes pass over a node that responds with this status. A read is served by
the remaining container nodes and fails with `OBJECT_NOT_FOUND` if they cannot
serve it; a search result can be marked as incomplete.

Maintenance does not stop the background processes of the node itself (policer,
garbage collector). Use [shard modes](./shard-modes.md) to protect its storage
from changes.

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
