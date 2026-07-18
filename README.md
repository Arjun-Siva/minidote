# Minidote

Minidote - causally-ordered, replicated CRDT database running on the BEAM (Elixir/Erlang). Guarantees dynamic membership of replica nodes and persistence on disk

---

## Setup Instructions

### Installation & Testing

Fetch dependencies and run the complete test suite:

```bash
cd minidote
mix deps.get
mix test
```

---

## Client API

The `Minidote` top-level module acts as the primary interface. It delegates operations to the local node's server by default, but can route across the network to any connected peer using the `:replica` option.


### Reading Objects

Fetch the current state of one or more CRDT keys alongside the node's Vector Clock:

```elixir
key = {"cart", :antidote_crdt_set_aw, "user_123"}
{:ok, results, vc} = Minidote.read_objects([key])
```

### Updating Objects

Apply downstream operations to CRDTs. Returns the incremented Vector Clock:

```elixir
update = {{"cart", :antidote_crdt_set_aw, "user_123"}, :add, "Apple"}
{:ok, new_vc} = Minidote.update_objects([update])
```

### Inspecting Vector Clocks

Synchronously fetch the local node's current causal clock:

```elixir
{:ok, current_vc} = Minidote.get_vc()
```

---

## Quickstart Tutorial: Multi-Node Terminal Cluster

### 1. Launch a 2-Node Cluster

Open two separate terminal windows and start named IEx sessions. We may open node3 later:

**Terminal 1 (Node 1):**

```bash
MINIDOTE_NODES=node1@localhost,node2@localhost,node3@localhost iex --sname node1@localhost -S mix
```

**Terminal 2 (Node 2):**

```bash
MINIDOTE_NODES=node1@localhost,node2@localhost,node3@localhost iex --sname node2@localhost -S mix
Node.list() # To check the nodes connected
```

### 2. Perform Causal Broadcasts

Write data on **Node 1** and read it instantly from **Node 2**:

In Node 1:
```elixir
key = {"cart", :antidote_crdt_set_aw, "user_123"}
Minidote.update_objects([{key, :add, "Apple"}])
```
In Node 2:
```elixir
Minidote.read_objects([key])
```

### 4. Test Concurrent Updates & Merging

To test concurrent updates, we can first *pause* the LinkLayer's outgoing messages, perform concurrent updates in 2 nodes, and then *resume* LinkLayer:

In Node 1:
```elixir
Minidote.LinkLayer.pause(Minidote.LinkLayer)
Minidote.update_objects([{key, :add, "Banana"}])
```
In Node 2:
```elixir
Minidote.LinkLayer.pause(Minidote.LinkLayer)
Minidote.update_objects([{key, :add, "Carrot"}])
```

In Node 1 and Node 2, resume and verify convergence:
```elixir
Minidote.LinkLayer.resume(Minidote.LinkLayer)
Minidote.read_objects([key])
```

### 5. Crash Recovery & Catch-Up

**Terminal 3 (Node 3):**
Start Node 3 and see it download logs/binary state from other nodes
```bash
MINIDOTE_NODES=node1@localhost,node2@localhost,node3@localhost iex --sname node3@localhost -S mix
key = {"cart", :antidote_crdt_set_aw, "user_123"}
Minidote.read_objects([key])
```

**Kill Node 2** in Terminal 2, press `Ctrl+C` twice.

Perform an update in Node 3
```elixir
Minidote.update_objects([{key, :add, "Dragon Fruit"}])
```

**Relaunch Node 2** in terminal 2 and observe it catching up with the last update:
```bash
MINIDOTE_NODES=node1@localhost,node2@localhost,node3@localhost iex --sname node2@localhost -S mix
key = {"cart", :antidote_crdt_set_aw, "user_123"}
Minidote.read_objects([key])
```

---

## Architecture Overview

Minidote separates network routing, causal ordering, CRDTs state, and disk persistence into distinct layers:

### `Minidote` (Client API)

The entry point for client applications. It routes read and update requests to the local `MultinodeServer` or forwards them across the network via BEAM distribution tuples (`{Name, Node}`).

### `Minidote.MultinodeServer` (State & Execution)

Holds the in-memory map of live CRDT objects (`%{key => crdt_state}`).

* **Writes:** Generates downstream CRDT effects without mutating local memory, passing them to `Broadcast`.
* **Reads:** Evaluates CRDT values directly from memory.
* **Application:** Modifies local state only when `Broadcast` confirms causal dependencies are met.

### `Minidote.Broadcast` (Causal Coordinator)

Manages Vector Clocks, sequence numbers, and causal consistency.

* **Holdback Buffer:** Intercepts incoming messages and buffers out-of-order envelopes until their causal dependencies arrive.
* **Sync Protocol:** Manages bidirectional pings, pull requests, and state synchronization.
* **Log Pruning:** Runs a periodic loop (executes once in 5 minutes) to calculate the cluster-wide safe deletion floor and trigger disk snapshots.

### `Minidote.StorageEngine` (Persistence)

Guarantees durability using Erlang's DETS and atomic file operations.

* **Write-Ahead Log (WAL):** Synchronously writes every outgoing and incoming envelope to disk before applying updates to CRDTs in MultinodeServer.
* **Atomic Snapshots:** Periodically compresses RAM state to `.snap` files using OS-level atomic file renaming (`File.rename/2`) to prevent corruption during crashes.
* **Dynamic Fallback:** Serves historical delta logs to slightly lagging peers, or ships complete binary snapshots to nodes that fall behind the WAL pruning horizon.

### `Minidote.LinkLayer` (Network)

An abstraction layer wrapping Erlang's Process Groups (`:pg`). It maintains cluster membership, registers local broadcast coordinators, and simulates temporary partitions by pausing and resuming outgoing messages.

---
