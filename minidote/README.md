# Minidote (single-node)

* objects addressed by `{key, type, bucket}`, one `antidote_crdt` instance per key;
* `Minidote.read_objects/2` and `Minidote.update_objects/2` (single default store),
  or `Minidote.Server.{read_objects,update_objects}/3` for explicit/multiple replicas;
* operation-based lifecycle: `downstream/3` runs once at the origin, then the
  effect is applied via delivery (`update/3`) on every group member;
* uniform replication: every replica is a member of its own group (`:peers` always
  includes itself, never empty), so an update is prepared once and broadcast to
  the whole group, and effects are applied only on delivery
* an atomic multi-object update advances the session clock once;
* `Minidote.Server.set_peers/2` + `receive_effects/4` are the (naive, non-causal)
  replication seam

## Build & test

```sh
mix deps.get
mix test
```
## Minidote Architecture
<pre>
Minidote.Cluster / Application (Root Supervisor)
├── Registry (:unique, Minidote.ReplicaRegistry)
├── :pg (Erlang Process Groups Bus)
├── Minidote.LinkLayer (Shared Global Network Simulator/Router)
└── Minidote.DynamicReplicaSupervisor (DynamicSupervisor)
     ├── ReplicaStack (:node_a) [one_for_all]
     │    ├── MultinodeServer (:node_a)
     │    └── Broadcast (:node_a)
     └── ReplicaStack (:node_b) [one_for_all]
          ├── MultinodeServer (:node_b)
          └── Broadcast (:node_b)
</pre>

## Launching ReplicaStacks with Replica Supervisor
```sh
> iex -S mix
Minidote.active_replicas()
key = {"k", :antidote_crdt_set_aw, "user"}
Minidote.update_objects([{key, :add, "Apple"}])
Minidote.update_objects([{key, :add, "Banana"}])
Minidote.start_replica(:node_beta)
Minidote.active_replicas()
Minidote.read_objects([key], replica: :node_beta)
```
