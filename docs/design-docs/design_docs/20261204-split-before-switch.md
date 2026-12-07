# Online shard split before switching traffic

A growing collection can exceed the capacity of a single shard. This protocol splits one source S into two targets. S remains the only shard serving its rows and deletes until all inherited segments are ready on their targets. Other shards keep their existing keys. The operation uses one read topology change.

## Preparation

DataCoord persists the split task, selects distinct available PChannels and reserves fresh virtual channel suffixes. PrepareSplit establishes an ordered pair of inactive targets, seals mixed growing segments on S and publishes the new write mapping. Public SDK `DescribeCollection` responses remain unchanged; Proxy fetches the `SplitRoutingImage` (`shard_modulus`, `shard_infos`, `published_shard_topology`) atomically from the same RootCoord collection snapshot via an internal `root_coord.proto` Describe RPC. In a preparing collection the logical target and the WAL destination differ. The proxy groups rows by target for the message body, attaches its ordinal, and appends all bodies for S through the same physical-channel append. The original source transaction and its idempotency window remain the unit of commit. A stale writer refreshes its table before retrying a definitely rejected write.

The routing table covers every residue exactly once. When a source owns only one residue, doubling the modulus lifts every unaffected residue into two congruent slots. Idempotent AutoID uses the original row offset to select a slot and selects a real PK whose hash belongs to the same logical target. Deletes and compaction hash the actual PK.

DataNode splits mixed sealed segments into source-owned, target-tagged segments. DataCoord replaces their inputs in the source DataView after each task. Source readers continue to use S's transform stream. Ordinary compactions preserve the target tag. Loaded targets may prewarm immutable columns and indexes without serving a query or attaching an incorrect delete stream. Before fencing, a task can abort and restore ordinary S writes.

## Switch and recovery

On a replicating primary the precondition check covers each member of the confirmed topology revision. Each cluster rewrites its own segments and creates its own seed. A replication-independent target ordinal identifies a child even when channel names differ.

While S is still writable, DataCoord issues a source ManualFlush identified by the split task and round. The source WAL persists the cut and the segment IDs sealed by that round. DataCoord waits for materialization through that cut and compacts the corresponding L0 deletes into the target-tagged source segments. A loaded collection refreshes the target prewarm DataView and waits for both targets to report Up at that version. Later writes stay outside the frozen batch. A residual above the configured byte threshold permits one more round. The final fence still covers writes and deletes accepted after the last cut.

FenceSplit closes S to new writes, records its WAL time and seals the remaining segments. Adoption requires the WAL and materialization frontiers, completion of pending imports and compactions, and continuous deletion coverage for each surviving segment. The task persists a chunked adoption manifest and publishes its committed root and new DataView atomically. Readers retain the published source view during the transition and can recover it following a node loss.

ActivateSplit establishes a target-local timestamp beyond the local fence. Target admission depends on durable local adoption and seed availability, including after promotion. Both query MVCC frontiers and execution visibility must be initialized before a first read. The target subscribes its own delete stream from the certified cursor. Loaded collections require the serving target views. Unloaded collections advance without waiting for a view. The source rejects new stale strong plans before the routing callback publishes the new collection topology. Pinned older queries drain before source resource release.

Background cleanup conditionally updates segment ownership without overwriting newer manifests or deletion cursors. RetireSplitShard is local and leaves a fence for stale writers. Throughput, warm resource reuse and write-pause latency require measurement under workload.

Each target retains the source's idempotent Insert results across an idle period or an owner restart. Expiration uses that target's own applied MVCC progress. The target persists release of its inherited seed reference. A further split protects the parent reference while it exports its child seed. DataCoord collects the per-cluster object after durable local progress on both targets, with a separate path for a collection drop. A primary and its standby can therefore reclaim their objects at different times.

The detailed protocol, recovery matrix and milestones appear in the [implementation design, revision 51](https://zilliverse.feishu.cn/docx/VqlOdqkRJoaLESx56ZTcxGB6nyc).
