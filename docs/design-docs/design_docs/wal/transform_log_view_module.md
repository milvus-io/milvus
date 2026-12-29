# Transform Storage And Consumer Design Index

- Feature DRI: @chyezh
- Primary Approver: @czs007
- Independent Approver: @weiliu1031
- Design Review: 2026-07-29

The agreed design separates shared storage, L0 materialization, and subscriptions:

- [WALSummary](summary.md): sole record storage, bounded reads, readable
  coverage, durability, confirmation, and retention.
- [L0 Materializer](summary_l0_materializer.md) reads bounded Delete batches
  from Summary after earlier L1 final publication.
- [TransformLog Subscription Adaptor](transform_log.md): implemented read-only
  Summary wrapper for local SN bounded Delete replay; no observation or
  materialization. Remote/QN consumer integration remains planned.

```text
RecoveryStorage -> WALSummary
                -> PChannelRecoveryManager
                     -> VChannelRecoveryModule
                          -> L0Materializer -> bounded Summary reads

GrowingRuntime bootstrap -> local TransformLog adaptor -> WALSummary reads
```

The materializer's durable cursor is carried by VChannelMeta; it has no separate
catalog. The consumer retains only explicit completion handles.
TransformLog subscriptions do not participate in message completion.
RecoveryStorage combines Tracker completion with `WALSummary.LastAcked()` before
publishing the global checkpoint.

Related contracts:

- [WAL Message Ack Design](message_ack.md)
- [Recovery Tail Controller](recovery-tail-controller.md)
- [Broadcast Ack Module](broadcast_ack_module.md)
- [StreamingNode VChannel WAL Input View](streamingnode_vchannel_wal_view.md)
