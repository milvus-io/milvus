# MEP: Stateful Search Iterator V3 between calls to Next

- **Created:** 2026-12-24
- **Author(s):** @jamesgao-jpg
- **Status:** Draft (WIP)
- **Component:** Search, QueryView, ReduceStream, SDKs
- **Related issues:** [#57371](https://github.com/milvus-io/milvus/issues/57371), [#45048](https://github.com/milvus-io/milvus/issues/45048)

## Summary

An SDK asks for three hits at a time. It receives `[1, 2, 3]`, spends 30 seconds
processing them, then calls `Next()` again. The user expects `[4, 5, 6]`.
The server sees two separate requests. What has to survive between them?

This proposal keeps the original search execution alive. Both alternatives
retain each shard's QueryView, segment traversals and unread results. The
decision for review is **whether losing the executing Proxy should end the
iterator**. Proposal 1 allows a replacement to reconstruct the merge. Proposal 2
keeps the merge on one Proxy and fails if that Proxy is lost. Neither is an
implemented recovery guarantee.

## Motivation and scope

V2 remembers where the last page **ended**, not how far the search **ran**.
For indexed sealed segments, a later request can repeat work in a new
[segment search](../../../internal/core/src/query/SearchOnSealed.cpp).
The [cursor](../../../internal/proxy/dql/search_util.go) carries a distance
boundary and, when available, the primary key and element index for
[ties](../../../internal/core/src/query/CachedSearchIterator.h).

There are two distinct problems:

1. **Snapshot continuity.** Fixing the MVCC timestamp does not pin the physical
   view. Index changes can move a hit across the distance boundary. A change
   in loaded partitions can change the search scope. A V2 iterator can use
   the [StreamingNode part of Proposal 1](#streamingnode-iteratorstate)
   to retain its original view while still executing a fresh search per page.
2. **Execution continuity.** To avoid repeating the traversal, V3 needs to
   preserve the execution itself. Keeping only the segment iterators is not
   enough. Suppose a merge compares 3 and 4, selects 3 and fills the page.
   The segment that produced 4 may already have advanced past it. If we throw
   away every buffered copy, there is no way to recover 4 by reading forward.

This document covers lifetime, delivery and recovery between calls. It assumes
a pull-based segment iterator and a merge tree built on
[ReduceStream](20261106-streaming_reduce.md). It does not specify how to
implement incremental ANN traversal in Segcore. The running example assumes
one query vector, indexed sealed segments and a stable total order. Extending
replay to other execution modes requires separate verification.

## Requirements

- Return the next batch from the original execution or report that the iterator
  is invalid. Never silently substitute a new view or restart a lost traversal.
- Keep the original read binding through any large-field requery. Completing
  the last ANN read does not end the need for the view.
- A dropped response must not skip a batch. Sending data is not proof that
  the SDK received it.
- Reclaim resources even if the SDK exits without calling `Close()`. No node
  should depend on receiving a final cleanup message from a failed peer.

## Ownership and interfaces

A [ReduceStream](../../../internal/util/reduce/reduce_stream.go) knows which
child to read, which head to select and what remains buffered. It does not
know whether the SDK has accepted a batch, which RPC to reopen or how long to
wait for another call. Keep those decisions in the iterator. Ordinary searches
do not need an iterator lease or a cross-request replay protocol.

| Owner | State it keeps | Why |
| --- | --- | --- |
| SDK: `ClientIterator` | Token, last accepted ACK, previous executing Proxy ID | Identify the iteration, delivery boundary and previous executor. |
| Proxy: `ProxyIterator` | Per-shard plans, final and per-vchannel reducers, child cursors and buffers | Merge a batch, fetch missing fields and compute its ACK. |
| StreamingNode (SN): `IteratorState` | Original view reference and plan per iterator and shard | Preserve the resources, MVCC, worker selection and segment scope for that shard. |
| QueryNode (QN): `QNIterator` | Segment merge tree, traversal state and unacknowledged output per iterator and shard | Continue the local search and replay output already read from segments. |
| Segment: `segmentIterator` | Segment handle and execution state, including an index pin and ANN iterator when applicable | Resume an individual traversal. Two searches may share an index but not traversal positions. |

The SDK, Proxy and QN iterators expose conceptual `Open`, `Next` and `Close`
operations. SN state and the local manager do not produce hits. A view-only
SN connection is not an input to the k-way merge.

### Client protocol

The following describes logical fields, not a proposed protobuf encoding.
The SDK treats server-issued state as opaque.

```text
IteratorToken = (globally unique iteratorID, map[ShardID]QueryViewVersion)
ACK = (lastReceivedBatch, map[ShardID]position, map[ShardID]map[QN]position)
ClientIterator = (token, ACK, previousProxyID)
```

1. `Open` retains the search request. The first `Next` sends it with ACK 0.
2. On a complete successful response, install the token, ACK and executor ID
   together. Send those values back on the next call through any ingress Proxy.
3. On an incomplete response, retain the previous values. On definitive loss
   of required state, terminate rather than silently creating a new iterator.
4. `Close` stops fetching and asks the server to release state. Expiry is the
   fallback if the notification never arrives.

A retry before the first token arrives needs a separate identity rule. The
examples below assume the SDK already has a token and calls are serialized.

## Delivery and replay

Let the numbers denote global ranks, not primary keys. Each row is one complete
merge unit in this example.

| Shard | Worker | Output sent to Proxy B | Accepted in batch 1 | First unread unit |
| --- | --- | --- | --- | --- |
| S1 | QN1 | 1, 3, 7 | 1, 3 | 7 |
| S1 | QN2 | 4, 6, 9 | none | 4 |
| S2 | QN3 | 2, 5, 8 | 2 | 5 |

A batch number distinguishes a retry from a new request, but does not tell
Proxy A where to resume after B disappears. Even knowing that S1 supplied two
hits does not say which QN supplied them. Both came from QN1. **QN2 sent three
units but may discard zero.**

### Cumulative ACKs

| SDK accepted | Batch | S1 | S2 | QN1 | QN2 | QN3 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Nothing | 0 | 0 | 0 | 0 | 0 | 0 |
| 1, 2, 3 | 1 | 2 | 1 | 2 | 0 | 1 |
| 4, 5, 6 | 2 | 4 | 2 | 2 | 2 | 2 |
| 7, 8, 9 | 3 | 6 | 3 | 3 | 3 | 3 |

The vchannel reducer records each unit's source shard and QN before appending
it to a chunk. Finish a unit before checking the chunk byte target. The final
reducer refills depleted child buffers on demand. Refilling does not advance an
ACK. Only units selected for delivery contribute to the proposed next ACK.

```text
reduceBatch(accepted):
    next = copy(accepted)
    while batch has room and the merge has another unit:
        unit = popBestUnit()
        append unit to batch
        next.shards[unit.shard] += 1
        next.workers[unit.shard][unit.qn] += 1
    next.lastReceivedBatch += 1
    return batch, next
```

The proposed ACK becomes evidence of delivery only when the SDK echoes it.
No additional acknowledgement RPC is needed.

```text
SDK -> Proxy: Next(ACK 0)
SDK <- Proxy: [1, 2, 3], ACK 1
SDK -> Proxy: Next(ACK 1)
       Proxy: [4, 5, 6], ACK 2    (response lost)
SDK -> Proxy: Next(ACK 1)         (retry, not a request for batch 3)
SDK <- Proxy: [4, 5, 6], ACK 2
SDK -> Proxy: Next(ACK 2)         (batch 2 is now confirmed)
```

Each QN tracks three cumulative positions: **produced** by the local merge,
**sent** at least once, and **acknowledged** by the SDK. Positions count units,
not chunks. Discard only the acknowledged prefix, retaining a partial chunk's
suffix. Applying the same ACK twice must not discard more data. Reject invalid
resume requests before advancing. Neither the view-only SN nor an individual
segment iterator processes delivery ACKs.

## IteratorManager

An ACK cannot tell QN2 whether the SDK will ever come back for 4. Each node
that must independently expire state runs one local manager shared by its
iterators. The lease belongs to the object; do not keep a second deadline in
the manager.

| Proposal | Manager location | Lookup key | Object |
| --- | --- | --- | --- |
| 1 | SN | iterator ID, shard ID | IteratorState |
| 1 | QN | iterator ID, shard ID | QNIterator |
| 2 | Executing Proxy | iterator ID | ProxyIterator |

Start the manager before admitting operations. On shutdown stop admitting
work and checking deadlines, drain or cancel operations, then close the objects
before their dependencies. A restarted manager is empty.

### Registration, renewal and reclamation

An expiry check can observe an old deadline just before a successful renewal.
Serialize renewal with the decision to remove the entry. Do not hold a manager
lock while making RPCs, waiting for users or freeing resources.

```text
register(key):
    open the object outside the lock; unwind partial acquisition on failure
    under lock, publish only if still accepting and key is absent
    if publication fails, close the new object without replacing the old one

acquire(key, version, renew, use):
    under lock:
        reject shutdown, missing state, version mismatch or elapsed deadline
        if renew: extend the object's lease
        if use: register this operation as a user
    run outside the lock; always unregister use on exit

remove(key, expectedObject, reason):
    under lock:
        return if the key no longer refers to expectedObject
        for expiry, recheck the deadline and return if renewed
        remove the entry so new users cannot acquire it
    outside the lock, cancel as needed, wait for users and close once
```

A periodic check snapshots keys and identities before trying removal. A delayed
check cannot resurrect expired state. Renewal alone never consumes a result.
The examples assume a request finishes within the idle period. One QN can be
idle while the Proxy waits for another QN or a requery; handling a single slow
call remains open.

### Resource accounting

Expiry handles abandoned clients, not overload from active clients. Count view
references separately from distinct views and versions whose retirement is
delayed. Track segment handles, read states and index pins separately from
per-traversal inputs, filters and scratch space. Measure unread child chunks,
replay buffers, pending responses and long-lived streams. Closing 99 of 100
iterators sharing an index may release no index memory. Admission limits and
cross-node accounting are not settled by this proposal.

## Proposal 1: Reconnect on each call

Any Proxy can execute the next call, provided that every required SN and QN
still has its state. The previous Proxy ID is a cache hint. The merge tree on
a Proxy may be evicted without closing the iterator on the workers.

### Open and resume

1. B assigns an iterator ID. As part of planning each shard, ask its SN to
   retain the view and plan. Waiting until after planning to take the reference
   creates a race with retirement. Record the selected shard and version.
2. Open local iterators on every participating QN. On partial failure, close
   successful opens and do not publish a partial iterator.
3. On a later call, ingress Proxy A renews every SN entry and retrieves the
   plans. Renew **every** participating QN, including QN2, even if a Proxy has
   enough buffered data for this batch. A missing worker may own the very next
   hit. On failure, stop and attempt cleanup on all reachable participants.
4. Choose one executor. Reuse B's cached tree only if identity, plans and ACK
   match. Otherwise A reconstructs from the SDK's ACK. Do not renew twice.
5. Attach this call's RPCs, merge a batch and finish requery against the
   original plans. Record the new ACK and buffered positions. Return the
   batch, token, ACK and executor ID. Close per-call RPCs even on failure;
   do not reuse a partially advanced tree.

### StreamingNode: IteratorState

The token names a view. It cannot prevent that view from retiring. Even a
sealed-only search may need it later to fetch output fields. For each shard,
retain an owned reference, the original plan (including MVCC, workers and
segment selections) and an idle lease. The reference answers **which view**;
the lease answers **how long to hold it without another call**. See the
[ordinary serving lease](qviews/query_view_lease.md) for the existing lifetime.

On renewal, look up the original entry and check its version. Copy its plan
while the entry is in use. Do not choose new workers or create a replacement
entry on a miss. On explicit close, return a copy of the plan so the Proxy can
notify the original workers. On expiry, release this iterator's reference
without waiting for other nodes or destroying a shared view.

### QueryNode: QNIterator

Renewing a QN lease does not apply an ACK or advance a traversal. When a data
RPC opens, distinguish the SDK's accepted prefix from data the Proxy already
holds. For QN2 after batch 1:

| Executor | ACK position | Resume position | Source of 4 and 6 |
| --- | ---: | ---: | --- |
| B reusing its tree | 0 | 3 | B's unread buffer |
| A reconstructing | 0 | 0 | Replay from QN2 |

```text
openStream(ack, resume):
    require acknowledged <= ack <= resume <= sent
    discard output strictly before ack; acknowledged = ack
    pos = resume                         # local to this RPC
    while the caller needs data:
        if pos < produced: replay retained output starting at pos
        else: merge and retain more output, or report exhaustion
        after a successful send:
            pos += units sent
            sent = max(sent, pos)        # replays do not count twice
```

Coordinate sending, publishing the sent position and accepting ACKs. On RPC
exit end this use, not the QN iterator. On iterator close, drain users, close
the local tree and its segment iterators, and release the remaining output.

With ACK 1, A receives suffixes `[7]`, `[4, 6, 9]` and `[5, 8]`. S1 supplies
4 and 6, S2 supplies 5. A returns `[4, 5, 6]` without restarting a segment.
This assumes deterministic replay and that the previous call has stopped.
A timeout alone does not prove either condition.

### Closing the iteration

A can close without B's cached tree. Contact each SN named in the token, then
close each worker in every returned plan. Continue after individual failures.
If a plan is already gone, the unreachable QN entries still expire locally.
Do not close before the final requery completes.

## Proposal 2: Keep one executing Proxy

The ingress Proxy may change; the executor may not. B opens the downstream
streams and registers its tree only after successful initialization. Unwind
partial opens. The SDK uses the same protocol, but A must forward subsequent
calls and close requests to B. A does not renew downstream leases.

B's local manager owns the idle timeout. The tree owns its long-lived RPCs.
B also keeps the previous request's ACK and the complete response after
requery, including its proposed ACK. Serialize calls for this iterator.

| ACK received by B | Action |
| --- | --- |
| ACK 0 on the first request | Produce batch 1. |
| Same ACK that produced the pending response | Resend that response without advancing. |
| ACK of the pending response | Release the response and compute the next batch. |
| Anything else | Reject without advancing. |

Forward only SDK-confirmed positions to every participating QN, including
those not asked to send more data. Do not send delivery ACKs to a view-only
SN. Preserve a complete new response before returning it. Do not deliver
partial results on a merge, requery or required stream failure.

The SN handler holds the view reference and plan for the lifetime of the RPC.
The QN handler keeps the merge tree, traversal resources and replay buffer.
Neither needs a separate iterator idle lease. Exhausting data is not a client
ACK: the protocol must distinguish exhaustion from stream failure and permit
final acknowledgements. Keeping only B's copy of unread output is a possible
optimization, not an assumption of this design.

On close or idle expiry, remove B's entry, drain users and close the tree.
Each reducer closes the streams it owns. Downstream handlers free their local
objects on stream termination. If B disappears, cleanup depends on detecting
the broken connections. A cannot take over.

## Failure behavior and decision

| Event | Proposal 1 | Proposal 2 |
| --- | --- | --- |
| Ingress A fails | Retry through another Proxy. | Retry through another Proxy to B. |
| Executor B fails | Rebuild from ACK and retained QN output if replay is valid. | Fail the iterator. |
| Response lost after merge | Replay from the last accepted positions. | Resend B's pending response. |
| Required QN stream breaks | Reconnect if leases and state survive. | Fail the iterator. |
| Required SN or QN state lost, or lease expired | Fail the iterator. | Fail the iterator. |
| SDK disappears | SNs and QNs expire independently. | B expires the tree and closes streams. |

If the SDK has accepted `[1, 2, 3]` and B dies holding `[4, 5, 6]`, must A
still deliver that exact second batch? If yes, Proposal 1 must prove replay
and pay for distributed renewal. If no, Proposal 2 avoids reconstruction but
requires B and its streams throughout. Neither can recover a lost segment
traversal. The choice is open.

## Compatibility and verification plan

Keep existing APIs and V2 cursor semantics separate from V3 delivery ACKs.
Do not interpret a distance boundary as proof of a worker position. Negotiate
support before issuing new tokens; an incompatible reader must not silently
restart the search. Iterator state is local and is not recovered by WAL replay
or cluster switchover. No wire format or rollout policy is finalized here.

- Reproduce the three-worker example with different chunk sizes, split ACKs
  inside chunks and repeat ACK 1. Drop response 2. Verify the retry returns
  exactly 4, 5, 6 and the next batch begins at 7.
- Lose B, a relay, a required worker and a view separately. Check the table
  above. Exercise requery, normal exhaustion, teardown and client abandonment.
- Race renewal with expiry, close and shutdown. Cover partial open and renewal,
  two iterators on a shared view, and a stale timer observing a replaced entry.
- Test equal scores, duplicate elimination and output ordering before assuming
  that per-worker counts suffice. Decide how to represent skipped units.
- Resolve overlapping requests, a lost first response, and calls exceeding
  the idle lease. Measure memory under slow ACKs and cleanup time after
  disconnect before setting limits or selecting an alternative.
