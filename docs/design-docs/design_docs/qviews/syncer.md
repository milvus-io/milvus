# Syncer Design

- Feature DRI: @chyezh
- Primary Approver: @czs007
- Independent Approver: @weiliu1031
- Design Review: 2026-07-29

> A reliable message delivery layer over unreliable gRPC bidirectional streams.
> Package: [`internal/views/coord/coordview/syncer/`](../../../../internal/views/coord/coordview/syncer/), Proto: [view.proto](../../../../pkg/proto/view.proto)

## 1. Architecture

```
┌───────────────────────────────────────────────────────────────────┐
│                     Coord Manager (Caller)                       │
│         │ SyncViews(group)          ▲ OnSyncResponse /          │
│         ▼                           │ OnQueryNodeLost           │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                     ReliableSyncer                          │ │
│  │  • Listens for local QueryCoord updates                    │ │
│  │  • Seeds SN streams; adds targets on SyncViews                │ │
│  │  • Drains Workers confirmed lost by QC                     │ │
│  │                                                             │ │
│  │  ┌──────────────────┐ ┌──────────────────┐                 │ │
│  │  │ resumableSyncer  │ │ resumableSyncer  │ ...             │ │
│  │  │ (per work node)  │ │ (per work node)  │                 │ │
│  │  │ • pendingSync    │ │ • pendingSync    │                 │ │
│  │  │ • backoff retry  │ │ • backoff retry  │                 │ │
│  │  │ • send/recv loop │ │ • send/recv loop │                 │ │
│  │  └──────────────────┘ └──────────────────┘                 │ │
│  └─────────────────────────────────────────────────────────────┘ │
└───────────────────────────────────────────────────────────────────┘
              │                     ▲
         gRPC Stream           gRPC Stream
              ▼                     │
         Work Node (SN/QN)
```

**ReliableSyncer**: Top-level component that:
1. Creates SN/PChannel `resumableSyncer` instances from the initial full cluster channel list, even without pending Views. `SyncViews` creates targets added after that snapshot; QN streams are also created on first `SyncViews`.
2. Listens to the [QueryCoord node publisher](balancer_cache.md) and drains
   pending Worker commands only after QueryCoord confirms session loss.
3. Keeps the SN assignment path independent of Worker membership.

**resumableSyncer**: Per-node component that owns a `pendingSyncQueryViews` instance. Runs a single `loop()` goroutine that creates a stream, re-pushes all pending views, and runs send/recv loops in parallel. On stream break, reconnects with exponential backoff.

## 2. Interfaces

Defined in [`internal/views/coord/coordview/syncer/reliable_syncer.go`](../../../../internal/views/coord/coordview/syncer/reliable_syncer.go).

### SyncView

Pairs a query view with its callbacks:

- **View**: The `QueryViewAtWorkNode` to push. Target node determined by `View.WorkNode()`.
- **OnSyncResponse**: Invoked when the node sends a real response. Returns `true` when the current node-targeted sync is complete and the entry can be removed from pending; returns `false` to keep monitoring.
- **OnQueryNodeLost** runs after QueryCoord confirms that a target Worker is
  absent. The drain removes its pending entries before invoking their callbacks.
  StreamingNode availability remains a channel assignment concern.

### SyncGroup

Pre-grouped batch: `ViewsByNode map[WorkNodeKey][]SyncView`.

### ReliableSyncer

- **SyncViews(ctx, group)**: Enqueues views for delivery. Non-blocking.
- **Close()**: Gracefully closes all streams. Must only be called during Coordinator shutdown.

### ViewSyncClient

The default implementation borrows the runtime's QueryNode publisher,
QueryNode manager and StreamingNode handler.

- `NodeChanges()` returns a local versioned listener. The runtime already
  subscribes to the QueryNode manager for resolver updates.
- `IsNodeLost(node)` checks the QueryCoord watermark and that ID's local
  registration. The check performs no discovery call or upstream lock acquisition.
- `OpenSyncStream(ctx, node)` waits for a matching Worker route or resolves
  the SN assignment for a logical PChannel.
- `Close()` leaves the borrowed clients with their owner.

### RPC error boundary

Both SN and QN register the shared service-path server interceptor; sync clients
register its matching client interceptor. SyncQueryView uses ViewError even when
its SN handler fails while locating the local WAL. Missing ownership or a stale
term maps to NotPrimary and triggers assignment refresh; manager shutdown maps
to OnShutdown. Handlers return domain errors, and the server interceptor owns
the wire conversion. Native stream transport errors and graceful close responses
keep their existing behavior.

## 3. Per-Node Pending Views

Each `resumableSyncer` owns a `pendingSyncQueryViews` instance that tracks views dispatched to its node.

```
pendingSyncQueryViews
├── mu sync.Mutex
├── entries map[QueryViewKey]SyncView   // pending entries awaiting response
├── unsent  map[QueryViewKey]*QueryViewOfShard // latest incremental proto per key
└── notify  chan struct{} (cap 1)       // signaled by Upsert
```

### Operations

| Method | Description |
|---|---|
| `Upsert(sv)` | Insert/replace the entry and its latest `unsent` proto, then signal `notify`. |
| `Ready()` | Returns the `notify` channel for `sendLoop` to select on. |
| `DrainUnsent()` | Atomically drain and return `unsent` protos. |
| `MatchResponse(pb)` | Match response to entry. Invokes `OnSyncResponse` outside the pending mutex. If it returns true, delete the entry only when the stored revision still matches. |
| `Drain(node)` | Remove all entries. If `node` is a QueryNode, invoke `OnQueryNodeLost(node)` for pending QueryNode entries. StreamingNode drain only clears pending entries. |
| `CollectProtos()` | Return protos for all entries. Used for re-push on reconnection. |

### Concurrency

- `Upsert` is called from `SyncViews` (caller goroutine).
- `MatchResponse` is called from `recvLoop` (per-node goroutine).
- `MatchResponse` does not hold the pending mutex while calling `OnSyncResponse`; callbacks can enqueue follow-up syncs without self-deadlock.
- Each pending entry carries a revision. If a callback enqueues a replacement while it runs, a true return from the old callback only deletes the entry when the revision still matches.
- `unsent` is latest-wins by QueryViewKey, so repeated updates while a node is
  disconnected consume memory proportional to pending keys rather than update
  count. Reconnection still re-pushes the authoritative `entries` snapshot.

## 4. resumableSyncer

Per-node component that maintains a gRPC bidirectional stream.

### Lifecycle

```
loop() goroutine:
    for ctx not cancelled:
        attemptCtx = WithCancel(ctx)
        stream = OpenSyncStream(attemptCtx)
        rePush(stream)                  // DrainUnsent + CollectProtos → sendBatched
        if rePush fails → cancel + CloseSend + backoff

        start sendLoop(attemptCtx)       // Ready() → DrainUnsent → sendBatched
        start recvLoop(attemptCtx)       // Recv → MatchResponse

        either loop exits
        → cancel attemptCtx → wait for both loops → CloseSend
        → backoff → retry
```

Open failures, re-push failures, send failures, receive failures, and immediate
close responses all enter the same reconnect backoff. The exponential backoff
is reset only after a valid QueryView response is received or the stream stays
healthy for the stable interval. Canceling the parent context interrupts both
the active attempt and its reconnect delay.

### Batched Sending

`sendBatched` sends protos in batches of 16 (`sendBatchSize`). Used by both `sendLoop` (incremental) and `rePush` (full re-push on reconnection).

On reconnection, `rePush` clears stale `unsent` protos before collecting from `entries` to avoid duplicate sends.

### Close and Drain

- **Close()**: Cancels context, waits for `loop()` goroutine to exit. Does NOT drain pending views.
- **DrainPendingIfNodeLost()**: Must only be called after `Close()`, when the node is declared lost. For QueryNodes, invokes `OnQueryNodeLost(node)` for remaining pending entries. For StreamingNodes, only clears pending entries.

## 5. ReliableSyncer Implementation

### SyncViews Flow

`SyncViews` processes each node's slice under the syncer map lock. A closed
syncer rejects new submissions. An existing per-node syncer accepts the batch
directly. On first use, a Worker whose absence is already confirmed gets an
asynchronous loss notification for a copy of the submitted slice. All other
targets get a resumable syncer. The loop waits for a route outside the lock,
so recovery can enqueue work before `Server.Start` installs its initial list.

### Worker routes and loss detection

| QueryCoord evidence | Stream and pending commands |
|---|---|
| No initial list | Keep pending commands even if an old resolver route is present. |
| Live session with matching ServerID, address and lease | Use the manager's ID-routed client. Recheck the route after lazy connection acquisition. |
| Suspension, loss of group membership, or Stopping | Keep the matching stream for existing views and cleanup. |
| Missing or mismatched route, or superseded session with a live lease | Cancel obsolete attempts. Wait for a valid route or confirmed loss. |
| Connection failure, timeout or broken stream | Retry with backoff and re-push outstanding commands. |
| Absent from a complete list or deleted in the ordered QC stream | Detach the Worker syncer and notify outstanding entries of loss. |

A route has its own cancellation context. Address or lease replacement,
supersession and resolver withdrawal cancel it. A Worker stream checks that
context before sends and after receives so buffered replies from an invalid
route cannot complete pending work. Reconnection opens a fresh stream.
Administrative changes alone leave the route context intact.

The publisher signals its local versioned notifier after the initial list,
including an empty list, and on session and route changes. This also wakes
the loss check when a lease disappears after its route was withdrawn. The
listener coalesces updates and observes another pass when a change arrives
during a drain. The loss check reads one local registration per active
Worker and requires no list of discovered nodes or per-ID tombstones.

SN streams are seeded from
`channel.GetClusterChannels(channel.OptIncludeUnavailableInReplication()).Channels`,
including temporarily unassigned PChannels. Later `SyncViews` calls can add
channels. SN streams keep reconnecting across assignment gaps and idle periods.

### Concurrency and shutdown

- `syncViewsToNode` holds `s.mu` across lookup, the local `IsNodeLost` check,
  creation and enqueue. `drainRemovedNodes` checks and detaches under the
  same lock. It then closes each detached syncer and drains the pending
  entries outside the lock.
- A loss known at enqueue time registers its outstanding callback work
  before releasing `s.mu`. Notifications for the copied slice run in order
  outside that lock. The caller can reuse its buffer once `SyncViews` returns.
- `Close` seals the map, cancels route waits and active attempts, joins
  the change listener and accepted loss callbacks, then joins remaining
  per-node loops. Graceful shutdown does not synthesize Worker loss.
  Concurrent close calls wait for the same completion. The owner closes
  the Registry and flush scheduler before the syncer and releases discovery
  clients after it. See [recovery and shutdown](shard_view_management.md#5-recovery-and-shutdown).

## 6. Key Scenarios

### 6.1 Normal Flow

```
Caller                   ReliableSyncer              Node
  │─SyncViews(group)──────►│                           │
  │                         │─pending[key]=sv           │
  │                         │─send(view)───────────────►│
  │                         │◄──recv(resp)──────────────│
  │                         │─OnSyncResponse(resp)→true │
  │  callback invoked       │─delete pending[key]       │
```

### 6.2 Stream Break + Reconnection

```
Caller                   ReliableSyncer              Node
  │─SyncViews(group)──────►│─pending[key]=sv           │
  │                         │─send(view)───────────────►│
  │                         │        ╳ stream breaks     │
  │                         │─backoff retry..            │
  │                         │─new stream opened──────────│
  │                         │─rePush: re-send pending──►│
  │                         │◄──recv(resp)──────────────│
  │                         │─OnSyncResponse(resp)→true │
  │  callback invoked       │─delete pending[key]       │
```

### 6.3 QueryNode Lost (QueryCoord Session Removal)

```
Caller                   ReliableSyncer              Node
  │─SyncViews(group)──────►│─pending[key]=sv           │
  │                         │─send(view)───────────────►│
  │                         │                            ╳ node crashes
  │                         │◄─QC confirms Worker removal
  │                         │─Close resumableSyncer
  │                         │─DrainPendingIfNodeLost removes pending[key]
  │◄─OnQueryNodeLost(qn)────│
```

### 6.4 OnSyncResponse Returns False (Continue Monitoring)

```
Caller                   ReliableSyncer              Node
  │─SyncViews(group)──────►│─pending[key]=sv           │
  │                         │─send(view)───────────────►│
  │                         │◄──recv(resp1)─────────────│
  │                         │─OnSyncResponse(resp1)→false
  │  (continue)             │◄──recv(resp2)─────────────│
  │                         │─OnSyncResponse(resp2)→true│
  │  (done)                 │─delete pending[key]       │
```

### 6.5 Entry Replacement

```
Caller                   ReliableSyncer
  │─SyncViews({v1,cb1})───►│─pending[key]={v1,cb1}
  │                         │─send(v1)──►
  │─SyncViews({v2,cb2})───►│─pending[key]={v2,cb2}
  │                         │  (cb1 silently replaced)
  │                         │─send(v2)──►
```

## 7. Internal Architecture

```
reliableSyncer
├── client ViewSyncClient                           // local Worker lookup and stream creation
├── mu sync.Mutex
├── resumableSyncers map[WorkNodeKey]*resumableSyncer
├── closed bool
├── ctx / cancel
├── closeOnce / drainWG                             // shutdown and callback lifetime
└── versioned change listener → drainRemovedNodes

resumableSyncer
├── node WorkNode
├── client ViewSyncClient
├── pending *pendingSyncQueryViews                  // per-node pending tracker
├── ctx / cancel
└── loop goroutine:
        attempt context → create stream → rePush → sendLoop + recvLoop
        → cancel + join + CloseSend → backoff → retry

pendingSyncQueryViews
├── mu sync.Mutex
├── entries map[QueryViewKey]SyncView
├── unsent map[QueryViewKey]*QueryViewOfShard
└── notify chan struct{} (cap 1)
```

## 8. File Organization

```
internal/views/coord/coordview/
├── syncer/
│   ├── reliable_syncer.go          # ReliableSyncer interface, SyncView, SyncGroup, ViewSyncClient
│   ├── syncer_impl.go              # admission and Worker loss callbacks
│   ├── view_sync_client.go         # Worker routes and SN assignment
│   ├── resumable_syncer.go         # Per-node stream with backoff retry
│   └── pending_sync_query_views.go # Per-node pending view tracker
└── state_machine.go                # CoordQueryView state machine
```

## ViewFeedback

See [ViewFeedback](view_feedback.md). ReliableSyncer receives
a `ViewFeedbackHandler` at construction, after Replica configuration replay. SN
responses carry best-effort ShardID windows and are dispatched directly to that handler,
without matching pending View callbacks. The receiver validates the stream's
PChannel; the feedback store validates Replica and collection membership. The store retains received windows for two minutes and expires them independently.
It publishes immutable Replica feedback, averaging shard rates by the full
collection shard count supplied by DataView.
A stream reconnect does not replay consumed feedback, even if delivery failed.

The Syncer has no ongoing PChannel discovery watcher. The initial topology comes
from the local ChannelManager; later View synchronization adds targets. HandlerClient
continues resolving SN owners for opening and reconnecting streams. Temporary
assignment gaps do not discard pending View commands or stop SN reconnection.
Feedback does not introduce a separate source, subscriber or recovery-ready gate.
