# Unified DataCoord Catalog: Model Types, Coordinates and Generic Primitives

Current state: Draft (POC on branch `feat/unified-catalog-poc`)

ISSUE: #55866

Keywords: metastore, catalog, GenericCatalog, DataCoordCatalog, UpdateAction, ModelType, coordinate, layout, prefix, namespace, watch, catalog service, QueryCoord, StreamingCoord, RootCoord

Related: [MixCoord Metadata Roadmap](20261020-mixcoord-meta-roadmap.md) (M2, load peripheral metadata on demand)

Released: TBD

## Summary

DataCoord persists about 25 metadata types through `DataCoordCatalog`, a
68-method interface in which almost every type has its own Save, List and
Drop method, its own key format and its own encoding. This design splits the
catalog into two layers:

- **metastore** (business): a registry of **model types**. Each migrated
  type registers one `*ModelType` in one file: its root
  (`datacoord-meta/segment-change-group`), its depth, the Go type of its
  values (the existing struct, such as `*model.SegmentChangeGroup` or
  `*indexpb.AnalyzeTask`), how to read a value's **coordinate** (its
  identity components, such as `{collectionID, groupID}`), and its codec.
- **catalog** (generic, `internal/metastore/kv/generic`): the
  primitives of `GenericCatalog`, `Update`, `UpdateAtomic`, `Get`, `List`
  and `Watch`, written once against `ModelType`. The per-type
  Save/List/Drop methods go away.

The engine started with DataCoord and now also serves QueryCoord resource
groups, the QueryView catalogs, the WAL topology, StreamingCoord and part
of RootCoord ([Other catalogs](#other-catalogs)).

Records form a tree: a record sits at a key of its type's layout, and the
catalog builds every key from the type and a coordinate. Writes pass the value
itself (`UpdateAction{Type, Entry: g}`); the catalog finds its type by its
Go type. Reads name the type and a coordinate (`Get`) or a leading prefix of
one (`List`, `Watch`). A delete names one record by a value, or a subtree
by a prefix for cascading cleanup. Each action can carry its own condition
on its own record (must not exist; unchanged since a read revision), checked
in the same txn as the writes. No primitive takes or returns a key or raw
bytes. Adding a type means one registration in metastore; neither the
interface nor the catalog changes.

The catalog calls a catalog server: a dedicated service, backed by KV
storage, that provides ACL, per-cluster namespaces, transactions and change
notification. This document covers only the client side and treats the
server as given. Until it exists, today's etcd/TiKV `MetaKv` stands in for
it, so keys and stored bytes stay identical and no data migration is needed.

## Motivation

### Metadata IO is scattered

- `DataCoordCatalog` (`internal/metastore/datacoord_catalog.go`) has 68
  methods. `internal/metastore/kv/datacoord` implements them in about 2,300
  lines (`kv_catalog.go` 1,519, `update.go` 358, `util.go` 448).
- Thirteen packages hold a `DataCoordCatalog`: `datacoord`, `analyze`,
  `bulkimport`, `compaction/targets`, `compaction/task`, `copysegment`,
  `externalrefresh`, `index`, `meta`, `partitionstats`, `snapshot`, `stats`
  and `metacache`.
- Each type repeats the same code: build a key with `fmt.Sprintf`,
  `proto.Marshal`, `MetaKv.Save`; `WalkWithPrefix` plus `proto.Unmarshal`;
  `MetaKv.Remove`. Import jobs, preimport tasks (v2, v3), import tasks (v2,
  v3), reshard tasks, copy-segment jobs and tasks, analyze, stats,
  external-refresh jobs and tasks, snapshots and export-snapshot jobs all
  follow this pattern.
- The same encoding is written twice for types that also appear in
  `Update` (`datacoord/update.go` has comments such as "Same encoding as
  catalog.SaveExternalCollectionRefreshTask").
- Some IO bypasses the catalog: the global ID allocator and the pk-index
  `metaKVStore` (`pkindex_service.go`) use `s.kv` directly. DataCoord builds
  a StreamingNode catalog on the same KV to read StreamingNode data.
  `CleanMeta` calls `RemoveWithPrefix(ctx, "")`.

### Behaviour differs per type for no stated reason

- Batch limits: `AlterIndexes` chunks at a hard-coded 64 without
  atomicity. `AlterSegmentIndexes` and `SaveCopySegmentTasksBatch` issue
  one unbounded `MultiSave`. `SaveChannelCheckpoints` uses `SaveByBatch`.
  `Update` uses `txn.Commit` (atomic if the batch fits the store's txn limit,
  ordered chunks otherwise).
- Corrupt values: DataView recovery skips them, almost every other `List`
  fails closed.
- Encodings: mostly proto. Segment change groups are JSON. The current
  partition-stats version is a decimal string. The channel-removal flag is a
  plain string.

### A catalog service needs one surface

A catalog service shared by several clusters needs a small, uniform
client surface. That surface must name every type it stores, so the
service can apply namespaces and ACLs per type. Today the service would
have to understand 68 methods.

M2 of the MixCoord metadata roadmap (load finished compaction tasks,
import jobs and similar on demand) needs filtered lists and point reads per
type. The read primitives below provide them.

### Change notification is hand-built on etcd

No catalog offers a watch today. Components that follow metadata changes
open an etcd watch themselves. The CDC controller
(`internal/cdc/controller/controller.go`) reads the StreamingCoord
replicate-pchannel keys directly from etcd. It lists them, takes the list
revision, watches from revision + 1 with previous values, and lists again
after any watch error. `kv.WatchKV` exposes the same capability, but it
returns etcd's `clientv3.WatchChan`, and the TiKV `MetaKv` does not
implement it. A catalog service needs a watch primitive that does not
depend on the storage underneath, so callers stop opening raw etcd
watches.

## Goals

1. Business code writes `UpdateAction`s and reads values through `Get`,
   `List` and `Watch`; it never handles keys or encoded bytes.
2. Every record is named by its type and its coordinate. A prefix is a
   leading part of a coordinate; a zero ID is an ordinary component, never
   a wildcard.
3. Each type declares its layout and codec in one registration, checked at
   init; the catalog holds no per-type code.
4. DataCoord holds a `GenericCatalog`: Update, UpdateAtomic, Get, List,
   Watch. There is no raw-bytes primitive and no per-type method; the
   `DataCoordCatalog` interface goes once its last typed method does.
5. A condition belongs to the action it guards and names only that
   action's record; there is no condition on a whole `Update`. A subtree
   delete exists for cascading cleanup and takes no condition.
6. Keys and value bytes stay identical for every migrated type.
7. The catalog client is bound to one cluster namespace and can never
   address another cluster's keys. In the POC this holds by convention: the
   generic primitives build only keys relative to MetaKv's root, but the
   typed methods, `CleanMeta` and the ID allocator still reach MetaKv
   directly.
8. Migration is incremental: one type at a time; each step changes only that
   type's callers (and their mock expectations).

## Non-goals

- The catalog server: its storage, ACL enforcement, transactions,
  deployment and RPC protocol. This design states only what the client
  expects from it.
- StreamingNode, RootCoord collections and RBAC, which keep their typed
  catalogs for now ([Other catalogs](#other-catalogs)).
- Deleting the legacy QueryCoord load info, partition load info and
  replica methods and keys (owned elsewhere).
- The hard cases listed in [Future Work](#future-work).
- Changing what DataCoord keeps in memory. That is M2.

## Design

### Layering

```text
 DataCoord packages (meta, bulkimport, compaction, index, ...)
        │  catalog.Update(metastore.SaveX(v)), catalog.Get(ctx, metastore.XType, coordinate),
        │  catalog.List(ctx, metastore.XType, coordinate, metastore.ListOptions{Filter: ...})
        ▼
 internal/metastore            (business, no generics)
   model_type.go      ModelType, the registry (RegisterModelType,
                      ModelTypeOf, Registered)
   *_model.go         one file per migrated type: its registered
                      *ModelType and its action constructors
   generic_catalog.go GenericCatalog (Update, Get, List, Watch),
                      ListOptions, ListResult, WatchOptions, EventBatch
   update_action.go   UpdateAction; typed entries of other catalogs
        │
        ▼
 internal/metastore/kv/generic     (catalog: the engine)
   catalog.go         Catalog, NewCatalog and its options (WithRetry)
   model.go           keys from coordinates and their checks; apply of
                      registered values; Get, List, decode with the
                      coordinate check
   update.go          Update, UpdateAtomic, the retry policy
   watch.go           Watch over MetaKv; backend capabilities
        │
 internal/metastore/kv/{datacoord,querycoord,queryview,streamingcoord,rootcoord}
                      a catalog per coordinator: NewCatalog over the raw
                      MetaKv, or a thin adapter that keeps a typed
                      interface over a GenericCatalog
        │
        ▼
 MetaKv (etcd / TiKV) today; catalog server later
```

### Model types and coordinates

```go
// internal/metastore/model_type.go
type ModelType struct {
    Layout     string                      // "datacoord-meta/segment-change-group/{}/{}"
    GoType     reflect.Type                // reflect.TypeOf((*model.SegmentChangeGroup)(nil))
    Coordinate func(v any) []string        // identity fields only, no encoding
    Marshal    func(v any) ([]byte, error)
    Unmarshal  func(coordinate []string, value []byte) (any, error)

    CheckCoordinate   bool                 // fail closed on a value that disagrees with its key
    SkipUndecodable   bool                 // List skips a record that does not decode
    SkipMalformedKeys bool                 // List skips a malformed key under the type
}

func RegisterModelType(t ModelType) *ModelType
```

Encoding and decoding are symmetric: `Coordinate` and `Marshal` turn a
value into its key and its stored value, and `Unmarshal` turns the key's
coordinate and the stored value back into a value. A type whose value
carries its identity ignores the coordinate; a type whose identity lives
only in the key (a channel flag stores a bare string) takes it from the
coordinate.

Records form a tree. A type's `Layout` is a "/"-separated path whose
segments are literals or `{}`, one coordinate component each, filled
outermost first. `Depth()` is the number of `{}` and `Root()` the literal
directory before the first one. Every record of a type has exactly
`Depth()` components; the levels above are directories and hold no value.
A **prefix** is the first `k < Depth()` components. Selecting a later
component without an earlier one (`Root/a/*/c`) is not a prefix: list the
common prefix (`Root/a`) and narrow it with a filter.

```go
Layout: "datacoord-meta/segment-change-group/{}/{}"   // {collectionID, groupID}
Layout: "streamingcoord-meta/wal-topology/{}"         // {pchannel}
Layout: "coord/dv/{}/versions/{}/{}"                  // {collectionID, streaming, compact}
Layout: "streamingcoord-meta/version"                 // a singleton, Depth 0
```

- A record key fills every `{}`. A prefix of `k` components fills the
  first `k` and stops at the next `{}`, keeping the literals in between.
- Depth 0 (no `{}`) is a singleton: `Get(t, nil)` reads it and an action
  writes it; `List`, `Watch` and `Subtree` reject it (there is no
  prefix).
- Matching. `List` and `Watch` walk a key prefix that can hold other
  kinds of keys. A key whose literals differ from the layout's is not the
  type's and is skipped without decoding, whether or not this version
  registers its layout, so a newer version can add a record kind under a
  shared directory without an older one failing on it during a rolling
  upgrade or downgrade. A key that matches the literals but has the wrong
  number of segments fails the read with `merr.ErrDataIntegrity` naming
  the key, or is skipped for a type that sets `SkipUndecodable` or
  `SkipMalformedKeys`.
- A key that a walk or watch returns outside the listed prefix fails the
  read with `merr.ErrServiceInternal`: the backend's keys do not carry
  the catalog's root path, and matching would otherwise skip every record
  of a misconfigured catalog.
- Two layouts overlap when some key matches both, or when one's record
  key is a directory of the other's keys (a `{}` matches any literal).
  An overlap panics at registration, so no record sits under another
  record's key. Layouts that nest records (a StreamingNode vchannel and
  its schemas) need an explicit parent relation, to be added with their
  first user.

The registry finds a written value's type by its Go type, so two layouts
cannot share one: a layout that stores the same Go type as another gets a
named wrapper (`type InsertBinlog datapb.FieldBinlog`, RootCoord's
`NonDBAlias` and `Alias210` aliases of `model.Alias`).

| Coordinate | Names | Valid for |
|---|---|---|
| `{"10", "7"}` (Depth components) | one record, `Root/10/7` | `Get` |
| `{"10"}` (fewer) | every record under `Root/10/` | `List`, `Watch` |
| `{}` | the whole type | `List`, `Watch` |

A coordinate is strings so that string identities (a vchannel name, a
compaction type) fit as well as IDs. The catalog rejects an empty component
and one containing "/". An ID of 0 is the component `"0"`: no field value
widens a write or a read.

Each migrated type registers one `*ModelType` in one metastore file. The
returned pointer is the type's handle in every catalog call; values are the
type's existing Go structs, unchanged:

```go
// metastore/segment_change_group_model.go
var SegmentGroupType = RegisterModelType(ModelType{
    Layout: "datacoord-meta/segment-change-group/{}/{}", // unchanged keys
    GoType: reflect.TypeOf((*model.SegmentChangeGroup)(nil)),
    Coordinate: func(v any) []string {
        g := v.(*model.SegmentChangeGroup)
        return []string{strconv.FormatInt(g.CollectionID, 10), strconv.FormatInt(g.GroupID, 10)}
    },
    Marshal:   ..., // model.MarshalSegmentChangeGroup
    Unmarshal: ..., // model.UnmarshalSegmentChangeGroup: validates, fails closed
})
```

`RegisterModelType` runs from package variable initializers and panics on:

- an incomplete type;
- a malformed layout: empty, absolute, ending with "/", or with an empty
  segment;
- a Go type registered twice, or one that is not a pointer;
- a layout that overlaps a registered one.
  Literals are compared as whole segments, so `datacoord-meta/s/{}` does
  not overlap `datacoord-meta/stats-task/{}`, nor `import-task/{}`
  `import-task-v3/{}`;
- functions that do not handle the Go type: it runs `Coordinate` and
  `Marshal` on an empty value of `GoType` and checks the coordinate's
  depth. The functions take `any`, so the compiler cannot check them; this
  moves a mismatched type assertion from the first write to init.

The catalog accepts only a `*ModelType` that `RegisterModelType` returned
(`Registered`), so an unchecked layout never reaches the store.

After `Unmarshal`, the value's Go type must be `GoType`. A type that sets
`CheckCoordinate` (segment change groups, analyze tasks) is also checked
against its key: the decoded coordinate must equal the one in the key, or
the read fails with `merr.ErrDataIntegrity`, so a value written under the
wrong key fails closed instead of being served under a foreign identity.
The types migrated from typed methods, which loaded every record as
stored, leave it unset, so records older versions wrote still load as
they did.

Cost: the registry is two lookups per action (`reflect.TypeOf` and a map
read). The functions are stored once per type, never per value.

### Typed writes through Update

Every write is an `UpdateAction`:

```go
type UpdateAction struct {
    Type  ActionType // ActionAdd, ActionUpdate, ActionDelete
    Entry any
    Cond  Condition  // zero: unconditional
}
```

`Entry` is one of:

- a value of a registered type: `ActionAdd` and `ActionUpdate` store it at
  its coordinate (both replace the record), `ActionDelete` removes that one
  record;
- a `Subtree{Type, Coordinate}` with `ActionDelete`: removes every record of
  the type under a prefix (see [Prefix delete](#prefix-delete));
- a typed entry declared in `update_action.go`, for the types not migrated
  yet.

`Cond` guards the action's own record; see
[Conditional writes](#conditional-writes). The zero value is
unconditional, so every existing constructor keeps its meaning.

The catalog applies all actions of one `Update` call as one write: atomic
when the op count fits the store's txn limit, otherwise ordered chunks in
the caller's order (`txn.Commit`). No op is commit-marked: a write that
must land last goes in a later `Update`; see
[Commit markers](#commit-markers). A single-record
write is an `Update` with one action; there is no separate Put or Delete
primitive.

Each type keeps small action constructors next to its registration
(`SaveSegmentChangeGroup(g)`, `DeleteSegmentChangeGroup(c, id)`,
`DropAnalyzeTask(id)`), which build the `UpdateAction`. Callers keep
inspecting and rewriting typed records before writing them (`datacoord/meta`
asserts `action.Entry.(*model.SegmentChangeGroup)` for validation, merging a
transition onto the stored record, ordering alive groups before members and
terminal groups after them, and memory apply). Encoding happens only when
the catalog applies the action.

### Prefix delete

A record delete names one record: `DeleteSegmentChangeGroup(10, 0)` removes
`Root/10/0`, never the collection. A subtree delete names a prefix:

```go
// every group of collection 10: Root/10/...
metastore.UpdateAction{Type: metastore.ActionDelete,
    Entry: metastore.Subtree{Type: metastore.SegmentGroupType, Coordinate: []string{"10"}}}
```

- The coordinate has at least one and fewer than `Depth()` components, so a
  subtree delete can neither name one record nor wipe a whole type. The
  prefix ends with "/", so collection 1 does not reach collection 10.
- It is for cascading cleanup after the parent is dead (collection drop),
  where no writer races the delete.
- It takes no condition. A store keeps no revision for a directory, so
  neither etcd nor TiKV can tell, in the same txn, whether a record under
  the prefix was created or deleted after a read.
- It removes every key under the prefix, whatever its value or its depth,
  so a corrupt record or a malformed key cannot block the cleanup.
- It mixes with record writes in one txn: an etcd txn holds `OpDelete(key)`
  and `OpDelete(prefix, WithPrefix())` side by side, so the etcd `MetaKv`
  takes exact and prefix removals in one call
  (`MultiSaveAndRemoveKeysAndPrefixes`). It counts as one op toward the txn
  limit; on the chunked fallback it is applied in the caller's order.
- A watcher sees one delete event per removed record, in one batch.

Collection drop (`Meta.DropSegmentChangeGroupsOfCollection`) deletes the
collection's subtree in one `Update`, as the typed `DropSegmentChangeGroups`
did. It deletes what the catalog holds, not memory, so it also removes a
group that only the catalog holds (a write that timed out but landed).

### Get and List

```go
// internal/metastore/generic_catalog.go
type ListOptions struct {
    Filter   func(v any) bool // returned when it matches; nil matches all
    Limit    int              // matches per page; 0 returns them all
    After    string           // continue after this cursor (the previous page's Next)
    Revision Revision         // read at this revision (the first page's); 0 the latest
}

type ListResult struct {
    Values   []any // values of the type's GoType
    Revision Revision
    Next     string // After of the next page; "" when the list is complete
}

// DataCoord recovery (meta.loadSegmentChangeGroups)
listed, err := m.Catalog.List(ctx, metastore.SegmentGroupType, nil, metastore.ListOptions{})
group := listed.Values[0].(*model.SegmentChangeGroup)

// One collection's groups, paged
opts := metastore.ListOptions{Limit: 1000}
for {
    page, err := catalog.List(ctx, metastore.SegmentGroupType, []string{"10"}, opts)
    // errors.Is(err, kv.ErrCompacted): start over
    // ... use page.Values
    if page.Next == "" {
        break
    }
    opts.After, opts.Revision = page.Next, page.Revision
}

// A point read
v, err := catalog.Get(ctx, metastore.SegmentGroupType, []string{"10", "7"})
// errors.Is(err, merr.ErrIoKeyNotFound) when missing
```

- `Get` decodes the record at a full coordinate into a new value. A missing
  record is `merr.ErrIoKeyNotFound` (what `MetaKv.Load` returns). A prefix
  is rejected.
- `List` walks the records under a prefix in key order, decodes every
  record and returns those `Filter` matches. A record that fails to decode
  stops the list with an error naming its key, even when the filter would
  have skipped it, which keeps segment change group recovery fail closed. A
  full coordinate is rejected (use `Get`).
- Every read uses the existing `metastore.paginationSize` (default 100000,
  0 for no limit), as every other catalog walk does. With `Limit` 0, `List`
  reads page after page into one result. With a positive `Limit` it returns
  one page and the cursor of the next, so a large type never has to fit in
  one result; without a filter, a page reads at most one record past its
  last match to know whether another page exists (with a filter it reads
  `paginationSize` records, since the filter can reject any number). With a filter, `Next` can be set when no
  match remains; the next page is then empty. The cursor is opaque: pass it
  back unchanged.
- Revisions: on etcd every read of one `List` is pinned to the first read's
  revision, which `ListResult.Revision` returns; a paged list passes it to
  every later page, so all pages read one snapshot, and a `Watch` with
  `AfterRevision` set to it misses no change and repeats none. If etcd
  compacts that revision before the last read, a `List` of every match
  that pinned no revision restarts on the latest snapshot, discarding the
  records of the failed walk; after three attempts it walks without a
  snapshot and returns revision 0, as recovery reloads did before, rather
  than fail. A paged or pinned `List` fails with an error matching
  `kv.ErrCompacted` (`pkg/kv`) instead, since only its caller can start
  over. Other backends walk without a snapshot, page by skipping to the
  cursor, and return revision 0; a `List` pinned to a revision fails there
  with `ErrServiceUnimplemented`.
- The filter runs in the client today. To run it in the catalog server it
  must become serializable (an expression, not a Go closure).

### Generic primitives

```go
type GenericCatalog interface {
    Update(ctx context.Context, actions ...UpdateAction) error
    UpdateAtomic(ctx context.Context, actions ...UpdateAction) error
    Get(ctx context.Context, t *ModelType, coordinate []string) (any, Revision, error)
    List(ctx context.Context, t *ModelType, coordinate []string, opts ListOptions) (ListResult, error)
    Watch(ctx context.Context, t *ModelType, coordinate []string, opts WatchOptions, fn func(EventBatch) error) error
}

```

`DataCoordCatalog` embedded `GenericCatalog` and kept the typed methods
while the types migrated; with the last one gone it is removed, and
DataCoord code and tests hold a `GenericCatalog` (mock:
`catalogmocks.GenericCatalog`).

Go interface methods cannot have type parameters, so reads return `any`
values of the type's `GoType`, which callers assert. A generic
`ModelType[T]` was tried and dropped: the registry must hold every type in
one map, so it needed a second, erased descriptor, which cost more than the
assertions it saved.

### Watch

```go
type WatchOptions struct {
    AfterRevision Revision // changes with a revision > AfterRevision; 0 = from now
}

type EventBatch struct { Revision Revision; Events []Event } // one committed write
type Event struct {
    Type       EventType // EventPut or EventDelete
    Coordinate []string  // the record's coordinate, set for both types
    Value      any       // new value; nil for EventDelete
}

```

`Watch` blocks and calls `fn` once per batch. It returns nil when ctx is
done, the error `fn` returns (which stops the watch), an error matching
`kv.ErrCompacted`, or any other watch failure. A caller that wants the watch in
the background runs it in its own goroutine; a slow `fn` holds back the
watch, which is the backpressure. There is no handle to close and no state
to read after the watch ends.

Semantics:
- **Typed.** The scope is a type and a prefix, not a raw key; events carry
  decoded values. A record that fails to decode, a put whose coordinate
  disagrees with its key, or an event on a key that is not a record of the
  type's depth ends the watch with an error (fail closed): a watcher that
  skipped it would silently diverge from the store.
- **Order.** Batches arrive in revision order.
- **Gap-free.** A watch from a `List` revision, or resumed from the
  `Revision` of the last delivered batch, misses no change and repeats none.
  The etcd client re-establishes a broken watch stream from the last
  delivered revision by itself. Only compaction forces a new `List`,
  reported as an error matching `kv.ErrCompacted`.
- **Atomicity is visible.** An atomic `Update` is one batch. A chunked
  `Update` is several batches, in the caller's order.
- **Deletes** carry the coordinate and no previous value: a watcher that
  needs the deleted record keeps its own view from the `List` and earlier
  events. A delete-range issued outside the catalog (`CleanMeta`) arrives as
  one delete event per removed record.

On etcd the catalog maps `Watch` to an etcd prefix watch of the prefix key
from a revision (`WatchWithPrefixFromRevision`). TiKV's `MetaKv` has no
watch, so `Watch` returns `ErrServiceUnimplemented` there.

### Backend capabilities

Snapshot lists, watches and mixed deletes need methods `kv.MetaKv` does
not declare. The etcd `MetaKv` provides them; the catalog finds them by type
assertion:

| Capability | etcd | TiKV and others |
|---|---|---|
| `WalkPrefixPage` (one page after a cursor, at a revision) | yes | `List` falls back to `WalkWithPrefix`, skips to the cursor, revision 0 |
| `WatchWithPrefixFromRevision` | yes | `Watch` is unimplemented |
| `MultiSaveAndRemoveKeysAndPrefixes` (exact and prefix deletes in one txn) | yes | an atomic `Update` that mixes a subtree delete with record deletes is unimplemented; either alone works |

MixCoord passes the raw etcd `MetaKv` to the DataCoord catalog, so the
assertions succeed in production on etcd.

A wrapper that embeds the `kv.MetaKv` interface (`ReliableWriteMetaKv`,
QueryCoord's former `metaPrefetchKV`) hides these methods: Go promotes
only the interface's methods. Every catalog therefore takes the raw
`MetaKv` and owns the retry policy that the wrapper provided:

```go
generic.NewCatalog(rawKV, metaRootPath, generic.WithRetry())
```

- With `WithRetry`, a write without a condition is retried with backoff
  (10 ms to 1 s, no limit) until it succeeds or ctx is done, and ctx is
  checked before every attempt. On the chunked fallback each chunk is
  retried on its own, as each `MultiSaveAndRemove` through
  `ReliableWriteMetaKv` was.
- A write with a condition is never retried: an attempt that landed but
  reported an error has consumed its own condition, so only the caller,
  which re-reads, can decide.
- Making the wrappers forward the optional interfaces was rejected: a
  wrapper cannot implement an interface only when its base does, so it
  would claim every capability and fail at call time.

### Namespace

The catalog server serves several clusters, one namespace each. The client is
bound to its namespace at construction and uses only relative keys:

- With the `MetaKv` stand-in, the namespace is the meta root path
  (`EtcdCfg.MetaRootPath` / `TiKVCfg.MetaRootPath`). `MetaKv` prefixes every
  key with it, so stored keys do not change.
- No primitive accepts a raw key or prefix: the catalog builds every key from
  a registered type's root and a checked coordinate.
- `CleanMeta` (which deletes the whole root today) stays outside the catalog
  until the server offers a namespace-level reset.

### What the client expects from the server

The catalog server is a dedicated service in front of KV storage, not the KV
store itself: per-type ACL, namespace mapping, type-aware validation and
watch fan-out across clusters are behaviours the service must control. Its
design is out of scope; its capabilities are stated as assumptions.

| Capability | Used by |
|---|---|
| Put / delete of exact keys and delete of prefixes in one txn, atomic up to a reported op limit | `Update` |
| Per-key conditions checked in the same txn: key absent; key present and last changed at or before a revision | `Update` (`Cond`) |
| Ordered, non-atomic chunked application beyond the limit | `Update` fallback |
| Point read | `Get` |
| Ordered prefix pages after a cursor at one revision (later: with a server-side filter) | `List` |
| A per-namespace revision advanced by every committed write | `List`, `Watch` |
| Prefix watch after a revision, with compaction reporting | `Watch` |
| Namespace bound per client; per-type (per-prefix) ACL | all |

### Errors

- A marshal error, an unregistered type, a nil value, a coordinate of the
  wrong length or with a malformed component, an unsupported action type,
  and a condition the action does not accept (see
  [Conditional writes](#conditional-writes)) are programming errors:
  `merr.WrapErrServiceInternalMsg`, before any IO.
- An unmet condition matches `predicates.ErrNotMet`; nothing is written.
- Decode errors are wrapped with the type's root and the key
  (`merr.Wrapf`), so an operator can find a corrupt record. A record whose
  decoded coordinate differs from its key is `merr.ErrDataIntegrity`.
- `Get` of a missing record is `merr.ErrIoKeyNotFound`.
- A missing backend capability is `merr.Wrap(merr.ErrServiceUnimplemented, ...)`.
- Server errors pass through unchanged (`merr.Wrap` adds context only), so
  their codes and retriability are preserved.

## Migration

Each step keeps keys and values byte-identical. For each type: register its
`ModelType` in one metastore file with its action constructors, move its
writes to `Update` actions and its reads to `Get`/`List`, move its callers
and their mock expectations (`List` instead of `ListX`, `Update` instead of
`DropX`), and delete the old methods.

1. Framework and the first types (done in the POC): the registry, the four
   primitives, and two types:
   - Segment change groups (`{coll}/{groupID}`, JSON):
     `ListSegmentChangeGroups` and `DropSegmentChangeGroups` are removed;
     collection drop becomes a subtree delete.
   - Analyze tasks (`{taskID}`, proto): `ListAnalyzeTasks` and
     `SaveAnalyzeTask` are removed, and the typed analyze task delete
     case leaves `update.go`. The partition-stats cleanup still composes the
     analyze task delete with the not yet migrated partition-stats actions
     in one `Update`, with the partition-stats info removal as the commit
     marker.
2. The task, index, channel checkpoint and partition-stats info types
   (done): twenty types with the plain pattern. Each one's typed
   Save/List/Drop methods are removed from
   `DataCoordCatalog`; callers write `Update` actions built by the type's
   constructors and read with `List`.

   | Type | Root | Coordinate |
   |---|---|---|
   | import job, preimport task (v2, v3), import task (v2, v3), reshard task | `datacoord-meta/{import-job,preimport-task,preimport-v3-task,import-task,import-task-v3,reshard-task}` | `{id}` |
   | copy-segment job, task | `datacoord-meta/copy-segment-{job,task}` | `{id}` |
   | compaction task | `datacoord-meta/compaction-task` | `{type}/{triggerID}/{planID}` (type is the enum name) |
   | compaction target | `datacoord-meta/compaction-target` | `{targetID}` |
   | stats task | `datacoord-meta/stats-task` | `{taskID}` |
   | external refresh job, task | `datacoord-meta/external-collection-refresh-{job,task}` | `{id}` |
   | snapshot | `datacoord-meta/snapshot` | `{coll}/{snapshotID}` |
   | export snapshot job | `datacoord-meta/export-snapshot-job` | `{jobID}` |
   | index | `field-index` | `{coll}/{indexID}` (`*model.Index`, stored via `model.MarshalIndexModel`) |
   | segment index | `segment-index` | `{coll}/{part}/{seg}/{buildID}` (`*model.SegmentIndex`) |
   | channel checkpoint | `datacoord-meta/channel-cp` | `{vchannel}` (`*msgpb.MsgPosition`, its `ChannelName`) |
   | partition-stats info | `datacoord-meta/partition-stats` | `{coll}/{part}/{vchannel}/{version}` |
   | channel flag | `datacoord-meta/channel-removal` | `{channel}` (`*metastore.ChannelFlag`, the bare string value, channel from the key) |

   Every value but the channel flag carries its own coordinate; the
   flag's `Unmarshal` takes the channel from the key.
   - External refresh: a task save and the job save, and the task deletes
     and the job delete, stay one `Update` each, with the job last. The job
     was the commit marker; with one marked op at the end, the chunked
     fallback in the caller's order lands it last as before.
   - Segment index: a segment index change and the segment manifest
     pointer that publishes or retracts it land together, or fail
     together: those writes are an `UpdateAtomic`, as `SegmentIndexEntry`
     never took the chunked fallback. The catalog does not infer this from
     the entry types. A batch save of segment indexes, one `MultiSave`
     that failed over the limit, is atomic when it fits and takes the
     chunked fallback over the limit.
   - `UpdateCompactionTargetState` reads the record with `Get`, sets its
     state and writes it with `UnchangedSince` of the `Get` revision, so a
     target missing from the catalog fails as before, and one changed or
     deleted after the read is not overwritten (an error matching
     `predicates.ErrNotMet`; memory keeps the stored state). On TiKV,
     which reports no revision, the write stays unguarded.
   - Channel checkpoint: `SaveChannelCheckpoint(vchannel, pos)` saves a
     copy of `pos` named `vchannel` when `pos` names another channel, so
     the record sits under the vchannel the caller names, as the typed
     method keyed it. Every writer today already names the vchannel; the
     exception was the compatibility branch of the `UpdateChannelCheckpoint`
     RPC for old clients. Its `Unmarshal` names a decoded position after
     its key, as recovery did for checkpoints 2.2.2 stored with another
     name (#22181), so GC now sees the same name.
   - Channel flag: `MarkChannelAdded`, `ChannelExists` and
     `RemoveDroppedChannelFlags` become metastore helpers over `Update`,
     `Get` and a filtered `List`. Channel drop's flag delete was a commit
     marker; it is the last action of its `Update` and the dropped segment
     saves before it carry no marker, so the chunked fallback still lands
     it last. Deleting the `removed` flags of older versions was chunked
     by the txn limit; it is now one `Update`, atomic when it fits.
   - Partition-stats info: the save was never a commit op, so its place in
     a clustering publication is unchanged. The delete was the commit
     marker of the partition-stats cleanup, which has at most three ops
     (analyze task, version rollback, info) and always fits one txn; only
     under a txn limit below three would the info removal now land before
     the version rollback.
3. Segments, the DataView and the current partition-stats version (done).
   With them `DataCoordCatalog` is `GenericCatalog` alone, and is removed.

   | Type | Root | Coordinate |
   |---|---|---|
   | segment | `datacoord-meta/s` | `{coll}/{part}/{seg}` (`*datapb.SegmentInfo` without binlogs) |
   | insert, delta, stats, BM25 binlog | `datacoord-meta/{binlog,deltalog,statslog,bm25log}` | `{coll}/{part}/{seg}/{fieldID}` (`*metastore.InsertBinlog`, ..., the `FieldBinlog`, ids from the key) |
   | DataView | `coord/dv/{}/versions/{}/{}` | `{coll}/{streaming}/{compact}` (`versions` is a literal; the typed Root/Depth form had to pass it as a component) |
   | current partition-stats version | `datacoord-meta/current-partition-stats-version` | `{coll}/{part}/{vchannel}` (`*metastore.PartitionStatsVersion`, the bare decimal, ids from the key) |

   - A segment is a record and, for a V2 segment, one record per field and
     binlog kind; a V3 segment keeps its binlogs in its manifest and
     stores the record alone. Helpers compose them: `AddSegment` (binlogs,
     then the record), `UpdateSegment` (the record alone),
     `AlterSegmentActions`/`AlterSegments` (the typed `AlterSegments`:
     binlogs, records with the retiring segments, those dropped by
     compaction, last, then removals; a dropped V2
     segment whose binlogs are not stored gets them written for GC, which
     reads the catalog first), `DropSegment` and `ListSegments`. The
     typed `GcConfirm` goes: GC confirmation reads the MetaStore's
     segments, not the catalog. DataCoord is their only writer and drops
     a segment from the catalog before the store, which holds every
     segment of a collection RootCoord has not removed.
   - The record's `Marshal` drops the binlogs and, for V2, corrects the
     row count from the insert binlogs, as every typed write did.
     `ListSegments` rebuilds text index log paths under the chunk manager
     root, which the MetaStore now holds
     (`metacache.WithChunkManagerRootPath`); `NewCatalog` no longer takes
     it.
   - `DropSegment` removes the binlogs, then the record, in two `Update`s:
     an atomic txn cannot mix exact and prefix deletes on TiKV. The typed
     method removed the record key as a prefix, which also removed a
     segment whose ID it prefixes; it now removes the record alone.
   - The DataView manager takes the `GenericCatalog` and writes through
     `SaveDataView`, `DropDataView` and `DropDataViews` actions;
     `ListDataViews` skips a DataView that does not decode (it loads as
     nil), as the typed list did.
   - The index metadata mode, a single key with no coordinate written once
     at startup, stays outside the generic catalog.

### Other catalogs

The other coordinators' catalogs move onto the same engine, one PR per
phase. Keys and value bytes stay identical. Where a typed interface is
mocked across many tests, it stays as a thin adapter over a
`GenericCatalog` that holds no key, codec or KV call; otherwise callers
hold the `GenericCatalog` directly.

| Phase | Scope | State |
|---|---|---|
| 0 | Move the engine to `kv/generic`; `Layout` replaces `Root`/`Depth`; `WithRetry` | done |
| 1 | QueryCoord resource groups | done |
| 2 | QueryView load info and query views, WAL topology and its revision; `Equals` | done |
| 3 | StreamingCoord | done |
| 4 | StreamingNode | skipped |
| 5 | RootCoord databases, credentials, privilege groups, file resources and aliases | done; collections and RBAC deferred |
| 6 | Guard `saveCompactionTargetState` with `UnchangedSince` | done; leader fencing and the pk-index guard deferred |

- Phase 1: `ResourceGroupType` `queryCoord-ResourceGroup/{name}`.
  `ResourceManager` and `meta.NewMeta` take a `GenericCatalog` over the
  raw meta KV, without `WithRetry` (the typed methods had no retry). Every
  resource group write is an `UpdateAtomic`: the typed `MultiSave` was
  one txn, and a node move split across txns could store a node in two
  groups, which `Recover` rejects with a panic. The engine returns the
  etcd error unchanged, so `unassignNode`'s `etcd.IsRetriableEtcdErr`
  retry still classifies it. `QueryCoordCatalog` keeps its legacy
  load-info methods.
- Phase 2:
  - `LoadConfigType` `coord/load_info/{coll}/{version}`,
    `CoordQueryViewType` `coord/qv/{coll}/{replica}/{vchannelIndex}/{sv}/{cv}/{qv}`
    (the value without ready segment IDs), `WALTopologyType`
    `streamingcoord-meta/wal-topology/{p}` and `WALTopologyRevisionType`
    `streamingcoord-meta/wal-topology-revision/{p}` (a bare decimal). The
    three proto types set `CheckCoordinate`, as their typed lists checked
    identity against the key. The QueryView role prefix is the literal
    `coord`, the only role production uses.
  - `QueryViewCatalog`, `CollectionLoadInfoCatalog` and
    `ReplicaTopologyCatalog` stay as adapters, except
    `MigrateLegacyPChannels`, which stays on the raw KV until the legacy
    pchannel records are deleted.
  - QueryCoord builds a second catalog for the QueryView records with
    `WithRetry`, replacing `ReliableWriteMetaKv`. `SaveQueryViews` is one
    `UpdateAtomic` (it was one `MultiSaveAndRemove`); `RemoveVersions`
    takes the chunked fallback over the limit, as `txn.Commit` did;
    `RemoveCollection` is a subtree delete.
  - The QueryCoord startup prefetch moves from a `MetaKv` wrapper to the
    catalogs: `StartMetaPrefetch` starts the two `List`s early, the
    catalogs serve their first `List` from them, any write discards
    both, and the prefetch is released after Init. Its invariant (no
    other writer before QueryCoord initializes) is unchanged.
  - The topology `Save(previous, next)` is one `UpdateAtomic`: the
    topology guarded by `NotExist()` or `Equals(previous)`, and the
    revision record unconditionally, as before.
  - Writing a query view whose vchannel does not parse or names another
    collection now fails with `ErrServiceInternal`; a record whose value
    disagrees with its key fails with `ErrDataIntegrity`, as before but
    with the engine's message.
- Phase 3:
  - Singletons `StreamingVersionType` (`streamingcoord-meta/version`),
    `CChannelType` and `ReplicateConfigurationType`; `BroadcastTaskType`
    `.../broadcast-task/{id}` (wrapper `BroadcastTaskRecord{ID, Task}`:
    the stored task does not carry its ID); `ReplicatePChannelType`
    `.../replicating-pchannel/{target}-{source}`.
  - `StreamingCoordCataLog` stays as an adapter over a catalog with
    `WithRetry`. The dead `SaveCChannel`, `ListPChannel` and
    `SavePChannels` are removed.
  - The legacy singleton keys ending with "/" cannot be named by a layout,
    so their repair stays on the raw KV: a read gets the canonical record
    through the catalog and loads the legacy key; the repair saves the
    canonical record, then removes the legacy key. The typed catalog did
    both in one txn; a crash in between now leaves both keys, which the
    next read repairs again (readers prefer the canonical key).
  - `SaveReplicateConfiguration` is one `Update` with the configuration
    last: one txn when it fits, ordered chunks otherwise (the typed
    method chunked in map order), so no write that succeeded before
    fails now.
  - `RemoveBroadcastTasks` is one `Update` of record deletes, chunked by
    the txn limit, each chunk retried on its own. A non-positive
    `MaxEtcdTxnNum` now fails the write, as every DataCoord write already
    did; the typed method clamped it to 1.
  - The cchannel writer (`util/streamingutil/cchannel`) and the CDC
    replicating-pchannel writer and watcher stay raw bypasses.
- Phase 4 (StreamingNode) is skipped: its snapshot writes depend on
  commit markers, a writer-term guard on every physical txn and a
  one-snapshot read of vchannel bases with their schemas, which need
  engine extensions (a check-only action, a write-level guard, a
  multi-type `List`, a parent relation for records nested under another
  record's key) whose design is open. DataCoord's reads of the
  StreamingNode catalog stay with it.
- Phase 5 (RootCoord, partial):
  - `RootCoordCatalog` stays as an adapter (48 methods, mocked across the
    RootCoord tests); the vestigial `ts` parameters stay.
    `NewCatalog` takes the raw `MetaKv` and roots the engine at its root
    path.
  - Migrated: databases `root-coord/database/db-info/{dbID}`, credentials
    `root-coord/credential/users/{name}` (JSON, the username from the key,
    the SHA-256 password not stored; `SkipMalformedKeys`, as the typed
    list skipped such keys), privilege groups
    `root-coord/privilege-group/{name}`, file resources
    `root-coord/file_resource_info/{id}` with the version singleton
    `root-coord/file_resource_version`, and aliases in three layouts:
    `database/aliases/{db}/{name}` (`*model.Alias`), `aliases/{name}`
    (`*NonDBAlias`, util.NonDBID) and the pre-2.1
    `collection-alias/{name}` (`*Alias210`, a CollectionInfo, read and
    deleted only).
  - Databases and aliases can hold the 3-byte tombstone
    (`0xE2 0x9B 0xBC`) the removed SuffixSnapshot wrote instead of
    deleting a key, until the legacy tombstone GC removes it. Their
    `Unmarshal` decodes a tombstone to a nil value, which the RootCoord
    lists drop; the engine knows nothing of tombstones, and any other
    value that does not decode still fails.
  - Not migrated: collections (a record spread over collection,
    partition, field, struct-array-field and function keys, the parallel
    recovery loader, the write on read in `fixDefaultDBIDConsistency`)
    and RBAC (an optional tenant segment that an empty component
    rejects, legacy grantee-ID migration, backup and restore).
    `DropCredential` stays with RBAC, since it also removes the user's
    role mappings.
- Phase 6 (DataCoord, partial): see `UpdateCompactionTargetState` above.
  A single-action `Update` is already one txn; the multi-action ones can
  exceed the txn limit (a compaction with many binlogs), where
  `UpdateAtomic` would fail instead of chunking, so each needs its own
  decision before `Update` becomes atomic.

### Behaviour changes to decide per type

- None from decoding: the migrated types leave `CheckCoordinate` unset,
  so a record whose value disagrees with its key loads as the typed list
  methods loaded it. Segment change groups and analyze tasks keep the
  check.
- An empty coordinate component is rejected. The typed methods wrote and
  removed keys such as `partition-stats/1/10//1` for an empty vchannel; no
  production caller passes one.
- `List` of a key under a type's directory with the wrong number of
  segments (`datacoord-meta/s/1/2/3/x`) fails with `merr.ErrDataIntegrity`
  naming the key, or skips it for a `SkipUndecodable` type. Before, `List`
  passed it to `Unmarshal` with a coordinate of the wrong length, which
  decoded it under a wrong identity or panicked for a type that reads its
  identity from the key (binlogs). Every write under these roots goes
  through the engine, which builds keys of the layout's depth; keys from
  older versions were not audited.
- Over the txn limit, `Update` takes the ordered chunked fallback. Batches
  that were not atomic before (`AlterIndexes` in chunks of 64) are atomic
  when they fit; nothing that was atomic before becomes chunked.
- A type migrates with the `Update` semantics: ActionAdd and ActionUpdate
  both replace the record, and it drops its commit markers. Analyze tasks
  had none. Segment change groups had them on terminal saves and deletes;
  their publication now writes those in a second `Update`; see the next
  section.

### Commit markers

The DataCoord catalog has no commit markers. Over the txn limit an
`Update` flushes its ops in the caller's order; `txn.Commit` keeps markers
only for the RootCoord and streaming node catalogs. A write that must
become visible last, together with others, goes in a later
`UpdateAtomic`, which fails instead of taking the chunked fallback. The
fallback exists only for compatibility with the typed methods; every
caller is to move to `UpdateAtomic`, and `Update` then becomes it.

The three writes that had markers now split this way; each caller builds
its two `Update`s itself:

- Flush (`UpdateSegmentsInfoAndDataView`): the segment binlogs and the
  other segment records first; then, in an `UpdateAtomic`, the records of the
  segments the DataView publishes first (`SealedAtDataVersion` is its
  version) and the DataView. The binlogs of a published segment, and the
  removal of its dropped binlog fields, stay in the first `Update`, so the
  final one stays as small as the marked set was.
- Segment change publication (`applySegmentChangesLocked`): alive groups,
  member and superseded segments and partition stats infos first; then,
  in an `UpdateAtomic`, the DataView, the current partition stats versions,
  terminal groups (COMMITTED/FAILED/ABORTED) and group deletes. The typed
  write committed terminal groups in a second `Update` after the DataView;
  they now land with it, so a DataView is never published under a group
  that is still alive.
- Partition stats save and cleanup: one `UpdateAtomic` of at most
  three ops, atomic as before.

Memory follows a publication once it has landed, so a failure of a later
`Update` (the retry ends only with its ctx) leaves memory where the
catalog is. A crash between the `Update`s leaves the state a single
`Update` could leave on the chunked fallback before its final txn:
binlogs and unpublished records written, the publication not visible.
For flush a retry rewrites both. For a segment change publication,
recovery completes it: a READY group with visible members is an
interrupted publish, which rewrites the partition stats versions, and
DataViews are recomputed for collections with groups. The cost is a
round trip per `Update`, and these intermediate states now occur on
every crash between them, not only for a write over the txn limit.

### Conditional writes

A condition belongs to one action and guards only that action's record.
Different actions of one `Update` can carry different conditions, and
different read revisions:

```go
// a read-modify-write of g, read at R, that also creates n
catalog.Update(ctx,
    metastore.SaveSegmentChangeGroup(g).If(metastore.UnchangedSince(R)),
    metastore.AddX(n).If(metastore.NotExist()),
)
```

| Condition | Holds when | Accepted by |
|---|---|---|
| none (zero value) | always | every action |
| `NotExist()` | the record does not exist | `ActionAdd` of a record |
| `UnchangedSince(R)` | the record exists and has not changed after `R` | `ActionUpdate` and `ActionDelete` of a record |
| `Equals(v)` | the record exists and its stored bytes equal `Marshal(v)` | `ActionUpdate` and `ActionDelete` of a record |

`Equals` is the value compare-and-swap the WAL topology save uses
(`Equals(previous)`). It runs on etcd and TiKV (`predicates.ValueEqual`),
and depends on `Marshal` being deterministic for the value it is given:
a type whose value has a proto map field must not use it.

- `UnchangedSince` includes the existence check: a record deleted after the
  read has changed, so a write of a deleted record fails instead of
  bringing it back, and a delete of it fails instead of passing silently.
- `R` is a revision from `Get`, or the `Revision` of a `List` (every record
  of that snapshot was last changed at or before it). It must be positive;
  a backend that reports none returns revision 0, and the catalog rejects
  `UnchangedSince` there with `ErrServiceUnimplemented`.
- A subtree delete and the typed entries of types not migrated yet accept no
  condition. Any other pairing is a programming error.
- An `Update` with any condition is one txn: it never takes the chunked
  fallback, and fails without writing when its ops or its compares exceed
  the txn limit. An unmet condition fails the whole `Update` with an error
  matching `predicates.ErrNotMet`, and nothing is written.
- The check runs in the store, in the same txn as the writes, so nothing can
  change between the check and the write. A record that is read but not
  written is not guarded (a write skew is possible); a check-only action can
  be added when a caller needs one.

A revision is store metadata, not part of a record. The store assigns it
when a write commits, so it cannot be inside the value, and the stored bytes
stay unchanged. It travels next to the value (`Get` returns `(v, R)`); a
caller that caches records and needs it keeps it in its own wrapper (such as
`meta.SegmentInfo`), not in the model.

Most DataCoord writes need no condition. DataCoord is the single writer of
its metadata, and it changes a record under the meta lock from its
in-memory copy, which is current. The conflict that remains is across
processes: a former leader that still writes after a failover. A per-record
condition does not fence it; a condition on the leader's term does, and it
guards the whole write ([Future Work](#future-work)). `UnchangedSince` serves
callers that read with `Get` or `List` and write back later; `NotExist`
serves a create that must not overwrite. In a compaction, the inputs are
rewritten as dropped (`ActionUpdate`) and the results added (`ActionAdd`);
new segment IDs never collide, so the adds need no condition.

| Condition | etcd | TiKV |
|---|---|---|
| `NotExist()` | `CreateRevision(k) = 0` | read in the txn (`KeyNotExist`) |
| `UnchangedSince(R)` | `CreateRevision(k) > 0` and `ModRevision(k) < R+1` | not yet: needs the TiKV KV to report a TSO as the revision of `Get` and `List`; then lock each key and read its commit ts in the txn, so that each action can carry its own `R` |
| `Equals(v)` | `Value(k) = Marshal(v)` | read in the txn (`ValueEqual`) |

The conditions compile to `pkg/kv/predicates`, which the fenced writes
outside the catalog also use (`ValueEqual` for the StreamingNode checkpoint
and the pk-index manifest pointer). A predicate target carries its condition
(`PredTargetKeyNotExist`, `PredTargetUnchangedSince`, ...); there is no
separate predicate type.

- `AlterSegmentIndexes` (one `MultiSave`) is atomic when it fits and
  takes the chunked fallback over the limit. `SaveCopySegmentTasksBatch`
  had no caller and is removed.
- `AlterIndexes` (non-atomic chunks of 64 today) becomes atomic when it fits.
- Prefix drops (`RemoveWithPrefix`, `MultiSaveAndRemoveWithPrefix`) become
  subtree deletes, one op each, in the same txn as the record writes.

### Compatibility

- No key or value format changes, so rolling upgrade and downgrade are
  unaffected.
- No new metadata and no WAL change, so CDC replication is unaffected.
  Every catalog stays local to its cluster, including the StreamingCoord
  replicate-configuration and replicating-pchannel keys, whose writes and
  bytes are unchanged.
- The `GenericCatalog` mock is regenerated whenever the interface changes.
  In the POC its `Get`, `List` and `Watch` were edited by hand in mockery's
  layout: the checked-in `bin/mockery` (v2.53.3) fails to load packages with
  the current Go toolchain.

## Testing

In the POC (type-checked, not yet run):

- `kv/txn/commit_test.go`: a builder with conditions emits exactly the
  predicates of its conditioned ops and never takes the chunked fallback
  (ops or predicates over the limit); exact and prefix removals in one
  atomic txn and in caller order on the fallback.
- `metastore/model_type_test.go`: lookup by Go type, a copied `ModelType` is
  not registered, and every registration that panics (incomplete, malformed
  roots, zero depth, duplicate or non-pointer Go type, functions of another
  Go type, a coordinate of the wrong depth, overlapping roots).
- `kv/datacoord/generic_catalog_test.go`:
  - Byte identity: keys, JSON values and the exact KV call sequence of a
    segment change group `Update` on the atomic path and the chunked
    fallback (in the caller's order), and the recovery prefix, pinned as
    golden values.
  - Rejected writes before any IO: a nil value, an unknown action type, and
    a value of an unregistered Go type.
  - Deletes: a zero group ID removes one record; deletes apply in order on
    the chunked fallback. The "/" boundary between collections 1, 10 and 100
    on `List` and on a subtree delete, which also removes a corrupt record
    and a malformed key. A subtree delete with a full or empty coordinate,
    on an unregistered type, or with a condition, is rejected; mixed with a
    record delete on a backend without the capability it is unimplemented.
  - Conditions, table-driven over action × condition × record state
    (absent, unchanged, changed, deleted after the read): `NotExist` on an
    add, `UnchangedSince` on an update and a delete (a deleted record fails
    both), different revisions on two actions of one `Update`, an unmet
    condition as `predicates.ErrNotMet` with nothing written, rejected
    pairings (`NotExist` on an update, any condition on a subtree delete or
    a typed entry), a zero revision and an over-limit conditioned write
    rejected without a write, and `ErrServiceUnimplemented` on a backend
    without revisions.
  - `Get` of a record and a missing record; `List` of the whole type, one
    collection, with a filter, of an empty prefix, a corrupt record failing
    even when filtered out; coordinate and prefix checks on `Get`, `List`
    and `Watch`.
  - `List` over pages: every read at one revision, a restart after a
    compaction without records of the failed walk, an unpinned walk
    after three attempts; paged lists to the end, a filtered page, a page after a
    cursor, the cursor when no match remains, a paged compaction reported as
    `kv.ErrCompacted`, a cursor outside the scope; paging without the
    capability.
  - Typed watch events: one batch per revision, decoded puts, deletes with
    their coordinate, and corrupt or mismatched records failing the batch;
    how a watch ends (ctx done, `fn` error, compaction as `kv.ErrCompacted`, a
    closed channel, a watch error, a corrupt record); `Watch` unsupported
    without the capability.
  - The decoded-coordinate check (`ErrDataIntegrity` for a group under
    another group's key), naming the absolute key.
- `kv/datacoord/segment_change_group_catalog_test.go`: the existing lifecycle
  and fail-closed tests, now through `List` and `Update`.
- `kv/datacoord/analyze_task_test.go`: the coordinate and legacy key, byte
  identity of a save, an add and a delete, a nil task rejected, `List` and
  `Get`, fail-closed decoding, and the composition with partition-stats
  actions over the txn limit (`UpdateAtomic` fails without writing;
  `Update` takes the chunked fallback in the caller's order).
- Business tests in `datacoord/...`: mock expectations move from
  `ListSegmentChangeGroups` / `ListAnalyzeTasks` to `List`, and from
  `DropSegmentChangeGroups` / `SaveAnalyzeTask` to `Update`.
- etcd-backed (need the etcd from the test configuration):
  - `internal/kv/etcd`: pages after a cursor at a pinned revision across
    writes, limit 0, a compacted revision, watch from a revision with one
    revision per txn, and the revision predicates (`LoadWithRevision`, a
    write guarded by it, a key deleted after the read).
  - `kv/datacoord/generic_catalog_etcd_test.go`: a filtered `List` of one
    collection and its revision, a typed `Watch` from it, one batch per
    atomic `Update`, `Get`, a point delete, a subtree delete (with a corrupt
    record and a malformed key under it) as one batch, and the watch ending
    without an error when its ctx is cancelled; a read-modify-write guarded
    by the `Get` revision, a second write with the same revision rejected,
    and a record deleted after the read not written back.
  - GC of a dropped collection: a malformed group key does not block the
    cleanup, and the channel checkpoints are dropped after it.
- `kv/generic`: layout parsing, prefix rendering with literals after a
  component, Depth 0, key matching (another type's key skipped, a
  malformed key failing closed or skipped), the overlap check, `Equals` (met, unmet, missing record), the root
  mismatch check, and `WithRetry` (unconditional writes retried until
  ctx is done, conditioned writes not retried).
- Per migrated type of the other catalogs: its keys and bytes pinned
  against the typed catalog, its lifecycle through `Update`/`Get`/`List`,
  and the existing etcd and TiKV tests of its catalog, kept green.
- Not covered: a real etcd compaction during a watch (covered with a fake
  watch channel instead).

## Future Work

Hard cases that keep their typed paths for now:

- Leader fencing: a condition on the leader's term key that guards a whole
  `Update`, so a former DataCoord leader cannot write after a failover.
  This is the one condition that belongs to the write rather than to an
  action. The existing fenced writes outside the catalog (the StreamingNode
  checkpoint, the pk-index manifest pointer) are the model.
- `UnchangedSince` on TiKV: snapshot reads that report the TSO as the
  revision, and a per-key check in the txn (lock the key, read its commit
  ts) so that each action can carry its own revision.
- A check-only action, for a write that depends on a record it does not
  write (write skew), and a write-level guard that every physical txn of
  an `Update` carries, including each fallback chunk. StreamingNode needs
  both (`CommitReplicaQueryView` checks the StreamingCoord topology; every
  recovery writer txn checks the writer term).
- A wire identity for a type once the catalog server exists (the root can
  serve), since calls now pass a `*ModelType`.
- IO that bypasses the catalog: the global ID allocator, the pk-index
  `metaKVStore` and its writer-term guard, DataCoord's reads of the
  StreamingNode catalog (L0 transform, GC), `CleanMeta`, the cchannel
  writer, and the CDC replicating-pchannel writer and its raw etcd watch.
- A list-then-watch helper once a component consumes `Watch`.
- The catalogs still typed: StreamingNode, RootCoord collections and
  RBAC ([Other catalogs](#other-catalogs)).
