# Growing JSON INT path extraction cache

Related issue: https://github.com/milvus-io/milvus/issues/56624

## Purpose and scope

Repeated INT predicates over immutable Growing rows currently extract the same
JSON path on every query. Cache the extracted number, then evaluate the existing
predicate against that value. This is a local query optimization, not a stored
index or a cache of predicate results. It introduces no schema, WAL, or durable
storage changes and is independent of the VARCHAR Growing index.

The first version connects raw JSON INT unary, IN, and binary range evaluation,
including their precise-number routes. Sealed JSON projections and other
extraction types keep their existing paths.

## Identity and representation

The directory key is `(physical segment UID, field ID, JSON pointer)`. Cells are
addressed by absolute row offset, including explicit-offset queries. Operators,
constants, and query timestamps are not part of the key: the cached value belongs
to an immutable row, and existing visibility and predicate masks still determine
which rows are evaluated.

Each path allocates sparse blocks of 4,096 rows. A block contains separate arrays
of eight-byte numeric payloads and one-byte kinds:

| Kind | Meaning |
| --- | --- |
| Unknown | Not cached; extract from raw JSON |
| Invalid | Missing path, out-of-bounds path, or incompatible value |
| Int64 / Uint64 / Double | Original numeric representation |

Allocated cell storage is approximately 9 bytes per slot, plus block and directory
metadata. Partially populated blocks still pay for all their slots. Numeric kinds
remain distinct because INT predicates can encounter unsigned or floating-point
JSON values. The cache reuses the current comparison helpers rather than defining
new coercion rules. Values are copied; no parser memory is retained.

## Evaluation and concurrency

1. Acquire a path handle and copy the requested cached cells into batch-local
   scratch storage under the path mutex.
2. Evaluate hits directly. For misses, use the normal JSON numeric extraction
   outside the mutex and retain the extracted value in the request batch.
3. Publish completed cells in one batch under the path mutex. Already populated
   cells remain unchanged; concurrent misses may redundantly parse the same row.

There are no per-row locks or atomics. Append does not populate the cache, and
neither append completion nor visibility progress waits for cache population.
Sparse evaluation does not require a completed prefix. The cache is optional:
unavailable admission or allocation falls back to ordinary raw extraction.
Raw parser exceptions remain visible to the existing evaluator; transient or
unexpected returned extraction errors are not retained as cached invalid cells.

## Resource ownership and expiration

Reuse `ExprCacheMemoryBudget` for an independent process-wide byte budget and
charge retained allocations through the existing caching-layer resource manager.
Reservations cover blocks and estimated directory/shared-ownership metadata;
they are not an RSS limit and exclude request-local scratch and allocator
fragmentation. A full budget skips cache insertion rather than evicting active
paths or blocking queries.

Only query acquisition refreshes path idle time. A lightweight cleanup thread
checks idle paths every second; it does not parse JSON. Idle expiration and
physical Growing segment destruction retire directory entries. Existing handles
may finish reading, but retired paths accept no further population. Storage and
its charge survive until the final handle is released.

Startup configuration under `queryNode.segcore.growingJsonPathCache`:

| Parameter | Default | Meaning |
| --- | --- | --- |
| `enabled` | `false` | Enable cache admission |
| `maxBytes` | `67108864` | Process-wide tracked-byte budget |
| `idleSeconds` | `300` | Expire paths without query acquisition |

These parameters are not dynamically refreshable. A nonpositive budget or idle
timeout disables admission.

## Validation and limits

Tests cover numeric-kind fidelity, holes and duplicate offsets, immutable
publication, concurrent fill, budget fallback, idle expiration, segment identity,
retired handles, and memory release. Expression tests compare OFF and ON results
for cold/warm reads, precise numbers, explicit offsets, append, and older visible
boundaries; route-population checks detect a test silently taking the raw path.

C++ compilation and test execution are pending because remote source upload has
not completed. The Go parameter initialization test has passed. Allocation-failure
injection and nullable-source/delete/TTL integration remain unverified.

The planned E2E experiment uses identical Growing-only data with cache OFF and
ON, measuring first fill separately from warm reads with expression-result
caching disabled. No performance benefit has yet been established for this
implementation. First-fill copying, path mutex contention, sparse-block waste,
and retained memory must be evaluated before enabling it by default.
