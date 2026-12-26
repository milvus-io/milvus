# Query prefetching in QueryNode

Set `common.enableDriverPrefetch` to enable prefetching. It is off by default. On sealed segments, Search and Query can prefetch the next batch while processing the current one. The foreground pins each cell as it needs it.

1. **Round-robin scheduling by request.** All segments and operators in a native Search or Query plan share one prefetch queue. Each callback accepted by the thread pool takes one batch of cells from the next request in the rotation. If the request has more work, it moves to the back. This keeps empty callbacks from accumulating for batches that have already run.

2. **Double buffering in operators.** Operators that perform I/O use two buffers. The operator consumes `current` while `next` prepares the following batch. The buffers track cell ranges and load state. `CacheSlot` holds the data. Each prefetch task covers one batch of cells, and the reader can coalesce adjacent ranges in the same file.

3. **Foreground pins and node-level admission.** A cache hit returns a pin immediately. If a prefetch for the same cell is still queued, the foreground pins the cell directly. Under the cache node lock, a background task tries to claim cold cells and skips cells that are resident or already loading. This avoids holding a batch of pins while another request waits for a reservation. A speculative read that needs a complete accessor abandons the attempt if another loader is active. The foreground can still share an in-flight read keyed by `(CacheSlot, cid)`. Once a shared prefetch starts, cancelling the originating request leaves the I/O running for other consumers.

   Each physical read window in Storage V2 and V3 requests one slot and a transient memory reservation from QueryNode's admission controller. If a background task cannot obtain a reservation, the windows already dispatched finish and the foreground retries the rest on demand. Foreground and background loads share the full pool of load slots and the transient memory budget in `LoadAdmissionController`. When capacity is exhausted, a foreground pin that needs a new load must also wait for resources. If a request takes over a load and is cancelled while waiting for admission, only that request receives the cancellation error. Another waiter can take over. Actual foreground read errors still propagate to waiters.

4. **Per-cell publication.** As soon as a `Translator` builds a cell, it hands the cell to `CacheSlot` for publication. Under the admission lock, each publication replaces the cell's estimated resident size with its actual usage and rounds the remaining reservation again using the same multiplier. The read task keeps its transient memory and shared group reservations until it finishes. After swapping buffers, the operator can consume the cells it needs as they become ready. An explicit foreground call to `PinCells([A, B])` still waits for both A and B. The foreground can take over if prefetch fails to publish a cell. If a batch encounters both a deferral and a read error, it collects all results and returns the error without rereading the failed cell.

## When to prefetch

Submit a prefetch once the read path is known, the next batch has eligible candidates, `next` is free, and the query still needs data.

| Event | Action |
|---|---|
| The first input becomes known | If the operator knows the first batch A while upstream computation is running, it can prefetch A. If it discovers A on the first read, the foreground pins A directly. As processing of A begins, submit B if known so that reading B overlaps with processing A. |
| The consumer advances to the next batch | On the transition from A to B, swap the buffers and submit C using the free buffer. Repeated cell accesses within a batch reuse the same task. I/O completion only publishes data and releases reservations. |
| Short-circuit, seek, or change in candidates | Cancel obsolete ranges and reuse overlapping cells. On a short-circuit, `MoveCursor` only advances the position. Resume prefetching from the new position as soon as the next eligible candidates are known. Group sparse reads into batches using the known offsets. |

## When to grow the buffer

Group whole cells into batches by estimated size in bytes. If a batch could be prefetched and a foreground pin actually waits for a required cell to load, count the wait only once for that batch. Increase the target size of the **next unsubmitted buffer** by one level, up to a fixed limit. Keep the size unchanged if the foreground never waits. Skip this adjustment for a cold read whose range becomes known only on first access.

The initial target comes from `queryNode.segcore.load.fieldData.cellTargetSizeBytes` (4 MiB by default). The three levels use 1x, 2x, and 4x that target. An oversized cell can occupy a batch by itself. The planner examines at most 256 candidate positions per batch. For Take, planning advances by position even when consecutive offsets refer to the same cell. The next batch skips the rest of that run. Later visits to the cell still follow the original offset order. Measuring p99 latency, read amplification, and peak memory requires load tests against real object storage.

The initial implementation covers raw scans, Take by offset, ARRAY element filtering, JSON projection scans, and regular searches over raw vectors. Single-cell indexes use the request scheduler. Explicit batch pins and vector iterators that must retain multiple data pointers at once wait for the entire set of required cells. Vortex uses its own reader. Before the rolling window is destroyed, it waits for in-flight shared reads to finish and merges their I/O statistics into the query.

## Read accounting

When storage usage tracking is enabled, the total bytes read in the response count only successful logical accesses. On first use, a request can claim the cold bytes for its own load of that cell. Subsequent hits increase only the total. Other requests that reuse the resident cell cannot claim those cold bytes. Publishing the cell again after eviction replaces the previous attribution. A scalar reader that retains a pin for evaluation accounts for it once, when it acquires the pin. Standalone probes, raw column prefetches during index construction, and hints left unused after a short-circuit do not increase that reader's logical usage.

Fully warmed, non-evictable slots continue to use the direct access path, which bypasses pin accounting. When a merged native search result is split by query count (NQ), each slice keeps its total byte count. If rounding assigns more miss bytes to a slice than its total, the excess goes to later slices with room to spare.

The separate counter `internal_core_prefetch_cold_bytes_total` tracks physical prefetches, including cells published successfully but never consumed. An empty result can return without waiting for vector prefetch. Bytes that vector tasks report after the result is sampled also count toward the subset `internal_core_prefetch_late_cold_bytes_total`. They leave the returned result unchanged. Both counters use the translator's estimates of storage bytes. SDK network traffic can differ. Physical prefetch bytes and logical miss bytes overlap, so do not add them together.

## Upstream integration

The scheduler builds on the APIs for on-demand waits, cancellation, and scan accounting in [#56190](https://github.com/milvus-io/milvus/pull/56190). A Scan with prefetch explicitly enabled and no request group still prefetches batches synchronously.

The build applies patches to a copy of the pinned milvus-common source in the build directory. Sources supplied through `FETCHCONTENT_SOURCE_DIR_MILVUS-COMMON` follow the same process. Because the patches change OpContext and the internal cache protocol, rebuild dependencies and consumers against the same generated headers and libraries. Existing translators continue to load through the original interface. Translators that support per-cell publication use a separate interface.
