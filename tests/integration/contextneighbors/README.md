# Batch context retrieval on two QueryNodes

Use the prerequisites in [the integration guide](../README.md) and set
`MILVUS_WORK_DIR` to the checkout containing `bin/milvus`. Run from the
repository root with the Milvus native libraries on the loader path.

```sh
go test -tags dynamic,test -count=1 -v -run '^TestContextNeighborsE2E$' ./tests/integration/contextneighbors
```

The test starts a MiniCluster and waits for two QueryNodes in the same
replica to own separate sealed segments. A local Proxy uses the cluster's
MixCoord, streaming service and QueryNodes. Calling the reader inside this
Proxy preserves its internal snapshot context. The test does not need a
new client API.

The collection has 4,500 rows. The filter admits 4,400 across two groups.
An independent full sort of 2,200 matching rows checks the windows for one
group, including mixed sort directions, ties, repeated, filtered and missing
IDs, overlapping windows and both ends of the order. The final check inserts
a successor between anchor resolution and range selection and verifies its
visibility with an independent Strong query before resuming the original read.

A separate collection exercises VarChar primary keys, grouping and ordering
with quotes and backslashes passed through expression template parameters.

## Interleaved benchmark

```sh
MILVUS_NEIGHBOR_BENCH=1 go test -tags dynamic,test -count=1 -v \
  -run '^TestContextNeighborsE2E$' ./tests/integration/contextneighbors
```

For each batch size (1, 4, 8), four paths use the same evenly spaced anchors,
seven neighbors on either side and four Int64 output fields.

| Mode | Execution |
| --- | --- |
| bounded | One bounded read followed by Proxy sorting |
| serial | One anchor read, two sequential ranges per anchor and a shared fetch |
| parallel | Same ranges with at most four requests in flight per batch |
| auto | Choose a group read or parallel ranges using the number of ranges and recent group size. |

Auto uses the anchor snapshot for the group read. If any shard is truncated
or the group exceeds the scan budget, it discards that result and falls back
to parallel ranges. Only a single group with a narrow Int64 key projection is
eligible. The initial threshold is four range requests (two anchors with
both sides requested). Above 4,096 observed rows it rises to eight requests.
A truncated read suppresses another group probe for up to 30 seconds. Each
Proxy keeps 256 replaceable hints keyed by a fingerprint of collection, group,
scope, partitions and scan budget. Hints contain no row payloads. A cold or
evicted group can incur a probe before fallback.

Each round checks equality of the returned IDs and window slots across modes.
Three warm-up rounds precede 30 measured rounds. The first mode rotates
between rounds. The concurrent insert runs after measurement.

- p50 and p95 are nearest-rank wall times for the internal reader, including
  authorization checks, Query execution, response accounting and assembly.
  Cluster setup, reference sorting and result comparison are outside the timer.
- Calls count internal Query invocations. Rows sum returned primary keys over
  all calls, including repeated keys. Bytes sum protobuf sizes of Query
  responses before context assembly. These counters do not measure segment
  scans, transport framing or actual network traffic.
- Measurements use one sequential caller on a local cluster. Compare interleaved
  values within the same run. No latency threshold gates CI.

## Scale and concurrency

Use the same prerequisites. The scale run is opt-in and replaces the small
fixture. Run each comparison in its own process.

```sh
MILVUS_NEIGHBOR_SCALE=paths go test -tags dynamic,test -count=1 -timeout 18m -v \
  -run '^TestContextNeighborsE2E$' ./tests/integration/contextneighbors -caseTimeout 16m
MILVUS_NEIGHBOR_SCALE=1 go test -tags dynamic,test -count=1 -timeout 18m -v \
  -run '^TestContextNeighborsE2E$' ./tests/integration/contextneighbors -caseTimeout 16m
```

The fixture inserts 600,000 rows in three batches and checks two QueryNodes
hold different sealed segments. Four groups of 300, 2,400, 7,800 and 24,000
rows share the collection with background data. The largest group exceeds
the 8,192-row budget. Each timed request checks all neighbor IDs against
an independent full sort after the timer stops.

- `paths` compares parallel ranges with forced group probes including fallback.
- `1` compares the previous four-anchor cutoff (`legacy`) with `auto`.
- At 16 callers the matrix covers all four groups. At 1 and 32 callers it
  focuses on the 2,400-row group. The benchmark varies the anchor IDs per
  request and keeps seven predecessors and seven successors per anchor.
- Each mode warms up once and then runs a closed loop with synchronized
  callers. Concurrent cases measure 64 requests, single-caller cases eight.
  Warm-up calls are logged separately. The results describe warm groups,
  not a stream of previously unseen groups.
- `p50` and `p95` are milliseconds. `ops` is completed context requests per
  second across all callers. `calls` and `rows` are integer means per request.
  Compare modes within the same workload. These short local runs are for
  choosing a heuristic, not a production capacity estimate.
