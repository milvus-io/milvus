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

## Paired benchmark

```sh
MILVUS_NEIGHBOR_BENCH=1 go test -tags dynamic,test -count=1 -v \
  -run '^TestContextNeighborsE2E$' ./tests/integration/contextneighbors
```

For each batch size (1, 4, 8), both paths use the same evenly spaced anchors,
seven neighbors on either side and four Int64 output fields. The baseline
forces the bounded Proxy sort. The optimized path issues an anchor read,
two serial ordered reads per distinct anchor and one shared fetch. Each
pair checks result equality. Three warm-up pairs precede 30 measured pairs.
The first path alternates. The concurrent insert runs after measurement.

- p50 and p95 are nearest-rank wall times for the internal reader, including
  authorization checks, Query execution, response accounting and assembly.
  Cluster setup, reference sorting and result comparison are outside the timer.
- Calls count internal Query invocations. Rows sum returned primary keys over
  all calls, including repeated keys. Bytes sum protobuf sizes of Query
  responses before context assembly. These counters do not measure segment
  scans, transport framing or actual network traffic.
- Measurements use one sequential caller on a local cluster. Compare paired
  values within the same run. No latency threshold gates CI.
