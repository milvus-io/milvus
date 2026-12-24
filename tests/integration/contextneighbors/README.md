# Batch context retrieval on two QueryNodes

This change exercises the internal reader through a test-only Proxy hook.
It uses the official protocol revision pinned by Milvus. The public RPC,
client-facing authorization tests and Agent Tracing fixture belong to the
follow-up integration with [milvus-proto #722](https://github.com/milvus-io/milvus-proto/pull/722).

Use the prerequisites in [the integration guide](../README.md) and set
`MILVUS_WORK_DIR` to the checkout containing `bin/milvus`. Run from the
repository root with the Milvus native libraries on the loader path.

```sh
go test -tags dynamic,test -count=1 -v -run '^TestContextNeighborsE2E$' ./tests/integration/contextneighbors
```

The test starts a MiniCluster and waits for two QueryNodes in the same
replica to own separate sealed segments. A local Proxy uses the cluster's
MixCoord, streaming service and QueryNodes. Calling the reader inside this
Proxy preserves its internal snapshot context.

The collection has 4,500 rows. The filter admits 4,400 across two groups.
An independent full sort of 2,200 matching rows checks the windows for one
group, including mixed sort directions, ties, repeated, filtered and missing
IDs, overlapping windows and both ends of the order. The final check inserts
a successor between anchor resolution and range selection and verifies its
visibility with an independent Strong query before resuming the original read.

A second ordering uses the sequence and primary key to exercise native
ContextTopK with two visible anchors. The test checks all neighbor IDs
against a full sort and requires exactly three logical reads.

## Scale and concurrency

Run the same test with MILVUS_NEIGHBOR_SCALE=scale for 16 concurrent callers,
one warm-up and 64 timed batches per group. Use three anchors for groups of
300, 2,400 and 7,800 rows and four for 24,000 rows. Check every window
against an independent full sort. Calls, rows and protobuf bytes here refer
to internal Query responses observed by the Proxy.

## Related experiments

The [full implementation benchmark](https://github.com/Hanaroku152/milvus/blob/1b41a27addb872b0e87cf142bc0e0915be6a8a1d/tests/integration/contextneighbors/README.md)
includes the public RPC and its Agent Tracing fixture. Those results describe
the combined prototype. Use that revision for the trace benchmark.
