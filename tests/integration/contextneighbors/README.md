# Batch context retrieval on two QueryNodes

The four Go modules temporarily pin the public [milvus-proto #722](https://github.com/milvus-io/milvus-proto/pull/722)
fork at `655dd771df86` for `MilvusService.QueryContext`. No local protocol
checkout or Go workspace override is required. The base includes the
[CalcDistance cleanup](https://github.com/milvus-io/milvus/pull/57207).

Shared selection requires one to three Int64 grouping fields, one
ascending Int64 sequence field and an ascending Int64 primary key.
VarChar keys, descending order and additional sort fields use ordered ranges.

Use the prerequisites in [the integration guide](../README.md) and set
`MILVUS_WORK_DIR` to the checkout containing `bin/milvus`. Run from the
repository root with the Milvus native libraries on the loader path.

```sh
go test -tags dynamic,test -count=1 -v -run '^TestContextNeighborsE2E$' ./tests/integration/contextneighbors
```

The test starts a MiniCluster and waits for two QueryNodes in the same
replica to own separate sealed segments. A local Proxy uses the cluster's
MixCoord, streaming service and QueryNodes. Calling the reader inside this
Proxy preserves its internal snapshot context. Build both client and server with a milvus-proto revision that defines
MilvusService.QueryContext.

The collection has 4,500 rows. The filter admits 4,400 across two groups.
An independent full sort of 2,200 matching rows checks the windows for one
group, including mixed sort directions, ties, repeated, filtered and missing
IDs, overlapping windows and both ends of the order. The final check inserts
a successor between anchor resolution and range selection and verifies its
visibility with an independent Strong query before resuming the original read.

A separate collection exercises VarChar primary keys, grouping and ordering
with quotes and backslashes passed through expression template parameters.

## Scale and concurrency

Run the same test with MILVUS_NEIGHBOR_SCALE=scale for 16 concurrent callers,
one warm-up and 64 timed batches per group. Use three anchors for groups of
300, 2,400 and 7,800 rows and four for 24,000 rows. Check every window
against an independent full sort. Calls, rows and protobuf bytes here refer
to internal Query responses observed by the Proxy.

## Agent Tracing benchmark (#57139)

**Should the first server change include shared selection?** At 100 anchors, the range-only batch saved about 7% over independent lookups in the same run. Its median latency was 10.73–11.95 times that of the full implementation. Both implementations use one client RPC. The main additional benefit of shared selection is less repeated work on the server. This experiment did not measure the benefit of tenant co-location.

## Latency and traffic

Cells show P50 / P95 in milliseconds. The last column compares the two batch medians. “Same” places all anchors on one timeline. “Spread” uses one timeline per anchor. Different timelines need not be on different nodes.

| Anchors | Full | Range only | Independent (full run) | Independent (range run) | Whole group (full run) | Range / full P50 |
|---|---|---|---|---|---|---|
| 1 | 25.54 / 30.69 | 26.91 / 34.12 | 13.41 / 17.11 | 13.24 / 17.84 | 14.22 / 18.64 | 1.05× |
| 10 same | 29.97 / 34.81 | 66.64 / 76.70 | 60.25 / 71.87 | 56.74 / 65.23 | 14.88 / 21.55 | 2.22× |
| 10 spread | 30.89 / 34.80 | 65.19 / 85.07 | 60.16 / 70.09 | 56.16 / 76.34 | 47.71 / 54.30 | 2.11× |
| 100 same | 38.80 / 46.03 | 463.51 / 536.96 | 521.47 / 571.31 | 497.94 / 555.67 | 16.55 / 18.60 | 11.95× |
| 100 spread | 41.43 / 48.24 | 444.55 / 515.49 | 500.46 / 592.08 | 478.56 / 527.18 | 366.53 / 434.18 | 10.73× |

Cells below report client RPC count / median combined request and response bytes. This includes gRPC message prefixes and excludes HTTP/2 framing, network headers and internal traffic.

| Anchors | Full | Range only | Independent (full run) | Whole group (full run) |
|---|---|---|---|---|
| 1 | 1 / 415 | 1 / 413 | 3 / 1,359 | 2 / 11,435 |
| 10 same | 1 / 1,310 | 1 / 1,308 | 21 / 10,170 | 2 / 11,561 |
| 10 spread | 1 / 1,695 | 1 / 1,693 | 21 / 10,170 | 11 / 111,299 |
| 100 same | 1 / 10,703 | 1 / 10,701 | 201 / 97,935 | 2 / 12,798 |
| 100 spread | 1 / 14,866 | 1 / 14,864 | 201 / 98,449 | 101 / 1,110,028 |

- At 10 anchors, the range-only batch was slower than independent lookups in its run. At 100 anchors, independent medians differed by about 4–5% between runs. The difference between the batch paths was much larger.
- Both builds use ranges for one anchor. The full build took 25.54 ms versus 13.41 ms for independent lookups. The batch performs a separate projection read. For 100 anchors on one short timeline of about 512 rows, reading the whole group took just 16.55 ms. Across 100 timelines that strategy transferred about 1.11 MB.
- For 100 distinct visible anchors with three rows on each side, the range path can issue 202 logical reads. The native path normally needs three, for resolution, selection and projection. These counts follow from the code. Internal RPC counts depend on shards, workers and retries and were not instrumented.

## Method

- One Intel Core Ultra 7 155H host, WSL on Windows and the official build image. The test process used GOMAXPROCS=5 and GOMEMLIMIT=5GiB. MiniCluster ran two QueryNodes and one StreamingNode. One client used bufconn to an in-process Proxy without added network delay. Sampled in-process Go heap excludes the rest of the cluster.
- The fixture generated 102,400 deterministic synthetic events. Two tenants shared session and agent identifiers. It flushed 100,000 events in three batches, left 2,400 growing and deleted two. Explicit IDs selected failed steps. Eligible neighbors included successes and retries. Grouping used tenant_id, session_id and agent_id. Ordering used ascending seq and PK, with ties and gaps. Output included PK, seq, name and status.
- The full build ran first. A fresh cluster then ran the range-only build with the same generator. Both benchmark runs loaded the same native library to isolate routing. The range build restored the original plan/view protocols and removed the native branch. Its regressions also ran with the original core library. Each run had its own collection name and T. Snapshot comparisons are within a run.
- Each scenario used one warm-up and 30 timed rounds per build. Each round ran the batch first to get T. A test-only adapter pinned both controls to T. Their order alternated, with at most four concurrent reads. Independent lookup resolved the IDs once and read both sides separately per anchor. Whole-group lookup read each group once and sorted on the client.
- Each build produced 465 records. Of 930 total, 900 were timed. All 155 triplets per build matched the sorted reference and expected client call counts. CSV inspection confirmed one timestamp per triplet. Timing included gRPC and client assembly, excluding reference checks. P50 is the median and P95 is the 29th sorted sample of 30. Each build ran once. Tail measurements are descriptive and do not predict concurrent production loads.

## Placement and overload experiments

`traceFixture` declares `tenant_id` as an ordinary Int64 field, creates two shards and explicitly spreads sealed segments. `traceCase` uses the field for scope and logical grouping. The two builds varied candidate selection. The 444.55 → 41.43 ms result cannot establish either a benefit or a lack of benefit from co-location.

The [placement results](https://github.com/milvus-io/milvus/issues/57139#issuecomment-8029730158)
used a separate local harness. The trace command below runs the original
selection comparison. It does not reproduce the placement experiments.

- Use two tenants in distinct hash partitions, two channels and one
  replica. Keep growing data on the StreamingNode. Suspend balancing,
  transfer the target tenant's sealed segments and verify their owners.
  Compare four workers with one worker in the same four-node cluster.
- Use 1M or 2M sealed rows plus 2,400 growing rows. The first 160,000
  rows have 2 KiB of compressible content and the remainder have 32 bytes.
  All returned neighbors come from the larger payload region.
- For the 1M-row hot workload, use 100 anchors and three neighbors
  on each side. Sweep concurrency up and down from 1 to 64, then
  repeat near saturation. Count only validated responses in throughput.
  At concurrency four, measured plan and worker calls fell from 36 to
  18 with co-location. Estimated internal protobuf traffic fell from
  1.60 to 1.53 MB/request, excluding transport and control traffic.
- For cold reads, disable scalar warmup, enable background eviction
  with a one-second TTL and wait 1.4 seconds between batches. Alternate
  zero and 20 ms of delay per successful MinIO GET. Verify object reads
  on cold batches and zero GETs on immediate repeats. See the
  [design results](../../../docs/design-docs/design_docs/20261219-batch-context-retrieval.md#local-evaluation).

The scale and cold suites passed. The two overload sweeps reported
failures because they included rejected requests. Of 6,072 attempts
including warmups, 1,430 failed in those sweeps. All 877 individually
recorded failures in the saturation follow-up were QueryView queue
rejections. The original sweep recorded counts and the first error per
block. These single-host runs do not measure real network latency,
tenant collisions, online migration cost or sustained production load.

## Local validation

For a nonempty list of entirely missing or out-of-scope IDs,
`TestContextNeighborsEmptyScope` checks that one scoped lookup suffices.
It verifies duplicate slots, the pinned timestamp, typed empty output
columns in request order and the encoded response limit. The RPC fixture
checks empty Int64 and VarChar columns on a live cluster. An empty input
list is a separate case and returns no windows or fields.

The earlier implementation comparison used the following checks.

| Check | Full | Range only |
|---|---|---|
| Dynamic test build, public protocol suite, Go client compilation, feature usage package | Passed | Passed |
| Targeted top-level Go tests | 64 | 52 |
| Native candidate reference | One C++ test, 120 randomized comparisons | Operator removed |
| golangci-lint 2.11.3 over 12 packages | 0 issues | 0 issues |
| Current nodes, mixed workers, current Proxy with old workers, real-account grant and revoke | All four passed | All four passed |

Tests covered order, repeated and missing IDs, ties and gaps, overlap, boundaries, escaped strings, empty results, authorization, byte limits and expansion limits. Integration cases exercised multiple segments, insertion and deletion after anchor resolution, movement, flush, manual compaction and worker loss. Failures must yield a complete result or an atomic error. The fixed version combinations did not exercise a live upgrade or rollback. StreamingNode teardown timed out in the three topology cases. No test services remained after cleanup.

The full build's Query View mocking tests passed with optimizations disabled for the views packages per the existing test script. The first range-only lint run flagged nine baseline files exported with Windows line endings. Restoring LF and comparing them against the baseline cleared all nine.

## Reproduction

The base was 95b8d9f. The server used 9dd26a4 plus the unpublished local implementation, protocol #722 at 655dd77 and the CalcDistance cleanup from Milvus #57207. Checking out 9dd26a4 alone does not reproduce the experiment. The full dynamic release linked with GOWORK=off and a temporary modfile pointing at the local protocol. It reused existing native libraries. Published dependencies, a clean native build and upstream CI remain to be verified.

In each source tree, prepare the matching bin/milvus, native library search path, etcd, MinIO and Pulsar as required by the integration harness. These Bash commands cover the core runs. Mixed configurations additionally need per-role binary and native library selection.

```bash
export MILVUS_WORK_DIR="$PWD"
go test -tags dynamic,test -count=1 ./internal/featureusage ./internal/util/queryutil/neighbors
go test -tags dynamic,test -count=1 -run '^Test(ContextNeighbors|QueryContext|ContextTopK)' \
  ./internal/proxy ./internal/proxy/dql ./internal/distributed/proxy ./internal/querynodev2/segments
go test -tags dynamic,test -count=1 -v -timeout 10m -run '^TestContextNeighborsE2E$' \
  ./tests/integration/contextneighbors -caseTimeout 8m
go test -tags dynamic,test -count=1 -v -timeout 10m -run '^TestRBAC$/^TestQueryContext$' \
  ./tests/integration/rbac -caseTimeout 8m
MILVUS_NEIGHBOR_SCALE=trace go test -tags dynamic,test -count=1 -timeout 18m -v \
  -run '^TestContextNeighborsE2E$' ./tests/integration/contextneighbors -caseTimeout 16m
golangci-lint run --build-tags dynamic,test --timeout=15m --config .golangci.yml \
  ./internal/{proxy,proxy/dql,distributed/proxy,querynodev2/segments,util/queryutil/neighbors} \
  ./internal/{views/viewquery,views/queryclient,querynodev2/client/handler,streamingnode/client/handler} \
  ./internal/util/streamingutil/service/balancer/picker ./tests/integration/{contextneighbors,rbac}
```

Extract round, n, clustered, mode, ts, ns, calls, up, down, rows and heap from AGENT lines. Drop round=0. Group by build, anchor count, clustering and mode. Divide ns by one million for milliseconds and sum up + down per sample. Keep the independent control from each corresponding run. See the [design](../../../docs/design-docs/design_docs/20261219-batch-context-retrieval.md).
