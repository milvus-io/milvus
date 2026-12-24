# PK lookup dispatch integration tests

`TestPKLookupBasic` checks the publication boundary for an unsorted Storage V3
segment. It uses a subprocess MiniCluster with one shard and a
fresh collection for each case. The dispatch cases use unique INT64 keys. The
read cases also cover VARCHAR. The package has 57 leaf cases. Worker crash cases start a second
DataNode so the cluster can dispatch a replacement build.

| Case | Rows | Result held at the DataNode | Expected while held |
| --- | ---: | --- | --- |
| TestTinyLookup | 3 | System PK lookup | A physical build finishes below the 1,024-row threshold. The segment has no published PK lookup yet. |
| TestHoldSystemOnly | 4,096 | System PK lookup | The user STL_SORT on the same field publishes independently. |
| TestHoldUserOnly | 4,096 | User STL_SORT | The system PK lookup publishes independently. |

DataCoord selects the signed index ID before dispatch and records the effective
settings and attempt in a private directory. The first matching dispatch claims
the directory. The DataNode checks the process ID, worker ID and complete
dispatch identity after registering the task. A new version cannot reuse the
claim.

The selected task must finish with files. On each subsequent poll the fixture
returns InProgress without the files or final cost. The worker retains its real
result. Two masked polls are required before checking the persisted segment.
Releasing the gate must advance the manifest and publish the same build and
index version on the original unsorted segment. Any peer build must survive.
The worker allows two minutes to bind and observe the first finished result. A
separate three-minute hold starts on that first poll. Subsequent polls never
extend it. The test uses the same hold deadline for work before release and
prints the build, segment and remaining time on failure. The worker stops
masking on expiry even if the test controller exits.

## Read path and row integrity

`TestReadBaseline` and `TestReadTransition` each use one and three rows for
INT64 and VARCHAR. The baseline never arms the gate and verifies a published
reader before and after reload. The transition case additionally requires a
fallback read before releasing the gate. The standard three-row insert order is
30, 10, 20. The additional VARCHAR case inserts "20", "2", "100" and expects
"100", "2", "20" in string order. A Strong query checks ordered keys, tokens,
revisions, colors and all vector components against the input before flush,
while the system build is held, after publication and after a fresh
Release/Load. On the original three rows, each sealed phase also runs a Strong
query with `limit=2`. It requires the first two ordered keys with matching
fields and checks that Segcore returned exactly two offsets before Proxy
reduction.

This MiniCluster uses `queryView.handoffPolicy.type=immediate` so linear
handoff cannot randomly route successive probes to different views after either
flush. Before flush, the native Growing implementation must report
`growing_pk2offset` on the StreamingNode with the entire row count. Each sealed
probe must subsequently use the same original segment ID. If a growing view
still serves the first fallback or baseline probe during propagation, a retry
requires a confirmed StreamingNode-only trace for the same segment and row
count. Each retry validates the rows with the original limit and a new trace
ID.

The suite starts a loopback OTLP/HTTP receiver. Each query has its own trace
ID. Segcore annotates the sampled `Find Limit Pk` span after the operator
completes. For the same unsorted segment, the test requires `pk2offset` in the
held phase and `system_reader` after publication and reload. It checks the
QueryNode ID, manifest revision, readable version and native row count for
each segment. The reader must report the signed prebuilt index ID from the
selected registration. An identically typed positive user index cannot
satisfy a system read. The initial readable version is explicitly zero for
these fixtures. The receiver checks pending spans once more at the export
deadline. During the
first publication of each segment, the test permits an older fallback view.
During a single-segment handoff, a peer index can also advance the catalog
before the same reader observes that revision. An older manifest with the
same node, path, signed index ID, readable version and row count requires
a fresh probe. It never completes the check. Regressions and mismatched
revisions on reload fail immediately.
Once a segment serves a system reader, a later query cannot revert to a
fallback, even while a peer is converging or the query limit changes. A
sealed segment cannot revert to Growing. Each retry must return the correct
rows and validate all segments on its own trace. Reload
cannot supply the first reader observation. After cluster shutdown, the
receiver drains in-flight requests and rechecks each accepted trace. A late
second span for any probed segment fails the suite. Unexpected segments
returning rows fail the sealed probe, including spans delivered late. An
additional segment must explicitly report an integer count of zero. Missing,
negative, repeated or mistyped counts fail verification. A growing-only trace
permits exactly one call.

The test requires a native build from this checkout, including the span
attributes. The test fixture reuses that build. It needs neither an external
trace backend nor a custom container image. Only sampled requests carry the
extra trace attributes. The gate itself is confined to the rewritten Go
fixture.

## Persisted state

For each L1 snapshot, the persisted `manifest_has_index` marker must agree with
the presence of any entries in the manifest, including indexes on other
fields. The manifest and segment summaries must each contain exactly the
expected PK index IDs, without duplicates. A held task is excluded until
publication. New system PK entries must use the segment-rooted V2 layout
and have a positive dispatch version. For held pipeline builds, compare the
published build ID and version with the original worker receipt.
A coordinator write-mode switch must preserve the task's path version in
the resulting manifest entry or catalog record.

Each dispatch and read case resolves the persisted V3 manifest and checks the
column group row ranges, data object digests, PK stats object digest, bounds
and Bloom membership for every inserted key. The expected physical rows are
independent of the visible query result. Releasing the gate must preserve these
objects. For every artifact, including vector and scalar indexes, compare
the signed index ID, field, build, version, type, row count, serialized size,
memory size, both engine versions and encryption state with the segment
summary. Check the serialized size against actual file sizes. When a user
index is present these checks apply to both indexes. The previously published
peer must retain its build ID, version, file paths and SHA-256 digests across
publication. Retain all stats metadata, paths and object digests, permitting
only the selected addition. For unsorted manifest-backed reads with a FLAT index,
wait for its metadata-only summary regardless of row count and check it against
the schema field ID, public index ID and physical row count. Compare the complete summary inventory, including
peers with no physical files, across publication and reload.

## Upsert and delete during publication

`TestUpdateDeleteDuringBuild` runs INT64 and VARCHAR with a separate collection
for each baseline and held case. The baseline leaves the gate unarmed and waits
for a published reader before DML. In the held case, the original segment must
serve a fallback read both before DML and after the second flush. Before that
second probe, the replacement row's lookup must publish independently and both
segment IDs must appear sealed in one coordinator response. One Strong query
must then show the original L1 using `pk2offset` for key 30 and the replacement
L1 using `system_reader` for key 10. After publication and again after reload,
both readers must use `system_reader` on the same trace, each returning one
row.

1. Establish the old token, revision and color filters on key 10. Upsert 10
   with a new vector, token, revision and color. Delete 20 and preserve 30.
   Check Strong queries, counts and filtered searches after each operation.
   Query the expected vector and require zero L2 distance on each matching hit.
2. Read the persisted segment records and the original build task from etcd.
   A held build must be InProgress with no published system entry. Once
   published, the task key must disappear and the segment summary must match
   the manifest entry and its nonempty, segment-owned objects.
3. Expect three physical rows on the original L1 and one on the replacement
   row's L1. Validate the manifest objects, column groups, PK statistics
   (type, bounds and Bloom membership) and the unchanged original data and
   stats references. Snapshot the replacement L1 before releasing the original
   build and compare both segments' data, stats and existing index file digests
   after publication and reload. A Bloom miss for a stored key fails the test. False
   positives are allowed.
4. Decode persisted L0 deltas before release and compare both keys and timestamps with
   the mutation responses. Only two rows should remain visible. Check both
   unsorted L1 readers and repeat the user and storage checks after reload.

These invariants assume the suite's single shard, V3 storage and disabled
automatic compaction. A compaction that replaces a segment would invalidate the
same-segment comparison.

## Additional publication checks

- `TestLookupBoundary` checks both key types around the 1,024-row threshold.
  `TestEmptyFlush` checks that an empty collection creates no lookup artifact.
  `TestUserIndexRead` holds each index in turn, then drops the user index and
  verifies the system reader again.
- `TestLoadFailure` rejects the selected QueryNode load after resource
  admission and before native execution. Check the manifest, attempt, build
  and process in the rejection receipt. Strong reads must still use the
  original view until release, then adopt the published reader and reload it.
- `TestPinnedRead` pauses a query after it pins a fallback view. It releases the
  query only after another query has used the published reader. Each query
  must return its own expected rows on its own trace.
- `TestWorkerRecovery` stops the matched DataNode before upload, after upload
  or after DataCoord has received the completed result. It also injects a retry,
  an empty result and a rejected manifest commit. Redispatch must advance the
  version on the same build. A retrieved result should survive worker loss.
  `TestTerminalFailure` distinguishes sort replacement under `either` from
  fallback on the original unsorted segment under `pk_indexed`. For the
  latter, compare the original data, PK stats, Bloom membership and manifest
  inventory with the pre-failure snapshot and reject any system index summary.
  Under `either`, require the sorted replacement to take over the live
  QueryView before reload.
  Check its native reader, full rows, predicates and filtered search on both
  sides of reload. Verify column ranges, data objects, PK stats, Bloom filter
  and the manifest index inventory on the replacement as well.
- `TestVersionReplay` deletes two keys and reinserts one, then verifies
  visibility across QueryNode and StreamingNode restarts. After killing the
  old StreamingNode, verify a new write on the same shard, a native growing
  read on the replacement node and a flush watermark covering that write.
  Check the new L1 manifest, PK stats, Bloom filter and index files. Require
  three sealed system readers on one new trace, each returning one row.
- `TestWriteModeSwitch` restarts MixCoord in both write-mode directions.
  Verify the original task layout, unchanged data and PK stats, filtered
  results and native reads before release and after reload. Manifest
  publication must switch the live reader. An etcd-only completion leaves
  the V3 manifest unchanged, so a live binding may retain `pk2offset` or
  use the exact system reader. Reject regressions. Both directions require
  the system reader after reload. Check the completed catalog task against
  the original dispatch and segment, reject duplicate file paths and compare
  per-file SHA-256 digests across reload.
- `TestCommittedBeforeNotify` pauses the selected commit after the catalog
  and in-memory update, outside the manifest locks and before DataView
  notification. Confirm the persisted revision, retired task and old native
  reader, then kill the matching MixCoord. Wait for the old session to expire
  before starting the replacement. Check the recovered live reader
  before reload, unchanged index files and no second dispatch for the segment.
- `TestReplaceFieldDuringBuild` drops and re-adds a scalar field under the
  same name with a new ID. Check the new default and the original NULL
  with PK-filtered counts and searches during the build, after publication
  and after reload.
- `TestFunctionMaterialization` orders BM25
  materialization before and after lookup publication. Capture the published
  manifest entry, index digests and stats before adding BM25 in lookup-first mode.
  In function-first mode, finish the sparse index while the PK result is held.
  Decode BM25 stats and check document and token counts as well as
  per-term IDF. The one-token corpus makes BM25 scores equal to IDF.
  Check scores and returned tokens for rare and common terms.
  `TestBM25StatsIntegrity` rejects header-only stats and swapped frequencies. Verify that PK
  publication preserves the sparse files, index and stats. Verify the live
  PK reader and filtered BM25 hits and misses before and after reload.
  After dropping the function, check the rewritten segment for stale references
  to the output and verify reader takeover before reloading.
- `TestStatsCoexistence` delays text or JSON statistics while the peer job
  publishes. Both this test and the Mix prerequisite cases compare the
  catalog with the text and JSON manifest entries before and after reload.
  Check field and build IDs, versions, log and memory sizes, scalar engine
  version or JSON format and file paths. Compare each object's size to the
  bytes read and retain its digest. Text log size must match the total bytes.
  JSON log size includes uncompressed Arrow array sizes for shredded columns,
  so compare it between catalog and manifest independently. The catalog
  stores text basenames and JSON paths relative to the field directory.
  Held fields must have no catalog entry or manifest key. For asynchronous
  jobs the worker and catalog must match the dispatched task ID and version.
  Inline text builds may use version zero. Verify the PK reader and text or
  JSON predicates as well.
- `TestMixPublication` exercises explicit compaction with ordinary, staged
  and sorted input cases. The replacement must reference the original inputs.
  Ordinary and staged cases also delete and reinsert a key while the lookup
  is held. Check the live row set and filtered searches while waiting for
  takeover and again after reload.
- The Mix prerequisites cases delay a scalar index in ordinary and staged
  mode. With a vector index ready and forceAllIndexReady disabled, the staged
  output must take over before the scalar index publishes. Two cases hold
  required text or JSON stats. The text case suppresses inline construction
  only on the target collection so the stats inspector builds it separately.
  Require the parents to leave the serving view and verify the new reader,
  complete rows and text/JSON predicates both before and after reload.
- `TestForceMergeWhileHeld` holds a lookup on one collection while another
  collection creates two indexed segments and merges them with a target size.
  It checks the original held task again before permitting publication.

## Running

Each suite gets its own MiniCluster and timeout. The binary is built once.
The original 17 cases remain under `TestPKLookupBasic`. Use `TestPKLookupRead`
for reader and field transitions, `TestPKLookupRecovery` for worker faults,
`TestPKLookupPipeline` for compaction, stats and BM25, and
`TestPKLookupRestart` for restart and replay cases.

`testdata/required_cases.v1.txt` lists the 57 required leaf tests by full Go
name. The Make targets check gotestsum JSON run and pass events against the
selected leaves and their parents. The check rejects
missing, skipped, duplicate or unexpected cases. The list is independent of
test discovery. Update it when the intended suite changes.

The default `auto` tier uses the merge base with `PULL_BASE_SHA` or
`origin/${GITHUB_BASE_REF:-master}`. Changes in the PK reader, scheduler,
worker, loading or fixture paths select `related`, including worker recovery.
This also covers post-flush scheduling, the growing offset map, the sealed
offset map built by `SystemIndexTranslator`, the V3 manifest writer, segment
index summary, manifest storage API and packed index bindings. The QueryView
physical segment loader and DataCoord's sort and stats readiness helpers
also select this tier, as do the DataNode field index builder, packed stats
entry builders and SegmentInfo persistence model.
The selector checks both sides of a rename, including moves out of these paths.
An unavailable base also selects `related`. Other changes select `basic`.

Jenkins CILoop runs Go packages directly. When `MCI_RUNNER_SOURCE` is
`jenkins-shared-library`, the package uses the same Python selector and
inventory. It uses the PR merge base from `.ciloop_base_commit` when
`PULL_BASE_SHA` is unset. For split packages each shard checks the complete
`.ciloop-test-groups.json` against the inventory, including excluded suites,
and validates its own filter before applying the tier. Each shard verifies the successful completion of
all selected methods and subtests in its top-level Go test group. Excluded
suites report a top-level skip. Test discovery and fully excluded groups
do not build a failpoint binary.

The upstream nightly workflow selects `full` at 18:17 UTC. To reproduce a
specific tier, pass it explicitly.

From the repository root, with the native build, etcd, MinIO and Pulsar
available, run the package alone or run both failpoint suites with a shared
fixture.

```bash
# Automatic selection plus the idempotency package
make integration-test-failpoint
# Basic, 17 leaves
make integration-test-pklookup MILVUS_PK_LOOKUP_SUITE=basic
# Related, 53 leaves including recovery
make integration-test-pklookup MILVUS_PK_LOOKUP_SUITE=related
# Full regression including recovery and process restarts, 57 leaves
make integration-test-pklookup MILVUS_PK_LOOKUP_SUITE=full
# Direct local debugging, all suites without the CI inventory check
bash scripts/run_intergration_test.sh --package ./pklookup
```

Only the private fixture build rewrites the PingCAP markers. The base
integration target excludes the package. The collector is a separate Go package
so unit-only shards do not prepare a MiniCluster binary. Run the gate,
collector and fixture tests directly with

```bash
go test -race -tags dynamic,test -gcflags="all=-N -l" -count=5 ./internal/util/pklookupfixture/... ./tests/integration/failpoint
```
