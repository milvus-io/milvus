# PK lookup integration tests

Run from the repository root with the native SDK built from this checkout,
etcd, MinIO and Pulsar. The tests start Milvus subprocesses and collect traces
locally. They need no external trace backend or custom image.

```bash
# Run the PK lookup package alone.
bash scripts/run_intergration_test.sh --package ./pklookup

# Run the failpoint packages with a shared instrumented binary.
make integration-test-failpoint

# Exercise the fixture and observation helpers without starting a cluster.
go test -race -tags dynamic,test -gcflags="all=-N -l" -count=1 \
  ./internal/util/pklookupfixture ./tests/integration/pklookup/observation ./tests/integration/failpoint
```

Each top-level test owns a MiniCluster. Use Go's `-run` filter to debug
individual suites or cases. The fixture rewrites Go failpoints in a private
source copy and reuses the native SDK. A prebuilt fixture can be supplied
through `MILVUS_FAILPOINT_WORK_DIR`.

The normal Go build compiles the `pklookupfixture` imports so the hook calls
are type-checked. All server calls into the fixture are inside
`failpoint.Inject` callbacks. The unmodified marker is a no-op, so ordinary
servers never arm the gate or access its files. Only the private fixture
build rewrites those markers. The direct OTLP dependency is for the test
trace collector in `observation`.

| Suite | Coverage |
| --- | --- |
| TestPKLookupBasic | Tiny segments, independent system and user builds, reads and mutations during publication |
| TestPKLookupRead | Build threshold, load failure, pinned reads, field replacement and user indexes |
| TestPKLookupRecovery | Worker failure, retry, and terminal failure under either and pk_indexed |
| TestPKLookupPipeline | Empty flush, Mix and force merge, text and JSON stats, BM25 materialization |
| TestPKLookupRestart | Manifest commit before notification, version replay and write mode changes |

## What the tests verify

- Use unique INT64 and VARCHAR keys. Compare ordered rows, scalar values and
  vectors before flush, during the held build, after publication and on reload.
- Match a dispatch to its worker, segment, signed index ID, build ID and
  attempt. Hold an uploaded result across polls without losing the files or
  blocking the peer index. The gate releases on expiry if the test exits.
- Match sampled native `Find Limit Pk` spans to the query and segment.
  Check the growing map on StreamingNode and the sealed fallback, system
  reader or sorted path on QueryNode. Check the selected index ID and
  manifest revision so a user index cannot satisfy a system reader assertion.
- Cross-check DataCoord metadata against Storage V3 manifests, index files,
  stats and object digests. Check that unrelated artifacts survive publication
  and that dropping BM25 outputs preserves the segment, PK build and original
  data files while retiring the output column, stats and index.
