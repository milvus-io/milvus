# MEP: Go and C++ coverage for server E2E tests

- **Created:** 2026-10-13
- **Author(s):** @zhuwenxing
- **Status:** Draft
- **Component:** Other (build and test infrastructure)
- **Related Issues:** #54200

## Summary

Provide an opt-in Go/C++ server build and local runtime snapshots for E2E
coverage collection, with matching build metadata and reporting tools.

## Motivation

SDK and REST tests exercise a long-running server across Go and C++ boundaries.
Unit-test coverage does not measure those server processes. This design provides
an opt-in Linux/GCC CPU build and a local snapshot protocol. It does not change
normal server builds or add an HTTP/RPC endpoint. Rust, third-party coverage,
crash recovery, GPU/Clang builds, and CI report hosting are outside this change.
Compiler optimization remains controlled by the normal build mode; optimization
and inlining can merge or remove C++ source lines, so coverage reflects the
instrumented binary rather than a guarantee about every original source line.

## Public Interfaces

The new interfaces are the `USE_SERVER_COVERAGE=ON` build option,
`MILVUS_COVERAGE_DIR` runtime environment variable, and the packaging/export
scripts described below. There are no new RPCs, SDK APIs, metrics, or production
configuration keys.

## Design Details

### Build contract

In a configured Milvus Linux build environment:

```bash
# Use a dedicated build tree; do not reuse libraries from an ordinary build.
jobs=8 CMAKE_BUILD_PARALLEL_LEVEL=8 CARGO_BUILD_JOBS=4 \
  make install USE_SERVER_COVERAGE=ON
bash scripts/package_server_coverage.sh /tmp/milvus-coverage-build
```

`USE_SERVER_COVERAGE=ON` enables `go build -cover -covermode=atomic` for the
server, including linked packages in the Milvus module and its submodules. The
`servercoverage` build tag includes the collector and the native bridge. The
normal build uses a no-op startup hook.

CMake's `BUILD_SERVER_COVERAGE` instruments the core with GCC coverage and atomic
counter updates, independently of `BUILD_UNIT_TEST`. It disables compiler
launchers that might restore objects without their `.gcno` sidecars. Existing
unit-test coverage behavior is preserved. Unsupported server coverage toolchains
fail configuration. Build farms must isolate coverage and ordinary build caches.
By default `make` builds in `mode=Release` (`-O3`), where inlining and code
motion can merge or drop C++ source lines; pass `mode=RelWithDebInfo` or
`mode=Debug` when tighter C++ line mapping is preferred over runtime speed.

The packaging script preserves `.gcno` paths and the source revision, and copies
the matching `gcov` and Go `covdata` decoders. Keep this bundle paired with the
exact server binary and shared libraries. A source update requires rebuilding
all of these artifacts; coverage data must not be mixed across builds.

### Runtime contract

Use a fresh, writable absolute directory for each process:

```bash
export MILVUS_COVERAGE_DIR=/tmp/milvus-e2e-coverage
mkdir -p "$MILVUS_COVERAGE_DIR/go"
export GOCOVERDIR="$MILVUS_COVERAGE_DIR/go"
./bin/milvus run standalone
```

When `MILVUS_COVERAGE_DIR` is unset, the local snapshot collector is inactive.
When set, the collector configures `GCOV_PREFIX`, `GCOV_PREFIX_STRIP=0`, and
`GCOV_ERROR_FILE`. Conflicting values are rejected. The supervisor used by
`--run-with-subprocess` does not start a collector; the actual server owns it.

The collector checks Go instrumentation and publishes `ready` with its PID.
An existing `ready` marker or counters/requests from a previous process cause
startup to fail, requiring a fresh directory. This prevents silent mixing after
a restart. A container image should supply metadata separately from writable
runtime output; a pod restart needs a new process directory even on a shared
volume.

After E2E clients finish, stop issuing test traffic and request a snapshot:

```bash
snapshot=$(tr -d '-' < /proc/sys/kernel/random/uuid)
/tmp/milvus-coverage-build/bin/coverage-export "$snapshot" \
  /tmp/milvus-coverage-build/coverage > coverage.tar.gz
mkdir coverage-result
tar -xzf coverage.tar.gz -C coverage-result
```

Pass `--raw-only` to skip in-container decoding and export only `done.json`,
raw `go/` counters, and `cpp/**/*.gcda` without mounting metadata or decoders
into the server container:

```bash
/tmp/milvus-coverage-build/bin/coverage-export --raw-only "$snapshot" > coverage-raw.tar.gz
```

Decode raw archives offline using the matching `coverage-covdata`,
`coverage-gcov`, and `coverage/` metadata bundle from the same build.

The exporter must run in the server's PID and filesystem namespace, for example
through `kubectl exec` in the server container. For full in-container decoding,
copy the metadata/tools bundle into that container or mount it read-only.
`coverage-gcov` also needs the matching runtime libraries from the builder;
include them when using a minimal image. The server itself does not need the
source checkout or reporting tools.

For remote collection, save the archive inside the container before downloading
it. A failed stream must not be mistaken for a valid archive. Verify its size and
checksum after transfer, and retain raw data when report conversion fails.

### Snapshot protocol and artifacts

Create an empty file `requests/<id>`, where `<id>` is 32 lowercase hexadecimal
characters. The collector processes requests serially and creates an exclusive
`runs/<id>` directory. The same ID cannot overwrite a previous snapshot.

The collector tracks every `.gcda` path observed in prior successful dumps and
fails before dumping if any previously recorded accumulator file is missing. It
writes Go metadata/counters, backdates existing `.gcda` mtimes before dumping,
explicitly dumps the C++ runtime, flushes libgcov diagnostics, and checks that
every previous `.gcda` file was rewritten and the file count did not drop. It
then copies `.gcda` files preserving their paths. `done.json` and `error`
markers are atomically published via rename; `done.json` appears only after all
steps succeed. The caller must treat missing completion as failure/timeout. A
native dump error or missing accumulator permanently rejects subsequent
snapshots from that process because earlier intervals may have been lost. Note
that on the very first snapshot (when no prior `.gcda` files exist), a partial
write where libgcov reports open failures only to `stderr` cannot be
distinguished by the collector from unexecuted units; ensure adequate disk space
and check server `stderr` if native coverage looks unexpectedly low.

In both default and `--raw-only` modes, the exporter verifies that `go/`
contains nonempty `covmeta.*` and matching nonempty `covcounters.*` files, that
every `.gcda` file is nonempty, and that the actual `.gcda` count matches
`gcda_files` in `done.json`. In default mode, it also verifies that
`binary_sha256` in `done.json` matches `build-info.txt` and that the `.gcno`
count matches `gcno_files` in `build-info.txt`, converts Go data into a
nonempty `go.out`, copies only `.gcno` notes alongside captured `.gcda` files,
and produces gcov JSON, including units with no hits. It archives these
alongside raw data, `done.json`, and `build-info.txt`. With `--raw-only`, it
archives only raw Go/C++ counters and `done.json` for host-side decoding with
the paired metadata/tools bundle. In both modes, it preserves the snapshot on
disk for inspection; the caller owns cleanup. Keep the process's `cpp/`
accumulator until the server has finished, even after deleting individual runs.

Coverage is cumulative since process start, including startup and background
work. Go counters are not cleared. GCC dumps merge an interval into existing
`.gcda` files, then reset/re-arm counters for the next dump. Go and C++ snapshots
are not a globally atomic transaction. Quiesce test traffic before collection;
counts during concurrent background work are best effort. Use fresh processes
when measuring isolated E2E suites. Do not sum successive snapshots of the same
process, which would count earlier work more than once.

A crash, OOM kill, forced termination, or removed pod can lose unexported data.
This mechanism neither stops the server nor guarantees crash persistence.

### Distributed reporting

Collect one snapshot from every participating Milvus process before teardown,
including proxies, coordinators and worker nodes. Record pod UID, container ID,
restart count, image digest, role, and source revision in the orchestration layer.
Reject a complete-run claim if participating processes restart, disappear, or
change image during the test/collection window.

Merge raw Go data from distinct processes of the same build with `go tool
covdata merge`, then use `textfmt`/`percent`. Aggregate gcov JSON by source path
and line, or convert it with a compatible reporting tool. Preserve zero-hit
units in the denominator. Restrict C++ reports to Milvus-owned source paths and
exclude generated code/third-party dependencies as appropriate. Exclude the
collector itself when reporting application Go coverage.

Report Go statement coverage and C++ line coverage separately. They have
different denominators and must not be averaged into a single percentage.

## Compatibility, Deprecation, and Migration Plan

The default is OFF. Existing binaries, deployment manifests, and unit-test
coverage targets require no migration. Coverage builds use separate artifacts
and should not replace normal production images. Old raw coverage files are
build-specific and are not upgraded or merged across source revisions.

## Test Plan

Collector tests exercise raw snapshot copying, duplicate IDs, malformed IDs,
conflicting/stale directories, Go writer failures, absent or stale native counters,
copy errors, diagnostic flush failures, and persistent native dump failures.
The Go CI command includes `cmd/coverage`, vets the `servercoverage` hook, and
runs the exporter protocol test. Full validation also requires
an instrumented Linux/GCC build, a live SDK workload against that build, and
successful report decoding with observed hits in both Go and C++ business code.
Normal builds must continue to compile without the collector/native hook.

## Rejected Alternatives

- `go test` binaries: they do not provide the ordinary server build used by SDK
  and REST E2E tests.
- Exit-only collection: Go and native shutdown paths differ, and stopping a
  distributed server complicates collection. Explicit live snapshots give the
  test runner a completion/failure result before teardown.
- A new HTTP endpoint: local filesystem access is sufficient for test runners
  with container access and avoids another network interface.
- Downstream source rewriting: keeping build flags and startup hooks in Milvus
  makes upstream refactoring testable through a supported contract.

## References

- [Enhancement issue #54200](https://github.com/milvus-io/milvus/issues/54200)
- [Go application coverage](https://go.dev/doc/build-cover)
- [Go runtime/coverage](https://pkg.go.dev/runtime/coverage)
- [GCC runtime coverage](https://gcc.gnu.org/onlinedocs/gcc/Gcov-and-Optimization.html)
