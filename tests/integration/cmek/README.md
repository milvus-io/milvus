# CMEK integration tests

The suites verify persisted Woodpecker records, raw data and index artifacts using repository-owned cipher fixtures and isolated MiniCluster processes. Raw data and index tests inspect the objects, then release and reload the collection and verify query or search results.

## Running the suites

Build the C++ libraries and ordinary Milvus server, and start the Etcd, MinIO and Pulsar dependencies described in the [integration-test setup](../README.md#how-to-run-integration-test-locally). From the Milvus checkout root, build the cipher fixtures and run the selected scenarios:

```bash
make build-cmek-fixtures
source scripts/setenv.sh
export MILVUS_WORK_DIR="$PWD"
export MILVUS_CMEK_FIXTURE_DIR="$PWD/bin/cmek-fixtures"

go test -p 1 -race -tags dynamic,test -gcflags="all=-N -l" -count=1 -v \
  ./tests/integration/cmek/... -run '^TestKeyPropagation' -timeout 90m
```

Keep `-p 1` for multi-package runs because each MiniCluster uses proxy port `19530`.
For a focused run, choose a package and an entry point from the tables below.

```bash
go test -race -tags dynamic,test -gcflags="all=-N -l" -count=1 -v \
  ./tests/integration/cmek/propagation_import -run '^TestKeyPropagationImport$' -timeout 90m
```

`make integration-test-cmek` builds the fixtures and runs `./cmek/...` from `tests/integration`. The root package runs the Woodpecker, raw-data, scalar-index, vector-index and flush suites. CI can shard the import, compaction and index propagation packages independently. All four packages default `AWS_EC2_METADATA_DISABLED` to `true` for their MiniCluster processes and preserve an explicitly set value.

## IT entry points

| File | Test entry point | What it verifies |
| --- | --- | --- |
| `wal_test.go` | `TestWoodpeckerAtRest` | Read raw Woodpecker disk records for Insert, Delete and Upsert. Compare an encrypted database with a plaintext control in the same cluster and reject fallback when the writer key is unavailable. |
| `raw_data_v2_test.go` | `TestRawDataV2Suite` | Scalar, vector and StructArray raw data in Storage V2: inspect every binlog-referenced Parquet object, then release/reload and check actual values. |
| `raw_data_v3_test.go`, `raw_data_v3_vortex_test.go` | `TestRawDataV3Suite` | Inspect every Parquet column object, verify manifest identities and check scalar, vector, StructArray and TEXT values after reload. The scalar case tests three key modes on one object. `TestParquetTextLOB` also checks the external Vortex files. |
| `raw_data_v3_vortex_test.go` | `TestRawDataV3VortexSuite` | Verify Vortex column groups and external TEXT LOBs with correct, missing and wrong keys. Repeat the scalar, vector, StructArray, NULL/default/empty and TEXT queries after reload, including exact vector search. |
| `raw_data_v3_consumer_test.go` | `TestRawDataV3ConsumerSuite` | Uses encrypted V3 manifests as real HNSW build inputs, physical index files, loaded build identity, and query/search results. |
| `scalar_index_v2_test.go` | `TestScalarIndexV2Campaign` | STL_SORT, Trie, BITMAP, HYBRID, INVERTED, NGRAM, RTREE and TextMatch artifacts under scalar engine version 2 and legacy IndexData format V2. |
| `scalar_index_v3_test.go` | `TestScalarIndexV3Campaign` | The same scalar families under scalar engine version 3 and packed index artifact format V3, including object checks and query results after reload. |
| `scalar_index_fmindex_v3_test.go` | `TestScalarIndexFMINDEXCampaign` | FMINDEX under scalar engine version 5 and packed artifact format V3. Its cost-ratio setting makes the small fixture's LIKE query use FMINDEX. |
| `vector_index_test.go` | `TestVectorIndexV2Suite` | HNSW index artifacts produced from Storage V2 raw data, using vector engine version 8 and IndexData format V2. Verify all index objects, actual loaded index identities and the deterministic search result. |

Segment Storage Version, index engine version and index artifact format are separate choices. The scalar-index suites currently all use Storage V2 source segments, including the packed V3 and FMINDEX suites. The V2/V3 raw-data campaigns keep physical indexes absent; the V3 consumer case builds physical HNSW indexes from encrypted V3 source. `vector_index_test.go` covers physical HNSW from V2 source. The Key Propagation scenarios below additionally isolate task registration and exercise unavailable writer keys.

## Woodpecker at rest

The test reads persisted entries from every segment of the single-shard collection's physical log through the Woodpecker disk codec. It checks the envelope and key identity, decodes each body independently, and verifies the deleted keys and both effects of Upsert. A manual flush record for the collection bounds the scan. The encrypted and plaintext databases share a cluster. Fault injection selects the encryptor by collection across roles.

## Key propagation

Key propagation tests cover two behaviors: each business path receives the key/context needed for its actual reads and writes, and an encrypted target cannot write when its writer key is unavailable.

Each case uses an isolated target database/EZ. Import shares one read-only source backup and cluster per protocol and source encryption mode. Each target has its own collection, job and fault lifetime. Background-task scenarios replace the DataNode after preparing their inputs, so encrypted requests must register their keys in a fresh process. Fixture observations check both Go key receipt and C++ context registration there. Task IDs and segment/build metadata identify the resulting objects; object inspection and release/load query or search results verify those same outputs.

In `propagation_import`, `-run '^TestKeyPropagationImport$/^protocol3$/^source=true$/^target=true$/^fault=reshard$/^TestBackup$'` selects a single case. Testify applies `-testify.m` to `TestBackup`. Each group starts its cluster and creates its backup only when the first selected method runs.

Import V2 and encrypted-target V3 replace the DataNode between stages. For encrypted targets, the fixture blocks the next stage's key lookup until the new DataNode is ready. V3 with a plaintext target uses one cold DataNode per job because only reshard reads the source and no stage needs a target key.

Failure scenarios inject an empty key at the Go plugin lookup selected by role, EZ, collection and adapter. They compare the storage object set and content hashes while blocked, including unpublished objects. Background requests must be rejected before DataNode dispatch; ordinary flush rejects the key in its StreamingNode writer. Recovery follows each path's existing task policy, as shown below.

### Coverage and expected outcomes

The entry-point tables generate **49 cases**, including successful paths and fault stages. Normal and unavailable-key variants use the same suite for each business path.

| Entry point | Cases | Paths exercised | Writer-key failure expectation |
| --- | ---: | --- | --- |
| `TestKeyPropagationFlush` | 4 | V2/V3 ordinary flush. | No persisted output or completed flush; restoring the key completes the original batch and Flush request. |
| `TestKeyPropagationIndex` | 10 | V2/V3 physical vector and scalar builds; V3 default-value build with no source file for the added field. | No dispatch or changed objects; the same build IDs complete after restoration. |
| `TestKeyPropagationImport` | 18 | Protocol V2 (8) and V3 (10); all four source/target encryption combinations. V3 includes reshard fragments and the separately dispatched final writer. | PreImport, Import and reshard cannot dispatch while blocked. The same tasks complete after restoration. Faults target encrypted outputs. |
| `TestKeyPropagationCompaction` | 8 | V2/V3 Sort and Mix, including each plan's Text Stats. | Failed plan, no output segments or changed objects, and no key registration on the cold DataNode. |
| `TestKeyPropagationSchema` | 5 | V3 column-group append followed by independent Text Stats; full rewrite after dropping a physical field. | Schema-task failures leave storage unchanged. The independent Text Stats task retries and recovers. |
| `TestKeyPropagationJSONStats` | 2 | V2 independent JSON Stats, SHARED key-index slices, synchronous reload and exact query results. | No dispatch or changed objects; the same Stats tasks complete after restoration. |
| `TestKeyPropagationAnalyzeAndClustering` | 2 | V3 Analyze reads encrypted input; clustering uses another cold DataNode. | The Analyze-fault case recovers through clustering. The clustering-fault case reports the missing key, leaves storage unchanged and produces no output segments. |

Import protocol version is independent of Segment Storage Version: both protocols use **Storage V2 backup objects and target segments** here. Import V3 additionally checks every Parquet fragment against the exact completed reshard manifest. Its backup PreImport is size-only; reshard establishes the source row count.

### Code map

| File | Responsibility |
| --- | --- |
| [`key_propagation_flush_test.go`](key_propagation_flush_test.go) | Ordinary flush and writer-key recovery. |
| [`propagation_import`](propagation_import/key_propagation_import_test.go) | Shared import backups and target cases, source/target EZ setup, stage metadata and reshard-fragment checks. |
| [`propagation_compaction`](propagation_compaction/key_propagation_compaction_test.go) | Sort/Mix, schema append/rewrite, independent Text Stats and Analyze-to-clustering flows. |
| [`propagation_index`](propagation_index/key_propagation_index_test.go) | Ordinary index builds and independent JSON Stats. |
| [`propagation_harness.go`](propagation_harness.go) | Fault controls, registration observations, cold-node replacement, storage snapshots and shared task checks. |

The fixture protocol and physical-format inspectors are shared with the other CMEK suites, as described below. External KMS availability and key revocation are outside this suite. Analyze intermediates and JSON shredding BSON values remain outside the supported CMEK object formats.

## Shared scenario code

| File | Responsibility |
| --- | --- |
| `raw_data_suite.go`, `raw_data_suite_test.go` | Shared V2/V3 MiniCluster setup, flushed-segment metadata, loaded fields and absence of physical vector indexes. |
| `raw_data_collection.go`, `raw_data_campaign_test.go` | Shared scalar/vector/StructArray schemas, deterministic data, collection preparation, server-assigned field IDs, flush and exact query/search assertions. Its vector-data helper is also used by the vector-index suite. |
| `scalar_index_fixture_test.go` | Shared scalar-index cluster lifecycle and `runCell` flow: create, insert, flush, build/locate/inspect index objects, release/reload and query. |
| `scalar_index_oracle_test.go` | Scalar-index test inputs, index parameters, query predicates and expected IDs/counts for each family. `assertOracle` compares Milvus query results with those expectations. |
| `fixture_main.go` | Resolves the checkout and fixture paths and prepares a temporary cipher configuration for each test package. |
| `consumer_fixture.go` | Consumer collection schema, data, flush, query and HNSW checks used by propagation cases and the V3 consumer suite. |
| `fixture_keys_test.go` | Independently authenticate fixture EDEKs and derive DEKs for Parquet, Vortex, TEXT LOB and Woodpecker payloads. |

Raw-data format campaigns disable compaction before starting the cluster; propagation scenarios enable the required task explicitly. On master, ordinary flush persists WAL SegmentView data through PackWriter and chooses BulkPackWriterV2 or BulkPackWriterV3 using the Segment Storage Version. Each campaign inspects every object reported by its completed flush, releases/reloads the collection, and verifies the loaded Segment identities. The old QueryNode growing-source writer and its dedicated batch/recovery tests are excluded from this PR.

The raw-data campaigns set `common.storage.enableGrowingSourceFlush=false`. `raw_data_values_test.go` checks NULL, empty strings and arrays, explicit zero, defaults and ordinary values after reload in both storage versions. Both scalar-index campaigns also check ARRAY membership with BITMAP and Timestamptz ranges with STL_SORT.

The V3 scalar scenario uses one nonempty Parquet object for the format's key baseline. An independent Arrow Go reader fully reads its known payload with the correct fixture-derived key, rejects missing decryption configuration and rejects a legal-length wrong key. All three modes use the same bytes and a fresh reader.

The Vortex scalar case sets `local_format=vortex` on one non-primary scalar. Both TEXT cases write empty and short strings plus values one byte below, at and one byte above the default 64 KiB inline threshold. The last two must be external. The tests match LOB file sizes and authenticated row counts to the manifest, then compare every TEXT value by primary key after reload.

QueryView checks use the shared IT-only `MiniClusterSuite.GetQueryViewDistribution`
helper. It reads the collection's persisted Coordinator Views from etcd in one
linearizable prefix read, retains all states for release checks, and selects the
highest Up version per shard/replica for confirmed placements. Preparing is only
intent; `ready_segment_ids` are not persisted. These records expose minimum
Manifest requirements, not a direct sample of a worker's native read revision.

Physical segment IDs and HNSW build identities are checked through existing QN
segment metrics. Serving checks independently compare the persisted Up QueryView
with the StreamingNode's actual QueryPlan, and require its Growing Statistics to
be zero before claiming a sealed-only cold read. Release waits for QN collection
cache ownership and every persisted collection QueryView to disappear before
reloading. The inspected DataCoord Manifest identities must remain exact across
the cold load and queries, and the Up View must require those revisions. Together
these checks establish cold source identity without adding production distribution
reporting or Manifest reads to resource preparation.

For V2 JSON Stats, each new binding fetches fresh loading metadata. The test
checks cold QV Up confirmation, exact inspected Stats BuildID/version/files
remaining unchanged across reload, physical segment presence, and the original
JSON queries with shredding enabled and synchronous warmup.

StorageV3 index publication advances the segment manifest and retires the
Finished catalog row. Index propagation checks join DataCoord's actual task
statistics (including the cold worker and BuildID) with `GetIndexInfos` artifact
identities. The V3 consumer verifies the old manifest bytes and exact raw-data
objects remain unchanged, the same segment lineage advances, and the cold read
uses the new manifest containing the HNSW build.

Collection cipher contexts are shared by `(EZ, collection)` across native
collection shells, including StreamingNode growing/recovery resources and
versioned read bindings. Releasing an older binding must not remove the context
while another shell still needs it. Each new shell refreshes the keyset, as does
QueryNode when a View reuses a collection runtime. The last shell releases the
context.

## Object discovery and encryption checks

| File | Responsibility |
| --- | --- |
| `inspector/storage_v2_binlogs.go` | `LocateRawDataV2` finds every raw-data object through `FieldBinlog/Binlog`. |
| `inspector/storage_v3_manifest.go` | `LocateManifestsV3` selects each segment's exact manifest revision. `ParseRawDataObjectsV3` requires the selected column format and resolves LOBs under the partition's `lobs/<field_id>/_data/` directory. `ParseParquetObjectsV3` retains the Parquet-only, no-LOB checks. Unknown fields and case-only aliases such as `Path` fail inspection. Column file properties accept only file size, footer size and per-column byte counts. OCF metadata and separate stats, delta and index artifacts remain outside the raw object inventory. |
| `inspector/parquet_encryption.go` | `InspectEncryptedParquet` checks encrypted footer metadata, algorithm, EZ and collection identity. `ReadEncryptedParquet` independently reads all row groups. These are physical-format tools shared by V2/V3 where applicable. |
| `inspector/vortex_encryption.go` | `InspectEncryptedVortex` checks the postscript, AES-GCM encryption and key identity. `ReadEncryptedVortex` authenticates metadata and data segments and reads the row count from the root layout. Milvus decodes the values during the cold read. |
| `inspector/locator.go` | `LocateScalarIndex` resolves scalar-index paths from segment/index metadata; `LocateTextLog` resolves TextMatch objects from `TextStatsLogs`. |
| `inspector/scalar_v2.go` | `InspectV2` checks the legacy scalar IndexData envelope's EDEK and EZ identity. |
| `inspector/scalar_v3.go` | `InspectV3` independently validates the packed scalar-index header, footer, directory, entry/slice ranges and encryption metadata. |
| `inspector/vector_index.go` | `LocateVectorIndex` resolves all vector-index objects and build identities; `InspectIndexDataV2` checks descriptor identity/encryption metadata and rejects a complete plaintext index event. |
| `inspector/object_reader.go` | `ObjectReader.Read` fetches object bytes through the cluster's ChunkManager and rejects empty objects. |

V2 follows binlogs to Parquet files. V3 follows manifests to Parquet or Vortex column groups. External TEXT LOBs use Vortex with either column format. The scalar packed index format has its own versioning.

## Cipher fixtures and tool checks

| Files | Responsibility |
| --- | --- |
| `pluginmock/go/main.go`, `pluginmock/cpp/cipher_plugin.cpp` | Go/C++ cipher plugins implementing the same test key derivation and authenticated EDEK protocol. Built into shared libraries consumed by the Milvus processes. |
| `plugin_mode_test.go`, `plugin_mode_race_test.go` | Select the Go fixture library matching the test binary's non-race/race build mode. |
| `fixture_plugins_test.go`, fixture checks in `scalar_index_fixture_test.go` | Check fixture artifact paths, Go plugin ABI and cipher configuration. |
| `raw_data_schema_test.go`, `raw_data_metadata_test.go` | Check field-ID binding and metadata-selection helpers used by the raw-data scenarios. |
| `inspector/*_test.go` | Check the object locators and encryption validators, including incomplete object sets, malformed metadata and independent-reader failure handling. |
| `pluginmock/go/main_test.go`, `pluginmock/cpp/cipher_plugin_test.cpp` | Check the fixture protocol implementations. |

Tool and fixture checks verify the reliability of the IT's supporting code; they are not additional product scenarios. Product acceptance runs through collection, flush/build and release/reload. Internal paths are not inferred from production log messages.

Deterministic binary-key regressions live in the existing unit tests: `internal/core/unittest/CipherPluginContextTest.cpp` checks `GetEncParams` for imported writer contexts, and `internal/storagev2/packed/packed_writer_ffi_test.go` verifies Parquet readback with Arrow Go. Both use 32-byte keys whose first NUL is at byte 0, 16, 24, or 31, including the two truncation lengths that remain valid AES keys.

The Go DataNode fixture starts with an empty EZ-key cache and only uses keys received through registration. Other roles obtain their own deterministic fixture keys. The C++ fixture verifies the supplied keyset for stateless import source reads. Import writers require the actual target collection ID.

`MILVUS_CMEK_FIXTURE_CONTROL` points to a test-owned directory containing optional `fault.json` and per-process observation files. Faults affect the selected key operation and collection. WAL faults use `*` to match any role, while propagation faults select a single role. Source decryption and unrelated adapters remain available. Observation files contain role, process/node identity, EZ, collection and operation, never key bytes. The control and observations live entirely in the fixture plugins.

To run both V3 raw-data suites, use `-run '^TestRawDataV3(Vortex)?Suite$'`. To run just the two TEXT cases, use `-run '^TestRawDataV3(Vortex)?Suite$/TextLOB$'`.
