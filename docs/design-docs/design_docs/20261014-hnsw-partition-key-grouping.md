# MEP: Configurable HNSW partition-key grouping

- **Created:** 2026-10-14
- **Author(s):** @AhmaddAbbass
- **Status:** Draft
- **Component:** Index
- **Related Issues:** #53869, zilliztech/knowhere#1854

## Summary

Expose the optional HNSW build parameter `partition_key_isolation_min_rows` for collections with `partitionkey.isolation` enabled. It controls which original partition-key groups remain separate when Knowhere builds HNSW sub-indexes within a segment. Omitting the parameter preserves the existing grouping policy.

## Motivation

Partition-key isolation does not currently guarantee one HNSW per value. Knowhere sorts groups by size and combines them until a bucket reaches 128 rows. For example, groups of 50, 70, and 300 rows can become a single graph. Users need a way to preserve sufficiently large groups, including every non-empty group when the threshold is 1. Documentation must distinguish graph grouping from filtering of returned IDs.

## Public Interfaces

`partition_key_isolation_min_rows` is an optional integer HNSW index-build parameter in the range `[1, 2147483647]`. It requires `partitionkey.isolation=true` and enabled materialized-view indexing. It applies to ordinary HNSW on the dense floating-point and binary vector fields supported by the existing isolation build path. HNSW-SQ, HNSW-PQ, HNSW-PRQ, sparse, Int8, and vector-array fields are excluded.

For an explicitly supplied threshold N:

- Each original group with at least N rows receives its own HNSW.
- Smaller groups can share a graph. An undersized tail can join a bucket made from other small groups, but never an original group preserved by the threshold.
- N=1 preserves every non-empty partition-key group within each indexed segment.

At N=128, `50,70,300` becomes `[50+70],[300]`; `60,70,80,300` becomes `[60+70+80],[300]`. The threshold is not a minimum size guarantee: `127,128` remains `[127],[128]`.

## Design Details

Knowhere owns the grouping algorithm and optional train-time config. Milvus validates the threshold after resolving and merging index-build parameters, both in Proxy create-index and RootCoord bound-field index preparation. An explicit user threshold takes precedence over server defaults, including auto-index overrides that resolve to ordinary HNSW. Invalid request options use ParameterInvalid. Invalid server defaults, malformed stored properties and unavailable server capabilities remain system errors, including across status serialization.

Existing index-parameter metadata and build requests carry the value unchanged. DataCoord's build-stage config merge preserves an explicit user value. DataNode excludes the option from field type parameters so stored field metadata cannot activate or override the validated index-level threshold. Both native build adapters copy index parameters into the JSON consumed by Knowhere. No protobuf or index-file format changes are needed.

Knowhere declares and validates the option in `FaissHnswFlatConfig`; other Knowhere configurations retain their existing behavior of ignoring undeclared keys. Milvus explicitly validates this user-facing option and checks that the selected engine registers it, reporting NotImplemented for an engine that cannot implement the policy. This change updates the Knowhere dependency from `70727231` to `69e09203` (full revision `69e0920353d6612c1dd3f6264ce876aea5b4f2dc`), which contains the merged [Knowhere PR #1885](https://github.com/zilliztech/knowhere/pull/1885).

The threshold is part of the existing index metadata serialized in the CreateIndex WAL message body. It follows the existing CChannel broadcast and replicated index-metadata path; no local metadata write or new message type is introduced. Index-building nodes in both clusters must use a supporting engine. Full cross-cluster validation remains part of integration testing.

## Compatibility, Deprecation, and Migration Plan

No default is added. Existing definitions without the parameter retain their grouping behavior. Existing indexes can still be loaded, and this change does not alter partition routing, segment boundaries, filtering, or search parameters. Rebuild an index to apply a changed threshold. Upgrade all index-building nodes to the supporting Knowhere engine before using the option.

Lower thresholds can create more graphs and increase graph allocation and build overhead. This proposal makes no latency or recall improvement claim without measurement. Quantized grouping and quantizer training thresholds remain unchanged.

## Test Plan

- Knowhere: actual serialized graph layouts, threshold boundaries, all-small/all-large and single-group inputs, permutations, no lost/duplicate IDs, legacy defaults, invalid config, and filtered search before/after serialization.
- Milvus package tests: accepted field types and integer bounds; rejected index/field types, disabled isolation, malformed stored metadata and unavailable materialized views; omitted parameter and user-over-server precedence through build-stage merges.
- Milvus native/DDL tests: config validation accepts supported engines and rejects unsupported ones; Proxy retains the threshold in index metadata; RootCoord rejects the option on sparse bound indexes; DataNode retains validated index parameters while ignoring the option in field type parameters; the native build adapter retains the threshold and isolation flag.
- Run targeted Go tests with `-tags dynamic,test -gcflags="all=-N -l" -count=1` and the native C++ tests with the pinned Knowhere revision. Full integration testing is required before merging the Milvus feature.

## Rejected Alternatives

A boolean cannot express the requested grouping tradeoff. Changing the default would alter existing builds. Forwarding the option to SQ/PQ/PRQ would extend scope beyond Knowhere's ordinary-HNSW implementation, and PQ/PRQ have quantizer training constraints. Attaching a small tail to a preserved large group would violate the preservation guarantee.

## References

- [Milvus issue #53869](https://github.com/milvus-io/milvus/issues/53869)
- [Knowhere issue #1854](https://github.com/zilliztech/knowhere/issues/1854)
- [Partition-key documentation](https://github.com/milvus-io/milvus-docs/blob/v3.0.x/site/en/userGuide/search-query-get/use-partition-key.md)
