# Borrowed sealed index data

`borrowed-index-data.patch` applies to the pinned Knowhere revision
`70727231ce2079a5bbee4db3406331b645277a25`, including its vendored Faiss.
The parent CMake file applies it once and verifies an already-patched tree.
An incompatible revision or partial patch fails configuration.

The explicit `LoadOptions::borrow_index_data` option keeps supported ordinary
FLAT, Faiss HNSW and IVF_FLAT/SQ8/PQ search arrays in caller-owned serialized
memory. The caller must keep that memory immutable and alive through native
index and iterator destruction. No DAX-specific allocator enters Knowhere.
Normal buffer deserialization and file mmap retain their existing behavior.

Milvus exercises this contract in `DaxVectorIndexTest.cpp`, including direct
pointer checks, read-only query backing, failed loads and ownership. The
[design](../../../../../docs/design-docs/design_docs/20261215-dax-backed-mmap-implementation.md#knowhere-adapter)
describes the supported scope and regression coverage.

Submit this dependency change to Knowhere before upstreaming the Milvus feature.
Once the change is merged, advance the Knowhere pin and remove this patch and
its CMake application block. Rebuild Knowhere and Milvus together; the added
load option changes their C++ interface.
