# BlockTree dictionary component v1

This body codec implements the Resident dictionary entry for the new engine
footer layout. Public Engine serialization and Milvus loading still use the
legacy directory until the component migration is wired through those callers.

The entry contains three contiguous sections:

```
[BlockTree blocks][compact terms index][uint64 little-endian index byte length]
```

The footer's dictionary encoding version is 1. Blocks retain their existing
encoding; the compact terms index retains its internal version and validates both
supported index versions. Every block reference is relative to the beginning of
this dictionary entry. Moving an entry within a host file changes no references.
There is no separate root offset: the terms index's empty-prefix value identifies
the root. The eight-byte trailer locates the index without moving or expanding it.
Both sections are nonempty, including for an empty logical dictionary.

`WriteBlockTreeComponent` takes trusted builder encodings and writes them at the
host output's current position. It does not seek, tell, close, calculate the host
CRC or publish an entry. It reuses the bounded 64 KiB writer, retries short writes
and checks cancellation. It does not assemble a concatenated copy. The checked
size helper supplies the full dictionary length for the engine footer. If a
write fails, the host discards partial output; the same input buffers can be
written again into fresh output.

`OpenBlockTreeComponent` first validates the metadata-only footer and exact
component length, then checks the trailer and splits the borrowed component.
It reuses the compact terms-index validator and existing dictionary view to
validate all blocks, floors, child references, ordering and term counts. The
declared position length must fit at least one document-position header per term,
preserving the legacy directory constraint. Numeric
keys in this independent footer/body format must have eight encoded bytes and
belong to the declared logical type. The production directory-based writer's
v3 narrow numeric keys are not this component format and must not be placed
under its v1 footer.
UTF-8 validation checks complete keys, even when a code point crosses a block
prefix/suffix boundary. Bytes keys have no text constraint.

The returned view retains only immutable component spans and scalar metadata.
The component must outlive the view and its queries. Footer bytes, opening context
and opening scratch are not retained; the transient validation frontier and UTF-8
buffer are released before return. Query cursors retain their existing independent
lifetime and scratch contracts. Resident loading already pins the whole component,
so trailer access does not require an additional remote read.

Malformed body lengths, topology, key domains or footer/body term disagreement
raise `DataFormatBroken`. A valid footer selecting another format raises
`Unsupported`. A null scratch or empty internal builder encoding is
`UnexpectedError`; encoded size overflow is `InsufficientResource`. Cancellation,
stream failures and resource failures retain their original exception categories.
No failure is converted to an empty dictionary or legacy-format fallback.

This validates dictionary structure, not a complete persisted index. The host
must verify CRCs, entry inventory and actual posting/position lengths; posting and
position contents require their existing validation. Mutations that remain a
structurally valid encoding need the host CRC to detect them.

`tests/engine/block_tree_component_test.cpp` covers independent exact/range results,
empty/binary/numeric/UTF-8 inputs, split code points, multi-level construction,
host placement, byte layout, bounded and short writes, malformed/truncated
components, mapped/unaligned input, failed writes, cancellation, scratch failure,
refund and retry. Existing BlockTree module tests continue to cover detailed
block/index encodings and topology corruption.
