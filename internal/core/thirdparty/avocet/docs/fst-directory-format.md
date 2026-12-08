# Resident FST directory

This opt-in byte dictionary uses `DictionaryKind::Fst = 6`. Numeric dictionaries and the default Resident BlockTree writer are unchanged.
The built-in backend accepts the string build option
`avocet_resident_dictionary=fst` for Resident Bytes/Utf8 input. An explicit
string overrides `BuildSpec::resident_byte_dictionary`; without it, the typed
`ResidentByteDictionary::Fst` selection continues to work. Other modes/types reject that selection. A small
dictionary can still become `InlineResident`; set
`max_inline_dictionary_bytes = 0` to force FST for comparisons, including empty
indexes. Reopening follows actual directory kind, with no load-time selector.

All fixed-width fields are unsigned little-endian:

| Offset | Bytes | Meaning |
| --- | --- | --- |
| 0 | 8 | Existing `AVOCETIX` magic |
| 8 | 4 | Version 1 without positions, version 2 with positions |
| 12 | 1 | Dictionary kind 6 |
| 13 | 1 | Bytes or Utf8 key tag; version 2 requires Utf8 |
| 14 | 2 | Existing comparison version 1 |
| 16 | 8 | Document count, at most 2^32 |
| 24 | 8 | Distinct term count |
| 32 | 8 | Complete dictionary-component byte length |
| 40 | 8 | Posting-component byte length |
| 48 | 8 | Metadata prefix byte length inside dictionary component |
| 56 | 8 | Position-component byte length; version 2 only |

The directory has exactly 56 or 64 bytes, without a variable tail. The dictionary
component contains the [metadata records and FST](fst-map-component.md), in that
order. FST outputs are offsets within the metadata prefix. Outer entry integrity
covers the entire component, including metadata; the FST format also carries its
own checksum. Posting and position components use existing codecs and offsets.

Bounded inspection recognizes this kind as Resident and checks actual component
extents before opening. Opening validates the directory, pins complete components
through existing Memory/LocalFile backing, validates FST structure and every
metadata record/key, and then permits queries. Open scratch is admitted through
the existing loading budget and `max_open_scratch_bytes`; complete component
pages remain subject to `max_resident_bytes`. Query views retain leases after
the engine owner is released. Query traversal requires no source reads.

The byte-input key-size limit remains in effect. FST does not split its dictionary
into sorted L2 blocks; `max_byte_block_bytes` does not cap total FST size. Neither
this choice nor file-backed input spilling establishes a global peak build-memory
limit. The FST writer currently retains a term/output array and final bytes.

Exact lookup uses FST and independent metadata records, then shares the existing
posting descriptor resolution and query paths with BlockTree. Range lookup seeks
its lower bound. Fuzzy/pattern queries use the existing generic predicates;
FST currently has no automaton-intersection cursor or rejected-prefix skipping.
Performance comparison must distinguish exact lookup from these traversal paths.

## Compatibility

| Writer/file | New reader | Reader predating FST kind |
| --- | --- | --- |
| Default Resident BlockTree | Existing path | Existing path |
| Existing inline kinds | Existing path | Existing path |
| Requested FST, selected inline | Existing inline Resident path | Existing inline Resident path |
| Actual FST kind 6 | Resident FST path | Unsupported before payload decoding |
| Unknown version/type/comparison tag | Unsupported | Unsupported |
| Known format with corrupt extents/metadata | DataFormatBroken | Kind unsupported |

No automatic rewrite, fallback or migration is introduced. The scalar-version
gate and Milvus build-parameter parsing belong to the host adapter; the native
engine does not interpret Milvus scalar versions. Milvus parameter wiring and
performance measurements are subsequent steps.
