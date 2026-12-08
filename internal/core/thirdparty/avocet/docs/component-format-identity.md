# Component format identities

`InvertedIndexInfo` owns a string ID and a positive version for each dictionary
and posting format. `position_format` is present exactly when the index supports
positions, even when that component is empty. IDs identify wire contracts, not
backend names. The shared loading policy remains a separate field.

For legacy files, the inspector maps directory headers to the identities below.
It reads at most 68 plaintext bytes, validates the same extents, and reads
no dictionary/posting/position payload. Writers and existing file bytes are
unchanged. The dictionary version is the existing directory version; it includes
the descriptor layout required to interpret posting references.

| Dictionary ID | Legacy directory kind | Versions |
| --- | --- | --- |
| `avocet.numeric.sorted` | kind 1 / SortedResident | 1–4 |
| `avocet.numeric.inline` | kind 3 / InlineResident | 1 |
| `avocet.numeric.blocktree` | BlockTree | 1, 3 (3 requires a narrow numeric key) |
| `avocet.bytes.sorted` | kind 1 / SortedResident | 1–8 |
| `avocet.bytes.inline` | kind 3 / InlineResident | 1–2 |
| `avocet.bytes.blocktree` | BlockTree | 1–2 |
| `avocet.bytes.fst` | Fst | 1–2 |

For byte dictionaries, even versions have positions; odd versions do not.
Numeric dictionaries have no positions. The existing key tag and comparison
version are still validated by the inspector/readers; format IDs do not override
the stored key type. Backend `Supports` chooses a candidate; `Open` must validate
all metadata and payload constraints before serving queries.

All legacy unpositioned dictionaries use `avocet.postings`, version 1. Positioned
dictionaries use `avocet.postings.positions`, version 1, and `avocet.positions`,
version 1. These are complete list/group reader contracts, including supported
inline references and per-block/group tags, not individual compression kinds.
Their definitions remain in [posting](posting-block-codec.md) and
[position](position-block-codec.md) codec documentation. A future incompatible
list or descriptor interpretation requires a different ID or version.

Built-in backends require a supported dictionary/mode, exact posting ID/version,
and compatible optional position ID/version. Unknown components are not accepted
merely because the loading mode matches. Custom backends can inspect the same
owned values without private headers. Multiple backends accepting the same
combination remain an error; registration order is not a priority mechanism.

New independent backends can use the [version-1 envelope](index-envelope-format.md)
through the public `extension/index_header.h` codec. `envelope_version` is zero
for legacy directories and one for the new header. Built-in legacy readers reject
the new envelope, even when it names a familiar component: they have no envelope
adapter yet. Existing built-in writers continue producing unchanged legacy bytes.
Public component construction contracts remain necessary to assemble existing
codecs independently; the metadata codec alone does not provide those contracts.
No runtime build parameter may substitute for persisted format information.
