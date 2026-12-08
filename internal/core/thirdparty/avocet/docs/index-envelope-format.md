# Index metadata envelope, version 1

Independent backends can write the existing `index_directory` entry as a common
header followed immediately by backend-owned metadata. Dictionary, postings and
optional positions retain their existing component entries. There is no new host
entry type, path, manifest field or publication step.

The public codec is `avocet/extension/index_header.h`. `EncodeIndexHeader` returns
owned header bytes; the writer appends its backend metadata. `IndexHeaderSize`
requires a 16-byte prefix and bounds the complete header to 849 bytes.
`DecodeIndexHeader` takes exactly those header bytes and returns owned strings.
The backend reads and validates its remaining metadata, key type, descriptors and
payloads, including the host's whole-entry CRCs, before serving queries.

## Wire layout

All integers are unsigned little-endian. The header is 84 bytes plus its ID
strings; no padding or native object representation is stored.

| Offset | Bytes | Field |
| --- | --- | --- |
| 0 | 8 | ASCII `AVOCETMD` |
| 8 | 4 | Envelope version, 1 |
| 12 | 4 | Header length, including strings and CRC |
| 16 | 1 | Loading policy: 0 Pinned, 1 OnDemand |
| 17 | 1 | Positions present: 0 or 1 |
| 18 | 2 | Reserved, zero |
| 20 | 8 | Document count, at most 2^32 |
| 28 | 8 | Dictionary plaintext bytes |
| 36 | 8 | Posting plaintext bytes |
| 44 | 8 | Position plaintext bytes; zero when absent |
| 52 | 8 | Backend metadata bytes following this header |
| 60 | 4 | Dictionary format version |
| 64 | 4 | Posting format version |
| 68 | 4 | Position format version; zero when absent |
| 72 | 2 | Dictionary ID byte length |
| 74 | 2 | Posting ID byte length |
| 76 | 2 | Position ID byte length; zero when absent |
| 78 | 2 | Reserved, zero |
| 80 | variable | Dictionary, posting, then optional position ID bytes |
| end−4 | 4 | CRC-32C of all preceding header bytes |

IDs are opaque nonempty strings of 1..255 bytes. Component versions are positive.
An absent position format has zero length, version and component size; a present
position format can describe a zero-byte component. The declared header length
must exactly equal the fixed fields, strings and CRC. Adding the backend metadata
length must not overflow uint64. CRC-32C uses the same complemented result as host
component CRCs; it protects routing metadata, not the backend metadata or payload.

## Inspection and dispatch

The inspector first reads at most 68 bytes, as for legacy directories. Envelope
magic selects the new parser. It validates the prefix before allocating at most
849 bytes, then reads only the remaining header bytes. Backend metadata may be
large and is not materialized by inspection. Short reads retry; async inspection
uses only async source reads. Encrypted host streams may fetch larger physical
slices than this plaintext prefix. Cancellation drains submitted reads before releasing
their buffers. Successful inspection validates the header CRC, declared directory
length and all component extents, but creates no cache cells.

`InvertedIndexInfo` carries `envelope_version = 1`, loading policy, document count
and all component identities. Unknown component IDs are permitted by the parser;
registered backends decide whether they support the complete combination. No
match or multiple matches fail explicitly, without trying a different codec.
Built-in legacy backends require `envelope_version = 0` and cannot accidentally
accept a new envelope solely because it names their component IDs.

Malformed lengths, counts, position presence or CRCs produce `DataFormatBroken`.
Unknown envelope versions or reserved policy/flag values produce `Unsupported`.
Invalid encoder inputs are implementation errors (`UnexpectedError`). Source I/O
and cancellation errors retain their original typed codes.

## Compatibility and remaining work

Existing built-in writers and all legacy file bytes remain unchanged. New readers
support both legacy directories and this envelope. Older readers cannot read the
new envelope; hosts must gate new-format publication with their existing upgrade
policy. This change does not turn on new Milvus writes or change its scalar version.

A private backend must still implement its own reader/writer and validate its key
semantics. The tiny int16 fixture combines a raw dictionary or shared FST with
raw singleton postings or the [shared posting component](posting-component-api.md).
It verifies whole-component CRCs on open and binds every combination to the shared
numeric executor, typed query dispatch and request scratch budget. Sync/async
open, escaped View lifetime, result modes, range comparisons, cancellation and
budget failure are checked through the public facade.

This exercises metadata/registration/read/query composition, not a production
backend or the generic Builder path. Production component contracts and envelope
adapters remain necessary; these fixtures do not enable new Milvus file writes.
