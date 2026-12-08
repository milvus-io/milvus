# Shared storage extension

`avocet/extension/read_plan.h` and `avocet/extension/cached_storage.h` expose the
existing read planner, cache backing and pin owner for backend composition. Public
aliases preserve the existing type identities and implementations; private headers
forward to them. There is no new wrapper, virtual dispatch or duplicated cache.
This is the current common-cache implementation, not a requirement that every
backend use that cache implementation.

## Ranges and ownership

`EntryRange {entry, offset, length}` addresses a range within one EntrySource;
`entry` is its zero-based position in the CachedStorage constructor's array.
Offsets are relative to the component entry, not its underlying stream. This is
distinct from the two-field `ByteRange` used within posting/dictionary components.
EntrySource owns the host stream and supplies its plaintext offset/length/CRC.

ReadPlan validates ranges, omits validated empty requests, merges overlapping or
adjacent byte ranges, and derives merged EntrySliceRange intervals. It copies its
plan and retains no input spans. Memory scales with request count rather than
entry size/slice count. Covers authorizes requested bytes only, never surrounding
bytes merely because their slices were selected. Slice intervals must be expanded
only under a pin budget.

CachedStorage creates backing and cache metadata without reading source bytes.
The host must configure common Manager beforehand. It selects Memory or LocalFile
backing. Memory requires an empty directory; LocalFile requires an existing
absolute directory. The slice size must be a positive page-size multiple. Each
CachedEntry independently marks its cells evictable. Resident callers
can prepare all entries and retain the lease, while lazy callers prepare only
planned ranges. These are uses of the same implementation, not two file formats.

Prepare returns a ReadLease owning the backing and cache pins. Bytes returns a
zero-copy borrowed span and checks exact request authorization. Keep that lease
alive through decoding and any suspended operation using the span. Moving a lease
transfers ownership without invalidating its spans; moved-from access is rejected.
Destroying CachedStorage does not invalidate an outstanding lease. A span alone
must never escape its last lease. LoadGeneration identifies loads of a particular
range on the same backing; it is not a source version or cross-index identity.

## Preparation and budgets

Prepare/PrepareAsync charge the union of requested cache slices, rounded to backing
pages, against max_pin_bytes before expanding slice IDs or doing I/O. This limit
excludes separately accounted cache metadata, source storage and temporary I/O
buffers. SliceWindow/SlicePinBytes support planning without I/O or allocation.
PrepareIndependent returns separately releasable leases per request, while charging
and preparing the union once; the caller's memory resource must outlive its vector.
TryPrepare misses start no I/O and retain no pins. Ready failures and invalid
requests are errors, not misses. Evict only attempts unpinned evictable cells.

Async methods borrow the storage owner, request span and OpContext until task
completion. Cancellation drains issued loads before releasing their destinations.
A synchronous Prepare must not block an executor needed by source reads or local
writes. EntrySource requires explicit ReadAtAsync support; the LocalFileIO scheduler
contract remains in components.h. Individual partial loads cannot validate a whole
entry CRC; PrepareAll/PrepareAllAsync verify complete checksums, including hits.

Existing error behavior is unchanged: invalid entry extents/checksums report
DataFormatBroken, exceeded pin limits report InsufficientResource, unauthorized
lease access reports UnexpectedError, and cancellation reports FollyCancel. Typed
source and backing errors retain their category. Ordinary C++ allocation failures
can still escape as bad_alloc; publishing these headers does not add translation.

## Verification and limits

A public-header-only consumer links base Avocet and exercises Memory/LocalFile,
synchronous/asynchronous preparation, cold TryPrepare, budget rejection before
reads, exact authorization, pin-protected eviction, reload generations, moved-from
rejection and reads after storage destruction. It also covers non-evictable full
preparation, CRC/source errors and pre-cancellation. Existing cache tests cover
in-flight cancellation, admission, independent leases and reclamation failures.
The query algorithms and their dictionary/posting composition remain separate work;
this contract alone does not expose the complete L3 query implementation.
