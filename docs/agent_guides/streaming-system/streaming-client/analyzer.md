# Analyzer execution

## Entry and routing

Proxy calls `streaming.WAL().AnalyzerClient().RunAnalyzer`. WALAccesser exposes
an analyzer domain interface implemented directly by the existing HandlerClient's
`RunAnalyzer` method. No analyzer-specific client wrapper, discovery, connection
pool or shutdown lifecycle is added.
Proxy assembles and forwards requests directly, without a scheduler task or TSO
allocation. QueryCoord, QueryNode and ManagerClient are not involved in this call
path. Analyzer calls do not use the DQL task queue or its concurrency limit.

The unpublished request uses two independent oneofs: `source` selects the
analyzer, and `operation` selects `TokenizeOptions`, `PhraseMatchOptions` or
`HighlightOptions`.
`placeholder` is shared input. Tokenization options carry `with_detail` and
`with_hash`; phrase options carry `query_text`. Responses have a matching
`result` oneof (`TokenizeResult`, `PhraseMatchResult` or `HighlightResult`) and
a common business Status. An absent operation is rejected; there is no legacy-field fallback.

Public `ComputePhraseMatchSlop` adapts to this same RunAnalyzer RPC with inline
parameters. It needs no Coordinator, QueryNode, collection or load state. The
StreamingNode tokenizes the query once per normalized analyzer name and processes
data in batches of at most 32 rows and 64 KiB of input. An individually larger
text is processed alone; this batching introduces no new input limit. Analyzer
groups are processed sequentially and results retain the original row order, so
only one group's query tokens and the current data batch are retained. Input and
output arrays still scale with the request, and a single text's token expansion
is not capped by the batch budget. Using detailed native positions, execution
computes the smallest range covering aligned occurrences of all query
terms. The position calculation matches the legacy Tantivy implementation,
including repeated terms and stop-word position gaps. A missing term yields
`is_match=false, slop=-1`; empty query or empty batch yields an empty result.
Analyzer construction and resource loading failures return a business
Status. Sudachi limits each chunk to 32,768 Unicode scalar values and
49,149 UTF-8 bytes. Kiwi and Lindera use 65,530 UTF-8 bytes. Only over-limit
inputs need packing. Keep separators (`。`, `、`, `！`, `？` and Unicode whitespace)
and group consecutive units up to the limit. Hard-cut only an oversized
unit at a UTF-8 boundary. Lindera runs its configured sentence split before
packing. Sudachi retries length errors with a smaller budget. The caller
sees one token stream with original offsets and no artificial position gaps.

`function.analyzer.on_error` in `milvus.yaml` controls Lindera, Sudachi and
Kiwi across the process. The default `panic` can abort the process if an
error reaches the native C boundary. With `empty`, runtime tokenization
errors and unwinding Rust panics are logged and discard all tokens from
the current value, including earlier chunks. Other array elements remain
independent. Existing analyzers pick up a valid refresh on the next input.
Invalid refreshes leave the active policy unchanged. Client tokenizer
parameters cannot override it. The gRPC tokenizer keeps its own
`default_tokens` RPC fallback.
No new native ABI is needed.

All operations share native tokenization and the same analyzer resource leases.
Inline resources live until the tokenizer and token streams are destroyed;
returned token strings and positions are Go-owned, so slop computation retains
no native pointer. Field operations hold the existing WAL lifetime and runner
pin through all batches and slop calculations. Each query/data pair uses the same
named field analyzer, even if the collection schema changes during the request.
The old QueryCoord/QueryNode ComputePhraseMatchSlop RPCs remain implemented, but
Proxy no longer calls them.

The request selects one of two sources:

- Inline `analyzer_params`: call the existing handler service without a target
  server ID; the existing picker round-robins its ready SN connections. There is
  no collection or WAL requirement on the selected server.
- Collection field: Proxy resolves collection ID, field ID
  and vchannels. Choose any collection vchannel and use its PChannel
  assignment to call the current WAL owner, carrying the assignment term.

Field analyzer access requires neither load configuration, replicas or loaded
Segments. Query resource-group scope does not restrict this WAL/schema operation.
CreateCollection registers a WAL function-runner key, WAL recovery rebuilds it,
AlterCollection updates it, and DropCollection/WAL teardown releases it.
ReleaseCollection releases query resources, not this WAL key.
Resource preparation preserves tracing values without inheriting one RPC's
cancellation or deadline: cancelling one wait does not fail other waiters.
The last departing waiter cancels the shared task and its local retries. The
existing per-file download limit remains; Fetch adds no separate timeout.
Runtime consumers use the IDs already bound in their collection schema. Ready
ID entries are reused while referenced or within their idle lease; default and local-file analyzers skip
remote I/O. Unbound inline inputs fetch their referenced names in a batch,
then share loading under the returned IDs. Failed downloads never publish a
ready entry. Native code retains parameter and filename validation.

## Execution and lifetime

Inline execution constructs a temporary analyzer and destroys it and each token
stream on exit. Field execution validates assignment ownership and holds the
WAL's Working lifetime. FunctionRunnerManager resolves collection ID +
WAL-vchannel key + field ID using that key's current schema. Public standalone
analyzer requests use the current WAL schema. Internal
rendering supplies optional `read_schema_version`, including zero, to select the
search schema. The WAL adaptor resolves that exact version and allocates a
request-scoped function-runner key, released after the operation. Managed
BM25/MinHash analyzers are pinned
through the entire operation; ordinary analyzer-enabled fields use one copied
field schema and temporary analyzer for the operation. GC before pin returns a
transient error; after pin it waits for execution. WAL shutdown waits for admitted field analyzer calls through
the existing WAL lifetime. Inline analyzers own their resources, and the existing
gRPC graceful shutdown waits for their requests to finish; the handler service
needs no additional shutdown lifecycle. Cancellation is checked before native
execution; it does not forcibly interrupt a native tokenization call already in
progress.

## Errors and retries

`StreamingNodeHandlerService.RunAnalyzer` separates two error domains:

- Streaming failures (discovery, assignment ownership, WAL shutdown and transport)
  use native gRPC errors and the existing streaming interceptors. HandlerClient
  reuses `createHandlerAfterStreamingNodeReady` for assignment discovery, error
  reporting and backoff until the caller context ends. Field attempts copy the
  request with the latest assignment. Inline attempts have no PChannel and use
  the ready-connection picker. Unsupported RPCs return Unimplemented immediately. Transport message-size
  failures also return immediately with their original ResourceExhausted status;
  transient resource pressure and streaming rate-limit errors retain retries.
- Errors returned by the analyzer (file-resource preparation, parameters,
  schema admission, runner availability and execution) use Milvus Status in
  the response. A tokenizer that returns an empty stream reports success.
  HandlerClient forwards these responses without retrying or converting them to
  streaming errors. Proxy preserves the Status, including its original code and
  retriability.

Proxy resolves metadata once and forwards the result; it does not refresh
metadata or retry analyzer responses. RunAnalyzer uses the same gRPC service
configuration and streaming recovery helper as the other handler operations.
There is no analyzer-specific retry loop or method configuration.
RunAnalyzer and ValidateAnalyzer propagate the caller's context through discovery,
RPCs and readiness retries, without adding an analyzer-specific timeout. The caller
controls cancellation and the total deadline; without a caller deadline, readiness
retries have no additional time limit. Cancellation does not interrupt native
execution already in progress.
HandlerClient does not interpret business Status or retry business failures.

Collection identity is pinned before execution: Proxy resolves field/channel
metadata by the original collection ID, and all streaming recovery attempts retain
that ID. A same-name drop/recreate cannot redirect a request to the new collection.
Internal highlighting resolves the exact search schema; an unavailable version
fails rather than falling back to the latest write schema.

## Compatibility

Existing public SDK and legacy internal RPC signatures remain available. The new
Proxy path needs the new SN RPC; an older SN returns Unimplemented without a QN
fallback, so upgrade SNs before enabling these callers. Token ordering,
details/hash and analyzer-name normalization retain existing behavior. Field
requests additionally work before load and after release.

## Configuration validation and file resources

RootCoord validates analyzer configuration through
`streaming.WAL().AnalyzerClient().ValidateAnalyzer`, implemented by HandlerClient
and `StreamingNodeHandlerService.ValidateAnalyzer`. The ready-connection picker
selects any StreamingNode; validation requires no collection, WAL assignment,
QueryView, replica, or loaded QueryNode. The legacy Coordinator `ValidateAnalyzer`
RPC remains as a forwarding entry for existing callers. There is no
`StreamingNodeManagerService.ValidateRuntime` RPC or ManagerClient validation API.

Schema persistence binds analyzer resources through
`CollectionSchema.file_resource_ids`. Runtime loading uses those IDs, never the
current meaning of a resource name. The internal `FetchFileResources` RPC returns
a batch of requested `FileResourceInfo` records by IDs or names; it replaces this PR's full-inventory snapshot RPC.
Metadata is cloned under Coord's metadata lock. Fetching a deleted ID reports a
system error and cannot silently select a replacement with the same name.

Only BM25 functions support `multi_analyzer_params`. A top-level `VARCHAR` or
`TEXT` field can declare this parameter even if no BM25 function uses it.
Even if the value is empty, the same field cannot enable text match or serve
as a MinHash input, including for character shingles. RootCoord checks these
rules when creating a collection, adding a field, setting
`multi_analyzer_params`, or adding a function that reads the field.

When schema DDL recalculates analyzer bindings, RootCoord forwards all effective
analyzer definitions to StreamingNode.
An enabled field can run its scalar analyzer directly. Named analyzers become active
when a BM25 function selects the field. At that point their paths are resolved and
checked against the current file policy.
RootCoord marks unchanged definitions from the stored schema and supplies their
existing resource bindings. StreamingNode pins these resources by ID. For new or
changed definitions, it extracts and deduplicates remote names and fetches them
in one RPC. Only IDs actually used during native construction are persisted.
Inline RunAnalyzer and runtime schemas without IDs use
the same path. Responses carry complete metadata including IDs, so downloading
requires no additional ID Fetch. Each call performs its own name query; a delayed
negative query cannot reject a later request after Add. There is no Resolve RPC.

`FetchFileResourcesRequest` supplies either `resource_ids` or `resource_names`.
Coord reads the requested batch under one metadata lock and clones the results
in request order. A failed batch has a business Status and no partial list.
This is a selected-resource query, not an inventory snapshot.

`fileresource.Acquire` delegates to the process-wide `AnalyzerResourceManager`,
which owns metadata access, per-ID download flights, resource references and idle
eviction. It pins ready ID entries and batches only the remaining ID
misses. Unbound name requests always fetch their current bindings. Metadata RPCs
and their retry loops belong to each requesting caller; they are not shared.
Thus overlapping requests [A,B] and [B,C] may query B metadata twice, but a
failure/cancellation of the first metadata request does not affect the second.

After metadata fetch, resources load concurrently through per-ID
`syncutil.FlightGroup` tasks. These flights share file download and readiness
publication, not the preceding batch RPC. Each caller waits with its own context;
only the last departing waiter cancels that ID's worker. A request that fails on
one resource releases its other waits without canceling another consumer's
shared download. A replacement caller can start work while an abandoned worker
unwinds; worker references prevent premature file cleanup. Download retries reuse
fetched metadata and stop on terminal storage errors or final-waiter cancellation.
The RPC batch/whole ID set is never a singleflight key.

There is no inventory version, generation or separate application flight.
Default/local-file configs do not fetch metadata. Established schemas use their
bound IDs and cannot substitute the current meaning of a same-name resource.
Metadata retries use the existing backoff and caller context. Permanent Status,
known terminal storage/input errors and Unimplemented end retry; native
construction and execution are not retried by this loading loop.

`Resources` holds references for the native consumer. Downloads use the isolated
`analyzer-demand/<resource_id>/<filename>` namespace, and the exact name-to-ID
mapping is passed as native extra info together with that namespace. The native
global resource table is not changed. A runner owns its references until it is
destroyed; temporary analyzers and validation release theirs after native work.
When the final consumer releases its reference, the manager records `lastActive`.
Successfully loaded files and metadata remain cached for
`common.fileResource.cacheTtl` (default `15m`, duration string,
configured at startup; `0s` disables idle retention). The manager schedules
eviction even if no further requests arrive. A worker still using the directory
delays removal, but does not restart the idle lease. Acquiring a cached resource
cancels its expiration; the next final release starts a new lease. Acquisitions
also check expiry, and stale timer callbacks cannot delete a new lease or entry.
This is an idle duration, not a periodic 15-minute scan.

Inline execution and validation can therefore reuse files across sequential
calls without retaining their temporary native analyzers. Name queries still
fetch current bindings from Coord: cached IDs do not hide name removal or
same-name recreation. Failed/incomplete downloads are removed immediately after
all references and workers leave. Failed native construction releases its
references but may leave a successfully downloaded file cached for the lease.
Server shutdown closes the manager, evicting idle resources and cleaning up
active resources on their final release. Legacy SyncMode/RefMode/CloseMode,
public List behavior and old push distribution are unchanged.

Validation passes the acquired name-to-ID map and registered filename basenames
as explicit native extra info. Only this validation binding classifies a
mismatched remote `file_name` as bad input. Runtime native lookups retain system
error semantics. Validation returns the deduplicated IDs actually used by the
analyzer. RootCoord reserves those references under its existing metadata lock
before publishing DDL; a concurrent resource removal must fail reservation
rather than publish a schema with missing resources. No QueryNode inventory
synchronization is needed for this validation.

The validation response carries business Status and, on success, resource IDs.
Resource acquisition and native failures preserve their codes and classification
in Status; actual caller cancellation remains a transport cancellation.
HandlerClient checks Status after its readiness loop. A missing local file maps
from Rust's generic `IoNotFound` to the existing non-retriable `PathNotExist`
code at the C++ validation boundary. Other local I/O errors retain
`FileReadFailed`. Runtime construction and index operations keep their existing
I/O mappings. This resource-loading refactor adds no Rust or C++ changes.

Only runners needing resources with the new loader enabled defer prewarming to
first use. Each RPC joins a per-runner initialization flight that acquires
resources and constructs the native runner. This is runner initialization, not
a second resource-loading phase. Native construction has no cancellation API:
a build already admitted owns its resources until it completes, and a later
caller rejoins that build. Failed/canceled preparation cannot admit a new build.
Runner signatures include the schema resource IDs, so an identical analyzer
configuration with different bindings cannot reuse the old runner.

WAL materialization leases only ready runners inside the inner interceptor
chain. A missing runner returns `PreparationRequiredError` before fields are
changed or segments assigned. The inner chain unwinds to redo, releasing WAL
locks and acknowledging the failed attempt's TimeTick. Redo prepares with the
original caller context, also canceled on WAL shutdown, then retries the inner
chain to recheck schema and transaction state. Idempotency stays outermost:
same-key duplicates wait for the owner's result; distinct executing requests
share initialization with independent cancellation. Segment readiness remains
checked before every inner attempt. Actual mutation/append uses the WAL-owned
context and still survives caller cancellation. Remote Produce uses its existing
stream context; no per-message cancellation protocol is introduced.

New StreamingNodes require a Coordinator supporting Fetch; the new DDL
validation path requires StreamingNodes supporting ValidateAnalyzer. Milvus
upgrades MixCoord before worker nodes. Existing published RPCs remain available;
an unsupported new RPC surfaces as Unimplemented. During a rolling upgrade,
file admission policy and stored-definition handling follow the selected
StreamingNode's version until all StreamingNodes have upgraded.

## Key Packages

- `internal/distributed/streaming/{streaming.go,wal.go}` — public streaming entry.
- `internal/streamingnode/client/handler/analyzer_client.go` — handler RPC and routing.
- `internal/streamingnode/server/service/analyzer.go` — native RPC dispatch/errors.
- `internal/streamingnode/server/wal/adaptor/analyzer.go` — WAL field execution.
- `internal/util/function/manager.go` — schema selection and runner lifetime.
- `internal/proxy/impl.go` — SDK adaptation and collection identity.
- `pkg/proto/streaming.proto` — analyzer source, operation and result oneofs.
- `internal/util/fileresource/pull.go` — process-wide analyzer resource manager access.
- `internal/util/fileresource/analyzer_resource_manager.go` — ID-keyed loading, download flights, resource ownership and idle leases.
- `internal/rootcoord/file_resource_fetch.go` — Fetch and name resolution.

## Lexical highlighting

After search field retrieval, Proxy sends search/query/corpus texts in the shared
placeholder, with per-text analyzer names in the field source and layout/fragment
parameters in `HighlightOptions` (including the extra query-text count).
Streaming defines its own fragment and row-result messages; the wire protocol
does not import QueryCoord messages. A Go adapter reuses the existing fragment
algorithm without changing the legacy GetHighlight API. The source retains the original CollectionID
and exact search SchemaVersion, including zero. StreamingNode holds one analyzer
and resource binding through tokenization and `highlight.BuildFragments`, then
returns only `HighlightResult` fragments. Proxy inserts the display tags. The
existing DQL highlight task queue remains in use; the legacy QueryNode
GetHighlight RPC remains available for older callers.

The Highlight operation supports the same inline and field sources as ordinary
tokenization. It returns no intermediate tokens. The fragment algorithm, corpus
ordering and byte-to-rune offset conversion are shared with legacy GetHighlight.
Tokenization still materializes a field task's token working set on SN; this
change does not impose a token-memory cap. Request texts or unusually large
fragment outputs can still hit gRPC limits, which fail without size-error retries.

The exact schema binding lasts through each analyzer call. It does not reserve
schema history between search and highlighting: concurrent DDL/history cleanup
can make the selected version unavailable. Upgrade SNs to support the Highlight
operation and exact-schema analysis before activating the new Proxy path. An older
SN rejects an absent/unknown operation; there is no fallback to detailed tokens.

## Analyzer file security

Directory and byte-limit policies apply at admission: new collection analyzers,
changed analyzer definitions, inline RunAnalyzer/ComputePhraseMatchSlop, and new
file-resource registrations. They do not retroactively revoke persisted schemas
or registered resources when operators change configuration, including on restart,
index rebuild, WAL recovery, or cache eviction. Unchanged named analyzers retain
their resource IDs when other schema fields or analyzers change.

Request-selected TLS files use the generic startup-only `tls.allowedPath`,
defaulting to `<localStorage.path>/tls`. New gRPC tokenizer `ca_cert`, `client_cert`
and `client_key` reads use this directory and a fixed 1 MiB limit per file.
The client certificate and key must be supplied together. Custom CA and mTLS
remain supported; no new HTTPS trust roots are installed.

Local dictionaries use the startup-only `function.analyzer.local_resource_path`,
defaulting to `<localStorage.path>/analyzer`. New dictionary reads are limited by
`function.analyzer.max_dict_size` (64 MiB by default). Admission resolves relative
paths against the appropriate base and requires absolute paths to be descendants.
Descriptor-relative reads reject traversal, symlinks and non-regular files before
reading. Text dictionaries stream through a bounded reader; TLS and binary
Lindera dictionaries use byte snapshots, and Lindera CSV uses a temporary file.

For nodes using prebuilt Lindera system dictionaries, the `lindera/` directory
is also below `function.analyzer.local_resource_path`. Before upgrading a node
that used the former default, pin this setting to `/var/lib/milvus/analyzer`
or provision its `lindera/` directory under the new base, especially on offline nodes.

Lindera can also load a registered system dictionary. For example, register
`lindera:ipadic:2.7.0-20070801` as `ja_ipadic` with `AddFileResource`,
then set `dict_kind` to `ipadic` and `system_resource` to
`{"type":"remote","resource_name":"ja_ipadic"}`.
The node builds the dictionary from the verified archive on a cold cache
miss. Explicit bindings never fall back to an embedded dictionary or a
public download. A separate `user_dict` reference still works. See the
[registration paths for all five dictionaries](../../../design-docs/design_docs/20261223-sudachi-kiwi-analyzers.md#lindera-system-dictionaries).

Sudachi and Kiwi use preinstalled system data under the same root unless
`system_resource` references a registered archive. For managed data, an
administrator calls `AddFileResource` with `sudachi:20261015` or
`kiwi:0.26.0`. RootCoord fetches and verifies the pinned archive,
then registers its Milvus storage path. The operator settings
`function.analyzer.sudachi.download_urls` and `function.analyzer.kiwi.download_urls`
select HTTPS mirrors for the shipped versions. Operators can add a compatible
[version in milvus.yaml](../../../design-docs/design_docs/20261223-sudachi-kiwi-analyzers.md#add-a-compatible-dictionary-version).
Set `function.analyzer.enable_dictionary_download` to `false` to disable
HTTP(S) downloads during registration and native Lindera initialization.
Pre-staged archives and reads from Milvus storage remain available.
Preserve each version's unique filename and digest while its schemas exist.
An administrator can also register that filename from the FileResource
source root. RunAnalyzer, BM25 and growing text writers use the schema's
FileResource bindings to load the archive from Milvus storage.

For `enable_match` fields, including StructArray subfields, the StreamingNode
prepares each analyzer with the local resource map before publishing the
write schema. Each growing writer clones its analyzer. Segments keep the
bindings of their allocation schema through delayed initialization and WAL
recovery. Read schemas also retain bindings for lazy field creation. The
idle cache timer starts when the last consumer releases the resource.

A failed preparation during recovery fails the runtime build. During live
replay, the affected VChannel pauses before applying the ALTER and retries
preparation outside the dispatcher. Later events stay ordered behind it.
Restore the missing file in storage to allow the channel to progress.
Closing the runtime cancels the wait.

The native `DictionaryCache` shares each model while any analyzer uses it.
On lookup, each backend retains the two most recently used idle entries
and evicts older idle entries. The file lease controls the on-disk directory
independently.
For a new dictionary-backed tokenizer, create one static
`DictionaryCache<Key, Model>` and call `get_or_load(key, build)` after
resolving the caller's resource IDs. Include the resolved directory and all
model inputs in the key. Keep per-analyzer filters outside the shared model.

The Kiwi shared library is supplied by the deployment.
Sudachi and Kiwi do not accept system dictionary paths from analyzer JSON.
Sudachi accepts a registered CSV user dictionary. Kiwi accepts inline terms
or a registered UTF-8 TXT/TSV dictionary. Both use the remote resource reference
with resource_name and file_name. Validation records the resolved ID even
when reusing compiled vocabulary. WAL replication carries the schema and
each deployment supplies its own system assets.
See [the tokenizer design](../../../design-docs/design_docs/20261223-sudachi-kiwi-analyzers.md)
for pinned versions, install commands, and upgrade behavior.

Create/Alter resolves new relative dictionary and TLS paths to absolute paths in
the schema before validation and WAL publication. Old definitions remain unchanged,
including legacy relative paths that use the process working directory. Recovery
uses the persisted definition, without the current admission directory or limit.
Only internal schema consumers select this restoration path; client-supplied
analyzer JSON cannot select it. Native validation enforces admission by default.
For unchanged definitions RootCoord selects reconstruction with `check_file_access=false`.
Parser errors remain redacted
on both paths and must not append dictionary contents or analyzer parameters.

`common.fileResource.allowedPath` bounds new source registrations. Remote sources
use complete bucket-relative keys, defaulting to `<storage-root>/file_resource`
(normally `files/file_resource`); they are not rebased or cleaned. Local sources
use `<localStorage.path>/file_resource` by default, and relative request paths are
resolved before persisting registration. Registration checks both reported size
and actual streamed bytes against `common.fileResource.maxFileSize` (256 MiB by
default). Already registered sources download from their recorded path without
reapplying the operator directory/size policy. Downloads still bound reads to the
reported object size and reject size changes without publishing a partial cache.
The per-node cache remains separate from source directories.

Admission is not a content snapshot or a guarantee that files cannot be replaced.
Operators must preserve admitted paths and control their contents and permissions;
TLS credentials should remain outside dictionary/resource trees. Lowering a limit
or changing a base does not revoke old definitions. Missing or invalid files can
still fail recovery. CDC carries resolved schema paths and registrations through
the existing WAL messages; each cluster must provision those paths and contents.
No new metadata write outside WAL or public protocol field is introduced.

Local stored-snapshot restoration also preserves the admitted analyzer definitions
and resource bindings. External snapshot imports and client requests carrying
`preserve_field_ids` remain new admission; neither is proof of local admission.
