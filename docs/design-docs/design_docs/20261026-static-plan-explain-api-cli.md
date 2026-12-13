# MEP: Static plan explain through the RESTful API and a CLI tool

- **Created:** 2026-10-26
- **Author(s):** @joshbahk
- **Status:** Under Review
- **Component:** Proxy
- **Related Issues:** #53830 (this design), #53829 (the explainer this exposes)
- **Released:** n/a

## Summary

`POST /v2/vectordb/entities/explain_dql` and the `explain` tool under
`cmd/tools/explain` return the plan Milvus prepares for a single search
without executing the search. Both use the version 1 JSON schema and text
rendering from [#53829](https://github.com/milvus-io/milvus/issues/53829).

## Motivation

When a search returns unexpected matches, it helps to see how Milvus grouped
the filter conditions, which vector field it selected and what limit it
applied. The existing Go function `ExplainPlan` takes a constructed plan.
The API and CLI let users inspect that plan with the request they already
send to search.

## Public Interfaces

### REST API

`POST /v2/vectordb/entities/explain_dql` takes an output format and exactly
one DQL operation, keyed by the operation's name. The request below assumes
a collection with an integer `id` and a two-dimensional vector field `vec`.

```json
{
  "format": "json",
  "search": {
    "collectionName": "books",
    "annsField": "vec",
    "data": [[0.1, 0.2]],
    "filter": "id > 10",
    "limit": 3
  }
}
```

`format` accepts `json` (the default when absent or empty) or `text`.
`search` is the only operation implemented. Its value is the body of
`POST /v2/vectordb/entities/search` and is bound the same way, so a missing
`collectionName` or a wrongly typed field returns the error search returns.

Every top-level key other than `format` is an operation key, matched by its
exact name. A request with no operation, more than one, an operation other
than `search`, a `search` that is not an object, or an unsupported `format`
fails with `ErrParameterInvalid`. That error is reported in place of any
error inside `search`, and the collection is not looked up. A `format` that
is not a string, an explicit `null` included, is unsupported. Keeping the
operation in its own key leaves room for `query`, `hybridSearch` and other
modes without changing the meaning of an existing request, and matches the
operation naming of `execute_dql`.

The database is `search.dbName`, then the `DB-Name` header, then `default`.
The envelope takes no `dbName` of its own: `execute_dql` has one as the
default for several operations, and explain carries a single operation.
As in search, `searchParams.topk` takes precedence over `limit`. If both are
omitted, Milvus uses `proxy.http.searchDefaultLimit`. Its default of `-1`
leaves the limit unset, so an ordinary search or explain fails with a
missing-parameter error.

On success, `code` is zero and `data` contains the explanation object or
a single text string. Invalid filters return the search error code and
message. With authorization enabled, failed authentication returns HTTP
401 and a missing privilege returns HTTP 403.

### CLI

`explain` is a standalone client built from `cmd/tools/explain` with the
other tools (`make milvus-tools`). It uses only the Go standard library, is
built with cgo disabled and needs no server configuration. On Linux the
binary is statically linked. Both commands below contact a running Milvus
server.

```sh
explain -file request.json > plan.json
explain -format text < search.json
```

The input is one JSON object, read from `-file` or from stdin by default.

- An object that has the operation key (`-op`, default `search`) is the
  REST request above. Without `-format` the tool sends it unchanged, so the
  same file gives the same result through the tool and through a direct POST.
- Any other object is taken as a search body, as sent to
  `/v2/vectordb/entities/search`, and wrapped under the operation key as
  `{"search": <body>}`. The body's bytes are kept as they are, which
  preserves large integers.

A `-format` flag, when passed, sets the request's `format`, replacing the
one in the file if it has one. An explicit `-format ""` selects the server
default. Without the flag the tool uses the format in the file, and both the
tool and the API default to JSON. The tool does not validate the request:
operation names, formats and misspelled keys are judged by the server, whose
error it reports.

The default address is `http://localhost:19530`. Use `-address` to select
another server and `-token` for bearer authentication. The tool writes only
`data` to stdout, indenting JSON and preserving text verbatim. An error goes
to stderr, with the API's code and message when the API reported it, and the
tool exits with status 1. A successful response whose `data` is neither a
string nor an object is an error too.

## Design Details

### Request preparation and permissions

`ExplainDQLReq` holds the format and the operation. The handler rejects an
invalid envelope, then passes the `search` object to `buildSearchRequest`,
the function the search handler uses, together with the raw bytes of that
object for vector conversion. Both handlers resolve the collection schema
from the metadata cache or through `DescribeCollection`. When authorization
is enabled, the proxy checks the resulting `SearchRequest` for the `Search`
privilege on the collection in the selected database.

Hooks and interceptors see the method name
`/milvus.proto.milvus.MilvusService/ExplainSearch`. Using the `Search`
method name could forward the request to a legacy proxy in standalone
mode and execute a real search. The distinct name keeps the call local.
The handler invokes `Proxy.ExplainSearch` through a Go interface and
rejects a hook response that is not an explanation.

### Plan construction and limits

`dql.ExplainSearch` sets `planOnly` on a search task and supplies a local
timestamp for the collection TTL calculation. It runs `PreExecute`,
decodes `SerializedExprPlan` and passes the plan and schema to
`ExplainPlan`. The task never enters the DQL queue or reaches a query
node. The response includes supplied template values and omits candidate
indexes, which would require a separate index lookup.

A successful explanation does not guarantee a successful search.
`planOnly` skips query embedding and its validation, including model
configuration and batch limits. The Go method also rejects hybrid requests
with subrequests, nonempty IDs that require a lookup, and semantic
highlighting that requires a model. Of these, only IDs are exposed by the
single-search REST request type.

### Load and observability

Explain decodes the request, converts vectors and parses the filter on the
proxy, so it is admitted and limited as a search is. The route is registered
with the other DQL routes: when the DQL queue is full the proxy answers
HTTP 429 before reading the body, and the DQL size and timeout middleware
apply. The handler then runs the rate limiter on the `SearchRequest`, so
explain counts against the search rate limits with the same `nq` and is
refused under forced read denial. A limiter refusal uses the search route's
response: HTTP 200 with the rate-limit error code. Explain itself still
stops after `PreExecute` and submits nothing to the queue.

`ProxyFunctionCall` records the request under `ExplainSearch`, and
`ProxyReceiveBytes` records its size under the same name. Errors returned by
the proxy count as failures. Authorization and hook refusals count as
rejections. Trace logs redact `exprParams`. The existing expression-parsing
and sparse-vector metrics also include explain calls.

## Compatibility, Deprecation, and Migration Plan

The existing search route keeps its request handling and execution path.
Only explain sets `planOnly`. The change adds no RPC, server setting or
persisted data. Upgrades and rollbacks require no data migration.

## Test Plan

- Compare the requests built by search and explain for the same search
  object, database, filter and limit settings. Check envelope validation,
  hooks and error codes.
- Check authentication, and that the `Search` privilege on a collection in
  one database does not allow explain on the same name in another.
- Check that a full DQL queue rejects the request before decoding, and that
  the search rate limit and forced read denial each refuse a request that
  succeeds when permitted.
- Check the prepared plan and verify that explain skips the embedding
  provider and rejects unsupported requests.
- Run `CGO_ENABLED=0 go test ./cmd/tools/explain`. The tests cover both
  input forms, the format precedence, exact stdout, and the exit status and
  stderr on errors.

## Rejected Alternatives

- Adding a flag to `/search` risks executing a search if the flag is misspelled.
- A flat `/entities/explain` route taking a search body would tie a general
  name to one operation and leave no compatible way to add others.
- Building the plan directly in the HTTP handler would duplicate search
  preparation and could diverge on defaults, rewrites or output fields.
- Adding an RPC would require a protocol change. The REST handler already
  runs in the proxy process, and the CLI can use the same endpoint.
- An `explain` subcommand of the `milvus` server executable would link the
  server packages into a thin HTTP client. Their initialization logs and
  loads settings before `main` runs, which a client has to work around.

## References

- [E02 requirements](https://github.com/milvus-io/milvus/issues/53830)
- [Static plan explainer and response schema](20261015-static-plan-explain.md)
- [ExecuteDQL proposal](https://github.com/milvus-io/milvus/pull/55472)
