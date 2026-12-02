# MEP: Static plan explain through the RESTful API and the milvus CLI

- **Created:** 2026-10-26
- **Author(s):** @joshbahk
- **Status:** Under Review
- **Component:** Proxy
- **Related Issues:** #53830 (this design), #53829 (the explainer this exposes)
- **Released:** n/a

## Summary

`POST /v2/vectordb/entities/explain` and `milvus explain` return the plan
Milvus prepares for a single search without executing the search. Both use
the version 1 JSON schema and text rendering from [#53829](https://github.com/milvus-io/milvus/issues/53829).

## Motivation

When a search returns unexpected matches, it helps to see how Milvus grouped
the filter conditions, which vector field it selected and what limit it
applied. The existing Go function `ExplainPlan` takes a constructed plan.
The API and CLI let users inspect that plan with the request they already
send to search.

## Public Interfaces

### REST API

Send a v2 search body to `POST /v2/vectordb/entities/explain`. The optional
`format` field accepts `json` (default) or `text`. The request below assumes a
collection with an integer `id` and a two-dimensional vector field `vec`.

```json
{
  "collectionName": "books",
  "annsField": "vec",
  "data": [[0.1, 0.2]],
  "filter": "id > 10",
  "limit": 3
}
```

`dbName` defaults to `default`. As in search, `searchParams.topk` takes
precedence over `limit`. If both are omitted, Milvus uses
`proxy.http.searchDefaultLimit`. Its default of `-1` leaves the limit
unset, so an ordinary search or explain fails with a missing-parameter error.

On success, `code` is zero and `data` contains the explanation object or
a single text string. Invalid filters return the search error code and
message. With authorization enabled, failed authentication returns HTTP
401 and a missing privilege returns HTTP 403.

### CLI

Save the request as `search.json`. Both commands below contact a running
Milvus server.

```sh
milvus explain -file search.json > plan.json
milvus explain -format text < search.json
```

The default address is `http://localhost:19530`. Use `-address` to select
another server and `-token` for bearer authentication. The CLI reads
stdin by default. An explicit `-format` flag overrides the request body's
`format`. Without the flag, the CLI uses the format in the file or stdin.
Both the CLI and REST API default to JSON when the request omits the format.
The CLI preserves large integers in the request.

The CLI writes only `data` to stdout, indenting JSON and preserving text
verbatim. An API error goes to stderr with its code and message, and the
command exits with a nonzero status.

## Design Details

### Request preparation and permissions

`ExplainReqV2` embeds `SearchReqV2`. Both handlers call
`buildSearchRequest` and resolve the collection schema from the metadata
cache or through `DescribeCollection`. When authorization is enabled, the proxy
checks the resulting `SearchRequest` for the `Search` privilege on the
collection in the selected database.

Hooks and interceptors see the method name
`/milvus.proto.milvus.MilvusService/ExplainSearch`. Using the `Search`
method name could forward the request to a legacy proxy in standalone
mode and execute a real search. The distinct name keeps the call local.
The handler invokes `Proxy.ExplainSearch` through a Go interface and
rejects a hook response containing search results.

### Plan construction and limits

`dql.ExplainSearch` sets `planOnly` on a search task and supplies a local
timestamp for the collection TTL calculation. It runs `PreExecute`,
decodes `SerializedExprPlan` and passes the plan and schema to
`ExplainPlan`. The task never enters the search queue or reaches a query
node. The response includes supplied template values and omits candidate
indexes, which would require a separate index lookup.

A successful explanation does not guarantee a successful search.
`planOnly` skips query embedding and its validation, including model
configuration and batch limits. The Go method also rejects hybrid requests
with subrequests, nonempty IDs that require a lookup, and semantic
highlighting that requires a model. Of these, only IDs are exposed by the
single-search REST request type.

### Load and observability

Explain uses the normal HTTP timeout. It bypasses search rate limits,
forced read denial and queue admission because it reads no query-node
data. This leaves the proxy doing request preparation even when the
search queue is full.

`ProxyFunctionCall` records the request under `ExplainSearch`. Errors
returned by the proxy count as failures. Authorization and hook refusals
count as rejections. Trace logs redact `exprParams`. The existing
expression-parsing and sparse-vector metrics also include explain calls.

### CLI startup

Server packages linked into the standard `milvus` executable can log and
load settings before Go calls `main`. For `explain`, `clientlog` sends
warnings and errors to stderr and suppresses lower log levels. It depends
only on `os` and `mlog` so it can initialize before the amd64 distance
package logs. `clientstartup` then calls `paramtable.InitForClient` to
supply defaults without reading server settings, contacting etcd or
creating a data directory. This relies on Go's package initialization
order and applies only to the standard executable's `explain` command.

## Compatibility, Deprecation, and Migration Plan

The existing search route keeps its request handling and execution path.
Only explain sets `planOnly`. The change adds no RPC, server setting or
persisted data. Upgrades and rollbacks require no data migration.

## Test Plan

- Compare the requests built by search and explain for the same database,
  filter and limit settings. Check permission failures, hooks and error codes.
- Check the prepared plan and verify that explain skips the embedding
  provider and rejects unsupported requests.
- Run `bash scripts/run_go_unittest.sh -t cmd`. `TestExplainProcessOutput`
  starts a fresh process to catch logs emitted before command dispatch.
  It checks JSON, exact text, empty stdout on errors and startup without
  local server configuration, storage or an etcd connection.

In a manual Linux standalone test, the CLI output matched the REST response.
The query-node segment access counter stayed unchanged across explain calls
and increased on a search of the same collection. The standard Linux build
printed two jemalloc diagnostics to stderr.

## Rejected Alternatives

- Adding a flag to `/search` risks executing a search if the flag is misspelled.
- Building the plan directly in the HTTP handler would duplicate search
  preparation and could diverge on defaults, rewrites or output fields.
- Adding an RPC would require a protocol change. The REST handler already
  runs in the proxy process, and the CLI can use the same endpoint.

## References

- [E02 requirements](https://github.com/milvus-io/milvus/issues/53830)
- [Static plan explainer and response schema](20261015-static-plan-explain.md)
