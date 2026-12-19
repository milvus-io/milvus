# MEP: Bound proxy REST body reads with a per-request read deadline

Current state: In Progress

ISSUE: [[Enhancement]: Bound proxy REST body reads with a read budget (readTimeout ships as 0s) #53074](https://github.com/milvus-io/milvus/issues/53074)

Keywords: Proxy, REST, HTTP server, DoS, Timeout, gRPC shared port

Released: N/A

## Summary

`proxy.http.readTimeout` ships as `0s`, so the proxy waits forever for a REST
request body. A client can send valid headers with a large `Content-Length` and
then send nothing more. That pins one goroutine, one connection and one file
descriptor per request, on every REST route, for the cost of a few bytes.

This change gives REST requests a 30s body-read deadline by default. It sets the
deadline per request with `http.ResponseController`, in a wrapper around the whole
HTTP handler. It does not set `http.Server.ReadTimeout`, because that would also
cut long-running gRPC calls on the shared port. `proxy.http.writeTimeout` is
applied the same way, but stays off (`0s`) by default (see
[Why writeTimeout stays off](#why-writetimeout-stays-off)).

## Motivation

### The gap

Two reads have no time limit today:

1. **The decode read.** `wrapperPost` calls `ShouldBindBodyWith`, which blocks for
   as long as the client withholds the bytes it declared.
2. **net/http's post-handler drain.** When a handler returns without reading the
   whole body (validation error, pre-decode 429 from DQL admission, gin's
   trailing-slash redirect), `finishRequest` reads the rest of the body so the
   connection can be reused. That read blocks the same way.

### Why `timeoutMiddleware` does not cover it

`timeoutMiddleware` runs the handler in a goroutine and, after
`proxy.http.requestTimeoutMs`, writes a timeout response. It cannot stop the
goroutine. A blocked `net.Conn.Read` does not watch the request context, so the
goroutine, connection and file descriptor stay stuck after the client has seen
its timeout response. It also never runs for the post-handler drain.

### Status on master (December 2026)

Master still ships `readTimeout: 0s` and `writeTimeout: 0s`, set on
`http.Server`. ExecuteDQL (#55472) added its own body-read deadline
(`executeDQLReadTimeout`), but it only covers that one route and only when the
client sends a `Request-Timeout` header. A client that wants to hold connections
open simply leaves the header out, so the general gap remains.

## Design

### Where the deadline is set

`httpserver.WrapWithBodyDeadline`
(`internal/distributed/proxy/httpserver/body_deadline_handler.go`) is a plain
`http.Handler` wrapper. It is the outermost layer of `http.Server.Handler`:

```go
Handler: httpserver.WrapWithBodyDeadline(h2c.NewHandler(s.httpHandler(httpcompress.Handler(httpserver.DQLStreamingHTTPHandler(ginHandler))), http2Server)),
```

For each request it does one of two things:

- **`r.ProtoMajor == 2`:** calls straight through and sets nothing. All real gRPC
  arrives as already-negotiated HTTP/2 (gRPC clients send the HTTP/2 preface
  directly and never use the HTTP/1.1 `Upgrade` mechanism).
- **Otherwise (HTTP/1.x):** calls `SetReadDeadline(start + readTimeout)`, and
  `SetWriteDeadline(start + writeTimeout)` if `writeTimeout > 0`, then calls
  through.

`http.Server.ReadTimeout` and `WriteTimeout` stay at zero.

### Why the outermost position

Two body reads happen before gin's middleware chain runs, so a gin middleware
cannot bound them:

1. **gin's trailing-slash redirect.** `Engine.handleHTTPRequest` handles the
   redirect and returns without calling `c.Next()`. The handler never reads the
   body, so net/http's post-handler drain does.
2. **h2c upgrade.** `h2c.NewHandler` handles a request carrying `Upgrade: h2c` by
   calling `io.ReadAll(r.Body)` itself, before it calls the inner handler.

Both are still HTTP/1.1 when they read, and the wrapper runs before both.

### Why not `http.Server.ReadTimeout`

In the default deployment (`proxy.http.port` empty) the same `http.Server` also
serves external gRPC over HTTP/2. `x/net/http2` sets per-stream deadlines from
`Server.ReadTimeout` and `Server.WriteTimeout`, so setting them would cut
long-running gRPC calls. PR #49951 left them at `0s` for this reason.

### Upgraded h2c connections are not affected

The deadlines are set on the connection before an h2c upgrade. After a successful
upgrade, h2c takes the connection over with `Hijack`, and net/http's `Hijack`
clears all connection deadlines (`rwc.SetDeadline(time.Time{})` in
`conn.hijackLocked`). The upgraded HTTP/2 connection therefore starts with no
deadline. `TestWrapWithBodyDeadline_UpgradedH2CConnOutlivesReadTimeout` checks
this on a real connection.

### What readTimeout does and does not limit

The read deadline only limits reads from the socket. Once the handler has read
the whole body, the deadline has no further effect on that request: a handler
that runs past `readTimeout` after reading its body finishes normally, and its
request context is not cancelled. On the next keep-alive request, net/http resets
the read deadline when it reads the new headers.

A `Request-Timeout` header does not raise the body-read budget. For ExecuteDQL,
the body read is therefore limited by the shorter of `readTimeout` and the
header's timeout.

### Why writeTimeout stays off

A per-request write deadline counts from the start of the request, so it limits
handler time plus response time. Clients can ask for a longer request timeout
with the `Request-Timeout` header (`timeoutMiddleware`, and ExecuteDQL). If the
handler is still running when the write deadline passes, its response write
fails and **the client receives no response at all** (the connection is closed).
A small reproduction with a 300ms write deadline and a 500ms handler gave the
client `EOF`, while the handler's own `Write` returned no error.

A fixed default such as 60s would therefore break requests that clients are
allowed to run longer, which work today. The slow-reading-client case that a write
deadline protects against is outside the scope of #53074 (which is about body
reads), so `writeTimeout` keeps its `0s` default. Operators can still turn it on;
its config doc says it must be larger than the longest `Request-Timeout` clients
send. Turning it on now affects REST only, where on master it also affected gRPC.

## Configuration

| Key | Old default | New default | Applied by |
| --- | --- | --- | --- |
| `proxy.http.readTimeout` | `0s` | `30s` | `WrapWithBodyDeadline`, HTTP/1.x only |
| `proxy.http.writeTimeout` | `0s` | `0s` | `WrapWithBodyDeadline`, HTTP/1.x only, when > 0 |

Both keys are no longer passed to `http.Server`. `30s` matches the default
`proxy.http.requestTimeoutMs`. The keys stay non-refreshable at the paramtable
level, but the wrapper reads them on every request.

## Compatibility

- **REST clients uploading slowly.** A body that takes longer than 30s to arrive
  now fails. Operators with very large or slow uploads can raise
  `proxy.http.readTimeout` or set it to `0s`.
- **gRPC clients.** No change. HTTP/2 requests are skipped, and upgraded h2c
  connections lose the deadline at `Hijack`.
- **Deployments that set `readTimeout` or `writeTimeout` explicitly.** The values
  now apply to REST only, instead of to REST and gRPC.

## Replication

No effect. This is local HTTP server behaviour and writes no state and no WAL
messages.

## Alternatives considered

- **`http.Server.ReadTimeout`/`WriteTimeout` (first revision of this PR).**
  Rejected: cuts long-running gRPC calls on the shared port.
- **A gin middleware (second revision).** Rejected: it never runs for gin's
  trailing-slash redirect or for the h2c upgrade body read.
- **A check inside `httpHandler` (the gRPC/REST dispatch).** Covers the gin
  redirect but not the h2c upgrade, because `h2c.NewHandler` wraps `httpHandler`.
- **A 60s `writeTimeout` default (third revision).** Rejected: drops the response
  of any request that a client's `Request-Timeout` allows to run past 60s.
- **Documenting the setting only.** Rejected: leaves default installs exposed.

## Non-goals

- Per-route timeout values.
- A request body size limit (`http.MaxBytesReader`). That bounds bytes, not time,
  and is a separate change.
- Any change to gRPC timeouts.

## Test plan

Unit and connection-level tests in
`internal/distributed/proxy/httpserver/body_deadline_handler_test.go`:

| Test | Checks |
| --- | --- |
| `SkipsAlreadyNegotiatedHTTP2` | No deadline is set for HTTP/2 requests. |
| `AppliesDeadlineForHTTP1` | Both deadlines are set for HTTP/1.x when configured. |
| `DefaultsArmReadDeadlineOnly` | With shipped defaults, only the read deadline is set. |
| `UnsupportedWriterDoesNotBreakRequest` | A writer without deadline support still serves the request. |
| `ReleasesHandlerGoroutineOnStalledBody` | A stalled body read returns once the deadline passes (real TCP). |
| `BoundsPostHandlerDrainWhenHandlerNeverReadsBody` | The post-handler drain is bounded when the handler never reads the body, as with gin's redirect (real TCP). |
| `ReleasesStalledH2CUpgradeBody` | An `Upgrade: h2c` request with a withheld body gets an answer instead of hanging (real TCP). |
| `UpgradedH2CConnOutlivesReadTimeout` | After a successful h2c upgrade, the HTTP/2 connection still answers a PING after `readTimeout` has passed (real TCP). |

Other tests:

- `TestHTTPConfig_Init` (`pkg/util/paramtable/http_param_test.go`): defaults are
  `30s` and `0s`.
- `Test_NewServer_HTTPServer_TimeoutDefaults` and
  `Test_NewServer_HTTPServer_TimeoutConfigOverrides`
  (`internal/distributed/proxy/service_test.go`): `http.Server.ReadTimeout` and
  `WriteTimeout` stay zero whatever the config says.

### Verification status

- The eight `body_deadline_handler_test.go` tests pass when run in an isolated
  copy of the package. The `httpserver` package itself could not be built in the
  author's environment (it needs the C++ core), so CI is the first run inside the
  real package.
- `ReleasesStalledH2CUpgradeBody` fails (no answer within 3s) when `readTimeout`
  is `0s`, so it detects the gap it is meant to detect.
- The paramtable HTTP and proxy tests pass.
- Not yet checked: whether any large-payload REST test in CI (for example bulk
  insert) takes longer than 30s to upload its body.
- `configs/milvus.yaml` was edited by hand to match the paramtable docs. Confirm
  it with `make generate-yaml` in a full build environment.

## References

- Issue: https://github.com/milvus-io/milvus/issues/53074
- PR #52986: DQL admission, where the post-handler drain gap was raised.
- PR #49951: why `http.Server.ReadTimeout`/`WriteTimeout` stay `0s`.
- PR #55472: ExecuteDQL and its route-specific body-read deadline.
