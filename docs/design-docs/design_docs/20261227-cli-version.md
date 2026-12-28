# MEP: Report the local Milvus binary version

- **Created:** 2026-12-27
- **Author(s):** @7y-9
- **Status:** Draft
- **Component:** Other
- **Related Issues:** [#6496](https://github.com/milvus-io/milvus/issues/6496)
- **Released:** Unreleased

## Summary

Add `milvus version` and `milvus --version` to identify the installed executable without starting a Milvus server.

## Motivation

An operator inspecting an image before deployment may have no running cluster to query. An image tag can also differ from the version embedded in the executable. During package initialization, server dependencies can contact etcd, log to stdout and probe the data directory. A read-only environment can make the process fail before it reaches the command dispatcher.

## Public Interfaces

Both spellings write the version string followed by a newline to standard output. Each takes exactly one argument after the executable name. For example, `milvus dry-run --version` remains a dry run.

## Design Details

Only the executable imports `cmd/internal/earlyversion`. Its initializer handles an exact version request and exits before the server packages load configuration. It returns immediately for all other arguments.

The early handler and the regular dispatcher share the parser and writer in `cmd/internal/version`. Both entry points exit with status 0 after a successful write or report a write failure on stderr and exit with status 1. The startup banner uses the same version selection rule. An empty build string or `unknown` falls back to `common.Version.String()`.

The build sets `cmd/internal/version.BuildVersion` once. The early handler reads it directly, and `cmd/milvus.MilvusVersion` takes its initial value from it. This keeps the early handler independent of server initialization.

## Compatibility, Deprecation, and Migration Plan

Both names previously went through the unknown-command handler. Programs importing `cmd/milvus` retain control over process startup and exit. Their own argument vectors are handled at dispatch time. Existing commands, configuration, SDKs and persisted data are unchanged.

Use `make build-go MILVUS_VERSION=3.0.8` to override the build version. Custom builds that set `cmd/milvus.MilvusVersion` via the linker should switch to `-X github.com/milvus-io/milvus/cmd/internal/version.BuildVersion=3.0.8`.

## Test Plan

- Check both spellings with release and development builds and both fallback values.
- Check usage text and handling of a nested `--version`. Force a failed output write through both entry points and check the diagnostic and exit status.
- Re-execute the command test binary with both spellings. Check the entire output to detect pre-main logging or a regression in package initialization order.
- Build the binary and compare the reported version with the value passed by the build. Run it with no cluster and no writable data directory. Check both streams and the exit status.

## Rejected Alternatives

A server RPC would require a deployment and could identify a different binary. Handling the command only in `main` would still trigger server package initialization. Printing the startup banner would include unrelated information and update server metrics.

## References

- [Version selection](../../../cmd/internal/version/version.go)
- [Startup banner](../../../cmd/milvus/run.go)
- [Build flags](../../../Makefile)
