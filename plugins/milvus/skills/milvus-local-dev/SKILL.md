---
name: milvus-local-dev
description: Build Milvus from source and start standalone, cluster, or embedded deployments using this repo's Makefile and scripts.
---

Use this skill when the user needs a local Milvus process from this repository (not Zilliz Cloud). Prefer repo scripts and docs over inventing new launch commands.

## Prerequisites

From `DEVELOPMENT.md` and `scripts/README.md`:

- Go (>= 1.21), CMake (>= 3.26), GCC (>= 11) or LLVM/Clang on macOS, Python 3.8–3.11
- Docker / Docker Compose for dependency services when running cluster or full standalone with external etcd/minio

Install toolchain deps:

```bash
./scripts/install_deps.sh
```

## Build

```bash
make                 # or: make milvus
# binary lands at bin/milvus
```

Useful checks before a large change:

```bash
make check-proto-product
make verifiers       # fmt + static-check + cpp/rust checks (heavy)
```

Generate a default config snapshot (optional):

```bash
go run ./cmd/tools/config
# writes milvus.yaml; repo defaults live in configs/milvus.yaml
```

## Binary CLI

The `bin/milvus` entrypoint (`cmd/milvus`) supports:

```bash
./bin/milvus run standalone
./bin/milvus run cluster   # when components are started separately / via scripts
./bin/milvus stop standalone
./bin/milvus mck run       # metadata consistency check
```

Server types and mixture flags are listed in `cmd/milvus/help.go`. Prefer the shell helpers below for day-to-day local runs.

## Start / stop (from repo root)

Documented in `AGENTS.md` / `CLAUDE.md`:

```bash
scripts/start_standalone.sh   # nohup ./bin/milvus run standalone …
scripts/start_cluster.sh      # full cluster path (needs deps up)
scripts/stop_graceful.sh      # graceful stop
scripts/standalone_embed.sh   # Docker embedded standalone (milvusdb/milvus image, no local compile)
```

`scripts/start_standalone.sh` expects a built `bin/milvus` and sets `LD_LIBRARY_PATH` to `internal/core/output/lib` on Linux.

Embedded Docker helper (`scripts/standalone_embed.sh`):

```bash
bash scripts/standalone_embed.sh start
bash scripts/standalone_embed.sh stop
```

Default gRPC port for a local instance is **19530** (see Quickstart in the root README).

## Docker Compose deps

For cluster / non-embed standalone that needs etcd/minio/pulsar (or kafka), use the compose stacks under `deployments/docker/` as described in `scripts/README.md`, then start Milvus with `scripts/start_cluster.sh`.

## Smoke check

After start:

1. Confirm the process / container is up (`ps`, `docker ps`, or logs under `/tmp/standalone.log` for the standalone script).
2. Point a client at `http://localhost:19530` (or the configured proxy address).
3. Use the `milvus-client-api` or `milvus-mcp` skill for create/insert/search.

## Do not

- Do not invent alternate make targets; check the root `Makefile` first.
- Do not hand-edit generated mocks or `*.pb.go` — regenerate via `make generate-mockery-*` / `make generated-proto-without-cpp`.
- Do not assume embed and source-built standalone share the same volume layout; keep their data dirs separate.
