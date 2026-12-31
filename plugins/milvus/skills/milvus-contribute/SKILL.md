---
name: milvus-contribute
description: Follow Milvus contributor workflows from AGENTS.md — subsystem reading order, tests, merr/mlog conventions, and PR/commit style.
---

Use this skill for any code change in this repository. The canonical agent guide is `AGENTS.md` (symlink to `CLAUDE.md`). Also follow `CONTRIBUTING.md` and `DEVELOPMENT.md`.

## Architecture map

Coordinators manage metadata/scheduling; nodes execute work:

- Coordinators: `rootcoord`, `datacoord`, `querycoordv2`
- Nodes: `proxy`, `querynodev2`, `datanode`, `streamingnode`
- Component interfaces: `internal/types/types.go`
- `pkg/` is its own module (`github.com/milvus-io/milvus/pkg/v3`) — run `go get` from `pkg/` when adding deps there

## Mandatory reading before changing a subsystem

When the task touches observability, streaming, or storage paths:

1. Read the top-level agent guide under `docs/agent_guides/`.
2. Read the linked sub-documents (all of them for design tasks; relevant ones for targeted fixes).
3. Read the “Key Packages” source listed in those docs.
4. Cross-check docs vs code; stop if they contradict.

Indexes:

- Observability → `docs/agent_guides/observability/README.md`
- Streaming / WAL / CDC → `docs/agent_guides/streaming-system/streaming-system.md` (+ `replication/replicate.md` when state must survive switchover)
- Storage paths → `docs/agent_guides/storage/path_contract.md`

## Code conventions

- **Errors**: use `merr` factories / `merr.Wrap` / `merr.Wrapf`. Read `docs/dev/error_handling_guide.md` and `docs/dev/error_handling_casebook.md` before originating or classifying errors. Blame test: request content forces the branch → Input; bug / not-ready / transient → System (retriable).
- **Logging**: only `github.com/milvus-io/milvus/pkg/v3/mlog`, always with a real `ctx`. Never `pkg/log`, std `log`, raw `zap`, or `fmt.Println` for runtime logs. See `docs/agent_guides/observability/logging.md`.
- **Imports**: std → third-party → `github.com/milvus-io` (gci).
- **Config**: `paramtable` + `configs/milvus.yaml`.

## Tests

Go tests **must** use:

```bash
go test -tags dynamic,test -gcflags="all=-N -l" -count=1 ./internal/<package>/...
```

Mockey-based patches fail without `-gcflags="all=-N -l"`. Prefer package shortcuts when available (`make test-proxy`, `make test-querycoord`, …). Broader gates: `make test-go`, `make unittest`.

## Verification gate (behavioral changes)

Before claiming a behavior change works (retry, error codes, routing, fallbacks):

- **G1**: Audit every construction site of the value you map (not only your new helper).
- **G2**: Trace each failure mode end-to-end; happy-path green is not enough.
- **G3**: Only claim benefits you verified; otherwise mark as follow-up.
- **G4**: Adversarial self-review (what would a reviewer grep?).

## Commits and PRs

- Title: `{type}: {description}` with `feat:`, `fix:`, `enhance:`, `test:`, `doc:`, `auto:`, or `build(deps):`.
- DCO required: `git commit -s` so `Signed-off-by:` matches the author.
- `feat:` needs an issue + design doc under `docs/design-docs/`.
- `fix:` needs an issue link. Large `enhance:` needs an issue.
- Do not hand-edit generated mocks or protobuf stubs.

## Replication note

If a change creates/updates/deletes user-visible state, decide CDC behavior per `replicate.md`: replicate via WAL messages, keep local (`_ur`), or reject on replicating clusters. Never apply durable state outside the message path or bake in cluster-local IDs without carrying them in the message.
