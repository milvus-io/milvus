# Milvus agent plugin

Agent-agnostic skills for the [Milvus](https://milvus.io) vector database repository.

## Layout

- `.codex-plugin/plugin.json` — Codex plugin manifest
- `.claude-plugin/plugin.json` — Claude Code plugin manifest
- `skills/` — shared skills used by every agent runtime
- `assets/` — Milvus logo (PNG)

## Skills

| Skill | Use when |
| --- | --- |
| `milvus-local-dev` | Building from source or starting standalone / cluster / embed |
| `milvus-contribute` | Changing code: reading procedure, tests, errors, PR style |
| `milvus-client-api` | Using pymilvus or the Go client against a running Milvus |
| `milvus-mcp` | Connecting an MCP client to a running Milvus (separate `mcp-server-milvus` project) |

Install via the repo marketplaces documented in the root `README.md`.
