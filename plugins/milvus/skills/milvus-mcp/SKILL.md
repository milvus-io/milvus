---
name: milvus-mcp
description: Connect AI agents to a running Milvus through the separate zilliztech/mcp-server-milvus MCP server (list, search, query and manage collections). Use when the user wants an MCP client to operate Milvus through tools instead of hand-written client code.
---

Use this skill when the user wants Claude, Codex, Cursor, or another MCP client to operate Milvus through tools instead of hand-written client code. The server is a separate project, [`zilliztech/mcp-server-milvus`](https://github.com/zilliztech/mcp-server-milvus), documented at https://milvus.io/docs/milvus_and_mcp.md. This plugin does not bundle it; the Milvus repository has no MCP server of its own.

## Prerequisites

- Python >= 3.10 and [`uv`](https://github.com/astral-sh/uv)
- A reachable Milvus URI (default `http://localhost:19530`). Start one with `milvus-local-dev` if needed.
- Optional: `MILVUS_TOKEN`, `MILVUS_DB` for auth or a non-default database

## Run the server

From a clone of the MCP server repository (follow its README for the current instructions):

```bash
git clone https://github.com/zilliztech/mcp-server-milvus.git
cd mcp-server-milvus
uv run src/mcp_server_milvus/server.py --milvus-uri http://localhost:19530
```

Other transports:

```bash
# SSE
uv run src/mcp_server_milvus/server.py --sse --milvus-uri http://localhost:19530 --port 8000

# Streamable HTTP
uv run src/mcp_server_milvus/server.py --streamable-http --milvus-uri http://localhost:19530 --port 8000
```

Environment variables supplement the flags: `MILVUS_URI`, `MILVUS_TOKEN`, `MILVUS_DB`. A `.env` file next to the server entrypoint takes priority over command-line arguments.

## Wire it into a client

Register a stdio server whose command is `uv` with the `--directory` of the clone, `run`, `server.py` and `--milvus-uri`, as shown in the server README for Claude Desktop and Cursor. For SSE or Streamable HTTP, point the client at the URL the server prints.

## Useful tools (names may use `_` or `-` depending on client display)

Search / query: `milvus_text_search`, `milvus_vector_search`, `milvus_hybrid_search`, `milvus_text_similarity_search`, `milvus_query`

Collections: `milvus_list_collections`, `milvus_create_collection`, `milvus_load_collection`, `milvus_release_collection`, `milvus_get_collection_info`

Data: `milvus_insert_data`, `milvus_delete_entities`

Prefer listing collections and reading schema/info before mutating data. For vector search, confirm the metric type (`COSINE` / `L2` / `IP`) matches how the collection was indexed.

## Troubleshooting

- Connection errors: verify Milvus is up (`scripts/start_standalone.sh` / Docker), try `127.0.0.1` instead of `localhost`, check firewalls.
- Auth errors: set `MILVUS_TOKEN` to match the server's auth.
- Tools missing in the client: restart it after changing the MCP config and confirm `uv` is on `PATH`.

For raw SDK examples without MCP, use `milvus-client-api`.
