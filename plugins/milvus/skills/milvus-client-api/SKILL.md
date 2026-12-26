---
name: milvus-client-api
description: Operate a running Milvus instance with pymilvus MilvusClient or the in-repo Go client (collections, insert, search, hybrid/full-text patterns).
---

Use this skill when writing or debugging client code against a live Milvus (local, Docker, or remote). Prefer the high-level `MilvusClient` APIs shown in the root README and `client/README.md`.

## Connect

Python (from root README):

```python
from pymilvus import MilvusClient

# Milvus Lite (local file)
client = MilvusClient("milvus_demo.db")

# Server / Zilliz Cloud
client = MilvusClient(
    uri="http://localhost:19530",  # or cloud endpoint
    token="<username:password or API key>",  # optional
)
```

Install: `pip install -U pymilvus` (add `[milvus-lite]` for Lite).

Go (module `github.com/milvus-io/milvus/client/v3`):

```go
import "github.com/milvus-io/milvus/client/v3/milvusclient"

cli, err := milvusclient.New(ctx, &milvusclient.ClientConfig{
    Address: "localhost:19530",
})
```

API reference: https://milvus.io/api-reference/go/v3.0.x/About.md

## Collection lifecycle

Quick schema (dimension-only):

```python
client.create_collection(
    collection_name="demo_collection",
    dimension=768,
)
```

Then insert row-oriented dicts and search:

```python
client.insert(collection_name="demo_collection", data=rows)

res = client.search(
    collection_name="demo_collection",
    data=query_vectors,       # list of vectors; batch OK
    limit=2,
    output_fields=["text", "subject"],
)
```

Typical follow-ups (see milvus.io docs linked from the README):

- Create indexes before large search workloads; load the collection after index build when using server mode.
- Use filter expressions on scalar / JSON fields together with ANN search.
- For hybrid / full-text (BM25 sparse + dense), store both vector types and combine searches — see README “Sparse Vector for Full Text Search and Hybrid Search” and the tutorial table.

## In-repo Go extras

`client/functionchain` mirrors PyMilvus function-chain builders for search-time function chains and grep-style helpers. Import `github.com/milvus-io/milvus/client/v3/functionchain` when the user needs those patterns; keep examples aligned with `client/functionchain/README.md`.

## Config knobs that affect clients

Server-side defaults live in `configs/milvus.yaml` (etcd, minio, proxy ports, quotas). Client URI/token must match the running deployment’s proxy address and auth settings. Do not change production config casually from a skill-driven edit; prefer documenting the key and letting the user confirm.

## When to switch skills

- Instance is not running → `milvus-local-dev`
- Need natural-language tool calls over MCP → `milvus-mcp`
- Changing Milvus server code → `milvus-contribute`
