# Proxy DQL

Proxy routes public Search, HybridSearch, Query and ExplainSearch directly to `queryclient.ViewQueryClient`. The RPC handler owns admission, request registration, cancellation and reporting. The client binds metadata, plans and executes reads. Delete and Upsert call the client directly for mutation reads.

This package supplies collection and partition statistics tasks, request parameter keys and helpers used by other Proxy code. Statistics can call the low-level QueryView shard statistics interface.

The [QueryView client design](../../../docs/design-docs/design_docs/qviews/query/query_client.md) describes read planning, retries, retained reads and lifecycle ownership.
