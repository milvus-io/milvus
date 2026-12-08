# Avocet scalar index library

Avocet provides an independent C++20 scalar index library. Milvus integrates its build, open and query interfaces while retaining Tantivy through a scoped reader wrapper.

The built-in resident backend loads index components before querying. Numeric range queries and text conjunctions reuse the library's dictionary, posting and position components. Public options use string keys and values; unknown backend IDs fail explicitly.

The host owns cache configuration and supplies component input/output and query context. Generic extension interfaces allow implementations to register before the first build or open without adding implementation-specific dependencies to Milvus.

See the Avocet README and public headers under `internal/core/thirdparty/avocet` for the current interfaces. This change includes resident integration, cancellation and error propagation tests.
