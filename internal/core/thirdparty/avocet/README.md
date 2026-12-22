# Avocet

Avocet is a C++20 scalar index library. Feed it Arrow arrays in row order,
then ask a [searcher](docs/api.md#searcher) to write matching row IDs
to your bitmap or return a [count](docs/api.md#countcollector).

**What you can run here.** The contract tests use a recording backend to
check input validation, ownership transfers and error handling. This
framework revision includes no production backend. File storage and directory
decoding return `NotImplemented`.

## Using the library

Link `avocet::avocet` and include [`avocet/inverted_index.h`](include/avocet/inverted_index.h).
After `Finish`, use `WriteTo` to save the result or `IntoIndex` to query it
immediately. To query a saved index, call `InvertedIndex<Key>::Open`.
Both paths give you an index that creates a searcher for each request.

See [which headers to include](docs/api.md#which-headers-do-i-need) for
family-independent code. [Multi-file adapters](docs/api.md#multi-file-adapters)
and backend implementations link `avocet::extensions`.

## Choose a starting point

| Goal | Read |
| --- | --- |
| Look up a public type or method | [C++ API reference](docs/api.md) |
| Use Avocet directly | [Build, save, reopen and query four integers](docs/example.md) |
| Write and load an encrypted file | [Key ownership](docs/api.md#filekey) and [Milvus adapter](docs/milvus.md#2-write-one-index-file) |
| Save separate `.dict` and `.pst` files | [Map logical component names to files](docs/example.md#one-file-per-component) |
| Adapt Avocet to Milvus | [From a sealed text build to a request reader](docs/milvus.md) |
| Build an index or recover from a failed batch | [Build API](docs/api.md#indexbuilder) and [recovery table](docs/api.md#failure-recovery) |
| Plan a query and manage request state | [Search API](docs/api.md#index) and [async lifetimes](docs/api.md#searchasync) |
| Implement an inverted backend | [Backend interfaces and registration](../../../../docs/design-docs/design_docs/20261106-scalar-index-library.md#inverted-backend-extensions) and [multi-file adapters](docs/api.md#multi-file-adapters) |
| Understand the design | [Lifecycle and ownership](../../../../docs/design-docs/design_docs/20261106-scalar-index-library.md) |

## Build and test

Use a C++20 compiler and CMake 3.24 or later. CMake must be able to find
`milvus-common`, Apache Arrow, OpenSSL Crypto and GoogleTest. On Linux, install the libaio
development package as well. Run these commands from the Avocet directory.

```sh
cmake -S . -B build -DAVOCET_BUILD_TESTS=ON
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

Building Avocet alone leaves Milvus index selection unchanged.
