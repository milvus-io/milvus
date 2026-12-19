# Avocet

Avocet is a C++20 scalar index library. Feed it Arrow arrays in row order,
then use a predicate to write matching row IDs into a bitmap you own.

**What you can run here.** The contract tests use a recording backend to
check input validation, ownership transfers and error handling. To build
an index, register a backend for your key type. This revision ships no
production backend. Persistent inspection returns `NotImplemented`.

## Choose a starting point

| Goal | Read |
| --- | --- |
| Follow four rows from tokens to a bitmap | [Text and phrase example](docs/example.md) |
| Build an index or recover from a failed batch | [Build API](docs/api.md#build-through-the-shared-interfaces) and [recovery table](docs/api.md#build-results-and-failures) |
| Plan a query and manage request state | [Search API](docs/api.md#search-an-open-index) and [async lifetimes](docs/api.md#asynchronous-queries) |
| Implement an inverted backend | [Backend interfaces](include/avocet/inverted/backend.h) and [component I/O](docs/api.md#component-io) |
| Understand the design | [Lifecycle and ownership](../../../../docs/design-docs/design_docs/20261106-scalar-index-library.md) |

## Build and test

Use a C++20 compiler and CMake 3.24 or later. CMake must be able to find
`milvus-common`, Apache Arrow and GoogleTest. On Linux, install the libaio
development package as well. Run these commands from the Avocet directory.

```sh
cmake -S . -B build -DAVOCET_BUILD_TESTS=ON
cmake --build build --parallel
ctest --test-dir build --output-on-failure
```

Link the static target `avocet::avocet` from the host application. Building
Avocet alone leaves Milvus index selection unchanged.
