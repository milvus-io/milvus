# Avocet

Avocet is a C++20 scalar index library. Feed it Arrow arrays in row order,
then ask a [searcher](docs/api.md#invertedsearcher) to write matching row IDs
to your bitmap or return a [count](docs/api.md#countcollector).

**What you can run here.** The contract tests use a recording backend to
check input validation, ownership transfers and error handling. This
framework revision includes no production backend. File storage and directory
decoding return `NotImplemented`.

## Using the library

Link `avocet::avocet` and include [`avocet/inverted_index.h`](include/avocet/inverted_index.h).
Create an `InvertedIndex<Key>::Writer`, append batches with `AddRows` and
call `Finish` once. The writer keeps the finished build for `WriteTo`
or transfers it to an index through `IntoIndex`.
Choose a stream or a [directory of named streams](docs/api.md#directories)
at write time. To query a saved index, pass the corresponding `IndexFile`
or `ReadDirectory` handle to `InvertedIndex<Key>::Open`.
Both paths return the same `InvertedIndex<Key>` type. Use its `Query`
type and create a searcher per request. A host can keep a mix of index
types in a `std::vector<std::shared_ptr<avocet::Index>>`.

See [which headers to include](docs/api.md#which-headers-do-i-need) for
family-independent code. Applications can [select an available backend](docs/api.md#backend-selection).
Registration belongs to the library.

## Choose a starting point

| Goal | Read |
| --- | --- |
| Look up a public type or method | [C++ API reference](docs/api.md) |
| Use Avocet directly | [Build, save, reopen and query four integers](docs/example.md) |
| Write and load an encrypted file | [Key ownership](docs/api.md#filekey) and [Milvus adapter](docs/milvus.md#2-write-one-index-file) |
| Adapt Avocet to Milvus | [From a sealed text build to a request reader](docs/milvus.md) |
| Build an index or recover from a failed batch | [Build API](docs/api.md#indexwriterbase) and [recovery table](docs/api.md#failure-recovery) |
| Plan a query and manage request state | [Search API](docs/api.md#invertedindex) and [async lifetimes](docs/api.md#searchasync) |
| Understand the internal implementation | [Backend interfaces and registration](../../../../docs/design-docs/design_docs/20261106-scalar-index-library.md#internal-inverted-backends) |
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

Use the include paths supplied by `avocet::avocet`. CMake copies the public
headers from `include/avocet` into the build tree so applications cannot
reach `include/internal` through that target. The [test targets](tests/CMakeLists.txt)
check the SDK and internal headers separately.

- `avocet_sdk_test` compiles against the public library. Its
  [index contracts](tests/index_contract_test.cpp) check the application API,
  SDK header isolation and opaque handle boundaries.
- `avocet_internal_test` links the recording backend and registration code.
  The [shared tests](tests/internal) cover Arrow slices, component dispatch, validity
  encoding/decoding, internal file-key access and bounded writes. The [inverted tests](tests/inverted) cover
  Arrow input, the writer, validity, load metadata, backend selection, mixed index
  ownership and query validation/dispatch.
- `avocet_directory_test` sends components to recording sinks and opens the
  resulting buffers through a test reader. It covers shared and separate
  streams, directory ownership, sink failures, retries and metadata checks.
  Both public `WriteTo` overloads still report `NotImplemented` after preflight.
- [`avocet_module_dependencies`](tests/check_dependencies.cmake) checks
  direct includes. Shared code must stay independent of the inverted
  family, and storage must stay independent of the component contract.
- `avocet_registration_boundary` checks that the application archive omits
  backend registration on platforms with `nm`.

To run one group directly after a single-configuration build, use
`build/tests/avocet_internal_test --gtest_filter='InvertedWriter.*'`.
