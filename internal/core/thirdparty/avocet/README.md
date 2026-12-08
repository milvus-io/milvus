# Avocet

An independent C++20 library for scalar index engines, incubated in
`internal/core/thirdparty/avocet`. Its native C++ API uses the `avocet` namespace.
The directory can later become its own repository without depending on Milvus
production headers or its build system.

The [module layout and dependency rules](docs/architecture.md#source-modules) describe
where implementations and tests belong. Public headers stay under `include/avocet`.

The base library registers Resident only. Additional implementations register
through the generic extension API before the first build/open. Unregistered IDs
and unsupported persisted formats fail explicitly; there is no automatic fallback.
Build selection uses `avocet_backend`, then the legacy `avocet_build_mode` key;
with neither key supplied, it selects `resident`. The typed `BuildSpec::read_policy`
is a shared-component residency input, not a backend selector. The selected built-in backend
owns that layout and validates any conflicting legacy selection. Custom backends
receive all options unchanged and own their validation.
Loading selects a compatible registered backend from the file. Optional selectors
in `LoadConfig::options` must all name registered backends supporting that file;
`avocet_backend` selects the implementation when supplied. Unknown IDs fail with
`Unsupported`, incompatible selections with `DataFormatBroken`. Hosts that inspect
headers before allocating resources can call `ValidateInvertedIndexBackend`;
this checks selection only, without payload reads or cache admission. All load
parameters remain available to the backend through `LoadConfig::options`.

Milvus accepts an optional `MILVUS_INDEX_BACKEND_CMAKE` file, empty by default.
That integration file owns additional libraries, sources and registration.

See [packaging](docs/packaging.md) for the base SDK.
Public types describe component residency through `ReadPolicy`, not backend IDs.

C++ sources, headers and tests use the repository root `.clang-format`, shared
with Milvus segcore. Use clang-format 15; `internal/core/run_clang_format.sh`
includes Avocet in the normal Milvus formatting pass.
Keep one blank line between function definitions. Within a function, separate
distinct steps such as validation, preparation, processing and result publication
with blank lines; keep related statements together. The shared formatter preserves
these logical paragraphs but does not infer them.
Add short comments where ownership, encoding constraints, failure recovery or a
test fixture's purpose cannot be understood from the statements alone.

C++ unit tests use GoogleTest from Milvus's `internal/core/conanfile.py`.
Enable `AVOCET_BUILD_TESTS` in an existing build configured with those Conan
dependencies; it defaults to enabled when Milvus builds its unit tests. Tests
remain separate executables because allocation and I/O fault injection use
process-wide linker wrappers. CTest runs each executable, while GoogleTest
provides case filtering and XML reports, for example:

```bash
ctest --test-dir <build-dir> -R '^avocet_' --output-on-failure
<test-dir>/avocet_storage_extension_test --gtest_list_tests
<test-dir>/avocet_storage_extension_test --gtest_filter=* --gtest_output=xml:posting.xml
```



## Public lifecycle

Milvus Index uses `avocet::InvertedIndex<Key>`, and each request uses an
`InvertedIndexView<Key>`. A registered backend assembles build, open and query
components behind this facade. Milvus retains field semantics, validity,
NULL/NOT IN, tokenization, gram selection, JSON routing and raw-value verification.
See the [C++ interface](docs/cpp-api.md) and [architecture](docs/architecture.md).

Build with `InvertedIndexBuilder`, write components or consume `IndexBuildResult`
through `IntoIndex`, create a View, query, and release through RAII. The Index owns
its implementation and input lifetime; the View retains that Index and borrows
the request context. Query inputs live through Execute. View creation does no
source I/O. Resident pins remain with the opened index, and queries borrow bytes.

Numeric Resident uses sorted blocks: up to 1024 distinct terms use global binary
search over pinned bytes; larger dictionaries use first-key and block searches.
Legacy nonuniform blocks retain the two-level search. Bytes/Utf8 Resident defaults
to BlockTree, with FST as an explicit build choice. Small numeric and byte-string
dictionaries can inline within the build budget; bool uses a presence mask.
Positions remain in their own component. Old numeric BlockTree files remain readable.

The native interface supports numeric IN/Range/NumericRange and Bytes/Utf8
IN/Range/Prefix/Suffix/Contains/LIKE/Regex, plus Utf8 Fuzzy/Match/Phrase.
See the [numeric inline](docs/inline-numeric-terms-format.md),
[byte inline](docs/inline-byte-directory-format.md) and
[component identities](docs/component-format-identity.md) contracts.

## Dependencies

- `milvus-common`: InputStream/OutputStream, operation context, errors and shared
  execution/cache facilities. The standalone default is common's LocalInputStream
  and LocalOutputStream; callers may supply other stream implementations.
- Build input uses typed document/key/token batches; their concrete layout is
  implemented as flat keys plus document offsets, with optional per-token uint32
  positions for Utf8. Arrow C Data Interface remains a possible batch representation, not
  an Avocet FFI requirement. Input adaptation must not force a duplicate column.

Avocet does not directly depend on milvus-storage or Arrow C++ I/O. Milvus supplies
common Stream adapters backed by milvus-storage and owns credentials/filesystem
configuration. The library target links common and RE2 (plus the existing Linux libaio
workaround). If Arrow is selected for batches, add only the needed
header/import dependencies without requiring Arrow I/O types.
Use a compatible common build and the same common runtime as the host.
The cache implementation requires common's batch `estimated_loading_usage` API,
fallible cell reclamation (`CacheSlot::supports_fallible_release`), metadata
accounting and per-call pin admission timeouts. Milvus builds common from the source revision and compatibility patch in
`internal/core/thirdparty/milvus-common`. Use matching headers and runtime libraries. Earlier
common revisions are not interchangeable. Local package builds do not establish
that every required binary is published for every supported platform.

Avocet batch pins explicitly use zero resource-admission wait, including when
Milvus's global loading timeout is unlimited. An unavailable batch returns the
existing resource error rather than retaining one entry while waiting for another.
This does not impose an I/O deadline or cancel another caller's shared read;
issued reads still drain before failure releases their pins.

Sources must implement positioned `InputStream::ReadAt` for metadata and
`ReadAtAsync` for cache loads; unsupported async streams fail without a sync fallback.
SliceTranslator overrides common's coroutine loading entry point. The private
`EntryReader::ReadAtAsync` waits for the source's asynchronous operation,
handles short reads and drains in-flight I/O before returning on cancellation.
This does not make a synchronous source nonblocking: the host stream must provide
that behavior. Keep streams and destination buffers alive until actual I/O ends.
For generic Arrow files, the host RemoteInputStream schedules ReadAt on the file's
IO executor directly into the existing destination; it no longer requests a separate
Arrow payload Buffer. Native ReadAtAsyncInto remains unchanged. Queued IO-context
cancellation completes the future, while started IO drains before completion.
This removes the adapter's payload copy, not SDK-internal allocations or blocking
syscalls on IO workers.
The private `CachedStorage::PrepareAsync` / `PrepareAllAsync` APIs also await the
combined entry loads without blocking their caller executor. They drain issued
loads before reporting cancellation and retain the existing complete-CRC checks.
Synchronous query preparation keeps its existing future scheduling path.
`OpenInvertedIndexAsync` now awaits directory preparation and, for Resident,
complete component preparation before binding the immutable engine. The Task owns
source/config and borrows the operation context until completion; synchronous Open
keeps its existing signature and shares validation. The inverted, text, and ngram
Loader coroutines await this API. The text artifact's synchronous
entry point remains synchronous. Sidecars and resource inspection also await their
source reads in async loading; local file setup/reclamation and CPU scans remain
synchronous.


## Build and check

Provide CMake package configurations for common and its dependencies. For example,
with a Conan toolchain generated for the host's dependency graph:

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_TOOLCHAIN_FILE=/path/to/generators/conan_toolchain.cmake
cmake --build build --parallel 16
(cd build && . /path/to/generators/conanrun.sh && ctest --output-on-failure)
```

For an existing CMake dependency prefix, use `-DCMAKE_PREFIX_PATH=...` instead.
The target can also be consumed with `add_subdirectory` and linked as
`avocet::avocet`. A parent may supply `milvus-common::milvus-common` instead of
finding an installed package. For local verification with the required common
source revision, the parent CMake project uses:

```cmake
add_subdirectory(/path/to/milvus-common common)
target_include_directories(milvus-common PUBLIC /path/to/milvus-common/include)
target_link_libraries(milvus-common PUBLIC atomic) # Linux source-build dependency
add_library(milvus-common::milvus-common ALIAS milvus-common)
add_subdirectory(/path/to/avocet avocet)
```

Set `AVOCET_BUILD_TESTS=ON` and `WITH_COMMON_UT=OFF` for this parent build.
At test time, prepend its `common` build directory to `LD_LIBRARY_PATH` after
activating the dependency runtime; loading the installed older common is invalid. Tests default on only for standalone
builds. Dependencies are supplied by the caller; configuration never downloads or
builds them. The installable base SDK is described in [packaging](docs/packaging.md).
After relocating sources, configure a fresh build directory; old CMake caches
contain the previous absolute source path.
Linux also requires libaio for the current Folly package. Activate the dependency
runtime environment before testing so transitive shared libraries can be found.
