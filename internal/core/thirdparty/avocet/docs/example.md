# Build, save and query an integer index

Which rows of `[7, 42, 7, 9]` satisfy `value IN (7, 9)`? We will build an
inverted index, discard the builder and its result, then answer the question
from the saved bytes. Rows 0, 2 and 3 should match.

```text
Arrow rows → builder → BuildResult → WriteTo → one file + properties
                                                     ↓
hits or count ← Searcher ← Index ← Open ← admission
```

The file in this example lives in a byte buffer. The same calls work with
a file stream. To give each part its own filename, see the optional
[.dict and .pst example](#one-file-per-component).

**Availability.** Running this example requires the integer backend and
file reader. This revision provides contracts and test fixtures.

Read the C++ blocks in steps 1–4 in order. They use `.value()` to stop on
errors. In a service, check each [`Result`](api.md#result)
and propagate its status.

## 1. Build from Arrow rows

The builder borrows each batch during `AddRows`. Set `row_count` to the
total across all batches. A successful [`Finish`](api.md#finish) consumes
the builder.

```cpp
#include <arrow/api.h>
#include <array>
#include <cstdint>
#include <memory>
#include <utility>

#include "avocet/inverted_index.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "filemanager/impl/MemoryOutputStream.h"

using Key = int64_t;
using Index = avocet::InvertedIndex<Key>;

std::unique_ptr<avocet::BuildResult<Key>> Build(const arrow::Array& rows) {
    auto builder = Index::Builder::Create(
        {.row_count = static_cast<uint64_t>(rows.length())}).value();
    builder->AddRows(rows, nullptr).value();
    return std::move(*builder).Finish(nullptr).value();
}
```

## 2. Write one file

[WriteTo](api.md#writeto) appends the whole index and returns its stored
size and properties. The caller closes the stream. Keep the returned
properties with this version of the file.

```cpp
using KeyHandle = std::shared_ptr<const avocet::FileKey>;

avocet::WrittenIndex Save(const avocet::BuildResultBase& built,
                          milvus::MemoryOutputStream& output,
                          const KeyHandle& key) {
    auto saved = built.WriteTo(output, nullptr, key.get()).value();
    output.Close();
    return saved;
}
```

An empty handle writes plaintext. To encrypt, obtain a new file key from
your key service and pass it to `Save`. Store its wrapped form separately.
A failed write or close leaves the build available for a [retry](api.md#failure-recovery)
with a fresh output stream.

## 3. Estimate and reopen

[EstimateResources](api.md#estimateresources) only needs the saved properties
and load settings. If the load fits, open the same file with those settings.
An encrypted file requires the key resolved from its saved key reference.

```cpp
std::shared_ptr<Index> Load(const avocet::WrittenIndex& saved,
                            const milvus::MemoryOutputStream& output,
                            KeyHandle key) {
    const avocet::LoadConfig config{};
    [[maybe_unused]] auto usage =
        Index::EstimateResources(saved.metadata, config).value();
    // This example admits the load immediately.
    const auto data = output.GetData();
    auto input = std::make_shared<milvus::MemoryInputStream>(
        data.data(), data.size());
    return Index::Open(avocet::IndexFile{input, std::move(key)},
                       config, nullptr).value();
}
```

`MemoryInputStream` borrows the bytes. Keep `output` alive and unchanged
until the index, its searchers and pending reads have finished.

## 4. Query the reloaded index

Create a [searcher](api.md#createsearcher) per request. The caller owns the output words.
Bit zero is row 0, so the low four bits should be `1101`. The example
runs the same query twice to show both outputs. When only the count is
needed, use [CountCollector](api.md#countcollector) alone.

```cpp
bool RoundTrip(KeyHandle key = {}) {
    arrow::Int64Builder values;
    if (!values.AppendValues({7, 42, 7, 9}).ok())
        return false;
    auto rows = values.Finish().ValueOrDie();

    milvus::MemoryOutputStream output;
    auto built = Build(*rows);
    auto saved = Save(*built, output, key);
    built.reset();
    auto index = Load(saved, output, key);
    auto searcher = index->CreateSearcher(nullptr).value();

    const std::array<Key, 2> wanted{7, 9};
    std::array<uint64_t, 1> hits{};
    searcher->Search(avocet::In<Key>{wanted},
                     avocet::BitmapCollector{{hits, 4}}).value();
    const auto count =
        searcher->Search(avocet::In<Key>{wanted}, avocet::CountCollector{}).value();
    return hits[0] == 0b1101 && count == 3;
}
```

`RoundTrip()` writes plaintext. To test the encrypted path in one process,
call `RoundTrip(avocet::FileKey::FromBytes(binary_key).value())` with a
16-, 24- or 32-byte file key. A service must check the result, clear the
original buffer and stop on key errors. The [Milvus example](milvus.md#2-write-one-index-file)
shows how the writer and loader obtain their handles independently.

For immediate queries, call `std::move(*built).IntoIndex(nullptr).value()`
after `Build`. This consumes the result and skips serialization. In both
paths, `CreateSearcher` returns a pointer to the common search interface.
The inverted searcher keeps the index alive for the request.

For a standalone run, save the C++ blocks above as
`examples/round_trip.cpp` and append the following entry point.
[Runtime setup](../examples/support/runtime.h) runs once per process.
Milvus already provides its own process initialization.

```cpp
#include "support/runtime.h"

int main() {
    example::InitializeRuntime();
    return RoundTrip() ? 0 : 1;
}
```

## One file per component

This optional adapter links `avocet::extensions` and includes
[`avocet/inverted/multi_file.h`](../extensions/include/avocet/inverted/multi_file.h).
The single-file example above needs only `avocet::avocet`.

[The multi-file example](../examples/multi_file.cpp) saves the index
to a new directory, exits, then opens it from another process. It keeps
the same first four rows and adds 1,020 distinct values above 100. The
query still matches only rows 0, 2 and 3.

```text
demo/
├── index.dir     index_directory
├── index.dict    dictionary
├── index.pst     postings
└── index.json    file lengths, CRC-32C checksums and Avocet properties
```

The adapter publishes only a complete set of files. It receives plaintext
and owns checksums and any encryption of the separate files. For Avocet
file encryption use the single-file path above.

1. **Write.** `inverted::WriteFiles(*built, write, ctx)` invokes `write`
   with a logical name and a producer. Open the corresponding output stream,
   call `produce(output)` once, close it and record its size and checksum.
2. **Publish.** After `inverted::GetFileMetadata(*built)` succeeds, save
   the properties alongside those records. Rename the temporary catalog to
   `index.json`. On failure retry with a fresh directory.
3. **Reopen.** Pass the saved properties to `Index::EstimateResources`.
   Call `inverted::OpenFiles<Key>(read, config, ctx)`. For each requested name,
   `read` looks up the catalog record and returns a stream, offset, length
   and checksum in a `FileRange`. Return `std::nullopt` for absent names.
   Avocet checks which files are required.
4. **Query.** Create a searcher and run `value IN (7, 9)`. The query process
   needs only the published directory.

For a positioned text index the same convention could use `index.pos`
for `positions` and `index.validity` for saved row validity.

### Run the examples

From a parent CMake project that already includes Avocet, set
`AVOCET_DIR` to the Avocet source directory. The disk example uses
nlohmann/json for its catalog.

```cmake
add_executable(round_trip "${AVOCET_DIR}/examples/round_trip.cpp")
target_link_libraries(round_trip PRIVATE avocet::avocet)

find_package(nlohmann_json CONFIG REQUIRED)
add_executable(multi_file "${AVOCET_DIR}/examples/multi_file.cpp")
target_link_libraries(multi_file PRIVATE avocet::extensions nlohmann_json::nlohmann_json)
```

```sh
cmake --build build --target round_trip multi_file
./build/round_trip
./build/multi_file write demo
./build/multi_file query demo
```

The first program exits successfully if the bitmap is `1101`. The last
command prints the matching row IDs, one per line.

```text
0
2
3
```
