# Build, save and query an integer index

Which rows of `[7, 42, 7, 9]` satisfy `value IN (7, 9)`? We will build an
inverted index, discard the writer, then answer the question
from the saved bytes. Rows 0, 2 and 3 should match.

```text
Arrow rows → AddRows → Finish → WriteTo → one file + properties
                                                     ↓
hits or count ← Searcher ← Index ← Open ← admission
```

The file in this example lives in a byte buffer. The same calls work with
a file stream. To publish named files instead, pass a fresh
[`WriteDirectory`](api.md#directories) to `WriteTo` and a shared
`ReadDirectory` for the same publication to `Open`. The build and
query steps stay the same.

**Availability.** Running this example requires the integer backend and
file reader. This revision provides contracts and test fixtures.

Read the C++ blocks in steps 1–4 in order. They use `.value()` to stop on
errors. In a service, check each [`Result`](api.md#result)
and propagate its status.

## 1. Build from Arrow rows

The writer borrows each batch during `AddRows`. Set `row_count` to the
total across all batches. After [`Finish`](api.md#finish) the same writer
owns the completed build.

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

std::unique_ptr<Index::Writer> Build(const arrow::Array& rows) {
    auto writer = Index::Writer::Create(
        {.row_count = static_cast<uint64_t>(rows.length())}).value();
    writer->AddRows(rows, nullptr).value();
    writer->Finish(nullptr).value();
    return writer;
}
```

## 2. Write one file

[WriteTo](api.md#writeto) appends the whole index and returns its stored
size and properties. The caller closes the stream. Keep the returned
properties with this version of the file.

```cpp
using KeyHandle = std::shared_ptr<const avocet::FileKey>;

avocet::WrittenIndex Save(const avocet::IndexWriterBase& writer,
                          milvus::MemoryOutputStream& output,
                          const KeyHandle& key) {
    auto saved = writer.WriteTo(output, nullptr, key.get()).value();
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
    auto writer = Build(*rows);
    auto saved = Save(*writer, output, key);
    writer.reset();
    auto index = Load(saved, output, key);
    auto searcher = index->CreateSearcher(nullptr).value();

    const std::array<Key, 2> wanted{7, 9};
    std::array<uint64_t, 1> hits{};
    const Index::Query query = avocet::In<Key>{wanted};
    searcher->Search(query, avocet::BitmapCollector{{hits, 4}}).value();
    const auto count =
        searcher->Search(query, avocet::CountCollector{}).value();
    return hits[0] == 0b1101 && count == 3;
}
```

`RoundTrip()` writes plaintext. To test the encrypted path in one process,
call `RoundTrip(avocet::FileKey::FromBytes(binary_key).value())` with a
16-, 24- or 32-byte file key. A service must check the result, clear the
original buffer and stop on key errors. The [Milvus example](milvus.md#2-write-one-index-file)
shows how the writer and loader obtain their handles independently.

For immediate queries, call `std::move(*writer).IntoIndex(nullptr).value()`
after `Build`. This consumes the finished writer and skips serialization. In both
paths, the resulting `InvertedIndex<int64_t>` creates an
`InvertedSearcher<int64_t>` that keeps the index alive for the request.
