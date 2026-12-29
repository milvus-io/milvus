# Bind Avocet to the Milvus index contracts

Follow a sealed text field from a DataNode build to a QueryNode phrase
query. Each document represents one segment row. The worker can exit
before the query node receives the file identity, schema and load settings.

**Current implementation.** Milvus uses Tantivy for this path. The
[`BuildSessionTest.TextFieldUsesTextFamilyAndSchemaAnalyzer`](../../../src/indexbuilder/BuildSessionTest.cpp)
test builds a packed V3 text artifact, reloads it and queries a reader.
The Avocet bindings below are proposed adapter code. This PR supplies
the Avocet contracts and test doubles. It leaves the Milvus
registries, persisted formats and query execution unchanged.

For standalone use, see the [integer example](example.md). For method
signatures and ownership rules, see the [C++ API reference](api.md).

## From field values to hits

```text
DataNode                                          Avocet
  IArtifactBuilder::Build(input) ───────────────► AddRows → Finish
  publisher requests a file key
  raw output stream + file key ─────────────────► WriteTo
  commit object ◄──────────────────────────────── size, mode, properties
  publish version, object, properties and wrapped key
                            │
QueryNode                   ▼
  plan with properties ─────────────────────────► EstimateResources
  LoaderEntry::Load → IIndex + cache slot
  warmup, Prefetch or first access
    unwrap key and pass raw input stream ───────► Open → shared InvertedIndex<Utf8>
  IIndex::CreateReader(ctx) → request reader
    ITextMatchReader::PhraseMatchQuery ─────────► CreateSearcher → Search
    INullReader::IsNotNull ◄───────────────────── Validity
```

The example uses one immutable file per index. For a
[directory](api.md#directories), the publisher provides a fresh output per
logical name. It can close a stream in `FinishOutput` and release that
file's buffers. It commits all objects before publishing the set. If loading
requires a storage layout selector, persist it with the file mapping in
the host publication record (for example, a manifest) and carry it in the
load request. The loader constructs an `IndexFile` or a `ReadDirectory`
from that record. File count alone cannot distinguish the two. A directory
can resolve several names to slices of one object. Neither the Avocet
properties nor the backend select the host layout. This proposal adds no
Milvus wire or manifest fields.

Milvus resolves the file identity, enforces collection policy and owns the
key service. Avocet selects byte ranges, issues reads and handles file
encryption. The Milvus request reader holds a storage pin and creates an
Avocet searcher on the pinned `InvertedIndex<Utf8>`. The immutable
index already serves as the read handle.

| Milvus contract | Avocet state or operation | Lifetime |
| --- | --- | --- |
| [`IArtifactBuilder<Input>`](../../../src/index/contracts/build/IArtifactBuilder.h) | `InvertedIndexWriter<Utf8>` | One build |
| [`storage::Artifact`](../../../src/storage/artifact/Artifact.h) | Finished `InvertedIndexWriter<Utf8>` | Through serialization and retries |
| [`IndexLoader`](../../../src/index/IndexLoader.h) | Index file and load config | One index construction |
| [`IIndex`](../../../src/index/contracts/IIndex.h) | Cache slot for the shared Avocet index | One published version |
| [`IIndexReaderBase`](../../../src/index/contracts/query/IIndexReaderBase.h) | Storage pin and `InvertedSearcher<Utf8>` on demand | One request |

## 1. Build one document per row

The field analyzer produces the following input. Preserve positions,
including gaps left by removed words. Row IDs stay aligned with the
original field even when a document contributes no terms.

| Row | Field value | Arrow list of (term, position) |
| --- | --- | --- |
| 0 | `red fox jumps` | `[(red, 0), (fox, 1), (jumps, 2)]` |
| 1 | `red quick fox` | `[(red, 0), (quick, 1), (fox, 2)]` |
| 2 | NULL | null list |
| 3 | empty string | empty list |

Milvus selects the text family and supplies the field analyzer through
[the build adapter](../../../src/indexbuilder/IndexBuildCapiAdapter.cpp).
The current [text builder](../../../src/index/scalar/text/TextIndexBuilder.h)
implements `IArtifactBuilder<ScalarBuildInput<std::string_view>>`.
An Avocet implementation would use the same contract.

Inside the consuming `Build(input) &&` call, sum the batch lengths, check
each batch's validity before reading its strings, and analyze each valid
value. Emit `List<Struct<term: String, position: UInt32>>` batches. The
following code shows the Avocet calls for the four rows in one batch.

```cpp
#include <arrow/api.h>
#include <array>
#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "avocet/inverted_index.h"
#include <openssl/crypto.h>
#include "common/EasyAssert.h"
#include "folly/ScopeGuard.h"
#include "index/Families.h"
#include "index/contracts/Registry.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/ITextMatchReader.h"
#include "storage/KeyRetriever.h"
#include "storage/PluginLoader.h"

using Text = avocet::Utf8;
using Inverted = avocet::InvertedIndex<Text>;

avocet::Result<std::unique_ptr<Inverted::Writer>>
BuildTokens(const arrow::Array& tokens, avocet::Properties options,
            milvus::OpContext* ctx) {
    auto created = Inverted::Writer::Create(
        {.row_count = static_cast<uint64_t>(tokens.length()),
         .with_positions = true,
         .store_validity = true,
         .options = std::move(options)});
    if (!created)
        return folly::makeUnexpected(std::move(created).error());
    auto writer = std::move(created).value();
    auto added = writer->AddRows(tokens, ctx);
    if (!added)
        return folly::makeUnexpected(std::move(added).error());
    auto finished = writer->Finish(ctx);
    if (!finished)
        return folly::makeUnexpected(std::move(finished).error());
    return writer;
}
```

For multiple batches, create one writer with the total row count, call
`AddRows` per batch and finish once. Move the returned
`unique_ptr<Inverted::Writer>` into the adapter that implements
`storage::Artifact` and return the artifact to the session.
It retains no borrowed field values. The adapter passes the build
options through to Avocet. It does not assemble the dictionary, postings
or positions itself.

Milvus already has a [builder registry](../../../src/index/contracts/Registry.h)
keyed by family and input type. The text factory would select a Tantivy
or Avocet builder for `kText`. The choice of engine must survive reload,
even if the current build default changes.

## 2. Write one index file

The Avocet artifact owns the finished writer. At publication time the
Milvus adapter asks the collection service for a fresh file key. Only the
resolved binary key reaches [WriteTo](api.md#writeto). The adapter keeps
the wrapped key with the published version. This example follows a
collection that requires encryption. A failed key lookup aborts the write.

```cpp
using KeyHandle = std::shared_ptr<const avocet::FileKey>;

avocet::Result<KeyHandle> TakeFileKey(std::string raw) {
    auto clear = folly::makeGuard([&] {
        OPENSSL_cleanse(raw.data(), raw.size());
    });
    return avocet::FileKey::FromBytes(raw);
}

struct Publication {
    avocet::WrittenIndex saved;
    std::string key_metadata;
};

avocet::Result<Publication>
WriteText(const avocet::IndexWriter& writer, milvus::OutputStream& raw,
          const CPluginContext& collection, milvus::OpContext* ctx) {
    using namespace milvus::storage;
    auto plugin = PluginLoader::GetInstance().getCipherPlugin();
    if (!plugin)
        throw milvus::SegcoreError(milvus::Unsupported, "Missing cipher plugin");
    auto [handle, wrapped] =
        plugin->GetEncryptor(collection.ez_id, collection.collection_id);
    if (!handle || wrapped.empty() || wrapped.find('\0') != std::string::npos)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Invalid file key response");

    auto key = TakeFileKey(handle->GetKey());
    if (!key)
        return folly::makeUnexpected(std::move(key).error());
    auto reference = EncodeKeyMetadata(collection.ez_id,
                                       collection.collection_id,
                                       std::move(wrapped));
    auto saved = writer.WriteTo(raw, ctx, key->get());
    if (!saved)
        return folly::makeUnexpected(std::move(saved).error());
    return Publication{std::move(*saved), std::move(reference)};
}
```

Commit the raw stream and publish its immutable identity, engine marker,
`saved.bytes`, `saved.encrypted`, `saved.metadata` and `key_metadata`
together. On a stream or plugin exception, or a failed `Result`, discard
the attempt and preserve the error at the Milvus boundary. Retry with a
fresh destination. Keep keys out of options, Avocet properties and logs.

The [ordinary collection context](../../../src/storage/PluginLoader.h)
retains the zone and collection IDs after plugin registration. It need
not retain a keyset. For an explicitly **bound keyset**, use
[GetWriterEncryptionParams](../../../src/storage/KeyRetriever.cpp) and
`KeyRetriever(&bound)` as a pair. For plaintext allowed by policy, omit
the key on both calls and publish no key reference.

The file key protects the final index. Temporary build files, spilled
input, plaintext caches and publication metadata need separate controls.
A deployment that disallows plaintext scratch should disable those paths
or provide protected storage before starting the build.

### What needs to change in Milvus

[BuildSession::Publish](../../../src/indexbuilder/BuildSession.cpp) currently
calls `artifact.Serialize(*writer)` and `writer->Finish()` for a packed V3
artifact. [FileManager](../../../src/storage/FileManager.h) can select an
encrypting writer for the collection. Its `IsEncrypted()` describes that
outer writer. A native Avocet file needs a publisher that supplies a raw
stream and records the verified encryption state of the completed file.
The existing text namespace is `TextLog`. This proposal adds no storage
path or manifest field.

A compatibility adapter can store one opaque payload with
[`WriteEntry("avocet", fd, size)`](../../../src/storage/IndexEntryWriter.h)
where collection policy permits a plain outer container. The existing
[entry reader](../../../src/storage/IndexEntryReader.h) streams a whole
entry. Its destination offset does not select a source range. Such an
adapter must stage the payload or expose a verified bounded stream with
an explicit integrity contract. Applying V3 encryption on top of Avocet
would add another layer of encryption and prevent direct range access.
Never disable collection encryption checks to force this path.

## 3. Plan the load and create the index owner

[TextMatchIndexLoader](../../../src/segcore/indexing/TextMatchIndexLoader.cpp)
resolves the file and prepares `IndexCacheConfig`. Select the engine from
the trusted publication record. For the Avocet marker, pass the saved
properties through unchanged. If several Avocet families are possible,
call [GetIndexFamily](api.md#getindexfamily) first. The text example
already knows the family and key type.

```cpp
avocet::Result<void>
PlanText(const avocet::Properties& metadata, const avocet::LoadConfig& config,
         milvus::index::IndexCacheConfig& cache) {
    auto usage = Inverted::EstimateResources(metadata, config);
    if (!usage)
        return folly::makeUnexpected(std::move(usage).error());
    cache.loaded_usage = usage->resident;
    cache.loading_overhead = usage->private_overhead;
    cache.shared_loading_overhead = usage->shared_overhead;
    return folly::unit;
}
```

Use both memory and file bytes. Preserve the same settings for `Open`.
A cache that admits individual reads already accounts for their buffers.
Do not charge them again in the outer slot.

Planning before file I/O requires carrying the properties with the file
identity. Today's `ArtifactStats` does not carry them. The current
[load input](../../../src/index/IndexLoadInput.h) also needs a way to
transport the immutable object reference and trusted key metadata.
[LoaderEntry::Load](../../../src/index/LoaderEntry.cpp) dispatches to
the selected loader. The [text loader](../../../src/index/scalar/text/TextIndexLoader.cpp)
creates a cache slot and returns an `IIndex`. An Avocet adapter would use
the same ownership pattern and reject invalid Avocet publications.

## 4. Open the file when the cache needs storage

The load callback runs at warmup, prefetch or first use. Authenticate the
publication and check the expected mode, file identity, size, collection
and zone before looking up a key. A loader can retain the wrapped key
reference for reloads. Resolve a fresh handle per load attempt.

```cpp
avocet::Result<std::shared_ptr<Inverted>>
OpenText(std::shared_ptr<milvus::InputStream> raw,
         const std::string& key_metadata, const CPluginContext& collection,
         const avocet::LoadConfig& config, milvus::OpContext* ctx) {
    using namespace milvus::storage;
    auto scope = DecodeKeyMetadata(key_metadata);
    if (!scope || scope->ez_id != collection.ez_id ||
        scope->collection_id != collection.collection_id ||
        !scope->key || !*scope->key ||
        EncodeKeyMetadata(scope->ez_id, scope->collection_id, scope->key) !=
            key_metadata)
        throw milvus::SegcoreError(milvus::DataFormatBroken,
                                   "Invalid file key reference");

    auto key = TakeFileKey(KeyRetriever().GetKey(key_metadata));
    if (!key)
        return folly::makeUnexpected(std::move(key).error());
    return Inverted::Open(avocet::IndexFile{std::move(raw), std::move(*key)},
                          config, ctx);
}
```

The stream provides concurrent positioned reads. A native file starts at
offset zero. For a verified subrange, fill `IndexFile::offset` and
`length` with the bounds of the entire Avocet payload. All subsequent
offsets, block sizes, tags and read scheduling belong to Avocet.
[OpenAsync](api.md#open) owns the stream and key handle while it runs.
Use the load attempt's context and release its reservation on failure.

## 5. Execute a query through a Milvus reader

The query engine works with the [Milvus contracts](../../../src/index/contracts/README.md).
It can use the same call site with either engine. This example assumes
the planner selected a row-domain text index with both reader interfaces.

```cpp
bool CheckText(const milvus::index::IndexPtr& index, milvus::OpContext* ctx) {
    auto reader = index->CreateReader(ctx);
    const auto& text =
        dynamic_cast<const milvus::index::ITextMatchReader&>(*reader);
    const auto& nulls =
        dynamic_cast<const milvus::index::INullReader&>(*reader);

    auto term = text.MatchQuery("red", 1);
    auto phrase = text.PhraseMatchQuery("red fox", 0);
    auto valid = nulls.IsNotNull();
    auto bits = [](const milvus::TargetBitmap& bitmap) {
        unsigned word = 0;
        for (unsigned row = 0; row < 4; ++row)
            if (bitmap[row])
                word |= 1u << row;
        return word;
    };
    return reader->Count() == 4 && term.size() == 4 && phrase.size() == 4 &&
           valid.size() == 4 && bits(term) == 0b0011 &&
           bits(phrase) == 0b0001 && bits(valid) == 0b1011;
}
```

[TextIndexReader](../../../src/index/scalar/text/TextIndexReader.cpp)
shows the ownership pattern. `IIndex::Metadata()` returns known capabilities,
domain, value type and optional count without I/O. `CreateReader(ctx)`
retains that version and borrows the request context. It opens no files
and takes no storage pin.

An Avocet-backed reader would retain the storage pin on first use, create
a request-local searcher with `index->CreateSearcher(ctx)` on the Avocet
index, and reuse it for sequential calls. Analyze the query with the same
field analyzer as the documents. For these two queries the analyzer yields
the following calls.

```cpp
avocet::Result<void>
SearchText(const Inverted& index, milvus::OpContext* ctx,
           avocet::BitmapView term_hits, avocet::BitmapView phrase_hits) {
    const std::array<std::string_view, 1> term{"red"};
    const std::array<std::string_view, 2> phrase{"red", "fox"};
    const std::array<uint32_t, 2> offsets{0, 1};
    auto request = index.CreateSearcher(ctx);
    if (!request)
        return folly::makeUnexpected(std::move(request).error());
    auto& searcher = **request;
    auto hit = searcher.Search(avocet::Match{term, 1}, {term_hits});
    if (!hit)
        return hit;
    return searcher.Search(avocet::Phrase{phrase, offsets, 0}, {phrase_hits});
}
```

Pass a one-word array with `bit_count = 4` for each output. Copy the four
hit bits into a `milvus::TargetBitmap` of size `reader->Count()` after the
search succeeds. Discard partial output on failure. For `INullReader`,
read the stored `Validity()` view from the same index version. Bit zero is row 0.

| Reader operation | Bits | Row IDs |
| --- | --- | --- |
| `MatchQuery("red", 1)` | `0011` | 0, 1 |
| `PhraseMatchQuery("red fox", 0)` | `0001` | 0 |
| `IsNotNull()` | `1011` | 0, 1, 3 |

A [CountCollector](api.md#countcollector) search for `Match` with the term
`red` returns two distinct index hits in this example. The reader still
needs row IDs to apply Milvus visibility rules, combine predicates or
evaluate negation. The index count alone cannot answer a filtered SQL
`COUNT(*)` in those cases.

Row 1 has a gap between the query terms. Row 2 is unknown under negation.
Row 3 is valid and matches neither query. The
[expression evaluator](../../../src/exec/expression/UnaryExpr.cpp) combines
the hit and validity bitmaps. Release the searcher and its pin when the
request reader is destroyed. A later query creates its own reader.

This example exercises two text predicates. A complete
[`ITextMatchReader`](../../../src/index/contracts/query/ITextMatchReader.h)
implementation must also handle `FuzzyMatchQuery`. Only advertise
capabilities that the selected implementation supports. Growing indexes
and nested element coordinates have separate publication and projection
rules in the [index contracts](../../../src/index/contracts/README.md).
