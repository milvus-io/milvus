// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "storage/AsyncLoadExecutor.h"
#include "index/test_utils/IndexCacheTestUtils.h"

#include <gtest/gtest.h>
#include "index/scalar/marisa/MarisaIndexReader.h"

#include "index/scalar/marisa/MarisaIndexLoader.h"
#include "index/test_utils/StorageTestUtils.h"

#include "folly/ScopeGuard.h"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <string>
#include <string_view>

#include "common/OpContext.h"
#include "index/Meta.h"
#include "storage/artifact/LocalDirectory.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/ScalarTestData.h"
#include <filesystem>
#include <variant>
#include <memory>
#include <utility>
#include "index/scalar/marisa/MarisaIndexLoader.h"
#include "index/test_utils/LoaderTestAccess.h"
#include "folly/coro/BlockingWait.h"
#include <cerrno>
#include <fcntl.h>
#include <fstream>
#include <sys/stat.h>
#include "index/Families.h"
#include <unistd.h>

namespace milvus::index::test {
namespace {

constexpr std::string_view kCsrFormatVersionMeta = "marisa_csr_format_version";
constexpr std::string_view kCsrNumKeysMeta = "csr_num_keys";

storage::ArtifactPtr
BuildMarisa(const ReaderBackend& backend) {
    ScalarTestData<std::string_view> data(
        {"alpha", "beta", "beta", "gamma", "delta"});
    if (backend.Nullable()) {
        data.validity.reset(3);
    } else {
        data.validity_present = false;
    }
    const ScalarTestInput<std::string_view> input(data);
    return backend.Build(input.View(), {.row_count = data.values.size()});
}

TestArtifactData
SerializedMarisa(std::string_view backend_name) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>(backend_name);
    auto artifact = BuildMarisa(backend);
    return SerializeV3(*artifact);
}

void
ExpectBetaRows(const IIndexReaderBase& reader) {
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<std::string_view>*>(&reader);
    ASSERT_NE(predicate, nullptr);
    const std::string_view key = "beta";
    const auto hits = predicate->In(1, &key);
    ASSERT_EQ(hits.size(), 5);
    EXPECT_TRUE(hits[1]);
    EXPECT_TRUE(hits[2]);
    EXPECT_EQ(hits.count(), 2);
}

TEST(MarisaIndexArtifactTest, EmbeddedNulSurvivesBothFormats) {
    for (const auto* name :
         {"MarisaVarcharNonNull", "MarisaVarcharNonNullMmap"}) {
        SCOPED_TRACE(name);
        const auto& backend =
            ScalarReaderBackends().Get<std::string_view>(name);
        ScalarTestData<std::string_view> data({"a",
                                               std::string("a\0b", 3),
                                               std::string("a\0c", 3),
                                               "",
                                               std::string("\0", 1)});
        data.validity_present = false;
        const ScalarTestInput<std::string_view> input(data);
        auto artifact = backend.Build(input.View(), {.row_count = 5});
        for (const bool packed : {false, true}) {
            SCOPED_TRACE(packed);
            auto reader = packed ? OpenV3(backend, SerializeV3(*artifact))
                                 : OpenV1V2(backend, SerializeV1V2(*artifact));
            const auto* predicate =
                dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
                    reader.get());
            const auto* values =
                dynamic_cast<const IScalarValueReader<std::string_view>*>(
                    reader.get());
            const auto* pattern =
                dynamic_cast<const IPatternMatchReader*>(reader.get());
            ASSERT_NE(predicate, nullptr);
            ASSERT_NE(values, nullptr);
            ASSERT_NE(pattern, nullptr);
            for (size_t row = 0; row < data.values.size(); ++row) {
                const std::string_view key = data.values[row];
                const auto hits = predicate->In(1, &key);
                EXPECT_EQ(hits.count(), 1);
                EXPECT_TRUE(hits[row]);
                ASSERT_TRUE(values->Lookup(row).has_value());
                EXPECT_EQ(*values->Lookup(row), data.values[row]);
            }
            const auto prefix = pattern->PatternMatch(
                std::string_view("a\0", 2), PatternOp::PrefixMatch);
            EXPECT_EQ(prefix.count(), 2);
            EXPECT_TRUE(prefix[1]);
            EXPECT_TRUE(prefix[2]);
        }
    }
}

TEST(MarisaIndexArtifactTest, LegacyRoundTripRebuildsCsr) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharMmap");
    auto artifact = BuildMarisa(backend);
    auto buffers = SerializeV1V2(*artifact);

    EXPECT_TRUE(buffers.entries.contains(MARISA_TRIE_INDEX));
    EXPECT_TRUE(buffers.entries.contains(MARISA_STR_IDS));
    EXPECT_FALSE(buffers.entries.contains(MARISA_CSR_INDEX));
    EXPECT_FALSE(buffers.entries.contains(MARISA_CSR_OFFSETS));

    auto reader = OpenV1V2(
        backend, buffers, {.row_count = 5, .values = Config::object()});
    artifact.reset();
    buffers = {};
    ASSERT_NE(reader, nullptr);
    ExpectBetaRows(*reader);
    const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
    ASSERT_NE(nulls, nullptr);
    EXPECT_EQ(nulls->IsNull().count(), 1);
}

TEST(MarisaIndexArtifactTest, V3MmapReaderOwnsPersistedState) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharMmap");
    auto artifact = BuildMarisa(backend);
    auto persisted = SerializeV3(*artifact);

    EXPECT_TRUE(persisted.entries.contains(MARISA_TRIE_INDEX));
    EXPECT_TRUE(persisted.entries.contains(MARISA_STR_IDS));
    EXPECT_TRUE(persisted.entries.contains(MARISA_CSR_INDEX));
    EXPECT_TRUE(persisted.entries.contains(MARISA_CSR_OFFSETS));
    EXPECT_EQ(persisted.metadata.at(std::string(kCsrFormatVersionMeta)), 1);
    EXPECT_GT(
        persisted.metadata.at(std::string(kCsrNumKeysMeta)).get<uint64_t>(), 0);

    auto storage =
        OpenV3Storage<MarisaIndexLoader>(backend, persisted, {.row_count = 5});
    const auto usage = storage->CellByteSize();
    auto index = std::make_shared<MarisaIndex>(std::move(storage));
    auto reader = index->CreateReader(nullptr);
    index.reset();
    artifact.reset();
    persisted.entries.clear();
    persisted.metadata.clear();
    ASSERT_NE(reader, nullptr);
    ExpectBetaRows(*reader);
    EXPECT_GE(usage.memory_bytes, 0);
    EXPECT_GT(usage.file_bytes, 0);
}

TEST(MarisaIndexArtifactTest, ValidityIsClassifiedAndSharedByReaders) {
    // 65 rows cross a bitmap word boundary.
    constexpr size_t kRows = 65;
    struct Case {
        const char* name;
        ValidityKind kind;
        std::function<bool(size_t)> valid;
    };
    const std::vector<Case> cases{
        {"AllValid", ValidityKind::AllValid, [](size_t) { return true; }},
        {"AllNull", ValidityKind::AllNull, [](size_t) { return false; }},
        {"Mixed", ValidityKind::Mixed, [](size_t row) { return row % 3 != 0; }},
        {"LastRowNull", ValidityKind::Mixed, [](size_t row) {
             return row + 1 != kRows;
         }}};
    for (const auto* name : {"MarisaVarchar", "MarisaVarcharMmap"}) {
        const auto& backend =
            ScalarReaderBackends().Get<std::string_view>(name);
        for (const auto& test : cases) {
            ScalarTestData<std::string_view> data(
                std::vector<ScalarTestValue<std::string_view>>(kRows, "beta"));
            for (size_t row = 0; row < kRows; ++row) {
                if (row % 2 == 0) {
                    data.values[row] = "alpha";
                }
                if (!test.valid(row)) {
                    data.validity.reset(row);
                }
            }
            const ScalarTestInput<std::string_view> input(data);
            auto artifact = backend.Build(input.View(), {.row_count = kRows});
            for (const bool packed : {false, true}) {
                SCOPED_TRACE(::testing::Message() << name << " " << test.name
                                                  << " packed=" << packed);
                auto first = packed ? OpenV3(backend,
                                             SerializeV3(*artifact),
                                             {.row_count = kRows})
                                    : OpenV1V2(backend,
                                               SerializeV1V2(*artifact),
                                               {.row_count = kRows,
                                                .values = Config::object()});
                const auto* nulls =
                    dynamic_cast<const INullReader*>(first.get());
                const auto* predicate = dynamic_cast<
                    const IScalarPredicateReader<std::string_view>*>(
                    first.get());
                ASSERT_NE(nulls, nullptr);
                ASSERT_NE(predicate, nullptr);

                const std::string_view key = "beta";
                const auto not_in = predicate->NotIn(1, &key);
                const auto is_null = nulls->IsNull();
                const auto is_not_null = nulls->IsNotNull();
                const auto shared = nulls->SharedValidity();
                ASSERT_EQ(not_in.size(), kRows);
                ASSERT_EQ(is_null.size(), kRows);
                ASSERT_EQ(is_not_null.size(), kRows);
                ASSERT_TRUE(shared.has_value());
                EXPECT_EQ(shared->kind, test.kind);
                EXPECT_EQ(shared->bits != nullptr,
                          test.kind == ValidityKind::Mixed);
                for (size_t row = 0; row < kRows; ++row) {
                    SCOPED_TRACE(row);
                    const bool valid = test.valid(row);
                    EXPECT_EQ(not_in[row], valid && row % 2 == 0);
                    EXPECT_EQ(is_null[row], !valid);
                    EXPECT_EQ(is_not_null[row], valid);
                    if (shared->bits) {
                        EXPECT_EQ((*shared->bits)[row], valid);
                    }
                }
            }

            // Request readers of one index share the bitmap built by the load.
            auto storage = OpenV3Storage<MarisaIndexLoader>(
                backend, SerializeV3(*artifact), {.row_count = kRows});
            const auto usage = storage->CellByteSize();
            auto index = std::make_shared<MarisaIndex>(std::move(storage));
            auto first = index->CreateReader(nullptr);
            auto second = index->CreateReader(nullptr);
            auto bits =
                dynamic_cast<const INullReader&>(*first).SharedValidity()->bits;
            EXPECT_EQ(bits,
                      dynamic_cast<const INullReader&>(*second)
                          .SharedValidity()
                          ->bits);
            if (bits) {
                EXPECT_GE(usage.memory_bytes,
                          static_cast<int64_t>(bits->size_in_bytes()));
                // The mask alone keeps the storage alive.
                index.reset();
                first.reset();
                second.reset();
                EXPECT_EQ((*bits)[1], test.valid(1));
            }
        }
    }
}

TEST(MarisaIndexArtifactTest, AsyncHeapAndMmapRoundTrip) {
    for (const auto name : {"MarisaVarchar", "MarisaVarcharMmap"}) {
        const auto& backend =
            ScalarReaderBackends().Get<std::string_view>(name);
        const auto persisted = SerializedMarisa(name);
        auto reader = OpenV3(backend, persisted, {.row_count = 5}, true);
        ASSERT_NE(reader, nullptr);
        ExpectBetaRows(*reader);
        const auto* nulls = dynamic_cast<const INullReader*>(reader.get());
        ASSERT_NE(nulls, nullptr);
        EXPECT_EQ(nulls->IsNull().count(), 1);
    }
}

TEST(MarisaIndexArtifactTest, LegacyLoadsRejectCountMismatchBeforePublication) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarchar");
    const auto artifact = BuildMarisa(backend);
    const auto data = SerializeV1V2(*artifact);
    for (const bool mmap : {false, true}) {
        for (const bool async : {false, true}) {
            SCOPED_TRACE(::testing::Message() << mmap << async);
            auto staging = storage::LocalDirectory::CreateOwned(
                std::filesystem::temp_directory_path().string(),
                "marisa-bad-count-XXXXXX",
                "marisa count test");
            storage::LoadOptions options;
            options.params = backend.LoadParams({.row_count = 5});
            options.params[INDEX_NUM_ROWS_KEY] = 4;
            options.enable_mmap = mmap;
            options.mmap_dir_path = staging->Path();
            IndexCacheConfig cache{
                staging->Path(),
                cachinglayer::Meta{mmap ? cachinglayer::StorageType::DISK
                                        : cachinglayer::StorageType::MEMORY,
                                   cachinglayer::CellIdMappingMode::IDENTICAL,
                                   cachinglayer::CellDataType::OTHER,
                                   CacheWarmupPolicy::CacheWarmupPolicy_Sync,
                                   true},
                {1024 * 1024, 1024 * 1024},
                {},
                4096};
            auto source = std::make_shared<TestArtifactSource>(
                data, storage::Generation::V1V2);
            ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
                (void)LoaderRegistry::Instance()
                    .Lookup(backend.Family())
                    .Load({OpenedIndexSource{
                               LegacyIndexSource{std::move(source), async}},
                           options,
                           cache});
            });
            EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
        }
    }
}

TEST(MarisaIndexArtifactTest, CachedLegacyCountFallsBackToStorageWhenUnknown) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharMmap");
    const auto artifact = BuildMarisa(backend);
    const auto data = SerializeV1V2(*artifact);
    for (const bool known_count : {false, true}) {
        auto staging = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "marisa-legacy-cache-XXXXXX",
            "Marisa legacy cache test");
        auto source = std::make_shared<TestArtifactSource>(
            data, storage::Generation::V1V2);
        storage::LoadOptions options;
        options.enable_mmap = true;
        options.mmap_dir_path = staging->Path();
        options.params = AnnotateJsonProjectionCompleteness(
            backend.LoadParams({.row_count = 5}), *source);
        if (known_count) {
            options.params[INDEX_NUM_ROWS_KEY] = 5;
        } else {
            options.params.erase(INDEX_NUM_ROWS_KEY);
        }
        IndexCacheConfig cache{
            staging->Path(),
            cachinglayer::Meta{cachinglayer::StorageType::DISK,
                               cachinglayer::CellIdMappingMode::IDENTICAL,
                               cachinglayer::CellDataType::OTHER,
                               CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                               true},
            {1024 * 1024, 1024 * 1024},
            {},
            4096};
        auto index = LoaderRegistry::Instance()
                         .Lookup(backend.Family())
                         .Load({OpenedIndexSource{LegacyIndexSource{
                                    std::move(source), false}},
                                options,
                                cache});
        EXPECT_EQ(index->Metadata().count.has_value(), known_count);
        auto reader = index->CreateReader(nullptr);
        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
        EXPECT_EQ(reader->Count(), 5);
        EXPECT_EQ(std::filesystem::is_empty(staging->Path()), known_count);
        ExpectBetaRows(*reader);
    }
}

TEST(MarisaIndexArtifactTest,
     CachedPackedStorageLoadsOnDemandAndWarmsOnOneWorker) {
    const auto old_workers = storage::GetAsyncLoadThreadPoolSize();
    storage::SetAsyncLoadThreadPoolSize(1);
    auto restore = folly::makeGuard(
        [&] { storage::SetAsyncLoadThreadPoolSize(old_workers); });
    for (const bool mmap : {false, true}) {
        for (const bool async : {false, true}) {
            for (const bool warmup : {false, true}) {
                SCOPED_TRACE(::testing::Message() << mmap << async << warmup);
                const auto& backend =
                    ScalarReaderBackends().Get<std::string_view>(
                        mmap ? "MarisaVarcharMmap" : "MarisaVarchar");
                auto staging = storage::LocalDirectory::CreateOwned(
                    std::filesystem::temp_directory_path().string(),
                    "marisa-cache-XXXXXX",
                    "Marisa cache test");
                auto input = std::make_shared<storage::RemoteInputStream>(
                    std::make_shared<arrow::io::BufferReader>(
                        MakePackedArtifactBuffer(
                            SerializedMarisa(backend.Name()))));
                auto sync_source =
                    storage::IndexEntryReader::Open(input, input->Size());
                storage::LoadOptions options;
                options.enable_mmap = mmap;
                options.mmap_dir_path = staging->Path();
                options.params = AnnotateJsonProjectionCompleteness(
                    backend.LoadParams({.row_count = 5}),
                    sync_source->Directory(),
                    sync_source->IndexMeta());
                PackedIndexSource source{
                    std::shared_ptr<storage::IndexEntryReader>(
                        std::move(sync_source))};
                if (async) {
                    source.reader =
                        std::shared_ptr<storage::AsyncIndexEntryReader>(
                            folly::coro::blockingWait(
                                folly::coro::co_withExecutor(
                                    storage::ResolveLoadExecutor(
                                        {}, proto::common::LoadPriority::HIGH),
                                    storage::AsyncIndexEntryReader::Open(
                                        input,
                                        0,
                                        proto::common::LoadPriority::HIGH))));
                }
                IndexCacheConfig cache{
                    staging->Path(),
                    cachinglayer::Meta{
                        mmap ? cachinglayer::StorageType::DISK
                             : cachinglayer::StorageType::MEMORY,
                        cachinglayer::CellIdMappingMode::IDENTICAL,
                        cachinglayer::CellDataType::OTHER,
                        warmup ? CacheWarmupPolicy::CacheWarmupPolicy_Sync
                               : CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                        true},
                    {1024 * 1024, 1024 * 1024},
                    {},
                    4096};
                auto index = LoaderRegistry::Instance()
                                 .Lookup(backend.Family())
                                 .Load({OpenedIndexSource{std::move(source)},
                                        options,
                                        cache});
                input.reset();
                EXPECT_EQ(index->Metadata().count, 5);
                folly::CancellationSource cancellation;
                OpContext ctx(cancellation.getToken());
                auto reader = index->CreateReader(&ctx);
                EXPECT_EQ(reader->Count(), 5);
                if (!warmup) {
                    EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
                    cancellation.requestCancellation();
                    ExpectSegcoreError(ErrorCode::FollyCancel,
                                       [&] { ExpectBetaRows(*reader); });
                    EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
                }
                OpContext retry;
                reader = index->CreateReader(&retry);
                index.reset();
                ExpectBetaRows(*reader);
            }
        }
    }
}

// Cancel only payload reads, after planning has created its staging directory.
class CancelMarisaPayloadStream final : public storage::RemoteInputStream {
 public:
    CancelMarisaPayloadStream(std::shared_ptr<arrow::Buffer> bytes,
                              folly::CancellationSource& cancellation)
        : storage::RemoteInputStream(
              std::make_shared<arrow::io::BufferReader>(std::move(bytes))),
          cancellation_(cancellation) {
    }
    bool armed{false};
    folly::SemiFuture<size_t>
    ReadAtAsync(void* data, size_t offset, size_t size) override {
        if (armed) {
            cancellation_.requestCancellation();
        }
        return storage::RemoteInputStream::ReadAtAsync(data, offset, size);
    }

 private:
    folly::CancellationSource& cancellation_;
};

TEST(MarisaIndexArtifactTest, AsyncCancellationRemovesPlannedFiles) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharMmap");
    auto staging = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "marisa-cancel-XXXXXX",
        "Marisa cancellation test");
    folly::CancellationSource cancellation;
    auto input = std::make_shared<CancelMarisaPayloadStream>(
        MakePackedArtifactBuffer(SerializedMarisa(backend.Name())),
        cancellation);
    const auto priority = proto::common::LoadPriority::HIGH;
    auto source = folly::coro::blockingWait(folly::coro::co_withExecutor(
        storage::ResolveLoadExecutor({}, priority),
        storage::AsyncIndexEntryReader::Open(input, 0, priority)));
    storage::LoadOptions options;
    options.enable_mmap = true;
    options.mmap_dir_path = staging->Path();
    options.params =
        AnnotateJsonProjectionCompleteness(backend.LoadParams({.row_count = 5}),
                                           source->Directory(),
                                           source->IndexMeta());
    OpContext context(cancellation.getToken());
    options.op_ctx = &context;
    const auto loader_entry =
        LoaderRegistry::Instance().Lookup(backend.Family());
    input->armed = true;
    ExpectSegcoreError(ErrorCode::FollyCancel, [&] {
        static_cast<void>(
            loader_entry
                .Load({OpenedIndexSource{PackedIndexSource{
                           std::shared_ptr<storage::AsyncIndexEntryReader>(
                               std::move(source))}},
                       options,
                       milvus::index::test::TestIndexCacheConfig()})
                ->CreateReader(nullptr));
    });
    EXPECT_TRUE(cancellation.isCancellationRequested());
    EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
}

struct MissingEntryCase {
    const char* name;
    const char* entry;
};

class MarisaMissingEntryTest
    : public ::testing::TestWithParam<MissingEntryCase> {};

TEST_P(MarisaMissingEntryTest, RejectsMissingRequiredEntry) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharNonNull");
    auto persisted = SerializedMarisa(backend.Name());
    persisted.entries.erase(GetParam().entry);

    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(OpenV3(backend, persisted, {.row_count = 5}));
    });
}

INSTANTIATE_TEST_SUITE_P(
    RequiredEntries,
    MarisaMissingEntryTest,
    ::testing::Values(MissingEntryCase{"MissingTrie", MARISA_TRIE_INDEX},
                      MissingEntryCase{"MissingRowIds", MARISA_STR_IDS}),
    [](const auto& info) { return info.param.name; });

TEST(MarisaIndexArtifactTest, RejectsTruncatedRowIds) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharNonNull");
    auto persisted = SerializedMarisa(backend.Name());
    auto& ids = persisted.entries.at(MARISA_STR_IDS);
    ASSERT_FALSE(ids.empty());
    ids.pop_back();

    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(OpenV3(backend, persisted, {.row_count = 5}));
    });
}

TEST(MarisaIndexArtifactTest, RejectsOutOfRangeRowIdWhileRebuilding) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharNonNull");
    auto persisted = SerializedMarisa(backend.Name());
    persisted.entries.erase(MARISA_CSR_INDEX);
    persisted.entries.erase(MARISA_CSR_OFFSETS);
    persisted.metadata.erase(std::string(kCsrFormatVersionMeta));
    persisted.metadata.erase(std::string(kCsrNumKeysMeta));
    auto& ids = persisted.entries.at(MARISA_STR_IDS);
    ASSERT_GE(ids.size(), sizeof(int64_t));
    const auto invalid = std::numeric_limits<int64_t>::max();
    std::memcpy(ids.data(), &invalid, sizeof(invalid));

    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(OpenV3(backend, persisted, {.row_count = 5}));
    });
}

TEST(MarisaIndexArtifactTest, RejectsCorruptTriePayload) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharNonNull");
    auto persisted = SerializedMarisa(backend.Name());
    auto& trie = persisted.entries.at(MARISA_TRIE_INDEX);
    ASSERT_FALSE(trie.empty());
    // A short file raises MARISA_IO_ERROR; corrupt a complete header to test
    // the library's distinct MARISA_FORMAT_ERROR classification.
    trie.front() ^= uint8_t{0xff};

    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(OpenV3(backend, persisted, {.row_count = 5}));
    });
}

struct MissingCsrPartCase {
    const char* name;
    bool metadata;
    const char* key;
};

class MarisaIncompleteCsrTest
    : public ::testing::TestWithParam<MissingCsrPartCase> {};

TEST_P(MarisaIncompleteCsrTest, RejectsIncompleteCsrSideData) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharNonNull");
    auto persisted = SerializedMarisa(backend.Name());
    if (GetParam().metadata) {
        persisted.metadata.erase(GetParam().key);
    } else {
        persisted.entries.erase(GetParam().key);
    }

    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(OpenV3(backend, persisted, {.row_count = 5}));
    });
}

INSTANTIATE_TEST_SUITE_P(
    CsrParts,
    MarisaIncompleteCsrTest,
    ::testing::Values(
        MissingCsrPartCase{"MissingIndex", false, MARISA_CSR_INDEX},
        MissingCsrPartCase{"MissingOffsets", false, MARISA_CSR_OFFSETS},
        MissingCsrPartCase{
            "MissingVersion", true, kCsrFormatVersionMeta.data()},
        MissingCsrPartCase{"MissingKeyCount", true, kCsrNumKeysMeta.data()}),
    [](const auto& info) { return info.param.name; });

TEST(MarisaIndexArtifactTest, RejectsUnknownCsrVersion) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharNonNull");
    auto persisted = SerializedMarisa(backend.Name());
    persisted.metadata[std::string(kCsrFormatVersionMeta)] = 2;

    ExpectSegcoreError(ErrorCode::Unsupported, [&] {
        static_cast<void>(OpenV3(backend, persisted, {.row_count = 5}));
    });
}

TEST(MarisaIndexArtifactTest, RejectsCsrKeyCountDisagreement) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharNonNull");
    auto persisted = SerializedMarisa(backend.Name());
    auto& key_count = persisted.metadata[std::string(kCsrNumKeysMeta)];
    key_count = key_count.get<uint64_t>() + 1;

    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(OpenV3(backend, persisted, {.row_count = 5}));
    });
}

TEST(MarisaIndexArtifactTest, RejectsTruncatedCsrIndex) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharNonNull");
    auto persisted = SerializedMarisa(backend.Name());
    auto& index = persisted.entries.at(MARISA_CSR_INDEX);
    ASSERT_FALSE(index.empty());
    index.pop_back();

    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(OpenV3(backend, persisted, {.row_count = 5}));
    });
}

TEST(MarisaIndexArtifactTest, RejectsTruncatedCsrOffsets) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharNonNull");
    auto persisted = SerializedMarisa(backend.Name());
    auto& offsets = persisted.entries.at(MARISA_CSR_OFFSETS);
    ASSERT_FALSE(offsets.empty());
    offsets.pop_back();

    ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
        static_cast<void>(OpenV3(backend, persisted, {.row_count = 5}));
    });
}

TEST(MarisaIndexArtifactTest, TrieReadFailureReportsFileReadFailed) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharNonNull");
    auto input = std::make_shared<storage::RemoteInputStream>(
        std::make_shared<arrow::io::BufferReader>(
            MakePackedArtifactBuffer(SerializedMarisa(backend.Name()))));
    auto source = storage::IndexEntryReader::Open(input, input->Size());
    auto staging = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "marisa-read-error-XXXXXX",
        "marisa read error test");
    storage::LoadOptions options;
    options.mmap_dir_path = staging->Path();
    options.params = backend.LoadParams({.row_count = 5});
    auto plan = LoaderTestAccess::Plan<MarisaIndexLoader>(
        source->Directory(), source->IndexMeta(), options);
    const auto& trie =
        std::get<storage::FileEntryTarget>(plan.At(MARISA_TRIE_INDEX).target);
    // Opening succeeds; MARISA read then fails on the directory with EISDIR.
    ASSERT_TRUE(std::filesystem::create_directory(trie.staging->path));
    ExpectSegcoreError(ErrorCode::FileReadFailed, [&] {
        static_cast<void>(folly::coro::blockingWait(
            LoaderTestAccess::StorageFinisher<MarisaIndexLoader>()(
                plan, options, false)));
    });
}

class ObserveMarisaTrieWriter final : public storage::IndexEntryWriter {
 public:
    ObserveMarisaTrieWriter(TestArtifactData& output,
                            std::string directory,
                            bool fail)
        : inner_(output), directory_(std::move(directory)), fail_(fail) {
    }

    void
    WriteEntry(const std::string& name,
               const void* data,
               size_t size) override {
        inner_.WriteEntry(name, data, size);
    }

    void
    WriteEntry(const std::string& name, int fd, size_t size) override {
        if (name == MARISA_TRIE_INDEX) {
            trie_fd = fd;
            struct stat status {};
            ASSERT_EQ(::fstat(fd, &status), 0);
            EXPECT_EQ(status.st_nlink, 0);
            const auto flags = ::fcntl(fd, F_GETFD);
            ASSERT_NE(flags, -1);
            EXPECT_NE(flags & FD_CLOEXEC, 0);
            const auto path = std::filesystem::read_symlink("/proc/self/fd/" +
                                                            std::to_string(fd))
                                  .string();
            EXPECT_EQ(path.find(directory_ + "/marisa_trie_"), 0);
            const std::string suffix = " (deleted)";
            ASSERT_TRUE(path.ends_with(suffix));
            replacement = path.substr(0, path.size() - suffix.size());
            std::ofstream file(replacement);
            file << "replacement";
            file.close();
            ASSERT_FALSE(file.fail());
            if (fail_) {
                ThrowInfo(FileWriteFailed, "injected MARISA sink failure");
            }
        }
        inner_.WriteEntry(name, fd, size);
    }

    void
    Finish() override {
        for (const auto& [key, value] : meta_json_.items()) {
            inner_.PutMeta(key, value);
        }
        inner_.Finish();
    }

    size_t
    GetTotalBytesWritten() const override {
        return inner_.GetTotalBytesWritten();
    }

    int trie_fd{-1};
    std::string replacement;

 private:
    TestArtifactWriter inner_;
    std::string directory_;
    bool fail_;
};

TEST(MarisaIndexArtifactTest, PackedTrieStagesAndReleasesItsUnlinkedName) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharNonNull");
    for (const bool fail : {false, true}) {
        SCOPED_TRACE(fail);
        auto root = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "marisa-staging-XXXXXX",
            "marisa staging test");
        const auto directory = root->Path() + "/configured";
        auto params = backend.BuildParams();
        params["local_dir"] = directory;
        auto builder =
            BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance()
                .Create(families::kMarisa, params);
        ASSERT_NE(builder, nullptr);
        ScalarTestData<std::string_view> data(
            {"alpha", "beta", "beta", "gamma", "delta"});
        data.validity_present = false;
        const ScalarTestInput<std::string_view> input(data);
        auto artifact = std::move(*builder).Build(input.View());
        TestArtifactData persisted;
        ObserveMarisaTrieWriter sink(persisted, directory, fail);
        if (fail) {
            ExpectSegcoreError(ErrorCode::FileWriteFailed,
                               [&] { artifact->Serialize(sink); });
        } else {
            artifact->Serialize(sink);
            sink.Finish();
        }
        ASSERT_GE(sink.trie_fd, 0);
        errno = 0;
        EXPECT_EQ(::fcntl(sink.trie_fd, F_GETFD), -1);
        EXPECT_EQ(errno, EBADF);
        if (!fail) {
            auto reader = OpenV3(backend, persisted, {.row_count = 5});
            ExpectBetaRows(*reader);
        }
        ASSERT_FALSE(sink.replacement.empty());
        std::ifstream replacement(sink.replacement);
        std::string contents;
        std::getline(replacement, contents);
        EXPECT_EQ(contents, "replacement");
    }
}

TEST(MarisaIndexArtifactTest, QueryRejectsInvalidIntermediateCsrRange) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharNonNull");
    const auto original = SerializedMarisa(backend.Name());
    ScalarTestData<std::string_view> values(
        {"alpha", "beta", "beta", "gamma", "delta"});
    const auto keys = original.metadata.at("csr_num_keys").get<size_t>();
    const auto& ids = original.entries.at(MARISA_STR_IDS);
    size_t key_id = 0;
    std::string_view key;
    // Read the generated IDs so the fixture does not assume MARISA's key
    // ordering. Both edited entries must be strictly between the endpoints.
    for (size_t row = 0; row < values.values.size(); ++row) {
        if (!values.validity[row]) {
            continue;
        }
        int64_t id;
        std::memcpy(&id, ids.data() + row * sizeof(id), sizeof(id));
        if (id > 0 && static_cast<size_t>(id) + 1 < keys) {
            key_id = static_cast<size_t>(id);
            key = values.values[row];
            break;
        }
    }
    ASSERT_GT(key_id, 0);
    ASSERT_LT(key_id + 1, keys);
    const uint32_t count =
        original.entries.at(MARISA_CSR_OFFSETS).size() / sizeof(uint32_t);
    auto data = original;
    auto& index = data.entries.at(MARISA_CSR_INDEX);
    const uint32_t begin = count;
    const uint32_t end = 0;
    std::memcpy(index.data() + key_id * sizeof(begin), &begin, sizeof(begin));
    std::memcpy(index.data() + (key_id + 1) * sizeof(end), &end, sizeof(end));
    auto reader = OpenV3(backend, data, {.row_count = 5});
    const auto* predicate =
        dynamic_cast<const IScalarPredicateReader<std::string_view>*>(
            reader.get());
    ASSERT_NE(predicate, nullptr);
    ExpectSegcoreError(ErrorCode::DataFormatBroken,
                       [&] { static_cast<void>(predicate->In(1, &key)); });
}

// Load an mmap index whose CSR postings, and optionally row ids, were cut off
// after staging. mmap succeeds on Linux, but touching a cut region is SIGBUS.
void
LoadWithUnreadableTables(const TestArtifactData& artifact, bool cut_row_ids) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharMmap");
    auto input = std::make_shared<storage::RemoteInputStream>(
        std::make_shared<arrow::io::BufferReader>(
            MakePackedArtifactBuffer(artifact)));
    auto source = storage::IndexEntryReader::Open(input, input->Size());
    auto staging = storage::LocalDirectory::CreateOwned(
        std::filesystem::temp_directory_path().string(),
        "marisa-unread-XXXXXX",
        "marisa unread table test");
    storage::LoadOptions options;
    options.enable_mmap = true;
    options.mmap_dir_path = staging->Path();
    options.params = backend.LoadParams({.row_count = 5});
    auto plan = LoaderTestAccess::Plan<MarisaIndexLoader>(
        source->Directory(), source->IndexMeta(), options);
    const auto files = storage::CollectIndexFileTargets(plan.entries);
    for (const auto& file : files) {
        file->Prepare(storage::io::Priority::HIGH);
    }
    for (const auto& entry : plan.entries) {
        const auto& bytes = artifact.entries.at(entry.name);
        const auto& file = std::get<storage::FileEntryTarget>(entry.target);
        if (!bytes.empty()) {
            file.staging->WriteAt(file.offset, bytes.data(), bytes.size());
        }
    }
    for (const auto& file : files) {
        file->Finish();
    }
    // Keep the CSR index: the loader checks its endpoints.
    const auto csr_index_bytes = artifact.entries.at(MARISA_CSR_INDEX).size();
    const auto& csr =
        std::get<storage::FileEntryTarget>(plan.At(MARISA_CSR_OFFSETS).target);
    ASSERT_GT(csr.offset, csr_index_bytes);
    ASSERT_EQ(::truncate(csr.staging->path.c_str(), csr_index_bytes), 0);
    if (cut_row_ids) {
        const auto& ids =
            std::get<storage::FileEntryTarget>(plan.At(MARISA_STR_IDS).target);
        ASSERT_EQ(::truncate(ids.staging->path.c_str(), 0), 0);
    }
    auto index = std::make_shared<MarisaIndex>(folly::coro::blockingWait(
        LoaderTestAccess::StorageFinisher<MarisaIndexLoader>()(
            plan, options, false)));
    auto reader = index->CreateReader(nullptr);
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(reader->Count(), 5);
}

TEST(MarisaIndexArtifactDeathTest, MmapLoadReadsOnlyTheTablesItNeeds) {
    if (static_cast<size_t>(::sysconf(_SC_PAGESIZE)) >
        storage::FileWriter::ALIGNMENT_BYTES) {
        GTEST_SKIP() << "CSR postings must start beyond the first mapped page";
    }
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    struct Case {
        const char* name;
        std::vector<size_t> null_rows;
        // Only a mix of null and non-null rows needs the row ids.
        bool cut_row_ids;
    };
    const std::vector<Case> cases{{"AllValid", {}, true},
                                  {"AllNull", {0, 1, 2, 3, 4}, true},
                                  {"Mixed", {3}, false}};
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>("MarisaVarcharMmap");
    for (const auto& test : cases) {
        SCOPED_TRACE(test.name);
        ScalarTestData<std::string_view> data(
            {"alpha", "beta", "beta", "gamma", "delta"});
        for (const auto row : test.null_rows) {
            data.validity.reset(row);
        }
        const ScalarTestInput<std::string_view> input(data);
        const auto artifact =
            SerializeV3(*backend.Build(input.View(), {.row_count = 5}));
        EXPECT_EXIT(
            {
                LoadWithUnreadableTables(artifact, test.cut_row_ids);
                ::_exit(::testing::Test::HasFailure() ? 1 : 0);
            },
            ::testing::ExitedWithCode(0),
            "");
    }
}

}  // namespace
}  // namespace milvus::index::test
