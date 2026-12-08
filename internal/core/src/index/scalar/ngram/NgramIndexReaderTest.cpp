// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License
// at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>
#include "tantivy-wrapper.h"
#include "index/Utils.h"
#include "index/Meta.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/test_utils/LoaderTestAccess.h"
#include "index/scalar/json/JsonPathIndexReader.h"
#include "index/scalar/ngram/JsonProjectedString.h"
#include "storage/artifact/LocalDirectory.h"
#include "test_utils/Constants.h"

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/RegexQuery.h"
#include "index/contracts/query/INgramReader.h"
#include "index/scalar/ngram/NgramRegex.h"
#include "index/scalar/ngram/NgramIndexReader.h"
#include "index/test_utils/AssertHelpers.h"
#include "index/test_utils/CaseTestDriver.h"

namespace milvus::index::test {
namespace {

constexpr auto kBackend = "NgramVarcharMin2Max4Heap";

void
CheckCachedNgram() {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>(kBackend);
    ScalarTestData<std::string_view> data(
        {"apple", "banana", "banana", "pear"});
    data.validity.reset(3);
    const ScalarTestInput<std::string_view> input(data);
    auto artifact =
        backend.Build(input.View(), {.row_count = data.values.size()});
    for (const bool known_count : {false, true}) {
        for (const bool mmap : {false, true}) {
            for (const bool packed : {false, true}) {
                for (const bool async : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << packed << async << mmap << known_count);
                    auto staging = storage::LocalDirectory::CreateOwned(
                        std::filesystem::temp_directory_path().string(),
                        "ngram-cache-XXXXXX",
                        "Ngram cache test");
                    const auto persisted = packed ? SerializeV3(*artifact)
                                                  : SerializeV1V2(*artifact);
                    auto source = [&]() -> OpenedIndexSource {
                        if (!packed) {
                            return LegacyIndexSource{
                                std::make_shared<TestArtifactSource>(
                                    persisted, storage::Generation::V1V2),
                                async};
                        }
                        auto input =
                            std::make_shared<storage::RemoteInputStream>(
                                std::make_shared<arrow::io::BufferReader>(
                                    MakePackedArtifactBuffer(persisted)));
                        if (async) {
                            return PackedIndexSource{std::shared_ptr<
                                storage::AsyncIndexEntryReader>(
                                folly::coro::blockingWait(
                                    folly::coro::co_withExecutor(
                                        storage::ResolveLoadExecutor(
                                            {},
                                            proto::common::LoadPriority::HIGH),
                                        storage::AsyncIndexEntryReader::Open(
                                            input,
                                            0,
                                            proto::common::LoadPriority::
                                                HIGH))))};
                        }
                        return PackedIndexSource{
                            std::shared_ptr<storage::IndexEntryReader>(
                                storage::IndexEntryReader::Open(
                                    input, input->Size()))};
                    }();
                    storage::LoadOptions options;
                    options.params = backend.LoadParams({.row_count = 4});
                    options.enable_mmap = mmap;
                    if (known_count)
                        options.params[INDEX_NUM_ROWS_KEY] = 4;
                    else
                        options.params.erase(INDEX_NUM_ROWS_KEY);
                    options.mmap_dir_path = staging->Path();
                    IndexCacheConfig cache{
                        staging->Path(),
                        cachinglayer::Meta{
                            mmap ? cachinglayer::StorageType::DISK
                                 : cachinglayer::StorageType::MEMORY,
                            cachinglayer::CellIdMappingMode::IDENTICAL,
                            cachinglayer::CellDataType::OTHER,
                            CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                            true},
                        {1024 * 1024, 1024 * 1024},
                        {},
                        4096};
                    auto index = LoaderRegistry::Instance()
                                     .Lookup(backend.Family())
                                     .Load({std::move(source), options, cache});
                    EXPECT_EQ(index->Metadata().count.has_value(), known_count);
                    folly::CancellationSource cancellation;
                    cancellation.requestCancellation();
                    OpContext cancelled(cancellation.getToken());
                    auto reader = index->CreateReader(&cancelled);
                    if (known_count)
                        EXPECT_EQ(reader->Count(), 4);
                    else
                        ExpectSegcoreError(ErrorCode::FollyCancel,
                                           [&] { (void)reader->Count(); });
                    EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
                    const auto* nulls =
                        dynamic_cast<const INullReader*>(reader.get());
                    ASSERT_NE(nulls, nullptr);
                    ExpectSegcoreError(ErrorCode::FollyCancel,
                                       [&] { (void)nulls->IsNull(); });
                    index->CancelWarmup();
                    OpContext retry;
                    reader = index->CreateReader(&retry);
                    index.reset();
                    EXPECT_EQ(reader->Count(), 4);
                    nulls = dynamic_cast<const INullReader*>(reader.get());
                    ASSERT_NE(nulls, nullptr);
                    const auto result = nulls->IsNull();
                    EXPECT_EQ(result.count(), 1);
                    EXPECT_TRUE(result[3]);
                    const auto* ngram =
                        dynamic_cast<const INgramReader*>(reader.get());
                    ASSERT_NE(ngram, nullptr);
                    EXPECT_TRUE(ngram->CanHandle("ban", PatternOp::InnerMatch));
                    EXPECT_TRUE(ngram->CandidatesAreExact(
                        "ban", PatternOp::InnerMatch));
                    for (const auto op :
                         {PatternOp::InnerMatch, PatternOp::RegexMatch}) {
                        TargetBitmap candidates(4, true);
                        ngram->Candidates("ban", op, candidates);
                        ExpectBitmap(candidates, Hits(4, {1, 2}));
                    }
                }
            }
        }
    }
}

TEST(NgramIndexArtifactTest, CachedStorageLoadsWithRequestContext) {
    CheckCachedNgram();
}

TEST(NgramIndexArtifactTest, WarmupRejectsCountMismatchBeforePublication) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>(kBackend);
    ScalarTestData<std::string_view> data(
        {"apple", "banana", "banana", "pear"});
    data.validity.reset(3);
    const ScalarTestInput<std::string_view> input(data);
    auto artifact = backend.Build(input.View(), {.row_count = 4});
    for (const bool packed : {false, true}) {
        SCOPED_TRACE(packed);
        auto staging = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "ngram-bad-count-XXXXXX",
            "ngram count test");
        const auto persisted =
            packed ? SerializeV3(*artifact) : SerializeV1V2(*artifact);
        auto source = [&]() -> OpenedIndexSource {
            if (!packed)
                return LegacyIndexSource{
                    std::make_shared<TestArtifactSource>(
                        persisted, storage::Generation::V1V2),
                    false};
            auto input = std::make_shared<storage::RemoteInputStream>(
                std::make_shared<arrow::io::BufferReader>(
                    MakePackedArtifactBuffer(persisted)));
            return PackedIndexSource{std::shared_ptr<storage::IndexEntryReader>(
                storage::IndexEntryReader::Open(input, input->Size()))};
        }();
        storage::LoadOptions options;
        options.params = backend.LoadParams({.row_count = 4});
        options.params[INDEX_NUM_ROWS_KEY] = 3;
        options.enable_mmap = true;
        options.mmap_dir_path = staging->Path();
        IndexCacheConfig cache{
            staging->Path(),
            cachinglayer::Meta{cachinglayer::StorageType::DISK,
                               cachinglayer::CellIdMappingMode::IDENTICAL,
                               cachinglayer::CellDataType::OTHER,
                               CacheWarmupPolicy::CacheWarmupPolicy_Sync,
                               true},
            {1024 * 1024, 1024 * 1024},
            {},
            4096};
        ExpectSegcoreError(ErrorCode::DataFormatBroken, [&] {
            (void)LoaderRegistry::Instance()
                .Lookup(backend.Family())
                .Load({std::move(source), options, cache});
        });
        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
    }
}

struct ConcreteCandidateCase {
    std::string name;
    std::string dataset;
    PatternOp op;
    std::string literal;
    std::optional<std::vector<size_t>> initial_offsets;
    std::vector<size_t> expected_offsets;
};

const IndexTestCases&
ConcreteNgramCases() {
    static const auto cases = [] {
        IndexTestCases cases;
        const std::vector<ConcreteCandidateCase> table = {
            {.name = "PostfixPositionFalsePositives",
             .dataset = "NgramWiki",
             .op = PatternOp::PostfixMatch,
             .literal = "ool",
             .expected_offsets = {0, 1, 2, 3, 4}},
            {.name = "PrefixPositionFalsePositives",
             .dataset = "NgramCoreNullable",
             .op = PatternOp::PrefixMatch,
             .literal = "abc",
             .expected_offsets = {23, 24, 25, 26}},
            {.name = "AndMergesSparseInitialMask",
             .dataset = "NgramCoreNullable",
             .op = PatternOp::InnerMatch,
             .literal = "hello",
             .initial_offsets = {{0, 2, 4, 6, 22, 30}},
             .expected_offsets = {0, 2, 4}},
            // Regex alternation: AND within a branch, union across branches.
            {.name = "RegexAlternationUnionsBranches",
             .dataset = "NgramCoreNullable",
             .op = PatternOp::RegexMatch,
             .literal = "tested|banana",
             .expected_offsets = {7, 13}},
            // `\|` is a literal byte: "banana|split" occurs in no row, so only
            // the second branch contributes candidates.
            {.name = "RegexEscapedPipeIsLiteral",
             .dataset = "NgramCoreNullable",
             .op = PatternOp::RegexMatch,
             .literal = "banana\\|split|tested",
             .expected_offsets = {7}},
            {.name = "RegexNestedAlternationIntersectsBranches",
             .dataset = "NgramCoreNullable",
             .op = PatternOp::RegexMatch,
             .literal = "(?:tes|ban)(?:ted|ana)",
             .expected_offsets = {7, 13}},
            {.name = "RegexAlternationAndMergesInitialMask",
             .dataset = "NgramCoreNullable",
             .op = PatternOp::RegexMatch,
             .literal = "tested|banana",
             .initial_offsets = {{0, 7, 22}},
             .expected_offsets = {7}},
        };
        for (const auto& test_case : table) {
            cases.Add(IndexTestCase<std::string_view>{
                .name = test_case.name,
                .dataset = test_case.dataset,
                .input_shape = BackendInputShape::Scalar,
                .domain = Domain::Row,
                .input_lifetime = InputLifetime::ReleaseBeforeBody,
                .backends = {kBackend},
                .body =
                    Observe<std::string_view>{
                        .capability = &ReaderCaps::ngram_candidates,
                        .run =
                            [test_case](
                                const ReaderBackend&,
                                const ScalarTestData<std::string_view>& data,
                                IIndexReaderBasePtr& reader) {
                                const auto* ngram =
                                    dynamic_cast<const INgramReader*>(
                                        reader.get());
                                ASSERT_NE(ngram, nullptr);
                                ASSERT_TRUE(ngram->CanHandle(test_case.literal,
                                                             test_case.op));
                                auto candidates =
                                    test_case.initial_offsets.has_value()
                                        ? Hits(data.values.size(),
                                               *test_case.initial_offsets)
                                        : TargetBitmap(data.values.size(),
                                                       true);
                                ngram->Candidates(test_case.literal,
                                                  test_case.op,
                                                  candidates);
                                const auto expected =
                                    Hits(data.values.size(),
                                         test_case.expected_offsets);
                                ExpectBitmap(candidates, expected);
                            },
                    },
            });
        }
        return cases;
    }();
    return cases;
}

class NgramIndexReaderTest : public ::testing::TestWithParam<FilterParam> {};

TEST_P(NgramIndexReaderTest, ReturnsCurrentPhaseOneCandidates) {
    GetParam().run();
}

INSTANTIATE_TEST_SUITE_P(NgramHeap,
                         NgramIndexReaderTest,
                         ::testing::ValuesIn(ConcreteNgramCases().All()),
                         FilterParamName);

using Condition = RegexLiteralCondition;

TEST(NgramRegexPlanTest, TrimToUtf8KeepsWholeCharacters) {
    const std::string zhong = "\xe4\xb8\xad";  // 中
    const std::string wen = "\xe6\x96\x87";    // 文
    EXPECT_EQ(TrimToUtf8("abc"), "abc");
    EXPECT_EQ(TrimToUtf8(zhong + wen), zhong + wen);
    // RE2 may cut a bounded atom inside a character at either end.
    EXPECT_EQ(TrimToUtf8(zhong.substr(1) + wen), wen);
    EXPECT_EQ(TrimToUtf8(wen + zhong.substr(0, 2)), wen);
    EXPECT_EQ(TrimToUtf8(zhong.substr(2)), "");
    // Invalid bytes end the usable prefix; surrogates are not valid UTF-8.
    EXPECT_EQ(TrimToUtf8("ab\xff" + wen), "ab");
    EXPECT_EQ(TrimToUtf8("\xed\xa0\x80" + wen), "");
    EXPECT_EQ(TrimToUtf8(std::string("a\0b", 3)), std::string("a\0b", 3));
}

TEST(NgramRegexPlanTest, ProjectsConditionOntoMinGram) {
    const auto literal = [](const std::string& text) {
        return Condition{Condition::Op::Literal, text, {}};
    };
    const auto node = [](Condition::Op op, std::vector<Condition> children) {
        return Condition{op, {}, std::move(children)};
    };
    using Op = Condition::Op;
    // A short literal inside an AND is dropped; the AND keeps the rest.
    EXPECT_EQ(PlanNgramRegexCondition(
                  node(Op::And, {literal("ab"), literal("hello")}), 3),
              literal("hello"));
    // A short OR branch can match any row, so the whole OR is TRUE.
    EXPECT_TRUE(PlanNgramRegexCondition(
                    node(Op::Or, {literal("ab"), literal("hello")}), 3)
                    .IsTrue());
    EXPECT_TRUE(PlanNgramRegexCondition(
                    node(Op::Or, {Condition{}, literal("hello")}), 2)
                    .IsTrue());
    EXPECT_EQ(PlanNgramRegexCondition(
                  node(Op::Or, {literal("ab"), literal("hello")}), 2),
              node(Op::Or, {literal("ab"), literal("hello")}));
    // ... but an AND above it survives through its other children.
    EXPECT_EQ(PlanNgramRegexCondition(
                  node(Op::And,
                       {node(Op::Or, {literal("ab"), literal("hello")}),
                        literal("world")}),
                  3),
              literal("world"));
    // Length is counted in UTF-8 characters, after trimming partial ones.
    EXPECT_EQ(
        PlanNgramRegexCondition(literal("\xb8\xad\xe6\x96\x87\xe5\xad\x97"), 2),
        literal("\xe6\x96\x87\xe5\xad\x97"));
    EXPECT_TRUE(PlanNgramRegexCondition(literal("\xe6\x96\x87"), 2).IsTrue());
    // A tree over the shared node budget is rejected, never truncated.
    std::vector<Condition> many;
    for (int i = 0; i < 200; ++i) {
        many.push_back(literal("w" + std::to_string(1000 + i)));
    }
    EXPECT_TRUE(
        PlanNgramRegexCondition(node(Op::Or, std::move(many)), 2).IsTrue());
}

TEST(NgramRegexPlanTest, PlannedAtomsAreValidUtf8) {
    std::string long_han;
    for (int i = 0; i < 30; ++i) {
        long_han += "\xe4\xb8\xad";  // 90 bytes, cut at 64 by RE2 atoms
    }
    const auto plan = PlanNgramRegex(long_han + "|tested", 2);
    ASSERT_FALSE(plan.IsTrue());
    std::vector<const Condition*> pending{&plan};
    size_t literals = 0;
    while (!pending.empty()) {
        const auto* current = pending.back();
        pending.pop_back();
        if (current->op == Condition::Op::Literal) {
            ++literals;
            EXPECT_EQ(TrimToUtf8(current->literal), current->literal);
            EXPECT_GE(
                Utf8CharCount(current->literal.data(), current->literal.size()),
                2);
        }
        for (const auto& child : current->children) {
            pending.push_back(&child);
        }
    }
    EXPECT_GE(literals, 2);
}

TEST(NgramRegexPlanTest, AppliesBranchesAsUnionOfIntersections) {
    const std::vector<std::string> rows = {
        "foo bar", "foo", "bar", "baz qux", "qux", "foo qux"};
    const auto apply = [&rows](const std::vector<std::string>& literals,
                               TargetBitmap& bitmap) {
        for (const auto& literal : literals) {
            for (size_t row = 0; row < rows.size(); ++row) {
                if (rows[row].find(literal) == std::string::npos) {
                    bitmap.reset(row);
                }
            }
        }
    };
    const auto run = [&](const std::string& pattern,
                         std::optional<std::vector<size_t>> initial) {
        auto candidates = initial.has_value() ? Hits(rows.size(), *initial)
                                              : TargetBitmap(rows.size(), true);
        ApplyNgramRegexPlan(PlanNgramRegex(pattern, 3), candidates, apply);
        return candidates;
    };
    ExpectBitmap(run("foo.*bar|baz.*qux", std::nullopt),
                 Hits(rows.size(), {0, 3}));
    ExpectBitmap(run("(?:foo|baz).*qux", std::nullopt),
                 Hits(rows.size(), {3, 5}));
    ExpectBitmap(run("foo|qux", std::vector<size_t>{0, 2, 4}),
                 Hits(rows.size(), {0, 4}));
    ExpectBitmap(run("foo|qux", std::vector<size_t>{}),
                 TargetBitmap(rows.size()));
}

TEST(NgramIndexCacheTest, HostReloadDoesNotReadTantivyPayloads) {
    const auto& backend =
        ScalarReaderBackends().Get<std::string_view>(kBackend);
    for (const bool nullable : {false, true}) {
        ScalarTestData<std::string_view> data(
            {"apple", "banana", "banana", "pear"});
        if (nullable)
            data.validity.reset(3);
        else
            data.validity_present = false;
        const ScalarTestInput<std::string_view> input(data);
        auto artifact = backend.Build(input.View(), {.row_count = 4});
        for (const bool packed : {false, true}) {
            for (const bool async : {false, true}) {
                for (const bool mmap : {false, true}) {
                    for (const bool known : {false, true}) {
                        SCOPED_TRACE(::testing::Message()
                                     << nullable << packed << async << mmap
                                     << known);
                        auto persisted = packed ? SerializeV3(*artifact)
                                                : SerializeV1V2(*artifact);
                        std::shared_ptr<arrow::Buffer> bytes;
                        std::vector<storage::EntryMeta> entries;
                        auto source = [&]() -> OpenedIndexSource {
                            if (!packed)
                                return LegacyIndexSource{
                                    std::make_shared<TestArtifactSource>(
                                        persisted, storage::Generation::V1V2),
                                    async};
                            bytes = MakePackedArtifactBuffer(persisted);
                            auto input =
                                std::make_shared<storage::RemoteInputStream>(
                                    std::make_shared<arrow::io::BufferReader>(
                                        bytes));
                            auto result =
                                folly::coro::blockingWait(OpenPackedIndexStream(
                                    input,
                                    0,
                                    3,
                                    async,
                                    proto::common::LoadPriority::HIGH));
                            entries = result.Directory().Entries();
                            return result;
                        }();
                        auto staging = storage::LocalDirectory::CreateOwned(
                            "/tmp", "ngram-host-XXXXXX", "ngram host reload");
                        storage::LoadOptions options;
                        options.params = backend.LoadParams({.row_count = 4});
                        if (known)
                            options.params[INDEX_NUM_ROWS_KEY] = 4;
                        else
                            options.params.erase(INDEX_NUM_ROWS_KEY);
                        options.enable_mmap = mmap;
                        options.mmap_dir_path = staging->Path();
                        auto config = TestIndexCacheConfig();
                        config.meta.cache_warmup_policy =
                            CacheWarmupPolicy::CacheWarmupPolicy_Disable;
                        config.meta.support_eviction = true;
                        config.loading_overhead = {65536, 65536};
                        config.shared_loading_overhead = {65536, 0};
                        auto group =
                            cachinglayer::Manager::CreateLoadingOverheadGroup(
                                cachinglayer::LoadingOverheadDimension::kMemory,
                                cachinglayer::LoadingOverheadPolicy::Executor(
                                    1));
                        config.meta.loading_overhead_config =
                            cachinglayer::LoadingOverheadConfig{
                                cachinglayer::LoadingOverheadGroupBinding{
                                    group, 65536},
                                std::nullopt};
                        auto index = std::dynamic_pointer_cast<NgramIndex>(
                            LoaderRegistry::Instance()
                                .Lookup(backend.Family())
                                .Load({std::move(source), options, config}));
                        ASSERT_NE(index, nullptr);
                        EXPECT_EQ(index->Metadata().count.has_value(), known);
                        auto host =
                            LoaderTestAccess::TantivyHostDataSlot(*index);
                        auto reader_slot =
                            LoaderTestAccess::TantivyReaderSlot(*index);
                        ASSERT_NE(host, nullptr);
                        EXPECT_EQ(host->meta()
                                      ->loading_overhead_config->memory->group,
                                  group);
                        auto reader = index->CreateReader(nullptr);
                        auto* ngram = dynamic_cast<INgramReader*>(reader.get());
                        ASSERT_NE(ngram, nullptr);
                        auto query = [&] {
                            TargetBitmap hits(4, true);
                            ngram->Candidates(
                                "banana", PatternOp::InnerMatch, hits);
                            return hits.count();
                        };
                        EXPECT_EQ(query(), 2);
                        EXPECT_EQ(host->size_of_cell(0).memory_bytes,
                                  sizeof(NgramIndexData) + (nullable ? 8 : 0));
                        EXPECT_FALSE(host->ManualEvict(0));
                        reader.reset();
                        ASSERT_TRUE(host->ManualEvict(0));
                        ASSERT_TRUE(reader_slot->ManualEvict(0));
                        uint8_t* null_byte = nullptr;
                        if (packed) {
                            for (const auto& entry : entries) {
                                if (entry.plaintext_size == 0 ||
                                    entry.name == "ngram_avg_row_size" ||
                                    entry.name ==
                                        storage::MILVUS_V3_META_ENTRY_NAME)
                                    continue;
                                const auto offset =
                                    std::get<storage::PlainEntrySource>(
                                        entry.source)
                                        .remote_offset;
                                if (entry.name == INDEX_NULL_OFFSET)
                                    null_byte = bytes->mutable_data() + offset;
                                else
                                    bytes->mutable_data()[offset] ^= 1;
                            }
                        } else {
                            for (auto& [name, payload] : persisted.entries) {
                                if (name == INDEX_NULL_OFFSET) {
                                    if (!payload.empty())
                                        null_byte = payload.data();
                                } else if (name != "ngram_avg_row_size") {
                                    payload.clear();
                                }
                            }
                        }
                        reader = index->CreateReader(nullptr);
                        auto* nulls = dynamic_cast<INullReader*>(reader.get());
                        ASSERT_NE(nulls, nullptr);
                        if (nullable) {
                            ASSERT_NE(null_byte, nullptr);
                            const auto original = *null_byte;
                            *null_byte =
                                4;  // Invalid offset for legacy; checksum mismatch for packed.
                            EXPECT_THROW(nulls->IsNull(), SegcoreError);
                            *null_byte = original;
                        }
                        EXPECT_EQ(nulls->IsNull().count(), nullable ? 1 : 0);
                        EXPECT_FALSE(reader_slot->IsCached(0));
                        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
                        ngram = dynamic_cast<INgramReader*>(reader.get());
                        EXPECT_THROW(query(), SegcoreError);
                        EXPECT_EQ(nulls->IsNull().count(), nullable ? 1 : 0);
                        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
                    }
                }
            }
        }
    }
}

TEST(NgramIndexCacheTest, JsonHostReloadPreservesExistsAndAverageSize) {
    const auto& backend = ScalarReaderBackends().Get<JsonProjectedString>(
        "NgramJsonVarcharMin2Max4Heap");
    const auto data =
        ScalarDataSets()
            .Get<JsonProjectedString>("JsonProjectedNgramTriState")
            .make_data();
    const ScalarTestInput<JsonProjectedString> rows(data);
    const BackendCaseMetadata metadata{data.values.size(), data.metadata};
    auto artifact = backend.Build(rows.View(), metadata);
    for (const bool packed : {false, true}) {
        for (const bool async : {false, true}) {
            for (const bool mmap : {false, true}) {
                for (const bool known : {false, true}) {
                    SCOPED_TRACE(::testing::Message()
                                 << packed << async << mmap << known);
                    auto persisted = packed ? SerializeV3(*artifact)
                                            : SerializeV1V2(*artifact);
                    std::shared_ptr<arrow::Buffer> bytes;
                    std::vector<storage::EntryMeta> entries;
                    storage::LoadOptions options;
                    options.params = backend.LoadParams(metadata);
                    auto source = [&]() -> OpenedIndexSource {
                        if (!packed) {
                            auto files = std::make_shared<TestArtifactSource>(
                                persisted, storage::Generation::V1V2);
                            options.params = AnnotateJsonProjectionCompleteness(
                                options.params, *files);
                            return LegacyIndexSource{files, async};
                        }
                        bytes = MakePackedArtifactBuffer(persisted);
                        auto input =
                            std::make_shared<storage::RemoteInputStream>(
                                std::make_shared<arrow::io::BufferReader>(
                                    bytes));
                        auto result =
                            folly::coro::blockingWait(OpenPackedIndexStream(
                                input,
                                0,
                                3,
                                async,
                                proto::common::LoadPriority::HIGH));
                        entries = result.Directory().Entries();
                        options.params = AnnotateJsonProjectionCompleteness(
                            options.params,
                            result.Directory(),
                            result.Metadata());
                        return result;
                    }();
                    if (known)
                        options.params[INDEX_NUM_ROWS_KEY] = data.values.size();
                    else
                        options.params.erase(INDEX_NUM_ROWS_KEY);
                    auto staging = storage::LocalDirectory::CreateOwned(
                        "/tmp",
                        "ngram-json-host-XXXXXX",
                        "ngram JSON host reload");
                    options.enable_mmap = mmap;
                    options.mmap_dir_path = staging->Path();
                    auto cache = TestIndexCacheConfig();
                    cache.meta.cache_warmup_policy =
                        CacheWarmupPolicy::CacheWarmupPolicy_Disable;
                    cache.meta.support_eviction = true;
                    cache.loading_overhead = {65536, 65536};
                    auto outer = std::dynamic_pointer_cast<JsonPathIndex>(
                        LoaderRegistry::Instance()
                            .Lookup(backend.Family())
                            .Load({std::move(source), options, cache}));
                    ASSERT_NE(outer, nullptr);
                    auto inner = std::dynamic_pointer_cast<NgramIndex>(
                        LoaderTestAccess::ChildIndex(*outer));
                    ASSERT_NE(inner, nullptr);
                    auto host = LoaderTestAccess::TantivyHostDataSlot(*inner);
                    auto reader_slot =
                        LoaderTestAccess::TantivyReaderSlot(*inner);
                    auto reader = outer->CreateReader(nullptr);
                    auto check = [&] {
                        auto* json =
                            dynamic_cast<IJsonIndexReader*>(reader.get());
                        ASSERT_NE(json, nullptr);
                        auto exists = json->Exists("/a");
                        EXPECT_EQ(exists.count(), 3);
                        for (auto row : {0, 3, 5}) EXPECT_TRUE(exists[row]);
                        auto resolved = json->Resolve(
                            "/a", json->CastTypesOf("/a").front());
                        ASSERT_TRUE(resolved);
                        EXPECT_EQ(
                            dynamic_cast<const INullReader*>(resolved.get())
                                ->IsNull()
                                .count(),
                            1);
                    };
                    check();
                    reader.reset();
                    ASSERT_TRUE(host->ManualEvict(0));
                    ASSERT_TRUE(reader_slot->ManualEvict(0));
                    for (auto& [name, payload] : persisted.entries) {
                        if (!packed && name != INDEX_NULL_OFFSET &&
                            name != INDEX_NON_EXIST_OFFSET_FILE_NAME &&
                            name != INDEX_TYPE && name != "ngram_avg_row_size")
                            payload.clear();
                    }
                    for (const auto& entry : entries) {
                        if (entry.plaintext_size &&
                            entry.name != INDEX_NULL_OFFSET &&
                            entry.name != INDEX_NON_EXIST_OFFSET_FILE_NAME &&
                            entry.name != INDEX_TYPE &&
                            entry.name != "ngram_avg_row_size" &&
                            entry.name != storage::MILVUS_V3_META_ENTRY_NAME)
                            bytes->mutable_data()
                                [std::get<storage::PlainEntrySource>(
                                     entry.source)
                                     .remote_offset] ^= 1;
                    }
                    for (const auto* name : {INDEX_NULL_OFFSET,
                                             INDEX_NON_EXIST_OFFSET_FILE_NAME,
                                             "ngram_avg_row_size"}) {
                        // Legacy artifacts deliberately omit the average-size sidecar.
                        if (!packed &&
                            std::string_view(name) == "ngram_avg_row_size")
                            continue;
                        std::vector<uint8_t> saved;
                        uint8_t* corrupt = nullptr;
                        uint8_t original = 0;
                        if (packed) {
                            const auto found =
                                std::find_if(entries.begin(),
                                             entries.end(),
                                             [&](const auto& entry) {
                                                 return entry.name == name;
                                             });
                            ASSERT_NE(found, entries.end());
                            ASSERT_GT(found->plaintext_size, 0);
                            corrupt = bytes->mutable_data() +
                                      std::get<storage::PlainEntrySource>(
                                          found->source)
                                          .remote_offset;
                            original = *corrupt;
                            *corrupt ^= 1;
                        } else {
                            saved = persisted.entries.at(name);
                            persisted.entries.at(name) = {0};
                        }
                        reader = outer->CreateReader(nullptr);
                        EXPECT_THROW(
                            dynamic_cast<IJsonIndexReader*>(reader.get())
                                ->Exists("/a"),
                            SegcoreError);
                        if (packed)
                            *corrupt = original;
                        else
                            persisted.entries.at(name) = std::move(saved);
                        check();
                        EXPECT_FALSE(reader_slot->IsCached(0));
                        EXPECT_TRUE(std::filesystem::is_empty(staging->Path()));
                        reader.reset();
                        ASSERT_TRUE(host->ManualEvict(0));
                    }
                }
            }
        }
    }
}

TEST(NgramIndexCacheTest, IndependentHostPinsAndReaderRetry) {
    using Resource = tantivy::TantivyReaderResource;
    for (const size_t avg_row_size : {size_t{5}, size_t{4096}}) {
        SCOPED_TRACE(avg_row_size);
        auto directory = storage::LocalDirectory::CreateOwned(
            TestLocalPath, "ngram-split-XXXXXX", "ngram split cache");
        auto engine = std::make_shared<tantivy::TantivyIndexWrapper>(
            "ngram", directory->Path().c_str(), uintptr_t{2}, uintptr_t{4});
        const std::vector<std::string> values{"apple", "banana", "ignored"};
        engine->add_data<std::string>(values.data(), values.size(), 0);
        engine->finish();
        engine->create_reader(SetBitsetSealed);
        auto config = TestIndexCacheConfig();
        config.meta.cache_warmup_policy =
            CacheWarmupPolicy::CacheWarmupPolicy_Disable;
        config.meta.support_eviction = true;
        int reader_loads = 0;
        auto wrapper = std::make_shared<tantivy::TantivyIndexWrapper>(
            std::make_unique<SingleCellIndexStorageTranslator<Resource>>(
                config,
                false,
                [&, engine](OpContext*)
                    -> folly::coro::Task<std::unique_ptr<Resource>> {
                    if (++reader_loads == 1)
                        throw std::runtime_error(
                            "injected ngram reader failure");
                    co_return std::make_unique<Resource>(
                        engine->CreateView(),
                        cachinglayer::ResourceUsage{1024, 0});
                }));
        int host_loads = 0;
        uint32_t host_count = 3;
        uintptr_t host_min_gram = 2;
        config.key += ".host";
        auto host =
            cachinglayer::Manager::GetInstance()
                .CreateCacheSlot<NgramIndexData>(
                    std::make_unique<
                        SingleCellIndexStorageTranslator<NgramIndexData>>(
                        config,
                        false,
                        [&](OpContext*) -> folly::coro::Task<
                                            std::unique_ptr<NgramIndexData>> {
                            ++host_loads;
                            auto data = std::make_unique<NgramIndexData>(
                                host_count,
                                std::vector<size_t>{2},
                                DataType::VARCHAR,
                                host_min_gram,
                                4,
                                avg_row_size);
                            auto exists = std::make_shared<TargetBitmap>(
                                host_count, true);
                            exists->reset(2);
                            data->json_exists = std::move(exists);
                            co_return data;
                        }));
        const IndexMetadata metadata{
            ReaderCaps{.ngram_candidates = true, .exact = false},
            Domain::Row,
            DataType::VARCHAR,
            std::nullopt};
        auto index =
            std::make_shared<NgramIndex>(wrapper, host, metadata, 2, 4);
        auto reader = index->CreateReader(nullptr);
        auto* nulls = dynamic_cast<INullReader*>(reader.get());
        auto* ngram = dynamic_cast<INgramReader*>(reader.get());
        ASSERT_NE(nulls, nullptr);
        ASSERT_NE(ngram, nullptr);
        EXPECT_TRUE(nulls->IsNull()[2]);
        EXPECT_EQ(reader_loads, 0);
        EXPECT_EQ(host_loads, 1);
        auto exists = LoaderTestAccess::JsonExists(*index);
        ASSERT_NE(exists, nullptr);
        EXPECT_EQ(exists->count(), 2);
        TargetBitmap hits(3, true);
        EXPECT_THROW(ngram->Candidates("apple", PatternOp::InnerMatch, hits),
                     std::runtime_error);
        EXPECT_EQ(hits.count(), 3);
        ngram->Candidates("apple", PatternOp::InnerMatch, hits);
        EXPECT_EQ(hits.count(), 1);
        EXPECT_TRUE(hits[0]);
        EXPECT_EQ(reader_loads, 2);
        reader.reset();
        EXPECT_FALSE(host->ManualEvict(0));
        exists.reset();
        ASSERT_TRUE(host->ManualEvict(0));
        auto reader_slot = LoaderTestAccess::TantivyReaderSlot(*index);
        ASSERT_TRUE(reader_slot->ManualEvict(0));
        reader = index->CreateReader(nullptr);
        nulls = dynamic_cast<INullReader*>(reader.get());
        EXPECT_TRUE(nulls->IsNull()[2]);
        EXPECT_EQ(reader_loads, 2);
        EXPECT_EQ(host_loads, 2);
        reader->Prefetch();
        EXPECT_EQ(reader_loads, 3);
        reader.reset();
        ASSERT_TRUE(host->ManualEvict(0));
        host_count = 4;
        reader = index->CreateReader(nullptr);
        ngram = dynamic_cast<INgramReader*>(reader.get());
        TargetBitmap mismatched(4, true);
        EXPECT_THROW(
            ngram->Candidates("apple", PatternOp::InnerMatch, mismatched),
            SegcoreError);
        EXPECT_EQ(mismatched.count(), 4);
        EXPECT_THROW(reader->Prefetch(), SegcoreError);
        auto known_metadata = metadata;
        known_metadata.count = 3;
        auto known =
            std::make_shared<NgramIndex>(wrapper, host, known_metadata, 2, 4);
        EXPECT_THROW(known->CreateReader(nullptr)->Prefetch(), SegcoreError);
        reader.reset();
        ASSERT_TRUE(host->ManualEvict(0));
        host_count = 3;
        host_min_gram = 1;
        EXPECT_THROW(index->CreateReader(nullptr)->Prefetch(), SegcoreError);
        EXPECT_EQ(reader_loads, 3);
    }
}

TEST(NgramIndexCacheTest, FreshSlotUsesEachReadersContext) {
    const cachinglayer::ResourceUsage limit{16 * 1024 * 1024, 0};
    auto dlist = std::make_shared<cachinglayer::internal::DList>(
        false, limit, limit, limit, cachinglayer::EvictionConfig{});
    std::vector<int32_t> priorities;
    auto load = [&](OpContext* ctx)
        -> folly::coro::Task<std::unique_ptr<NgramIndexStorage>> {
        priorities.push_back(ctx->runtime_load_priority.value_or(-1));
        auto directory = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "ngram-pin-XXXXXX",
            "ngram pin test");
        auto engine = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
            "values", directory->Path().c_str(), uintptr_t{2}, uintptr_t{4});
        const std::string docs[] = {"apple", "banana"};
        engine->add_data<std::string>(docs, 2, 0);
        engine->finish();
        engine->create_reader(SetBitsetSealed);
        co_return std::make_unique<NgramIndexStorage>(
            std::move(directory),
            std::move(engine),
            std::make_shared<const std::vector<size_t>>(),
            DataType::VARCHAR,
            2,
            4,
            5,
            true,
            0);
    };
    IndexCacheConfig cache{
        "ngram-storage-test",
        cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                           cachinglayer::CellIdMappingMode::IDENTICAL,
                           cachinglayer::CellDataType::OTHER,
                           CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                           true},
        {1024 * 1024, 0},
        {},
        4096};
    std::weak_ptr<cachinglayer::CacheSlot<NgramIndexStorage>> slot_lifetime;
    auto make_index = [&] {
        auto slot =
            std::make_shared<cachinglayer::CacheSlot<NgramIndexStorage>>(
                std::make_unique<
                    SingleCellIndexStorageTranslator<NgramIndexStorage>>(
                    cache, false, load),
                dlist.get(),
                true,
                true,
                true,
                std::chrono::seconds(5),
                std::chrono::seconds(5));
        slot_lifetime = slot;
        return std::make_shared<NgramIndex>(
            slot,
            IndexMetadata{ReaderCaps{.ngram_candidates = true, .exact = false},
                          Domain::Row,
                          DataType::VARCHAR,
                          2},
            2,
            4);
    };
    auto index = make_index();
    OpContext first_ctx;
    first_ctx.runtime_load_priority = 0;
    OpContext second_ctx;
    second_ctx.runtime_load_priority = 1;
    auto first = index->CreateReader(&first_ctx);
    EXPECT_EQ(first->Count(), 2);
    EXPECT_TRUE(priorities.empty());
    const auto* ngram = dynamic_cast<const INgramReader*>(first.get());
    ASSERT_NE(ngram, nullptr);
    EXPECT_FALSE(ngram->CanHandle("%", PatternOp::Match));
    EXPECT_TRUE(ngram->CandidatesAreExact("app", PatternOp::InnerMatch));
    EXPECT_TRUE(priorities.empty());
    TargetBitmap candidates(2, true);
    ngram->Candidates("app", PatternOp::InnerMatch, candidates);
    ExpectBitmap(candidates, Hits(2, {0}));
    const auto scanned = first_ctx.storage_usage.scanned_total_bytes.load();
    ASSERT_GT(scanned, 0);
    ngram->Candidates("app", PatternOp::InnerMatch, candidates);
    ExpectBitmap(candidates, Hits(2, {0}));
    EXPECT_EQ(dynamic_cast<const INullReader*>(first.get())->IsNull().count(),
              0);
    EXPECT_EQ(first_ctx.storage_usage.scanned_total_bytes.load(), scanned);
    EXPECT_EQ(priorities, (std::vector<int32_t>{0}));
    index.reset();
    EXPECT_FALSE(slot_lifetime.expired());
    first.reset();
    EXPECT_TRUE(slot_lifetime.expired());
    index = make_index();
    auto second = index->CreateReader(&second_ctx);
    EXPECT_EQ(priorities, (std::vector<int32_t>{0}));
    const auto* nulls = dynamic_cast<const INullReader*>(second.get());
    ASSERT_NE(nulls, nullptr);
    EXPECT_EQ(nulls->IsNull().count(), 0);
    EXPECT_EQ(priorities, (std::vector<int32_t>{0, 1}));
    EXPECT_GT(second_ctx.storage_usage.scanned_total_bytes.load(), 0);
    index.reset();
    second.reset();
    EXPECT_TRUE(slot_lifetime.expired());
}

TEST(NgramIndexOwnershipTest, ReadersRetainEngineAndBackingDirectory) {
    auto directory = storage::LocalDirectory::CreateOwned(
        TestLocalPath, "ngram-owner-XXXXXX", "ngram ownership test");
    std::weak_ptr<storage::LocalDirectory> directory_lifetime = directory;
    auto engine = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
        "ngram", directory->Path().c_str(), uintptr_t{2}, uintptr_t{4});
    std::weak_ptr<milvus::tantivy::TantivyIndexWrapper> engine_lifetime =
        engine;
    const std::vector<std::string> values{"apple", "banana"};
    engine->add_data<std::string>(values.data(), values.size(), 0);
    engine->finish();
    engine->create_reader(SetBitsetSealed);
    auto index = std::make_shared<NgramIndex>(
        std::move(directory),
        std::move(engine),
        std::make_shared<const std::vector<size_t>>(),
        DataType::VARCHAR,
        2,
        4,
        5,
        true,
        0);
    auto first = index->CreateReader(nullptr);
    auto second = index->CreateReader(nullptr);
    EXPECT_NE(first.get(), second.get());
    index.reset();
    first.reset();
    EXPECT_FALSE(directory_lifetime.expired());
    EXPECT_FALSE(engine_lifetime.expired());
    const auto* ngram = dynamic_cast<const INgramReader*>(second.get());
    ASSERT_NE(ngram, nullptr);
    TargetBitmap candidates(values.size(), true);
    ngram->Candidates("app", PatternOp::InnerMatch, candidates);
    EXPECT_TRUE(candidates[0]);
    EXPECT_FALSE(candidates[1]);
    second.reset();
    EXPECT_TRUE(engine_lifetime.expired());
    EXPECT_TRUE(directory_lifetime.expired());
}

TEST(NgramIndexOwnershipTest,
     QueryViewSurvivesWrapperReleaseForBothStrategies) {
    for (const size_t avg_row_size : {size_t{5}, size_t{4096}}) {
        auto directory = storage::LocalDirectory::CreateOwned(
            TestLocalPath, "ngram-view-XXXXXX", "ngram view test");
        auto engine = std::make_shared<tantivy::TantivyIndexWrapper>(
            "ngram", directory->Path().c_str(), uintptr_t{2}, uintptr_t{4});
        const std::vector<std::string> values{"apple", "banana", "ignored"};
        engine->add_data<std::string>(values.data(), values.size(), 0);
        engine->finish();
        engine->create_reader(SetBitsetSealed);
        auto index = std::make_shared<NgramIndex>(
            directory,
            engine,
            std::make_shared<const std::vector<size_t>>(std::vector<size_t>{2}),
            DataType::VARCHAR,
            2,
            4,
            avg_row_size,
            true,
            0);
        auto reader = index->CreateReader(nullptr);
        reader->Prefetch();
        engine->free();
        engine.reset();
        index.reset();
        directory.reset();

        const auto& ngram = dynamic_cast<const INgramReader&>(*reader);
        TargetBitmap hits(values.size(), true);
        ngram.Candidates("apple", PatternOp::InnerMatch, hits);
        EXPECT_EQ(hits.count(), 1);
        EXPECT_TRUE(hits[0]);
        const auto& nulls = dynamic_cast<const INullReader&>(*reader);
        EXPECT_TRUE(nulls.IsNull()[2]);
        EXPECT_EQ(nulls.IsNotNull().count(), 2);
    }
}

TEST(NgramFfiBoundaryTest, EmbeddedNulCrossesFfiIntact) {
    auto directory = storage::LocalDirectory::CreateOwned(
        TestLocalPath, "ngram-nul-ffi-XXXXXX", "ngram test");
    const auto& path = directory->Path();

    milvus::tantivy::TantivyIndexWrapper wrapper(
        "ngram", path.c_str(), uintptr_t{2}, uintptr_t{4});
    std::vector<std::string> data = {std::string("xab\0cy", 6), "xabzz"};
    wrapper.add_data<std::string>(data.data(), data.size(), 0);
    wrapper.finish();
    wrapper.create_reader(milvus::index::SetBitsetSealed);

    const std::string nul_literal("ab\0c", 4);
    {
        TargetBitmap bitset(data.size());
        wrapper.ngram_match_query(nul_literal, 2, 4, &bitset);
        EXPECT_TRUE(bitset[0]);
        EXPECT_FALSE(bitset[1]) << "literal truncated at NUL to \"ab\"";
    }
    {
        auto terms = wrapper.ngram_tokenize({nul_literal}, 2, 4);
        ASSERT_EQ(terms.size(), 1);
        EXPECT_EQ(terms[0], nul_literal);
        TargetBitmap bitset(data.size());
        wrapper.ngram_term_posting_list(terms[0], &bitset);
        EXPECT_TRUE(bitset[0]);
        EXPECT_FALSE(bitset[1]);
    }
    {
        // longer than max_gram: split into 4-char grams, each carrying the NUL
        auto terms = wrapper.ngram_tokenize({data[0]}, 2, 4);
        ASSERT_EQ(terms.size(), 3);
        for (const auto& term : terms) {
            EXPECT_EQ(term.size(), 4) << "term lost bytes at NUL";
            EXPECT_NE(term.find('\0'), std::string::npos);
        }
    }
}

// The C++ gate above is the primary defense; this pins the second one: a
// literal that reaches the rust binding below min_gram must come back as a
// SegcoreError, not a panic. The binding is entered through `extern "C"`
// frames, where a panic cannot unwind and aborts the QueryNode.
TEST(NgramFfiBoundaryTest, ShortLiteralAtRustBoundaryThrows) {
    auto directory = storage::LocalDirectory::CreateOwned(
        TestLocalPath, "ngram-short-ffi-XXXXXX", "ngram test");
    const auto& path = directory->Path();

    // explicit uintptr_t: the (field, path, version, in_ram) json-stats
    // constructor would otherwise make the int literals ambiguous
    milvus::tantivy::TantivyIndexWrapper wrapper(
        "ngram", path.c_str(), uintptr_t{2}, uintptr_t{3});
    std::vector<std::string> data = {"订单（已取消）", "hello world"};
    wrapper.add_data<std::string>(data.data(), data.size(), 0);
    wrapper.finish();
    wrapper.create_reader(milvus::index::SetBitsetSealed);

    const std::string one_char_three_bytes = "订";
    ASSERT_EQ(one_char_three_bytes.size(), 3);

    {
        TargetBitmap bitset(data.size());
        EXPECT_THROW(
            wrapper.ngram_match_query(one_char_three_bytes, 2, 3, &bitset),
            milvus::SegcoreError);
        EXPECT_THROW(wrapper.ngram_match_query("a", 2, 3, &bitset),
                     milvus::SegcoreError);
    }
    EXPECT_THROW(wrapper.ngram_tokenize({one_char_three_bytes}, 2, 3),
                 milvus::SegcoreError);
    EXPECT_THROW(wrapper.ngram_tokenize({"订单", "a"}, 2, 3),
                 milvus::SegcoreError);
    EXPECT_THROW(wrapper.ngram_tokenize({}, 2, 3), milvus::SegcoreError);

    // the reader is still usable afterwards
    TargetBitmap bitset(data.size());
    wrapper.ngram_match_query("订单", 2, 3, &bitset);
    EXPECT_TRUE(bitset[0]);
    EXPECT_FALSE(bitset[1]);
    EXPECT_FALSE(wrapper.ngram_tokenize({"订单"}, 2, 3).empty());
}

}  // namespace
}  // namespace milvus::index::test
