// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "index/test_utils/AvocetTestBackends.h"
#include <gtest/gtest.h>
#include <array>
#include <stdexcept>
#include "index/scalar/inverted/InvertedIndexReader.h"
#include "index/scalar/text/TextIndexReader.h"
#include "index/scalar/ngram/NgramIndexReader.h"
#include "tokenizer.h"
#include "avocet/extension/inverted_backend.h"
#include "index/Families.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/Meta.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/test_utils/ArtifactTestUtils.h"
#include "index/scalar/inverted/InvertedIndexBuilder.h"
#include "index/scalar/text/TextIndexBuilder.h"
#include "index/scalar/ngram/NgramIndexBuilder.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/ITextMatchReader.h"
#include "index/contracts/query/INgramReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "cachinglayer/Manager.h"

namespace milvus::index::test {
namespace {
constexpr auto kDictionary = "avocet_resident_dictionary";
template <avocet::EngineKey Key>
class CaptureBackend final : public avocet::extension::InvertedBackend<Key> {
 public:
    mutable avocet::Properties received;
    std::unique_ptr<avocet::extension::Builder<Key>>
    CreateBuilder(const avocet::BuildSpec&,
                  const avocet::Properties& options) const override {
        received = options;
        throw SegcoreError(Unsupported, "captured backend options");
    }
    bool
    Supports(const avocet::InvertedIndexInfo&) const noexcept override {
        return false;
    }
    std::shared_ptr<avocet::extension::Index<Key>>
    Open(avocet::ComponentSource,
         const avocet::LoadConfig&,
         OpContext*) const override {
        throw SegcoreError(Unsupported, "capture backend has no stored format");
    }
    folly::coro::Task<std::shared_ptr<avocet::extension::Index<Key>>>
    OpenAsync(avocet::ComponentSource,
              avocet::LoadConfig,
              OpContext*) const override {
        throw SegcoreError(Unsupported, "capture backend has no stored format");
    }
};
template <avocet::EngineKey Key>
auto
Capture() {
    static auto backend = std::make_shared<CaptureBackend<Key>>();
    return backend;
}
// A query-only fixture: it records the request at the backend boundary.
template <avocet::EngineKey Key>
class QueryCaptureIndex final : public avocet::extension::Index<Key> {
    class View final : public avocet::extension::IndexView<Key> {
        void
        Execute(const avocet::Query<Key>&,
                avocet::BitmapView,
                avocet::ResultMode) override {
        }
    };

 public:
    mutable std::vector<std::pair<OpContext*, avocet::Properties>> requests;
    int64_t
    Count() const noexcept override {
        return 1;
    }
    uint64_t
    TermCount() const noexcept override {
        return 0;
    }
    std::unique_ptr<avocet::extension::IndexView<Key>>
    CreateView(OpContext* context,
               const avocet::Properties& options,
               const avocet::QueryConfig&) const override {
        requests.emplace_back(context, options);
        return std::make_unique<View>();
    }
};

template <avocet::EngineKey Key>
class QueryCaptureBackend final
    : public avocet::extension::InvertedBackend<Key> {
    class Built final : public avocet::extension::BuiltIndex<Key> {
     public:
        std::shared_ptr<QueryCaptureIndex<Key>> index;
        explicit Built(std::shared_ptr<QueryCaptureIndex<Key>> value)
            : index(std::move(value)) {
        }
        size_t
        MemoryUsage() const noexcept override {
            return 0;
        }
        void
        WriteComponents(avocet::ComponentSink&, OpContext*) const override {
            throw std::logic_error("query capture fixture cannot serialize");
        }
        void
        WriteComponents(const avocet::ComponentWriter&,
                        OpContext*) const override {
            throw std::logic_error("query capture fixture cannot serialize");
        }
        std::shared_ptr<avocet::extension::Index<Key>>
            IntoIndex(OpContext*) && override {
            return std::move(index);
        }
    };
    class Builder final : public avocet::extension::Builder<Key> {
     public:
        std::shared_ptr<QueryCaptureIndex<Key>> index;
        explicit Builder(std::shared_ptr<QueryCaptureIndex<Key>> value)
            : index(std::move(value)) {
        }
        void
        AddDocuments(const avocet::DocumentBatch<Key>&, OpContext*) override {
            throw std::logic_error("query capture fixture has no input");
        }
        std::unique_ptr<avocet::extension::BuiltIndex<Key>>
            Finish(OpContext*) && override {
            return std::make_unique<Built>(std::move(index));
        }
    };

 public:
    std::shared_ptr<QueryCaptureIndex<Key>> index =
        std::make_shared<QueryCaptureIndex<Key>>();
    std::unique_ptr<avocet::extension::Builder<Key>>
    CreateBuilder(const avocet::BuildSpec&,
                  const avocet::Properties&) const override {
        return std::make_unique<Builder>(index);
    }
    bool
    Supports(const avocet::InvertedIndexInfo&) const noexcept override {
        return false;
    }
    std::shared_ptr<avocet::extension::Index<Key>>
    Open(avocet::ComponentSource,
         const avocet::LoadConfig&,
         OpContext*) const override {
        throw std::logic_error("query capture fixture cannot open");
    }
    folly::coro::Task<std::shared_ptr<avocet::extension::Index<Key>>>
    OpenAsync(avocet::ComponentSource,
              avocet::LoadConfig,
              OpContext*) const override {
        throw std::logic_error("query capture fixture cannot open");
    }
};

template <avocet::EngineKey Key>
auto
QueryCapture() {
    static auto backend = std::make_shared<QueryCaptureBackend<Key>>();
    return backend;
}

template <avocet::EngineKey Key>
auto
MakeQueryCaptureIndex() {
    avocet::BuildSpec spec;
    spec.document_count = 1;
    avocet::InvertedIndexBuilder<Key> builder(
        spec, {{"avocet_backend", "capture-search-options"}});
    auto result = std::move(builder).Finish(nullptr);
    return std::move(result).template IntoIndex<Key>(nullptr);
}

class CaptureEnvironment final : public ::testing::Environment {
    void
    SetUp() override {
        avocet::extension::RegisterInvertedBackend<avocet::Utf8>(
            "capture-search-options", QueryCapture<avocet::Utf8>());
        avocet::extension::RegisterInvertedBackend<avocet::Utf8>(
            "capture-options", Capture<avocet::Utf8>());
        avocet::extension::RegisterInvertedBackend<int64_t>("capture-options",
                                                            Capture<int64_t>());
    }
};
const auto* capture_environment =
    ::testing::AddGlobalTestEnvironment(new CaptureEnvironment);

const std::array kFamilies = {
    families::kInverted, families::kText, families::kNgram};
Config
Options() {
    Config params = {{FIELD_ID, 101},
                     {"field_type", DataType::VARCHAR},
                     {"value_type", DataType::VARCHAR},
                     {"nested", false},
                     {SCALAR_INDEX_ENGINE_VERSION, 6},
                     {AVOCET_BUILD_MODE, "resident"},
                     {MIN_GRAM, 2},
                     {MAX_GRAM, 4}};
    return params;
}
auto
Builder(std::string_view family, const Config& params) {
    return BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance()
        .Create(std::string(family), params);
}

IIndexReaderBasePtr
Open(std::string_view family,
     const TestArtifactData& data,
     bool mmap,
     bool async,
     const Config& load_params = Config::object()) {
    auto input = std::make_shared<storage::RemoteInputStream>(
        std::make_shared<arrow::io::BufferReader>(
            MakePackedArtifactBuffer(data)));
    auto source = folly::coro::blockingWait(OpenPackedIndexStream(
        std::move(input), 0, 6, async, proto::common::LoadPriority::HIGH));
    storage::LoadOptions options;
    options.params = Options();
    options.params.erase(AVOCET_BUILD_MODE);
    options.params.update(load_params);
    // Neither the build mode nor dictionary selection is needed for loading.
    options.enable_mmap = mmap;
    if (mmap)
        options.mmap_dir_path = "/tmp";
    return LoaderRegistry::Instance()
        .Lookup(std::string(family))
        .Load({OpenedIndexSource{std::move(source)},
               options,
               TestIndexCacheConfig()})
        ->CreateReader(nullptr);
}

void
CheckReader(std::string_view family,
            const IIndexReaderBase& reader,
            std::span<const bool> valid) {
    ASSERT_EQ(reader.Count(), valid.size());
    const auto nulls = dynamic_cast<const INullReader&>(reader).IsNull();
    ASSERT_EQ(nulls.size(), valid.size());
    for (size_t row = 0; row < valid.size(); ++row)
        EXPECT_EQ(nulls[row], !valid[row]);
    TargetBitmap hits;
    bool exact = true;
    if (family == families::kText) {
        const auto& text = dynamic_cast<const ITextMatchReader&>(reader);
        hits = text.MatchQuery("term19suffix", 1);
        const auto phrase = text.PhraseMatchQuery("alpha beta", 0);
        for (size_t row = 0; row < valid.size(); ++row)
            EXPECT_EQ(phrase[row], valid[row]);
    } else if (family == families::kNgram) {
        const auto& ngram = dynamic_cast<const INgramReader&>(reader);
        hits = TargetBitmap(valid.size(), true);
        ASSERT_TRUE(ngram.CanHandle("term19suffix", PatternOp::InnerMatch));
        ngram.Candidates("term19suffix", PatternOp::InnerMatch, hits);
        exact = ngram.CandidatesAreExact("term19suffix", PatternOp::InnerMatch);
    } else {
        const auto& predicate =
            dynamic_cast<const IScalarPredicateReader<std::string_view>&>(
                reader);
        const std::string_view key = "alpha beta term19suffix";
        hits = predicate.In(1, &key);
        const auto prefix =
            dynamic_cast<const IPatternMatchReader&>(reader).PatternMatch(
                "alpha beta term19", PatternOp::PrefixMatch);
        for (size_t row = 0; row < valid.size(); ++row)
            EXPECT_EQ(prefix[row],
                      valid[row] && std::to_string(row).starts_with("19"));
    }
    ASSERT_EQ(hits.size(), valid.size());
    for (size_t row = 0; row < valid.size(); ++row) {
        const bool expected = valid[row] && row == 19;
        if (exact || expected || !valid[row])
            EXPECT_EQ(hits[row], expected) << row;
    }
}

class AvocetSearchOptionsTest : public ::testing::TestWithParam<int> {};

TEST_P(AvocetSearchOptionsTest, AllFamilyViewsReceiveIndependentSearchOptions) {
    const auto utf8 = MakeQueryCaptureIndex<avocet::Utf8>();
    const auto nulls = std::make_shared<const std::vector<size_t>>();
    const auto analyzer = std::make_shared<tantivy::Tokenizer>(
        std::string(R"({"tokenizer":"standard"})"));
    const auto inverted = [&] {
        return std::make_unique<InvertedIndexStorage<std::string_view>>(
            nullptr, utf8, nulls, DataType::VARCHAR, false, false, 0, 0);
    };
    const auto text = [&] {
        return std::make_unique<TextIndexStorage>(
            nullptr,
            TextIndexStorage::Native{utf8, analyzer},
            nulls,
            1,
            DataType::VARCHAR,
            false,
            0);
    };
    const auto ngram = [&] {
        return std::make_unique<NgramIndexStorage>(
            nullptr, utf8, nulls, DataType::VARCHAR, 2, 3, 20, false, 0);
    };
    const cachinglayer::ResourceUsage limit{16 * 1024 * 1024, 0};
    auto dlist = std::make_shared<cachinglayer::internal::DList>(
        false, limit, limit, limit, cachinglayer::EvictionConfig{});
    std::array<size_t, kFamilies.size()> loads{};
    std::array<std::shared_ptr<IIndex>, kFamilies.size()> indexes = {
        std::make_shared<InvertedIndex<std::string_view>>(inverted()),
        std::make_shared<TextIndex>(text()),
        std::make_shared<NgramIndex>(ngram())};
    if (GetParam() != 0) {
        const auto slot = [&](auto create_storage, size_t family) {
            using Storage = typename decltype(create_storage())::element_type;
            IndexCacheConfig cache{
                "avocet-search-options-" + std::to_string(family),
                cachinglayer::Meta{cachinglayer::StorageType::MEMORY,
                                   cachinglayer::CellIdMappingMode::IDENTICAL,
                                   cachinglayer::CellDataType::OTHER,
                                   CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                                   true},
                {1024 * 1024, 0},
                {},
                4096};
            auto load = [&, create_storage, family](OpContext* ctx)
                -> folly::coro::Task<std::unique_ptr<Storage>> {
                ++loads[family];
                // The loader's temporary context is not a query View context.
                EXPECT_FALSE(ctx->index_search_options);
                co_return create_storage();
            };
            return std::make_shared<cachinglayer::CacheSlot<Storage>>(
                std::make_unique<SingleCellIndexStorageTranslator<Storage>>(
                    cache, GetParam() == 2, std::move(load)),
                dlist.get(),
                true,
                true,
                true,
                std::chrono::seconds(5),
                std::chrono::seconds(5));
        };
        indexes = {
            std::make_shared<InvertedIndex<std::string_view>>(
                slot(inverted, 0), indexes[0]->Metadata()),
            std::make_shared<TextIndex>(slot(text, 1), indexes[1]->Metadata()),
            std::make_shared<NgramIndex>(
                slot(ngram, 2), indexes[2]->Metadata(), 2, 3)};
    }
    OpContext first;
    first.index_search_options =
        std::make_shared<const IndexSearchOptions>(AvocetProperties(
            Config{{"unprefixed", 23}, {"private.format", "opaque"}}));
    OpContext second;
    second.index_search_options =
        std::make_shared<const IndexSearchOptions>(AvocetProperties(
            Config{{"unprefixed", 47}, {"nested", {{"enabled", true}}}}));
    for (size_t family = 0; family < indexes.size(); ++family) {
        SCOPED_TRACE(kFamilies[family]);
        auto& requests = QueryCapture<avocet::Utf8>()->index->requests;
        requests.clear();
        auto first_reader = indexes[family]->CreateReader(&first);
        auto second_reader = indexes[family]->CreateReader(&second);
        auto empty_reader = indexes[family]->CreateReader(nullptr);
        const std::array readers{
            first_reader.get(), second_reader.get(), empty_reader.get()};
        const std::array<OpContext*, 3> contexts{&first, &second, nullptr};
        for (size_t request = 0; request < readers.size(); ++request) {
            const auto before = requests.size();
            readers[request]->Prefetch();
            ASSERT_EQ(requests.size() - before, 1);
            for (size_t i = before; i < requests.size(); ++i) {
                EXPECT_EQ(requests[i].first, contexts[request]);
                EXPECT_EQ(requests[i].second,
                          AvocetSearchOptions(contexts[request]));
            }
        }
        const auto before = requests.size();
        first_reader->Prefetch();
        EXPECT_EQ(requests.size(), before);
        EXPECT_EQ(loads[family], GetParam() == 0 ? 0 : 1);
    }
}

INSTANTIATE_TEST_SUITE_P(DirectSyncAsync,
                         AvocetSearchOptionsTest,
                         ::testing::Values(0, 1, 2));

TEST(AvocetDictionaryTest, SearchOptionsAreCompleteImmutableRequestSnapshots) {
    Config params = {{"private.dictionary", "opaque"},
                     {"unprefixed", 23},
                     {"nested", {{"enabled", true}}},
                     {"list", {1, 2}}};
    OpContext first;
    first.index_search_options =
        std::make_shared<const IndexSearchOptions>(AvocetProperties(params));
    params["unprefixed"] = 47;
    OpContext second;
    second.index_search_options =
        std::make_shared<const IndexSearchOptions>(AvocetProperties(params));
    EXPECT_EQ(AvocetSearchOptions(&first).at("unprefixed"), "23");
    EXPECT_EQ(AvocetSearchOptions(&second).at("unprefixed"), "47");
    EXPECT_EQ(AvocetSearchOptions(&first).at("private.dictionary"), "opaque");
    EXPECT_EQ(AvocetSearchOptions(&first).at("nested"), "{\"enabled\":true}");
    EXPECT_EQ(AvocetSearchOptions(&first).at("list"), "[1,2]");
    EXPECT_EQ(&AvocetSearchOptions(&first), first.index_search_options.get());
    OpContext absent;
    EXPECT_TRUE(AvocetSearchOptions(&absent).empty());
    EXPECT_TRUE(AvocetSearchOptions(nullptr).empty());
}

TEST(AvocetDictionaryTest, FamiliesPersistSelectionWithIdenticalPostings) {
    constexpr int64_t cap = 128 * 1024 * 1024;
    cachinglayer::Manager::ConfigureTieredStorage(
        {},
        {cap, cap, cap, cap, cap, cap},
        false,
        true,
        {0, false, 1000},
        std::chrono::milliseconds(0));
    for (const auto family : kFamilies) {
        SCOPED_TRACE(family);
        std::vector<std::string> owned;
        owned.reserve(2049);
        for (size_t i = 0; i < 2049; ++i) {
            auto text = "alpha beta term" + std::to_string(i) + "suffix";
            owned.push_back(std::move(text));
        }
        std::vector<std::string_view> values(owned.begin(), owned.end());
        std::array<bool, 2049> valid;
        for (size_t i = 0; i < valid.size(); ++i) valid[i] = i % 17 != 0;
        const ScalarBuildBatch<std::string_view> batch{
            values, ValidityView::FromExpanded(valid.data())};
        auto params = Options();
        const auto build = [&] {
            auto builder = Builder(family, params);
            return SerializeV3(
                *std::move(*builder).Build({std::span(&batch, 1)}));
        };
        const auto default_data = build();
        ASSERT_GT(default_data.entries.at(AVOCET_INDEX_DIRECTORY).size(), 12);
        ASSERT_EQ(default_data.entries.at(AVOCET_INDEX_DIRECTORY)[12], 2);
        params[kDictionary] = "blocktree";
        const auto tree = build();
        EXPECT_EQ(default_data.entries, tree.entries);
        params[kDictionary] = "fst";
        const auto fst = build();
        ASSERT_GT(fst.entries.at(AVOCET_INDEX_DIRECTORY).size(), 12);
        EXPECT_EQ(fst.entries.at(AVOCET_INDEX_DIRECTORY)[12], 6);
        EXPECT_EQ(fst.metadata, tree.metadata);
        for (const auto& [name, bytes] : tree.entries) {
            if (name != AVOCET_INDEX_DIRECTORY && name != AVOCET_DICTIONARY)
                EXPECT_EQ(fst.entries.at(name), bytes) << name;
        }
        for (const bool mmap : {false, true})
            for (const bool async : {false, true}) {
                SCOPED_TRACE(::testing::Message() << mmap << '/' << async);
                auto reader = Open(family, fst, mmap, async);
                CheckReader(family, *reader, valid);
            }
    }
}

TEST(AvocetDictionaryTest,
     PrivateBackendReceivesUninterpretedDictionaryAndAllOptions) {
    for (const auto family : kFamilies) {
        auto params = Options();
        params["avocet_backend"] = "capture-options";
        params[kDictionary] = "private-dictionary";
        params["private.options"] = {{"codec", "private"}, {"enabled", true}};
        params["unprefixed.option"] = 42;
        auto& received = Capture<avocet::Utf8>()->received;
        received.clear();
        ExpectSegcoreError(Unsupported, [&] {
            (void)std::move(*Builder(family, params))
                .Build(ScalarBuildInput<std::string_view>{});
        });
        EXPECT_EQ(received, AvocetProperties(params));
        ASSERT_TRUE(received.contains(kDictionary));
        EXPECT_EQ(received.at(kDictionary), "private-dictionary");
        EXPECT_EQ(received.at("unprefixed.option"), "42");
    }
    auto params = Options();
    params["field_type"] = params["value_type"] = DataType::INT64;
    params["avocet_backend"] = "capture-options";
    params[kDictionary] = "private-numeric-dictionary";
    auto backend = Capture<int64_t>();
    backend->received.clear();
    ExpectSegcoreError(Unsupported, [&] {
        auto builder =
            BuilderRegistry<ScalarBuildInput<int64_t>>::Instance().Create(
                families::kInverted, params);
        (void)std::move(*builder).Build(ScalarBuildInput<int64_t>{});
    });
    EXPECT_EQ(backend->received, AvocetProperties(params));
}

TEST(AvocetDictionaryTest, LoadersValidateRegisteredBackendSelection) {
    constexpr int64_t cap = 128 * 1024 * 1024;
    cachinglayer::Manager::ConfigureTieredStorage(
        {},
        {cap, cap, cap, cap, cap, cap},
        false,
        true,
        {0, false, 1000},
        std::chrono::milliseconds(0));
    for (const auto family : kFamilies) {
        SCOPED_TRACE(family);
        auto builder = Builder(family, Options());
        const auto data = SerializeV3(
            *std::move(*builder).Build(ScalarBuildInput<std::string_view>{}));
        for (const auto key : {"avocet_backend", AVOCET_BUILD_MODE}) {
            for (const bool async : {false, true}) {
                EXPECT_NO_THROW(
                    Open(family, data, false, async, {{key, "resident"}}));
                ExpectSegcoreError(Unsupported, [&] {
                    (void)Open(family,
                               data,
                               false,
                               async,
                               {{key, "unregistered-extension"}});
                });
                if (kHasAdditionalAvocetBackend) {
                    ExpectSegcoreError(DataFormatBroken, [&] {
                        (void)Open(family,
                                   data,
                                   false,
                                   async,
                                   {{key, AVOCET_TEST_BACKEND_ID}});
                    });
                }
                ExpectSegcoreError(InvalidParameter, [&] {
                    (void)Open(family, data, false, async, {{key, 42}});
                });
            }
        }
    }
}

TEST(AvocetDictionaryTest, UnknownBackendNamesAreRejectedByRegistry) {
    for (const auto family : kFamilies) {
        SCOPED_TRACE(family);
        for (const auto key : {"avocet_backend", AVOCET_BUILD_MODE}) {
            auto params = Options();
            params[key] = "unregistered-extension";
            auto builder = Builder(family, params);
            ExpectSegcoreError(Unsupported, [&] {
                (void)std::move(*builder).Build(
                    ScalarBuildInput<std::string_view>{});
            });
        }
    }
}

TEST(AvocetDictionaryTest, DirectBuildParamsRejectUnsupportedSelection) {
    TextIndexBuildParams text{.field_name = "text"};
    NgramBuildParams ngram{.field_name = "ngram", .min_gram = 2, .max_gram = 4};
    InvertedBuildParams inverted{.field_name = "value",
                                 .field_type = DataType::VARCHAR,
                                 .value_type = DataType::VARCHAR};
    const auto check = [&](auto& params, auto construct) {
        for (const auto selection : {"fst", "blocktree", "custom"}) {
            params.avocet_options[kDictionary] = selection;
            for (const auto version : {5, 6}) {
                params.scalar_version = version;
                for (const auto mode :
                     milvus::index::test::AvocetTestReadPolicies()) {
                    params.avocet_options["avocet_backend"] =
                        mode == avocet::ReadPolicy::Pinned
                            ? "resident"
                            : AVOCET_TEST_BACKEND_ID;
                    if (version == 6 && mode == avocet::ReadPolicy::Pinned &&
                        std::string_view(selection) != "custom")
                        EXPECT_NO_THROW(construct(params));
                    else
                        ExpectSegcoreError(DataTypeInvalid,
                                           [&] { construct(params); });
                }
            }
        }
    };
    check(text, [](auto params) {
        TextIndexBuilder builder(params);
        (void)std::move(builder).Build(ScalarBuildInput<std::string_view>{});
    });
    check(ngram, [](auto params) {
        NgramIndexBuilder<std::string_view> builder(params);
        (void)std::move(builder).Build(ScalarBuildInput<std::string_view>{});
    });
    check(inverted, [](auto params) {
        InvertedIndexBuilder<std::string_view> builder(params);
        (void)std::move(builder).Build(ScalarBuildInput<std::string_view>{});
    });
    inverted.field_type = DataType::ARRAY;
    check(inverted, [](auto params) {
        InvertedArrayIndexBuilder builder(params);
        (void)std::move(builder).Build(ScalarBuildInput<ArrayView>{});
    });
    inverted.scalar_version = 6;
    inverted.avocet_options["avocet_backend"] = "resident";
    inverted.avocet_options[kDictionary] = "fst";
    // Concrete scalar template type, not a caller-supplied value_type, determines capability.
    ExpectSegcoreError(DataTypeInvalid, [&] {
        InvertedIndexBuilder<int64_t> builder(inverted);
        (void)std::move(builder).Build(ScalarBuildInput<int64_t>{});
    });
    inverted.value_type = DataType::INT64;
    ExpectSegcoreError(DataTypeInvalid, [&] {
        InvertedArrayIndexBuilder builder(inverted);
        (void)std::move(builder).Build(ScalarBuildInput<ArrayView>{});
    });
}

TEST(AvocetDictionaryTest, RejectsMalformedAndIncompatibleParsedOptions) {
    for (const auto family : kFamilies) {
        SCOPED_TRACE(family);
        for (const auto invalid : {Config(nullptr),
                                   Config(6),
                                   Config(true),
                                   Config::array(),
                                   Config::object(),
                                   Config(""),
                                   Config("FST"),
                                   Config("unknown")}) {
            auto params = Options();
            params[kDictionary] = invalid;
            ExpectSegcoreError(DataTypeInvalid, [&] {
                (void)std::move(*Builder(family, params))
                    .Build(ScalarBuildInput<std::string_view>{});
            });
        }
        for (const auto selection : {"fst", "blocktree"}) {
            auto params = Options();
            params[kDictionary] = selection;
            if (kHasAdditionalAvocetBackend) {
                params[AVOCET_BUILD_MODE] = AVOCET_TEST_BACKEND_ID;
                ExpectSegcoreError(DataTypeInvalid, [&] {
                    (void)std::move(*Builder(family, params))
                        .Build(ScalarBuildInput<std::string_view>{});
                });
            }
            params.erase(AVOCET_BUILD_MODE);
            params[SCALAR_INDEX_ENGINE_VERSION] = 5;
            ExpectSegcoreError(DataTypeInvalid, [&] {
                (void)std::move(*Builder(family, params))
                    .Build(ScalarBuildInput<std::string_view>{});
            });
        }
    }
    auto params = Options();
    params["field_type"] = params["value_type"] = DataType::INT64;
    for (const auto selection : {"fst", "blocktree"}) {
        params[kDictionary] = selection;
        ExpectSegcoreError(DataTypeInvalid, [&] {
            auto builder =
                BuilderRegistry<ScalarBuildInput<int64_t>>::Instance().Create(
                    families::kInverted, params);
            (void)std::move(*builder).Build(ScalarBuildInput<int64_t>{});
        });
    }
}
}  // namespace
}  // namespace milvus::index::test
