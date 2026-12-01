// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "index/test_utils/IndexCacheTestUtils.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <initializer_list>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "common/Consts.h"
#include "common/OpContext.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/ValidityView.h"
#include "filemanager/FileManager.h"
#include "filemanager/InputStream.h"
#include "folly/CancellationToken.h"
#include "index/Families.h"
#include "index/IndexTypeAdapter.h"
#include "index/Meta.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/contracts/build/VectorBuildInput.h"
#include "index/contracts/growing/IGrowingIndex.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/contracts/query/IScalarValueReader.h"
#include "index/contracts/query/IVectorReader.h"
#include "index/growing/GrowingVectorSource.h"
#include "index/growing/KnowhereGrowingVectorIndex.h"
#include "index/test_utils/TestArtifactIO.h"
#include "index/vector/KnowhereEngine.h"
#include "index/vector/VectorIndexReader.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/version.h"
#include "segcore/indexing/GrowingIndexSet.h"
#include "storage/artifact/LoadOptions.h"

namespace milvus {
namespace {

void
ExpectBits(const TargetBitmap& actual,
           size_t size,
           std::initializer_list<size_t> set_bits) {
    ASSERT_EQ(actual.size(), size);
    std::vector<bool> expected(size, false);
    for (const auto bit : set_bits) {
        ASSERT_LT(bit, size);
        expected[bit] = true;
    }
    for (size_t bit = 0; bit < size; ++bit) {
        EXPECT_EQ(actual[bit], expected[bit]) << "bit=" << bit;
    }
}

void
ExpectCapsEqual(const index::ReaderCaps& actual,
                const index::ReaderCaps& expected) {
    EXPECT_EQ(actual.predicate, expected.predicate);
    EXPECT_EQ(actual.pattern_match, expected.pattern_match);
    EXPECT_EQ(actual.text_match, expected.text_match);
    EXPECT_EQ(actual.ngram_candidates, expected.ngram_candidates);
    EXPECT_EQ(actual.spatial, expected.spatial);
    EXPECT_EQ(actual.nested, expected.nested);
    EXPECT_EQ(actual.value_lookup, expected.value_lookup);
    EXPECT_EQ(actual.cheap_value_lookup, expected.cheap_value_lookup);
    EXPECT_EQ(actual.json_paths, expected.json_paths);
    EXPECT_EQ(actual.exact, expected.exact);
}

class ScalarArtifactRoundTripTest
    : public ::testing::TestWithParam<std::string> {};

TEST_P(ScalarArtifactRoundTripTest,
       NullablePredicatesSurviveBuilderSerializeLoaderRoundTrip) {
    const Config params = {
        {"field_type", static_cast<int32_t>(DataType::INT64)},
        {"value_type", static_cast<int32_t>(DataType::INT64)},
        {"nullable", true},
        {"nested", false},
        {index::ENABLE_OFFSET_CACHE, true},
    };

    const std::array<int64_t, 4> first_values = {1, 2, 1, 3};
    const std::array<bool, 4> first_valid = {true, false, true, true};
    const std::array<int64_t, 4> second_values = {2, 4, 1, 5};
    const std::array<bool, 4> second_valid = {true, true, false, true};
    const std::array<index::ScalarBuildBatch<int64_t>, 2> batches = {
        index::ScalarBuildBatch<int64_t>{
            std::span<const int64_t>(first_values),
            ValidityView::FromExpanded(first_valid.data())},
        index::ScalarBuildBatch<int64_t>{
            std::span<const int64_t>(second_values),
            ValidityView::FromExpanded(second_valid.data())},
    };
    const index::ScalarBuildInput<int64_t> input{
        std::span<const index::ScalarBuildBatch<int64_t>>(batches)};

    auto builder =
        index::BuilderRegistry<index::ScalarBuildInput<int64_t>>::Instance()
            .Create(GetParam(), params);
    ASSERT_NE(builder, nullptr);
    auto artifact = std::move(*builder).Build(input);
    ASSERT_NE(artifact, nullptr);

    index::test::TestArtifactData persisted;
    index::test::TestArtifactSink sink(persisted, storage::Generation::V1V2);
    artifact->Serialize(sink);
    static_cast<void>(sink.Finish());
    ASSERT_FALSE(persisted.entries.empty());

    index::test::TestArtifactSource source(persisted,
                                           storage::Generation::V1V2);
    storage::LoadOptions options;
    options.params = params;
    const auto loader_entry =
        index::LoaderRegistry::Instance().Lookup(GetParam());
    ASSERT_TRUE(static_cast<bool>(loader_entry));
    const auto derived_caps = loader_entry.derive_caps(options.params);
    auto reader = loader_entry
                      .Load({index::OpenedIndexSource{index::LegacyIndexSource{
                                 std::shared_ptr<storage::FileSource>(
                                     &source, [](auto*) {}),
                                 false}},
                             options,
                             milvus::index::test::TestIndexCacheConfig()})
                      ->CreateReader(nullptr);
    ASSERT_NE(reader, nullptr);

    EXPECT_EQ(reader->Count(), 8);
    EXPECT_EQ(reader->CoordDomain(), index::Domain::Row);
    EXPECT_EQ(reader->ValueType(), DataType::INT64);
    ExpectCapsEqual(reader->Caps(), derived_caps);
    EXPECT_TRUE(reader->Caps().predicate);
    EXPECT_FALSE(reader->Caps().nested);
    EXPECT_TRUE(reader->Caps().value_lookup);
    EXPECT_TRUE(reader->Caps().cheap_value_lookup);
    EXPECT_TRUE(reader->Caps().exact);

    const auto* predicate =
        dynamic_cast<const index::IScalarPredicateReader<int64_t>*>(
            reader.get());
    const auto* nulls = dynamic_cast<const index::INullReader*>(reader.get());
    const auto* values =
        dynamic_cast<const index::IScalarValueReader<int64_t>*>(reader.get());
    ASSERT_NE(predicate, nullptr);
    ASSERT_NE(nulls, nullptr);
    ASSERT_NE(values, nullptr);

    const std::array<int64_t, 2> selected = {1, 4};
    ExpectBits(predicate->In(selected.size(), selected.data()), 8, {0, 2, 5});
    ExpectBits(
        predicate->NotIn(selected.size(), selected.data()), 8, {3, 4, 7});
    ExpectBits(predicate->Range(int64_t{2}, index::CompareOp::GreaterEqual),
               8,
               {3, 4, 5, 7});
    ExpectBits(
        predicate->Range(int64_t{2}, true, int64_t{4}, true), 8, {3, 4, 5});
    ExpectBits(nulls->IsNull(), 8, {1, 6});
    ExpectBits(nulls->IsNotNull(), 8, {0, 2, 3, 4, 5, 7});

    EXPECT_EQ(values->Lookup(0), std::optional<int64_t>(1));
    EXPECT_EQ(values->Lookup(5), std::optional<int64_t>(4));
    EXPECT_EQ(values->Lookup(1), std::nullopt);
    EXPECT_EQ(values->Lookup(6), std::nullopt);
}

INSTANTIATE_TEST_SUITE_P(
    MemoryScalarFamilies,
    ScalarArtifactRoundTripTest,
    ::testing::Values(std::string(index::families::kBitmap),
                      std::string(index::families::kSort)),
    [](const ::testing::TestParamInfo<std::string>& info) {
        return info.param;
    });

class ContiguousFloatSource final : public index::GrowingVectorSource<float> {
 public:
    ContiguousFloatSource(std::vector<float> values, int64_t dim)
        : values_(std::move(values)), dim_(dim) {
        if (dim_ <= 0 || values_.size() % static_cast<size_t>(dim_) != 0) {
            throw std::invalid_argument("invalid float vector source shape");
        }
    }

    std::span<const float>
    ContiguousRows(int64_t physical_begin, int64_t row_count) const override {
        const auto [offset, count] = CheckedRange(physical_begin, row_count);
        return std::span<const float>(values_.data() + offset, count);
    }

    void
    CopyRows(int64_t physical_begin,
             int64_t row_count,
             float* output) const override {
        const auto rows = ContiguousRows(physical_begin, row_count);
        if (!rows.empty() && output == nullptr) {
            throw std::invalid_argument("null vector copy output");
        }
        std::copy(rows.begin(), rows.end(), output);
    }

    const float*
    Row(int64_t physical_offset) const override {
        const auto [offset, count] = CheckedRange(physical_offset, 1);
        static_cast<void>(count);
        return values_.data() + offset;
    }

 private:
    std::pair<size_t, size_t>
    CheckedRange(int64_t physical_begin, int64_t row_count) const {
        if (physical_begin < 0 || row_count < 0) {
            throw std::out_of_range("negative vector source range");
        }
        const auto begin = static_cast<size_t>(physical_begin);
        const auto rows = static_cast<size_t>(row_count);
        const auto available = values_.size() / static_cast<size_t>(dim_);
        if (begin > available || rows > available - begin) {
            throw std::out_of_range("vector source range exceeds data");
        }
        return {begin * static_cast<size_t>(dim_),
                rows * static_cast<size_t>(dim_)};
    }

    std::vector<float> values_;
    int64_t dim_;
};

TEST(GrowingVectorPublicationAcceptance,
     HeldPinKeepsLogicalAndPhysicalPrefixAfterLaterAdd) {
    constexpr int64_t kDim = 2;
    constexpr int64_t kBuildThreshold = 2;
    const FieldId field_id{101};
    auto source = std::make_shared<ContiguousFloatSource>(
        std::vector<float>{0.0F, 0.0F, 2.0F, 2.0F}, kDim);
    const knowhere::Json build_params = {
        {knowhere::meta::METRIC_TYPE, knowhere::metric::L2},
        {knowhere::meta::DIM, std::to_string(kDim)},
        {knowhere::indexparam::NLIST, "1"},
        {knowhere::meta::NUM_BUILD_THREAD, "1"},
    };
    const knowhere::Json search_defaults = {
        {knowhere::indexparam::NPROBE, "1"},
    };

    index::GrowingIndexSnapshotPin old_pin;
    index::GrowingIndexSnapshotPin new_pin;
    {
        segcore::GrowingIndexSet indexes;
        segcore::GrowingIndexSet::AppenderMap appenders;
        appenders.emplace(
            field_id,
            segcore::GrowingIndexSet::Appender(
                field_id,
                {},
                std::make_unique<index::KnowhereGrowingVectorIndex<float>>(
                    DataType::VECTOR_FLOAT,
                    knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC,
                    knowhere::metric::L2,
                    knowhere::Version::GetCurrentVersion().VersionNumber(),
                    kDim,
                    kBuildThreshold,
                    build_params,
                    search_defaults,
                    source,
                    false),
                false));
        indexes.RegisterBatch(std::move(appenders));

        const std::array<float, 4> first_physical = {0.0F, 0.0F, 2.0F, 2.0F};
        const std::array<bool, 4> first_valid = {true, false, true, false};
        indexes.Append(field_id,
                       0,
                       index::VectorBatch<float>{
                           .row_count = first_valid.size(),
                           .values = first_physical.data(),
                           .dim = kDim,
                           .valid = first_valid.data(),
                       });

        old_pin = indexes.PinSnapshot(nullptr, field_id);
        ASSERT_TRUE(static_cast<bool>(old_pin));
        EXPECT_EQ(old_pin.CoveredRowEnd(), 4);
        const auto* old_reader =
            dynamic_cast<const index::IVectorReader*>(&old_pin.Reader());
        ASSERT_NE(old_reader, nullptr);
        // Count()/CoordDomain() live on IIndexReaderBase; IVectorReader is a
        // separate query interface, so ask the pinned reader itself.
        EXPECT_EQ(old_pin.Reader().Count(), 2);
        EXPECT_EQ(old_pin.Reader().CoordDomain(), index::Domain::Row);
        EXPECT_TRUE(old_reader->HasValidData());
        EXPECT_EQ(old_reader->ValidCount(), 2);
        // Nullable mapping lives in knowhere's IdMap (#50524), so a reader
        // only exposes logical-row validity.
        EXPECT_TRUE(old_reader->IsRowValid(0));
        EXPECT_FALSE(old_reader->IsRowValid(1));
        EXPECT_TRUE(old_reader->IsRowValid(2));
        EXPECT_FALSE(old_reader->IsRowValid(3));
        EXPECT_TRUE(indexes.CanReleaseVectorColumn(field_id, 4));

        source.reset();
        const std::array<float, 4> second_physical = {5.0F, 5.0F, 6.0F, 6.0F};
        const std::array<bool, 3> second_valid = {false, true, true};
        indexes.Append(field_id,
                       4,
                       index::VectorBatch<float>{
                           .row_count = second_valid.size(),
                           .values = second_physical.data(),
                           .dim = kDim,
                           .valid = second_valid.data(),
                       });

        new_pin = indexes.PinSnapshot(nullptr, field_id);
        ASSERT_TRUE(static_cast<bool>(new_pin));
        EXPECT_EQ(new_pin.CoveredRowEnd(), 7);
        const auto* new_reader =
            dynamic_cast<const index::IVectorReader*>(&new_pin.Reader());
        ASSERT_NE(new_reader, nullptr);
        EXPECT_EQ(new_pin.Reader().Count(), 4);
        EXPECT_TRUE(new_reader->HasValidData());
        EXPECT_EQ(new_reader->ValidCount(), 4);
        EXPECT_FALSE(new_reader->IsRowValid(4));
        EXPECT_TRUE(new_reader->IsRowValid(5));
        EXPECT_TRUE(new_reader->IsRowValid(6));
        EXPECT_TRUE(indexes.CanReleaseVectorColumn(field_id, 7));
        EXPECT_FALSE(indexes.CanReleaseVectorColumn(field_id, 8));

        EXPECT_EQ(old_pin.CoveredRowEnd(), 4);
        EXPECT_EQ(old_pin.Reader().Count(), 2);
        EXPECT_EQ(old_reader->ValidCount(), 2);
        // The old generation shares the live append-only IdMap, so its frozen
        // logical prefix -- not the writer's -- is what it may answer for.
        EXPECT_FALSE(old_reader->IsRowValid(4));
        EXPECT_FALSE(old_reader->IsRowValid(5));
        EXPECT_FALSE(old_reader->IsRowValid(6));

        ASSERT_TRUE(old_reader->HasRawData());
        ASSERT_TRUE(new_reader->HasRawData());
        // Logical row 5 exists only in the newer generation.
        const int64_t later_logical_id = 5;
        EXPECT_ANY_THROW(static_cast<void>(
            old_reader->GetVector(GenIdsDataset(1, &later_logical_id))));
        const auto new_value =
            new_reader->GetVector(GenIdsDataset(1, &later_logical_id));
        ASSERT_EQ(new_value.size(), 2 * sizeof(float));
        std::array<float, 2> decoded{};
        std::memcpy(decoded.data(), new_value.data(), new_value.size());
        EXPECT_FLOAT_EQ(decoded[0], 5.0F);
        EXPECT_FLOAT_EQ(decoded[1], 5.0F);
    }

    ASSERT_TRUE(static_cast<bool>(old_pin));
    ASSERT_TRUE(static_cast<bool>(new_pin));
    EXPECT_EQ(old_pin.CoveredRowEnd(), 4);
    EXPECT_EQ(old_pin.Reader().Count(), 2);
    EXPECT_EQ(new_pin.CoveredRowEnd(), 7);
    EXPECT_EQ(new_pin.Reader().Count(), 4);
    const auto* old_reader =
        dynamic_cast<const index::IVectorReader*>(&old_pin.Reader());
    const auto* new_reader =
        dynamic_cast<const index::IVectorReader*>(&new_pin.Reader());
    ASSERT_NE(old_reader, nullptr);
    ASSERT_NE(new_reader, nullptr);
    EXPECT_EQ(old_reader->ValidCount(), 2);
    EXPECT_EQ(new_reader->ValidCount(), 4);
    EXPECT_FALSE(old_reader->IsRowValid(5));
    EXPECT_TRUE(new_reader->IsRowValid(5));
}

class TrackingReader final : public index::IIndexReaderBase {
 public:
    TrackingReader(int64_t count, std::shared_ptr<int> lifetime)
        : count_(count), lifetime_(std::move(lifetime)) {
    }

    index::ReaderCaps
    Caps() const override {
        return {};
    }

    index::Domain
    CoordDomain() const override {
        return index::Domain::Row;
    }

    int64_t
    Count() const override {
        return count_;
    }

    DataType
    ValueType() const override {
        return DataType::INT64;
    }

 private:
    int64_t count_;
    std::shared_ptr<int> lifetime_;
};

class TrackingIndex final : public index::IIndex {
 public:
    TrackingIndex(int64_t count, std::shared_ptr<int> lifetime)
        : count_(count), lifetime_(std::move(lifetime)) {
    }
    index::IndexMetadata
    Metadata() const override {
        return {{}, index::Domain::Row, DataType::INT64, count_};
    }
    index::IIndexReaderBasePtr
    CreateReader(milvus::OpContext*) const override {
        return std::make_unique<TrackingReader>(count_, lifetime_);
    }
    void
    CancelWarmup() const override {
    }

 private:
    int64_t count_;
    std::shared_ptr<int> lifetime_;
};

class TestGrowingIndex final : public index::IGrowingIndex {
 public:
    void
    Publish(index::IndexPtr index, int64_t covered_row_end) {
        PublishSnapshot(std::move(index), covered_row_end);
    }

    void
    Flush() override {
    }

    DataType
    ValueType() const override {
        return DataType::INT64;
    }

    std::string
    Family() const override {
        return "test";
    }
};

TEST(GrowingPublicationContractAcceptance,
     FailedReplacementPreservesCurrentAndPinOwnsLastReference) {
    index::GrowingIndexSnapshotPin held;
    std::weak_ptr<int> current_lifetime;
    {
        auto owner = std::make_unique<TestGrowingIndex>();
        auto current = std::make_shared<int>(1);
        current_lifetime = current;
        owner->Publish(std::make_shared<TrackingIndex>(4, current), 4);
        current.reset();

        held = owner->PinSnapshot();
        ASSERT_TRUE(static_cast<bool>(held));
        ASSERT_EQ(held.CoveredRowEnd(), 4);
        ASSERT_EQ(held.Reader().Count(), 4);

        auto rejected = std::make_shared<int>(2);
        std::weak_ptr<int> rejected_lifetime = rejected;
        EXPECT_ANY_THROW(
            owner->Publish(std::make_shared<TrackingIndex>(3, rejected), 3));
        rejected.reset();
        EXPECT_TRUE(rejected_lifetime.expired());

        const auto current_pin = owner->PinSnapshot();
        ASSERT_TRUE(static_cast<bool>(current_pin));
        EXPECT_EQ(current_pin.CoveredRowEnd(), 4);
        EXPECT_EQ(current_pin.Reader().Count(), 4);
        EXPECT_FALSE(current_lifetime.expired());
    }

    ASSERT_TRUE(static_cast<bool>(held));
    EXPECT_EQ(held.CoveredRowEnd(), 4);
    EXPECT_EQ(held.Reader().Count(), 4);
    EXPECT_FALSE(current_lifetime.expired());
    held = {};
    EXPECT_TRUE(current_lifetime.expired());
}

TEST(FileSourceEntryFileManagerAcceptance, StreamsAndSeeksEntries) {
    index::test::TestArtifactData artifact;
    const std::string payload = "knowhere-io-pushdown-payload";
    artifact.entries["IVF"] =
        std::vector<uint8_t>(payload.begin(), payload.end());
    index::test::TestArtifactSource source(artifact,
                                           storage::Generation::V1V2);

    auto fm = source.OpenEntryFileManager();
    ASSERT_NE(fm, nullptr);
    EXPECT_EQ(fm->IsExisted("IVF"), std::optional<bool>(true));
    EXPECT_EQ(fm->IsExisted("MISSING"), std::optional<bool>(false));

    auto stream = fm->OpenInputStream("IVF");
    ASSERT_NE(stream, nullptr);
    EXPECT_EQ(stream->Size(), payload.size());
    EXPECT_EQ(stream->Tell(), 0U);
    EXPECT_FALSE(stream->Eof());

    std::string prefix(8, '\0');
    EXPECT_EQ(stream->Read(prefix.data(), prefix.size()), 8U);
    EXPECT_EQ(prefix, "knowhere");
    EXPECT_EQ(stream->Tell(), 8U);

    EXPECT_TRUE(stream->Seek(9));
    EXPECT_EQ(stream->Tell(), 9U);
    std::string middle(2, '\0');
    EXPECT_EQ(stream->ReadAt(middle.data(), 9, 2), 2U);
    EXPECT_EQ(middle, "io");
    EXPECT_EQ(stream->Tell(), 9U);

    std::string tail(payload.size() - 9, '\0');
    EXPECT_EQ(stream->Read(tail.data(), tail.size()), tail.size());
    EXPECT_EQ(tail, "io-pushdown-payload");
    EXPECT_TRUE(stream->Eof());
}

class CountingFileSource final : public storage::FileSource {
 public:
    explicit CountingFileSource(storage::FileSource& inner) : inner_(inner) {
    }

    storage::Generation
    Gen() const override {
        return inner_.Gen();
    }

    std::vector<std::string>
    EntryNames() const override {
        return inner_.EntryNames();
    }

    bool
    HasEntry(std::string_view name) const override {
        return inner_.HasEntry(name);
    }

    int64_t
    EntrySize(std::string_view name) const override {
        return inner_.EntrySize(name);
    }

    std::vector<uint8_t>
    ReadEntry(std::string_view name) override {
        read_entry_calls.emplace_back(name);
        return inner_.ReadEntry(name);
    }

    void
    ReadEntryToLocalFile(std::string_view name,
                         const std::string& local_path) override {
        inner_.ReadEntryToLocalFile(name, local_path);
    }

    void
    ReadEntriesToLocalFile(const std::vector<std::string>& names,
                           const std::string& local_path) override {
        inner_.ReadEntriesToLocalFile(names, local_path);
    }

    std::vector<std::string>
    ReadEntriesToLocalDir(const std::vector<std::string>& names,
                          const std::string& local_dir) override {
        return inner_.ReadEntriesToLocalDir(names, local_dir);
    }

    folly::coro::Task<std::vector<uint8_t>>
    ReadEntryAsync(std::string_view name, bool use_async) override {
        read_entry_async_calls.emplace_back(name);
        co_return co_await inner_.ReadEntryAsync(name, use_async);
    }

    std::shared_ptr<milvus::FileManager>
    OpenEntryFileManager() override {
        ++open_entry_fm_calls;
        return storage::FileSource::OpenEntryFileManager();
    }

    std::vector<std::string> read_entry_calls;
    std::vector<std::string> read_entry_async_calls;
    int open_entry_fm_calls{0};

 private:
    storage::FileSource& inner_;
};

TEST(VectorMemLoaderIOPushdownAcceptance,
     NonMmapPushesEngineReadsToKnowhereSyncAndAsync) {
    constexpr int64_t kRows = 16;
    constexpr int64_t kDim = 8;
    std::vector<float> values(kRows * kDim);
    for (int64_t i = 0; i < kRows * kDim; ++i) {
        values[i] = static_cast<float>(i % 13) * 0.125f;
    }

    for (const std::string& index_type :
         {knowhere::IndexEnum::INDEX_FAISS_IDMAP,
          knowhere::IndexEnum::INDEX_FAISS_IVFFLAT}) {
        Config build_params;
        build_params[index::INDEX_TYPE] = index_type;
        build_params[index::METRIC_TYPE] = knowhere::metric::L2;
        build_params[DIM_KEY] = kDim;
        if (index_type == knowhere::IndexEnum::INDEX_FAISS_IVFFLAT) {
            build_params["nlist"] = 2;
        }
        auto adapted = index::AdaptIndexType({
            .index_type = index_type,
            .field_type = DataType::VECTOR_FLOAT,
            .element_type = DataType::NONE,
            .index_engine_version =
                knowhere::Version::GetCurrentVersion().VersionNumber(),
            .params = build_params,
        });
        ASSERT_EQ(adapted.family, index::families::kVectorMem);
        adapted.params[INDEX_NUM_ROWS_KEY] = kRows;

        auto builder =
            index::BuilderRegistry<index::VectorBuildInput<float>>::Instance()
                .Create(adapted.family, adapted.params);
        ASSERT_NE(builder, nullptr);
        auto artifact = std::move(*builder).Build(index::VectorBuildInput<float>{
            .physical_values = values,
            .logical_rows = kRows,
            .physical_rows = kRows,
            .dim = kDim,
        });
        ASSERT_NE(artifact, nullptr);

        index::test::TestArtifactData persisted;
        index::test::TestArtifactSink sink(persisted,
                                           storage::Generation::V1V2);
        artifact->Serialize(sink);
        static_cast<void>(sink.Finish());

        for (const bool use_async : {false, true}) {
            index::test::TestArtifactSource raw_source(
                persisted, storage::Generation::V1V2);
            CountingFileSource counting_source(raw_source);

            storage::LoadOptions load_opts;
            load_opts.params = adapted.params;
            load_opts.enable_mmap = false;

            const auto loader_entry = index::LoaderRegistry::Instance().Lookup(
                index::families::kVectorMem);
            ASSERT_TRUE(static_cast<bool>(loader_entry));
            auto loaded_index = loader_entry.Load(
                {index::OpenedIndexSource{index::LegacyIndexSource{
                     std::shared_ptr<storage::FileSource>(&counting_source,
                                                          [](auto*) {}),
                     use_async}},
                 load_opts,
                 milvus::index::test::TestIndexCacheConfig()});
            ASSERT_NE(loaded_index, nullptr);

            EXPECT_GE(counting_source.open_entry_fm_calls, 1);
            EXPECT_TRUE(counting_source.read_entry_async_calls.empty());
            EXPECT_FALSE(counting_source.read_entry_calls.empty());

            auto base_reader = loaded_index->CreateReader(nullptr);
            auto* vec_reader =
                dynamic_cast<const index::IVectorReader*>(base_reader.get());
            ASSERT_NE(vec_reader, nullptr);
            EXPECT_EQ(base_reader->Count(), kRows);
            EXPECT_EQ(vec_reader->Dim(), kDim);

            auto query_ds = knowhere::GenDataSet(1, kDim, values.data());
            index::VectorSearchParams search_params;
            search_params.search_params_ = knowhere::Json{{"nprobe", 2}};
            search_params.metric_type_ = knowhere::metric::L2;
            search_params.topk_ = 1;
            SearchResult search_res;
            vec_reader->Search(query_ds, search_params, {}, search_res);
            ASSERT_EQ(search_res.seg_offsets_.size(), 1U);
            EXPECT_EQ(search_res.seg_offsets_[0], 0);
        }
    }
}

TEST(VectorMemLoaderIOPushdownAcceptance,
     CancelledOpContextAbortsPushdownLoad) {
    constexpr int64_t kRows = 8;
    constexpr int64_t kDim = 4;
    std::vector<float> values(kRows * kDim, 1.0f);

    Config build_params;
    build_params[index::INDEX_TYPE] = knowhere::IndexEnum::INDEX_FAISS_IDMAP;
    build_params[index::METRIC_TYPE] = knowhere::metric::L2;
    build_params[DIM_KEY] = kDim;
    auto adapted = index::AdaptIndexType({
        .index_type = knowhere::IndexEnum::INDEX_FAISS_IDMAP,
        .field_type = DataType::VECTOR_FLOAT,
        .element_type = DataType::NONE,
        .index_engine_version =
            knowhere::Version::GetCurrentVersion().VersionNumber(),
        .params = build_params,
    });
    adapted.params[INDEX_NUM_ROWS_KEY] = kRows;

    auto builder =
        index::BuilderRegistry<index::VectorBuildInput<float>>::Instance()
            .Create(adapted.family, adapted.params);
    ASSERT_NE(builder, nullptr);
    auto artifact = std::move(*builder).Build(index::VectorBuildInput<float>{
        .physical_values = values,
        .logical_rows = kRows,
        .physical_rows = kRows,
        .dim = kDim,
    });
    index::test::TestArtifactData persisted;
    index::test::TestArtifactSink sink(persisted, storage::Generation::V1V2);
    artifact->Serialize(sink);
    static_cast<void>(sink.Finish());

    index::test::TestArtifactSource raw_source(persisted,
                                               storage::Generation::V1V2);
    CountingFileSource counting_source(raw_source);

    folly::CancellationSource cancel_src;
    cancel_src.requestCancellation();
    milvus::OpContext op_ctx(cancel_src.getToken());

    storage::LoadOptions load_opts;
    load_opts.params = adapted.params;
    load_opts.enable_mmap = false;
    load_opts.op_ctx = &op_ctx;

    const auto loader_entry =
        index::LoaderRegistry::Instance().Lookup(index::families::kVectorMem);
    ASSERT_TRUE(static_cast<bool>(loader_entry));
    EXPECT_ANY_THROW(loader_entry.Load(
        {index::OpenedIndexSource{index::LegacyIndexSource{
             std::shared_ptr<storage::FileSource>(&counting_source,
                                                  [](auto*) {}),
             false}},
         load_opts,
         milvus::index::test::TestIndexCacheConfig()}));
}

TEST(VectorDiskLoaderLazyPathAcceptance, DirectKnowhereEngineCancelWarmupSafe) {
    constexpr int64_t kRows = 4;
    constexpr int64_t kDim = 4;
    std::vector<float> values(kRows * kDim, 1.0f);
    auto engine = std::make_shared<index::KnowhereEngine>(
        DataType::VECTOR_FLOAT,
        DataType::NONE,
        knowhere::IndexEnum::INDEX_FAISS_IDMAP,
        knowhere::metric::L2,
        knowhere::Version::GetCurrentVersion().VersionNumber());
    auto ds = knowhere::GenDataSet(kRows, kDim, values.data());
    ASSERT_EQ(engine->native_index.Build(
                  ds, knowhere::Json{{"metric_type", knowhere::metric::L2},
                                     {"dim", kDim}}),
              knowhere::Status::success);
    engine->SetDim(kDim);
    auto vec_index = std::make_shared<index::VectorIndex>(engine);
    EXPECT_NO_THROW(vec_index->CancelWarmup());
}

}  // namespace
}  // namespace milvus
