// Copyright(C) 2019 - 2020 Zilliz.All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include "index/test_utils/IndexCacheTestUtils.h"

#include <arrow/api.h>
#include <arrow/builder.h>
#include <gtest/gtest.h>

#include <array>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <numeric>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "common/Array.h"
#include "common/Consts.h"
#include "common/FieldData.h"
#include "common/FieldDataJson.h"
#include "common/Json.h"
#include "common/JsonCastType.h"
#include "index/Families.h"
#include "index/IndexTypeAdapter.h"
#include "index/Meta.h"
#include "index/PackedIndexLoad.h"
#include "index/contracts/Registry.h"
#include "index/contracts/query/IJsonIndexReader.h"
#include "index/contracts/query/INgramReader.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "index/scalar/json/JsonProjectedIndexLoad.h"
#include "index/scalar/sort/SortedIndexFormat.h"
#include "indexbuilder/BuildSession.h"
#include "indexbuilder/IndexBuildCapiAdapter.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/transaction/transaction.h"
#include "milvus-storage/writer.h"
#include "storage/InsertData.h"
#include "storage/PayloadReader.h"
#include "storage/Util.h"
#include "simdjson/padded_string.h"
#include "storage/artifact/LocalDirectory.h"
#include "storage/loon_ffi/util.h"

namespace milvus::indexbuilder {
namespace {

class ScalarBuildSessionTest : public ::testing::Test {
 protected:
    void
    SetUp() override {
        root_ = storage::LocalDirectory::CreateOwned(
            std::filesystem::temp_directory_path().string(),
            "scalar-build-session-XXXXXX",
            "scalar build session test");
    }

    proto::indexcgo::BuildIndexInfo
    Info(DataType field_type, const char* index_type) const {
        proto::indexcgo::BuildIndexInfo info;
        info.set_collectionid(1);
        info.set_partitionid(2);
        info.set_segmentid(3);
        info.set_buildid(1000);
        info.set_index_version(1);
        info.set_current_scalar_index_version(3);
        auto* field = info.mutable_field_schema();
        field->set_fieldid(101);
        field->set_name("values");
        field->set_data_type(static_cast<proto::schema::DataType>(field_type));
        auto* param = info.add_index_params();
        param->set_key(index::INDEX_TYPE);
        param->set_value(index_type);
        if (std::string_view(index_type) == index::HYBRID_INDEX_TYPE) {
            // These fixtures have three distinct valid values; retain bitmap
            // routing while exercising the complete build-session input.
            param = info.add_index_params();
            param->set_key(index::BITMAP_INDEX_CARDINALITY_LIMIT);
            param->set_value("4");
        }
        info.mutable_storage_config()->set_storage_type("local");
        info.mutable_storage_config()->set_root_path(root_->Path());
        return info;
    }

    std::string
    WriteBinlog(const storage::FileManagerContext& context,
                const FieldDataPtr& field) const {
        const auto path = root_->Path() + "/insert/1";
        auto payload = std::make_shared<storage::PayloadReader>(field);
        storage::InsertData insert(payload);
        insert.SetFieldDataMeta(context.fieldDataMeta);
        insert.SetTimestamps(0, 100);
        auto bytes = insert.Serialize(storage::Remote);
        context.chunkManagerPtr->Write(path, bytes.data(), bytes.size());
        return path;
    }

    index::IIndexReaderBasePtr
    BuildAndLoad(PreparedBuild prepared,
                 nlohmann::json* metadata = nullptr,
                 bool* has_valid_bitset = nullptr) const {
        const auto family = prepared.request.family;
        const auto params = prepared.request.params;
        const auto context = prepared.file_manager_context;
        prepared.request.staging_parent = root_->Path() + "/build";
        BuildSession session(std::move(prepared.request), context);
        session.BuildFromSource();
        const auto stats = session.Publish();
        EXPECT_GT(stats.MemSize(), 0);
        EXPECT_EQ(stats.Files().size(), 1);
        if (stats.Files().size() != 1) {
            return nullptr;
        }
        auto source = index::InspectPackedIndexFile(
            {stats.Files()[0].file_name}, context);
        if (metadata) {
            *metadata = source.Metadata();
        }
        if (has_valid_bitset) {
            *has_valid_bitset =
                source.Directory().HasEntry(index::BITMAP_INDEX_VALID_BITSET);
        }
        const auto resolved_family =
            index::ResolvePackedLoadFamily(family, source.Metadata(), params);
        // Match the sealed translator's typed JSON completeness annotation.
        storage::LoadOptions options;
        options.params = params;
        options.params = index::AnnotateJsonProjectionCompleteness(
            params, source.Directory(), source.Metadata());
        const auto& field_schema = context.fieldDataMeta.field_schema;
        if (field_schema.data_type() == proto::schema::DataType::Array) {
            options.params[index::ELEMENT_NULLABLE] =
                field_schema.element_nullable();
        }
        return index::LoaderRegistry::Instance()
            .Lookup(resolved_family)
            .Load({index::OpenedIndexSource{std::move(source)},
                   std::move(options),
                   milvus::index::test::TestIndexCacheConfig()})
            ->CreateReader(nullptr);
    }

    proto::indexcgo::BuildIndexInfo
    StructScalarInfo(const char* index_type,
                     int64_t num_rows,
                     const std::string& name = "items[scores]",
                     bool nullable = true) const {
        auto info = Info(DataType::ARRAY, index_type);
        info.set_num_rows(num_rows);
        info.set_current_scalar_index_version(6);
        auto* field = info.mutable_field_schema();
        field->set_name(name);
        field->set_nullable(nullable);
        field->set_element_type(proto::schema::DataType::Int64);
        field->set_element_nullable(true);
        return info;
    }

    struct ManifestFixture {
        std::string path;
        std::shared_ptr<milvus_storage::api::Properties> props;
    };

    ManifestFixture
    WriteInt64ListManifest(
        const std::string& dir_suffix,
        const std::vector<std::optional<std::vector<std::optional<int64_t>>>>&
            rows,
        int64_t batch_max_rows = 1024) const {
        auto value_builder = std::make_shared<arrow::Int64Builder>();
        arrow::ListBuilder list_builder(arrow::default_memory_pool(),
                                        value_builder);
        for (const auto& row : rows) {
            if (!row.has_value()) {
                EXPECT_TRUE(list_builder.AppendNull().ok());
                continue;
            }
            EXPECT_TRUE(list_builder.Append().ok());
            for (const auto& elem : *row) {
                EXPECT_TRUE(elem.has_value()
                                ? value_builder->Append(*elem).ok()
                                : value_builder->AppendNull().ok());
            }
        }
        std::shared_ptr<arrow::Array> list_array;
        EXPECT_TRUE(list_builder.Finish(&list_array).ok());

        const auto base = root_->Path() + dir_suffix;
        auto schema = arrow::schema(
            {arrow::field("101",
                          list_array->type(),
                          true,
                          arrow::key_value_metadata(
                              {milvus_storage::ARROW_FIELD_ID_KEY}, {"101"}))});
        auto props = std::make_shared<milvus_storage::api::Properties>();
        milvus_storage::api::SetValue(
            *props, PROPERTY_FS_STORAGE_TYPE, LOON_FS_TYPE_LOCAL);
        milvus_storage::api::SetValue(
            *props, PROPERTY_FS_ROOT_PATH, kLoonLocalFSRootPath);
        EXPECT_FALSE(milvus_storage::api::SetValue(
                         *props,
                         PROPERTY_READER_RECORD_BATCH_MAX_ROWS,
                         std::to_string(batch_max_rows).c_str())
                         .has_value());
        milvus_storage::api::SetValue(*props,
                                      PROPERTY_WRITER_POLICY,
                                      LOON_COLUMN_GROUP_POLICY_SCHEMA_BASED);
        milvus_storage::api::SetValue(
            *props, PROPERTY_WRITER_SCHEMA_BASE_PATTERNS, "101");
        auto policy =
            milvus_storage::api::ColumnGroupPolicy::create_column_group_policy(
                props, schema);
        EXPECT_TRUE(policy.ok()) << policy.status();
        auto writer = milvus_storage::api::Writer::create(
            base, schema, std::move(policy).ValueOrDie(), props);
        for (int64_t start = 0; start < list_array->length();
             start += batch_max_rows) {
            auto slice = list_array->Slice(start, batch_max_rows);
            EXPECT_TRUE(writer
                            ->write(arrow::RecordBatch::Make(
                                schema, slice->length(), {slice}))
                            .ok());
        }
        auto groups = writer->close();
        EXPECT_TRUE(groups.ok()) << groups.status();

        auto fs =
            AdaptBuildIndexInfo(StructScalarInfo(index::BITMAP_INDEX_TYPE, 0),
                                BuildPurpose::ScalarIndex)
                .file_manager_context.fs;
        auto txn_res =
            milvus_storage::api::transaction::Transaction::Open(fs, base);
        EXPECT_TRUE(txn_res.ok()) << txn_res.status();
        auto txn = std::move(txn_res).ValueOrDie();
        txn->AppendFiles(*groups.ValueOrDie());
        auto ver = txn->Commit();
        EXPECT_TRUE(ver.ok()) << ver.status();
        return {Config{{"base_path", base}, {"ver", ver.ValueOrDie()}}.dump(),
                std::move(props)};
    }

    std::shared_ptr<storage::LocalDirectory> root_;
};

TEST_F(ScalarBuildSessionTest, SortedWireVersionSelectsPackedLayout) {
    std::vector<int64_t> values(index::sort_format::kRowsPerBlock + 3);
    std::iota(values.begin(), values.end(), int64_t{0});
    for (int version : {5, 6, 7}) {
        SCOPED_TRACE(version);
        auto info = Info(DataType::INT64, index::ASCENDING_SORT);
        info.set_current_scalar_index_version(version);
        auto* rows = info.add_index_params();
        rows->set_key("sort_block_rows");
        rows->set_value("4096");
        info.set_num_rows(values.size());
        auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
        auto data = storage::CreateFieldData(
            DataType::INT64, DataType::NONE, false, 1, values.size());
        data->FillFieldData(values.data(), values.size());
        info.add_insert_files(WriteBinlog(prepared.file_manager_context, data));
        nlohmann::json metadata;
        auto reader = BuildAndLoad(
            AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex), &metadata);
        ASSERT_NE(reader, nullptr);
        if (version >= index::sort_format::kMinBlockedEngineVersion) {
            EXPECT_EQ(metadata.at("sort_block_version"), 1);
            EXPECT_EQ(metadata.at("sort_blocks").size(), 5);
        } else {
            EXPECT_FALSE(metadata.contains("sort_blocks"));
        }
        const auto& predicate =
            dynamic_cast<const index::IScalarPredicateReader<int64_t>&>(
                *reader);
        const auto hits = predicate.In(1, &values.back());
        ASSERT_EQ(hits.size(), values.size());
        EXPECT_EQ(hits.count(), 1);
        EXPECT_TRUE(hits[values.size() - 1]);
    }
}

TEST_F(ScalarBuildSessionTest, LowVersionFmPublishesPackedArtifact) {
    const std::vector<std::string> values{"alpha", "beta", ""};
    constexpr uint8_t validity = 0b00000011;
    auto info = Info(DataType::VARCHAR, index::FMINDEX_INDEX_TYPE);
    info.set_current_scalar_index_version(0);
    info.set_num_rows(values.size());
    info.mutable_field_schema()->set_nullable(true);
    auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
    ASSERT_EQ(prepared.request.output.generation, storage::Generation::V3);
    auto data = storage::CreateFieldData(
        DataType::VARCHAR, DataType::NONE, true, 1, values.size());
    data->FillFieldData(values.data(), &validity, values.size(), 0);
    info.add_insert_files(WriteBinlog(prepared.file_manager_context, data));
    auto reader =
        BuildAndLoad(AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex));
    ASSERT_NE(reader, nullptr);
    const auto* patterns =
        dynamic_cast<const index::IPatternMatchReader*>(reader.get());
    const auto* nulls = dynamic_cast<const index::INullReader*>(reader.get());
    ASSERT_NE(patterns, nullptr);
    ASSERT_NE(nulls, nullptr);
    const auto hits =
        patterns->PatternMatch("alp", index::PatternOp::PrefixMatch);
    ASSERT_EQ(hits.size(), values.size());
    EXPECT_EQ(hits.count(), 1);
    EXPECT_TRUE(hits[0]);
    const auto is_null = nulls->IsNull();
    ASSERT_EQ(is_null.size(), values.size());
    EXPECT_EQ(is_null.count(), 1);
    EXPECT_TRUE(is_null[2]);
}

template <typename T>
class BsiBuildSessionTest : public ScalarBuildSessionTest {};
using BsiTypes = ::testing::Types<int8_t, int16_t, int32_t, int64_t>;
TYPED_TEST_SUITE(BsiBuildSessionTest, BsiTypes);

// A BSI index goes through the same build session, published file and packed
// loader as the other scalar indexes. The reloaded index answers like a scan
// of the source rows, including the extrema of the type and NULL rows.
TYPED_TEST(BsiBuildSessionTest, ReloadedIndexAnswersLikeAScan) {
    using T = TypeParam;
    constexpr T lowest = std::numeric_limits<T>::min();
    constexpr T highest = std::numeric_limits<T>::max();
    // Rows 3 and 6 are NULL; 7 is held by a NULL row only.
    const std::vector<T> values{
        lowest, -1, 0, 7, 1, highest, 0, highest, lowest, 42};
    const std::array<uint8_t, 2> validity{0b10110111, 0b00000011};
    const auto is_valid = [](size_t row) { return row != 3 && row != 6; };
    const DataType type = index::CppDataType<T>();

    auto info = this->Info(type, index::BSI_INDEX_TYPE);
    // The artifact is packed V3 for every scalar index engine version.
    info.set_current_scalar_index_version(0);
    info.set_num_rows(values.size());
    info.mutable_field_schema()->set_nullable(true);
    auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
    ASSERT_EQ(prepared.request.family, index::families::kBsi);
    ASSERT_EQ(prepared.request.output.generation, storage::Generation::V3);
    auto data =
        storage::CreateFieldData(type, DataType::NONE, true, 1, values.size());
    data->FillFieldData(values.data(), validity.data(), values.size(), 0);
    info.add_insert_files(
        this->WriteBinlog(prepared.file_manager_context, data));
    auto reader = this->BuildAndLoad(
        AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex));
    ASSERT_NE(reader, nullptr);
    ASSERT_EQ(reader->Count(), values.size());
    EXPECT_EQ(reader->ValueType(), type);
    const auto* predicate =
        dynamic_cast<const index::IScalarPredicateReader<T>*>(reader.get());
    const auto* nulls = dynamic_cast<const index::INullReader*>(reader.get());
    ASSERT_NE(predicate, nullptr);
    ASSERT_NE(nulls, nullptr);

    const auto expect_rows = [&](const TargetBitmap& hits,
                                 const std::function<bool(T)>& matches,
                                 const std::string& what) {
        ASSERT_EQ(hits.size(), values.size()) << what;
        for (size_t row = 0; row < values.size(); ++row) {
            EXPECT_EQ(hits[row], is_valid(row) && matches(values[row]))
                << what << ", row " << row;
        }
    };
    for (const T key : {lowest, T{-1}, T{0}, T{7}, T{42}, highest}) {
        const auto at = " at " + std::to_string(key);
        expect_rows(
            predicate->In(1, &key), [&](T v) { return v == key; }, "In" + at);
        expect_rows(
            predicate->NotIn(1, &key),
            [&](T v) { return v != key; },
            "NotIn" + at);
        expect_rows(
            predicate->Range(key, index::CompareOp::LessThan),
            [&](T v) { return v < key; },
            "LessThan" + at);
        expect_rows(
            predicate->Range(key, index::CompareOp::LessEqual),
            [&](T v) { return v <= key; },
            "LessEqual" + at);
        expect_rows(
            predicate->Range(key, index::CompareOp::GreaterThan),
            [&](T v) { return v > key; },
            "GreaterThan" + at);
        expect_rows(
            predicate->Range(key, index::CompareOp::GreaterEqual),
            [&](T v) { return v >= key; },
            "GreaterEqual" + at);
    }
    expect_rows(
        predicate->Range(lowest, true, highest, true),
        [](T) { return true; },
        "the whole type");
    expect_rows(
        predicate->Range(lowest, false, highest, false),
        [&](T v) { return v > lowest && v < highest; },
        "between the extrema");
    const std::array<T, 3> keys{lowest, highest, T{7}};
    expect_rows(
        predicate->In(keys.size(), keys.data()),
        [&](T v) { return v == lowest || v == highest; },
        "In of the extrema");

    const auto is_null = nulls->IsNull();
    const auto is_not_null = nulls->IsNotNull();
    ASSERT_EQ(is_null.size(), values.size());
    ASSERT_EQ(is_not_null.size(), values.size());
    for (size_t row = 0; row < values.size(); ++row) {
        EXPECT_EQ(is_null[row], !is_valid(row)) << "row " << row;
        EXPECT_EQ(is_not_null[row], is_valid(row)) << "row " << row;
    }
}

template <typename T>
class ScalarMissingBinlogPrefixTest : public ScalarBuildSessionTest {};
using PrefixTypes =
    ::testing::Types<int8_t, int16_t, int32_t, int64_t, std::string>;
TYPED_TEST_SUITE(ScalarMissingBinlogPrefixTest, PrefixTypes);

template <typename T>
constexpr DataType
PrefixType() {
    if constexpr (std::is_same_v<T, int8_t>)
        return DataType::INT8;
    if constexpr (std::is_same_v<T, int16_t>)
        return DataType::INT16;
    if constexpr (std::is_same_v<T, int32_t>)
        return DataType::INT32;
    if constexpr (std::is_same_v<T, int64_t>)
        return DataType::INT64;
    return DataType::VARCHAR;
}

template <typename T>
T
PrefixValue(int value) {
    if constexpr (std::is_same_v<T, std::string>) {
        return std::to_string(value);
    } else {
        return static_cast<T>(value);
    }
}

TYPED_TEST(ScalarMissingBinlogPrefixTest,
           HybridFillsNullOrDefaultBeforeSourceRows) {
    using T = TypeParam;
    using QueryT =
        std::conditional_t<std::is_same_v<T, std::string>, std::string_view, T>;
    constexpr int64_t missing = 100;
    const std::vector<T> values{PrefixValue<T>(5),
                                PrefixValue<T>(30),
                                PrefixValue<T>(10),
                                PrefixValue<T>(5),
                                PrefixValue<T>(30),
                                PrefixValue<T>(10)};
    const std::array<uint8_t, 1> validity{0b00010101};
    for (const bool with_default : {false, true}) {
        SCOPED_TRACE(with_default);
        auto info = this->Info(PrefixType<T>(), index::HYBRID_INDEX_TYPE);
        info.set_num_rows(missing + values.size());
        info.set_lack_binlog_rows(missing);
        auto* field = info.mutable_field_schema();
        field->set_nullable(true);
        if (with_default) {
            auto* value = field->mutable_default_value();
            if constexpr (std::is_same_v<T, std::string>)
                value->set_string_data("10");
            else if constexpr (std::is_same_v<T, int64_t>)
                value->set_long_data(10);
            else
                value->set_int_data(10);
        }
        // Serialize a real binlog, then adapt the complete wire request.
        auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
        // The session derives the missing prefix from the decoded source rows.
        EXPECT_EQ(prepared.request.expected_rows -
                      static_cast<int64_t>(values.size()),
                  missing);
        auto data = storage::CreateFieldData(
            PrefixType<T>(), DataType::NONE, true, 1, values.size());
        data->FillFieldData(values.data(), validity.data(), values.size(), 0);
        const auto path =
            this->WriteBinlog(prepared.file_manager_context, data);
        info.add_insert_files(path);
        prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
        auto reader = this->BuildAndLoad(std::move(prepared));
        ASSERT_NE(reader, nullptr);
        ASSERT_EQ(reader->Count(), missing + values.size());
        EXPECT_EQ(reader->CoordDomain(), index::Domain::Row);
        const auto* predicate =
            dynamic_cast<const index::IScalarPredicateReader<QueryT>*>(
                reader.get());
        const auto* nulls =
            dynamic_cast<const index::INullReader*>(reader.get());
        ASSERT_NE(predicate, nullptr);
        ASSERT_NE(nulls, nullptr);
        const T default_value = PrefixValue<T>(10);
        const QueryT key = default_value;
        const auto in = predicate->In(1, &key);
        const auto not_in = predicate->NotIn(1, &key);
        const auto is_null = nulls->IsNull();
        const auto is_not_null = nulls->IsNotNull();
        for (int64_t row = 0; row < reader->Count(); ++row) {
            const bool valid =
                row < missing ? with_default : ((row - missing) % 2 == 0);
            const T& value =
                row < missing ? default_value : values[row - missing];
            EXPECT_EQ(in[row], valid && value == default_value) << row;
            EXPECT_EQ(not_in[row], valid && value != default_value) << row;
            EXPECT_EQ(is_null[row], !valid) << row;
            EXPECT_EQ(is_not_null[row], valid) << row;
        }
        for (const auto op : {index::CompareOp::LessThan,
                              index::CompareOp::LessEqual,
                              index::CompareOp::GreaterThan,
                              index::CompareOp::GreaterEqual}) {
            const auto hits = predicate->Range(key, op);
            ASSERT_EQ(hits.size(), reader->Count());
            for (int64_t row = 0; row < reader->Count(); ++row) {
                const bool valid =
                    row < missing ? with_default : ((row - missing) % 2 == 0);
                const T& value =
                    row < missing ? default_value : values[row - missing];
                const bool hit =
                    op == index::CompareOp::LessThan    ? value < default_value
                    : op == index::CompareOp::LessEqual ? value <= default_value
                    : op == index::CompareOp::GreaterThan
                        ? value > default_value
                        : value >= default_value;
                EXPECT_EQ(hits[row], valid && hit) << row;
            }
        }
        for (const bool lower_inclusive : {false, true}) {
            for (const bool upper_inclusive : {false, true}) {
                const T lower = PrefixValue<T>(10);
                const T upper = PrefixValue<T>(30);
                const auto hits = predicate->Range(QueryT(lower),
                                                   lower_inclusive,
                                                   QueryT(upper),
                                                   upper_inclusive);
                ASSERT_EQ(hits.size(), reader->Count());
                for (int64_t row = 0; row < reader->Count(); ++row) {
                    const bool valid = row < missing
                                           ? with_default
                                           : ((row - missing) % 2 == 0);
                    const T& value =
                        row < missing ? default_value : values[row - missing];
                    const bool hit =
                        (lower_inclusive ? value >= lower : value > lower) &&
                        (upper_inclusive ? value <= upper : value < upper);
                    EXPECT_EQ(hits[row], valid && hit) << row;
                }
            }
        }
    }
}

TEST_F(ScalarBuildSessionTest,
       StructArraySubFieldKeepsNestedBitmapAndHybridRouting) {
    for (const auto value_type : {DataType::INT32, DataType::VARCHAR}) {
        for (const auto* index_type :
             {index::BITMAP_INDEX_TYPE, index::HYBRID_INDEX_TYPE}) {
            SCOPED_TRACE(::testing::Message()
                         << index_type << "/" << static_cast<int>(value_type));
            auto info = Info(DataType::ARRAY, index_type);
            info.set_num_rows(4);
            auto* field = info.mutable_field_schema();
            field->set_name("profile[values]");
            field->set_element_type(
                static_cast<proto::schema::DataType>(value_type));
            auto prepared =
                AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
            EXPECT_EQ(prepared.request.family,
                      std::string(index_type) == index::BITMAP_INDEX_TYPE
                          ? index::families::kBitmap
                          : index::families::kHybrid);
            EXPECT_EQ(prepared.request.value_type, value_type);
            EXPECT_EQ(prepared.request.params.at("nested"), true);
            std::vector<Array> arrays;
            arrays.reserve(4);
            for (const auto& values : std::vector<std::vector<int32_t>>{
                     {10, 20}, {}, {}, {20, 30}}) {
                proto::schema::ScalarField scalar;
                if (value_type == DataType::VARCHAR) {
                    for (const auto value : values)
                        scalar.mutable_string_data()->add_data(
                            std::to_string(value));
                    if (values.empty())
                        scalar.mutable_string_data();
                } else {
                    for (const auto value : values)
                        scalar.mutable_int_data()->add_data(value);
                    if (values.empty())
                        scalar.mutable_int_data();
                }
                arrays.emplace_back(scalar);
            }
            auto data =
                storage::CreateFieldData(DataType::ARRAY, value_type, false);
            data->FillFieldData(arrays.data(), arrays.size());
            info.add_insert_files(
                WriteBinlog(prepared.file_manager_context, data));
            prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
            auto reader = BuildAndLoad(std::move(prepared));
            ASSERT_NE(reader, nullptr);
            EXPECT_EQ(reader->CoordDomain(), index::Domain::Element);
            EXPECT_EQ(reader->Count(), 4);
            auto check = [&](const auto& key) {
                using T = std::decay_t<decltype(key)>;
                const auto* predicate =
                    dynamic_cast<const index::IScalarPredicateReader<T>*>(
                        reader.get());
                ASSERT_NE(predicate, nullptr);
                const auto hits = predicate->In(1, &key);
                ASSERT_EQ(hits.size(), 4);
                EXPECT_FALSE(hits[0]);
                EXPECT_TRUE(hits[1]);
                EXPECT_TRUE(hits[2]);
                EXPECT_FALSE(hits[3]);
            };
            if (value_type == DataType::VARCHAR)
                check(std::string_view("20"));
            else
                check(int32_t{20});
        }
    }
}

// The proxy encodes an index on the JSON field itself as the empty JSON
// pointer, so every indexed value sits at the document root.
TEST_F(ScalarBuildSessionTest, TypedJsonIndexOnFieldRoot) {
    constexpr int64_t rows = 30;
    std::vector<Json> documents;
    documents.reserve(rows);
    for (int64_t row = 0; row < rows; ++row) {
        std::string raw;
        if (row % 3 == 0) {
            raw = std::to_string(row);
        } else if (row % 3 == 1) {
            raw = "\"s" + std::to_string(row % 2) + "\"";
        } else {
            raw = "{\"a\":" + std::to_string(row) + "}";
        }
        documents.emplace_back(simdjson::padded_string(raw));
    }
    struct Case {
        const char* index_type;
        const char* cast;
    };
    for (const auto& [index_type, cast] :
         {Case{index::INVERTED_INDEX_TYPE, "DOUBLE"},
          Case{index::ASCENDING_SORT, "DOUBLE"},
          Case{index::INVERTED_INDEX_TYPE, "VARCHAR"},
          Case{index::BITMAP_INDEX_TYPE, "VARCHAR"}}) {
        SCOPED_TRACE(::testing::Message() << index_type << "/" << cast);
        auto info = Info(DataType::JSON, index_type);
        info.set_num_rows(rows);
        auto* param = info.add_index_params();
        param->set_key(JSON_CAST_TYPE);
        param->set_value(cast);
        param = info.add_index_params();
        param->set_key(JSON_PATH);
        param->set_value("");
        auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
        auto data = std::make_shared<FieldData<Json>>(DataType::JSON, false);
        data->add_json_data(documents);
        info.add_insert_files(WriteBinlog(prepared.file_manager_context, data));
        prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
        nlohmann::json metadata;
        auto reader = BuildAndLoad(std::move(prepared), &metadata);
        ASSERT_NE(reader, nullptr);
        EXPECT_FALSE(metadata.contains("json_projection_validity_version"));
        EXPECT_EQ(reader->Count(), rows);
        const auto* json =
            dynamic_cast<const index::IJsonIndexReader*>(reader.get());
        ASSERT_NE(json, nullptr);
        const auto resolved = json->Resolve("", JsonCastType::FromString(cast));
        ASSERT_TRUE(static_cast<bool>(resolved));
        if (std::string_view(cast) == "DOUBLE") {
            const auto* predicate =
                dynamic_cast<const index::IScalarPredicateReader<double>*>(
                    resolved.get());
            ASSERT_NE(predicate, nullptr);
            const double key = 3.0;
            const auto hits = predicate->In(1, &key);
            ASSERT_EQ(hits.size(), rows);
            EXPECT_EQ(hits.count(), 1);
            EXPECT_TRUE(hits[3]);
            EXPECT_EQ(
                predicate->Range(0.0, index::CompareOp::GreaterEqual).count(),
                10);
        } else {
            const auto* predicate = dynamic_cast<
                const index::IScalarPredicateReader<std::string_view>*>(
                resolved.get());
            ASSERT_NE(predicate, nullptr);
            const std::string_view key = "s0";
            const auto hits = predicate->In(1, &key);
            ASSERT_EQ(hits.size(), rows);
            // Rows 4, 10, 16, 22 and 28 hold the root string "s0".
            EXPECT_EQ(hits.count(), 5);
            EXPECT_TRUE(hits[4]);
        }
    }
}

// Every array family must certify key lookup even when all projections are valid.
TEST_F(ScalarBuildSessionTest, JsonArrayValidityVersion) {
    std::vector<Json> documents;
    // Five distinct numbers exceed the fixture's HYBRID bitmap limit of four.
    for (const std::string raw :
         {R"({"a":[true,1,2,3,4,5,"x"]})", R"({"a":[]})"}) {
        documents.emplace_back(simdjson::padded_string(raw));
    }
    using Type = index::ScalarIndexType;
    struct Case {
        const char* index_type;
        const char* cast;
        int version;
        Type hybrid_target = Type::NONE;
    };
    for (const auto& [index_type, cast, version, hybrid_target] :
         {Case{index::INVERTED_INDEX_TYPE, "ARRAY_BOOL", 3},
          Case{index::INVERTED_INDEX_TYPE, "ARRAY_DOUBLE", 3},
          Case{index::INVERTED_INDEX_TYPE, "ARRAY_VARCHAR", 3},
          Case{index::ASCENDING_SORT,
               "ARRAY_DOUBLE",
               kArrayHybridStlSortMinVersion},
          Case{index::HYBRID_INDEX_TYPE, "ARRAY_BOOL", 3, Type::BITMAP},
          Case{index::HYBRID_INDEX_TYPE, "ARRAY_DOUBLE", 3, Type::INVERTED},
          Case{index::HYBRID_INDEX_TYPE,
               "ARRAY_DOUBLE",
               kArrayHybridStlSortMinVersion,
               Type::STLSORT}}) {
        SCOPED_TRACE(::testing::Message()
                     << index_type << "/" << cast << "/" << version);
        auto info = Info(DataType::JSON, index_type);
        info.set_current_scalar_index_version(version);
        if (version >= kArrayHybridStlSortMinVersion) {
            auto* enable = info.add_index_params();
            enable->set_key(index::ENABLE_ARRAY_SORT_INDEX);
            enable->set_value("true");
        }
        info.set_num_rows(documents.size());
        auto* param = info.add_index_params();
        param->set_key(JSON_CAST_TYPE);
        param->set_value(cast);
        param = info.add_index_params();
        param->set_key(JSON_PATH);
        param->set_value("/a");
        auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
        auto data = std::make_shared<FieldData<Json>>(DataType::JSON, false);
        data->add_json_data(documents);
        info.add_insert_files(WriteBinlog(prepared.file_manager_context, data));
        nlohmann::json metadata;
        bool has_valid_bitset = false;
        auto reader =
            BuildAndLoad(AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex),
                         &metadata,
                         &has_valid_bitset);
        ASSERT_NE(reader, nullptr);
        const auto& marker = metadata.at("json_projection_validity_version");
        EXPECT_TRUE(marker.is_number_integer());
        EXPECT_EQ(marker, 1);
        if (hybrid_target != Type::NONE) {
            EXPECT_EQ(metadata.at(index::INDEX_TYPE).get<uint8_t>(),
                      static_cast<uint8_t>(hybrid_target));
        }
        if (hybrid_target == Type::BITMAP) {
            EXPECT_TRUE(has_valid_bitset);
        }
    }
}

// Non-nullable JSON still needs row validity when HYBRID selects BITMAP.
TEST_F(ScalarBuildSessionTest, JsonArrayBitmapPreservesProjectionValidity) {
    std::vector<Json> documents;
    for (const std::string raw : {R"({"a":[2]})",
                                  R"({"a":[]})",
                                  R"({"a":["x"]})",
                                  R"({"a":[null,{},[]]})",
                                  R"({"a":[null,{},[],2]})",
                                  R"({})",
                                  R"({"a":null})",
                                  R"({"a":2})",
                                  R"({"a":{"b":2}})"}) {
        documents.emplace_back(simdjson::padded_string(raw));
    }
    auto info = Info(DataType::JSON, index::HYBRID_INDEX_TYPE);
    info.set_num_rows(documents.size());
    ASSERT_FALSE(info.field_schema().nullable());
    auto* param = info.add_index_params();
    param->set_key(JSON_CAST_TYPE);
    param->set_value("ARRAY_DOUBLE");
    param = info.add_index_params();
    param->set_key(JSON_PATH);
    param->set_value("/a");
    auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
    auto data = std::make_shared<FieldData<Json>>(DataType::JSON, false);
    data->add_json_data(documents);
    info.add_insert_files(WriteBinlog(prepared.file_manager_context, data));
    nlohmann::json metadata;
    auto reader = BuildAndLoad(
        AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex), &metadata);
    ASSERT_NE(reader, nullptr);
    EXPECT_EQ(metadata.at("json_projection_validity_version"), 1);
    ASSERT_EQ(metadata.at(index::INDEX_TYPE).get<uint8_t>(),
              static_cast<uint8_t>(index::ScalarIndexType::BITMAP));
    const auto* json =
        dynamic_cast<const index::IJsonIndexReader*>(reader.get());
    ASSERT_NE(json, nullptr);
    const auto resolved =
        json->Resolve("/a", JsonCastType::FromString("ARRAY_DOUBLE"));
    ASSERT_TRUE(static_cast<bool>(resolved));
    const auto* nulls = dynamic_cast<const index::INullReader*>(resolved.get());
    ASSERT_NE(nulls, nullptr);
    const auto valid = nulls->IsNotNull();
    ASSERT_EQ(valid.size(), documents.size());
    const auto exists = json->Exists("/a");
    ASSERT_EQ(exists.size(), documents.size());
    for (size_t i = 0; i < documents.size(); ++i) {
        EXPECT_EQ(valid[i], i < 5) << i;
        EXPECT_EQ(exists[i], documents[i].exist("/a")) << i;
    }
    // EXISTS scans past nested empty values; extraction must still see the full array.
    const auto* predicate =
        dynamic_cast<const index::IScalarPredicateReader<double>*>(
            resolved.get());
    ASSERT_NE(predicate, nullptr);
    const double key = 2;
    const auto hits = predicate->In(1, &key);
    EXPECT_EQ(hits.count(), 2);
    EXPECT_TRUE(hits[0]);
    EXPECT_TRUE(hits[4]);
}

// The Go side encodes an NGRAM on the whole JSON field (json_path naming the
// field itself, or omitted) as the empty pointer. Root strings are indexed;
// other roots exist but carry no value.
TEST_F(ScalarBuildSessionTest, NgramJsonIndexOnFieldRoot) {
    constexpr int64_t rows = 30;
    std::vector<Json> documents;
    documents.reserve(rows);
    for (int64_t row = 0; row < rows; ++row) {
        std::string raw;
        if (row % 3 == 0) {
            raw = "\"apple pie " + std::to_string(row) + "\"";
        } else if (row % 3 == 1) {
            raw = "{\"body\":\"apple\"}";
        } else {
            raw = std::to_string(row);
        }
        documents.emplace_back(simdjson::padded_string(raw));
    }
    auto info = Info(DataType::JSON, index::NGRAM_INDEX_TYPE);
    info.set_num_rows(rows);
    const std::array<std::pair<std::string, std::string>, 4> params{{
        {JSON_CAST_TYPE, "VARCHAR"},
        {JSON_PATH, ""},
        {index::MIN_GRAM, "2"},
        {index::MAX_GRAM, "3"},
    }};
    for (const auto& [key, value] : params) {
        auto* param = info.add_index_params();
        param->set_key(key);
        param->set_value(value);
    }
    auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
    ASSERT_EQ(prepared.request.family, index::families::kNgram);
    auto data = std::make_shared<FieldData<Json>>(DataType::JSON, false);
    data->add_json_data(documents);
    info.add_insert_files(WriteBinlog(prepared.file_manager_context, data));
    prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
    nlohmann::json metadata;
    auto reader = BuildAndLoad(std::move(prepared), &metadata);
    ASSERT_NE(reader, nullptr);
    const auto& version = metadata.at("json_projection_validity_version");
    EXPECT_TRUE(version.is_number_integer());
    EXPECT_EQ(version, 1);
    EXPECT_EQ(reader->Count(), rows);
    const auto* json =
        dynamic_cast<const index::IJsonIndexReader*>(reader.get());
    ASSERT_NE(json, nullptr);
    EXPECT_EQ(json->Exists("").count(), rows);
    EXPECT_FALSE(static_cast<bool>(
        json->Resolve("/body", JsonCastType::FromString("VARCHAR"))));
    const auto resolved =
        json->Resolve("", JsonCastType::FromString("VARCHAR"));
    ASSERT_TRUE(static_cast<bool>(resolved));
    const auto* ngram =
        dynamic_cast<const index::INgramReader*>(resolved.get());
    ASSERT_NE(ngram, nullptr);
    ASSERT_TRUE(ngram->CanHandle("apple", index::PatternOp::InnerMatch));
    TargetBitmap candidates(rows, true);
    ngram->Candidates("apple", index::PatternOp::InnerMatch, candidates);
    for (int64_t row = 0; row < rows; ++row) {
        EXPECT_EQ(candidates[row], row % 3 == 0) << "row " << row;
    }
}

// Older clients could store a valid nullable JSON row whose bytes are empty.
// Such a row has no document: every JSON index must still build and treat it
// as a row where no path exists, distinct from a null row.
TEST_F(ScalarBuildSessionTest, JsonIndexBuildsWithEmptyValidDocument) {
    constexpr int64_t rows = 12;
    constexpr int64_t empty_row = 0;
    constexpr int64_t null_row = 1;
    arrow::BinaryBuilder builder;
    for (int64_t row = 0; row < rows; ++row) {
        arrow::Status status;
        if (row == empty_row) {
            status = builder.Append("");
        } else if (row == null_row) {
            status = builder.AppendNull();
        } else if (row == 3) {
            status = builder.Append("[null,{},2]");
        } else if (row % 2 == 0) {
            status = builder.Append("{\"a\":" + std::to_string(row) + "}");
        } else {
            status = builder.Append("\"apple " + std::to_string(row) + "\"");
        }
        ASSERT_TRUE(status.ok()) << status.ToString();
    }
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder.Finish(&array).ok());

    struct Case {
        const char* index_type;
        const char* cast;
        const char* path;
    };
    for (const auto& [index_type, cast, path] :
         {Case{index::INVERTED_INDEX_TYPE, "DOUBLE", "/a"},
          Case{index::INVERTED_INDEX_TYPE, "ARRAY_DOUBLE", ""},
          Case{index::ASCENDING_SORT, "DOUBLE", "/a"},
          Case{index::NGRAM_INDEX_TYPE, "VARCHAR", ""}}) {
        SCOPED_TRACE(::testing::Message()
                     << index_type << "/" << cast << "/" << path);
        auto info = Info(DataType::JSON, index_type);
        info.set_num_rows(rows);
        info.mutable_field_schema()->set_nullable(true);
        std::vector<std::pair<std::string, std::string>> params{
            {JSON_CAST_TYPE, cast}, {JSON_PATH, path}};
        if (std::string_view(index_type) == index::NGRAM_INDEX_TYPE) {
            params.emplace_back(index::MIN_GRAM, "2");
            params.emplace_back(index::MAX_GRAM, "3");
        }
        for (const auto& [key, value] : params) {
            auto* param = info.add_index_params();
            param->set_key(key);
            param->set_value(value);
        }
        auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
        auto data = std::make_shared<FieldData<Json>>(DataType::JSON, true);
        data->FillFieldData(array);
        ASSERT_EQ(data->get_null_count(), 1);
        info.add_insert_files(WriteBinlog(prepared.file_manager_context, data));
        prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
        auto reader = BuildAndLoad(std::move(prepared));
        ASSERT_NE(reader, nullptr);
        EXPECT_EQ(reader->Count(), rows);
        const auto* json =
            dynamic_cast<const index::IJsonIndexReader*>(reader.get());
        ASSERT_NE(json, nullptr);
        const auto exists = json->Exists(path);
        ASSERT_EQ(exists.size(), rows);
        EXPECT_FALSE(exists[empty_row]);
        EXPECT_FALSE(exists[null_row]);
        const bool root = std::string_view(path).empty();
        // Every document exists at the root, but only even object rows carry "a".
        EXPECT_EQ(exists.count(), root ? rows - 2 : rows / 2 - 1);
        if (std::string_view(index_type) != index::NGRAM_INDEX_TYPE) {
            const auto resolved =
                json->Resolve(path, JsonCastType::FromString(cast));
            ASSERT_TRUE(static_cast<bool>(resolved));
            const auto* predicate =
                dynamic_cast<const index::IScalarPredicateReader<double>*>(
                    resolved.get());
            ASSERT_NE(predicate, nullptr);
            const double key = root ? 2.0 : 4.0;
            const auto hits = predicate->In(1, &key);
            ASSERT_EQ(hits.size(), rows);
            EXPECT_EQ(hits.count(), 1);
            EXPECT_TRUE(hits[root ? 3 : 4]);
        }
    }
}

TEST_F(ScalarBuildSessionTest, RejectTopLevelElementNullableArray) {
    auto prepared = AdaptBuildIndexInfo(
        StructScalarInfo(index::BITMAP_INDEX_TYPE, 0, "scores", false),
        BuildPurpose::ScalarIndex);
    try {
        BuildSession session(std::move(prepared.request),
                             prepared.file_manager_context);
        FAIL() << "expected unsupported ARRAY layout";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::Unsupported);
    }
}

TEST_F(ScalarBuildSessionTest,
       MissingHistoricalElementNullableStructSubFieldSkipsEmpty) {
    // No insert files -> decoded_rows == 0 while expected_rows == 5.
    auto prepared =
        AdaptBuildIndexInfo(StructScalarInfo(index::BITMAP_INDEX_TYPE, 5),
                            BuildPurpose::ScalarIndex);
    BuildSession session(std::move(prepared.request),
                         prepared.file_manager_context);
    session.BuildFromSource();
    EXPECT_TRUE(session.Publish().Files().empty());
}

TEST_F(ScalarBuildSessionTest,
       ElementNullableStructScalarManifestStreamsBatchesAndValidatesRowCount) {
    // 10 rows with null parents, empty parents, null elements, and values,
    // split across multiple manifest record batches (max 4 rows/batch).
    using RowSpec = std::optional<std::vector<std::optional<int64_t>>>;
    const std::vector<RowSpec> rows{
        std::vector<std::optional<int64_t>>{10, std::nullopt, 20},
        std::nullopt,
        std::vector<std::optional<int64_t>>{},
        std::vector<std::optional<int64_t>>{std::nullopt, 20},
        std::vector<std::optional<int64_t>>{30},
        std::vector<std::optional<int64_t>>{std::nullopt, std::nullopt},
        std::nullopt,
        std::vector<std::optional<int64_t>>{20, 40},
        std::vector<std::optional<int64_t>>{},
        std::vector<std::optional<int64_t>>{std::nullopt, 10},
    };
    std::vector<std::optional<int64_t>> expected_elements;
    for (const auto& row : rows) {
        if (row.has_value()) {
            expected_elements.insert(
                expected_elements.end(), row->begin(), row->end());
        }
    }

    auto manifest = WriteInt64ListManifest(
        "/manifest-struct-scalar", rows, /*batch_max_rows=*/4);

    for (const auto* index_type :
         {index::BITMAP_INDEX_TYPE, index::INVERTED_INDEX_TYPE}) {
        SCOPED_TRACE(index_type);
        auto prepared =
            AdaptBuildIndexInfo(StructScalarInfo(index_type, rows.size()),
                                BuildPurpose::ScalarIndex);
        prepared.file_manager_context.loon_ffi_properties = manifest.props;
        prepared.request.source = ManifestBuildSource{manifest.path};
        auto reader = BuildAndLoad(std::move(prepared));
        ASSERT_NE(reader, nullptr);
        EXPECT_EQ(reader->CoordDomain(), index::Domain::Element);
        ASSERT_EQ(reader->Count(),
                  static_cast<int64_t>(expected_elements.size()));

        const auto* nulls =
            dynamic_cast<const index::INullReader*>(reader.get());
        const auto* pred =
            dynamic_cast<const index::IScalarPredicateReader<int64_t>*>(
                reader.get());
        ASSERT_NE(nulls, nullptr);
        ASSERT_NE(pred, nullptr);
        const auto is_null = nulls->IsNull();
        const int64_t key = 20;
        const auto eq = pred->In(1, &key);
        ASSERT_EQ(is_null.size(), expected_elements.size());
        ASSERT_EQ(eq.size(), expected_elements.size());
        for (size_t i = 0; i < expected_elements.size(); ++i) {
            EXPECT_EQ(is_null[i], !expected_elements[i].has_value()) << i;
            EXPECT_EQ(eq[i],
                      expected_elements[i].has_value() &&
                          *expected_elements[i] == key)
                << i;
        }
    }

    // Partial manifest (decoded_rows < expected_rows) must throw DataFormatBroken
    // instead of prefix-padding.
    auto bad_prepared = AdaptBuildIndexInfo(
        StructScalarInfo(index::BITMAP_INDEX_TYPE, rows.size() + 3),
        BuildPurpose::ScalarIndex);
    bad_prepared.file_manager_context.loon_ffi_properties = manifest.props;
    bad_prepared.request.source = ManifestBuildSource{manifest.path};
    bad_prepared.request.staging_parent = root_->Path() + "/build-bad";
    BuildSession bad_session(std::move(bad_prepared.request),
                             bad_prepared.file_manager_context);
    try {
        bad_session.BuildFromSource();
        FAIL() << "expected DataFormatBroken for short struct scalar manifest";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::DataFormatBroken);
    }
}

TEST_F(ScalarBuildSessionTest,
       UserElementNullableIndexParamDoesNotOverrideFieldSchema) {
    auto manifest = WriteInt64ListManifest(
        "/manifest-elem-nullable-param",
        {std::vector<std::optional<int64_t>>{10, std::nullopt, 20}});
    auto info = StructScalarInfo(index::INVERTED_INDEX_TYPE, 1);
    auto* conflicting = info.add_index_params();
    conflicting->set_key(index::ELEMENT_NULLABLE);
    conflicting->set_value("false");

    auto prepared = AdaptBuildIndexInfo(info, BuildPurpose::ScalarIndex);
    EXPECT_EQ(prepared.request.params.at(index::ELEMENT_NULLABLE), true);
    prepared.file_manager_context.loon_ffi_properties = manifest.props;
    // Also verify BuildSession directly ignores a conflicting request param.
    prepared.request.params[index::ELEMENT_NULLABLE] = false;
    prepared.request.source = ManifestBuildSource{manifest.path};
    auto reader = BuildAndLoad(std::move(prepared));
    ASSERT_NE(reader, nullptr);
    ASSERT_EQ(reader->Count(), 3);
    const auto* nulls = dynamic_cast<const index::INullReader*>(reader.get());
    ASSERT_NE(nulls, nullptr);
    const auto is_null = nulls->IsNull();
    ASSERT_EQ(is_null.size(), 3);
    EXPECT_FALSE(is_null[0]);
    EXPECT_TRUE(is_null[1]);
    EXPECT_FALSE(is_null[2]);
}

}  // namespace
}  // namespace milvus::indexbuilder
