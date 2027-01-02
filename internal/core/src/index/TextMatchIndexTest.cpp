// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <gtest/gtest.h>
#include <nlohmann/detail/iterators/iteration_proxy.hpp>
#include <nlohmann/json.hpp>
#include <nlohmann/json_fwd.hpp>
#include <stdint.h>
#include <algorithm>
#include <boost/filesystem.hpp>
#include <chrono>
#include <future>
#include <initializer_list>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ratio>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "bitset/bitset.h"
#include "bitset/detail/element_vectorized.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/FieldData.h"
#include "common/IndexMeta.h"
#include "common/Schema.h"
#include "common/Slice.h"
#include "common/Types.h"
#include "common/VectorArray.h"
#include "common/common_type_c.h"
#include "common/protobuf_utils.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/function/FunctionFactory.h"
#include "expr/ITypeExpr.h"
#include "filemanager/InputStream.h"
#include "folly/ScopeGuard.h"
#include "gtest/gtest.h"
#include "index/Meta.h"
#include "index/TextMatchIndex.h"
#include "index/Utils.h"
#include "indexbuilder/ScalarIndexCreator.h"
#include "knowhere/comp/index_param.h"
#include "milvus-storage/lob_column/lob_column_manager.h"
#include "milvus-storage/lob_column/lob_column_writer.h"
#include "milvus-storage/lob_column/lob_reference.h"
#include "pb/plan.pb.h"
#include "pb/schema.pb.h"
#include "plan/PlanNode.h"
#include "query/ExecPlanNodeVisitor.h"
#include "query/PlanNode.h"
#include "query/PlanProto.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentSealed.h"
#include "segcore/default_fs.h"
#include "segcore/segment_c.h"
#include "segcore/storagev1translator/TextMatchIndexTranslator.h"
#include "storage/FileManager.h"
#include "storage/InsertData.h"
#include "storage/PayloadReader.h"
#include "storage/Util.h"
#include "storage/loon_ffi/property_singleton.h"
#include "test_utils/DataGen.h"
#include "test_utils/ManifestTestUtil.h"
#include "test_utils/GenExprProto.h"
#include "test_utils/SegcoreConfigUtils.h"
#include "test_utils/storage_test_utils.h"

using namespace milvus;
using namespace milvus::query;
using namespace milvus::segcore;

namespace {

TEST(TextMatch, WriterMemoryBudgets) {
    EXPECT_EQ(milvus::tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES,
              500UL * 1024 * 1024);
    EXPECT_EQ(milvus::tantivy::GROWING_TEXT_MEMORY_BUDGET_IN_BYTES,
              15UL * 1024 * 1024);
}

SchemaPtr
GenTestSchema(std::map<std::string, std::string> params = {},
              bool nullable = false) {
    auto schema = std::make_shared<Schema>();
    {
        FieldMeta f(FieldName("pk"),
                    FieldId(100),
                    DataType::INT64,
                    false,
                    std::nullopt);
        schema->AddField(std::move(f));
        schema->set_primary_field_id(FieldId(100));
    }
    {
        FieldMeta f(FieldName("str"),
                    FieldId(101),
                    DataType::VARCHAR,
                    65536,
                    nullable,
                    true,
                    true,
                    params,
                    std::nullopt);
        schema->AddField(std::move(f));
    }
    {
        FieldMeta f(FieldName("fvec"),
                    FieldId(102),
                    DataType::VECTOR_FLOAT,
                    16,
                    knowhere::metric::L2,
                    false,
                    std::nullopt);
        schema->AddField(std::move(f));
    }
    return schema;
}

storage::FileManagerContext
CreateTextMatchTestFileManagerContext(
    int64_t build_id,
    proto::schema::DataType data_type = proto::schema::DataType::VarChar) {
    auto storage_config = get_default_local_storage_config();
    auto chunk_manager = storage::CreateChunkManager(storage_config);
    auto fs = storage::InitArrowFileSystem(storage_config);

    storage::FieldDataMeta field_meta{1, 2, 3, 101};
    field_meta.field_schema.set_data_type(data_type);
    storage::IndexMeta index_meta{3, 101, build_id, 10000};
    return storage::FileManagerContext(
        field_meta, index_meta, chunk_manager, fs);
}

class FileSliceSizeGuard {
 public:
    explicit FileSliceSizeGuard(int64_t slice_size)
        : old_slice_size_(FILE_SLICE_SIZE.load()) {
        FILE_SLICE_SIZE.store(slice_size);
    }

    ~FileSliceSizeGuard() {
        FILE_SLICE_SIZE.store(old_slice_size_);
    }

 private:
    int64_t old_slice_size_;
};

std::unique_ptr<index::TextMatchIndex>
BuildTextMatchIndexForUpload(const storage::FileManagerContext& ctx) {
    auto index = std::make_unique<index::TextMatchIndex>(
        ctx, index::TANTIVY_INDEX_LATEST_VERSION, "milvus_tokenizer", "{}", "");

    std::vector<std::string> texts = {
        "football basketball", "swimming football", "table tennis"};
    auto field_data =
        storage::CreateFieldData(DataType::VARCHAR, DataType::NONE, false);
    field_data->FillFieldData(texts.data(), texts.size());

    index->BuildIndexFromFieldData({field_data}, false);
    return index;
}

void
AssertTextMatchUploadReturnsRelativePaths(
    const std::vector<index::SerializedIndexFileInfo>& files) {
    ASSERT_FALSE(files.empty());
    for (const auto& file : files) {
        ASSERT_FALSE(file.file_name.empty());
        ASSERT_EQ(file.file_name.find(TestRemotePath), std::string::npos)
            << file.file_name;
        ASSERT_EQ(file.file_name.find(TEXT_LOG_ROOT_PATH), std::string::npos)
            << file.file_name;
        ASSERT_GT(file.file_size, 0);
    }
}

std::shared_ptr<milvus::plan::FilterBitsNode>
GetMatchExpr(SchemaPtr schema,
             const std::string& query,
             proto::plan::OpType op,
             int64_t slop = 0) {
    const auto& str_meta = schema->operator[](FieldName("str"));
    auto column_info = test::GenColumnInfo(str_meta.get_id().get(),
                                           proto::schema::DataType::VarChar,
                                           false,
                                           false);

    auto unary_range_expr = test::GenUnaryRangeExpr(op, query);
    unary_range_expr->set_allocated_column_info(column_info);
    auto generic_for_slop = milvus::test::GenGenericValue(slop);
    unary_range_expr->add_extra_values()->CopyFrom(*generic_for_slop);
    delete generic_for_slop;
    auto expr = test::GenExpr();
    expr->set_allocated_unary_range_expr(unary_range_expr);

    auto parser = ProtoParser(schema);
    auto typed_expr = parser.ParseExprs(*expr);
    auto parsed =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, typed_expr);
    return parsed;
};

std::shared_ptr<milvus::plan::FilterBitsNode>
GetNotMatchExpr(SchemaPtr schema,
                const std::string& query,
                proto::plan::OpType op,
                int64_t slop = 0) {
    const auto& str_meta = schema->operator[](FieldName("str"));
    proto::plan::GenericValue val;
    val.set_string_val(query);
    std::vector<proto::plan::GenericValue> extra_values;
    auto generic_for_slop = milvus::test::GenGenericValue(slop);
    extra_values.push_back(*generic_for_slop);
    delete generic_for_slop;
    auto child_expr = std::make_shared<expr::UnaryRangeFilterExpr>(
        milvus::expr::ColumnInfo(str_meta.get_id(), DataType::VARCHAR),
        op,
        val,
        extra_values);
    auto expr = std::make_shared<expr::LogicalUnaryExpr>(
        expr::LogicalUnaryExpr::OpType::LogicalNot, child_expr);
    auto parsed =
        std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID, expr);
    return parsed;
};

std::shared_ptr<milvus::plan::FilterBitsNode>
GetFuzzyMatchExpr(SchemaPtr schema,
                  const std::string& query,
                  int64_t max_edit_distance) {
    // For TextMatchFuzzy the single extra value carries the max edit distance,
    // reusing the slot phrase match uses for slop.
    return GetMatchExpr(
        schema, query, proto::plan::OpType::TextMatchFuzzy, max_edit_distance);
};

std::shared_ptr<milvus::plan::FilterBitsNode>
GetFuzzyMatchExprNoDistance(SchemaPtr schema, const std::string& query) {
    // A fuzzy plan with no extra value at all, to reach the executor's
    // "max_edit_distance is required" guard.
    const auto& str_meta = schema->operator[](FieldName("str"));
    auto column_info = test::GenColumnInfo(str_meta.get_id().get(),
                                           proto::schema::DataType::VarChar,
                                           false,
                                           false);
    auto unary_range_expr =
        test::GenUnaryRangeExpr(proto::plan::OpType::TextMatchFuzzy, query);
    unary_range_expr->set_allocated_column_info(column_info);
    auto expr = test::GenExpr();
    expr->set_allocated_unary_range_expr(unary_range_expr);
    auto parser = ProtoParser(schema);
    auto typed_expr = parser.ParseExprs(*expr);
    return std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                  typed_expr);
};
}  // namespace

TEST(ParseJson, Naive) {
    {
        std::string s(R"({"tokenizer": "jieba"})");
        nlohmann::json j = nlohmann::json::parse(s);
        auto m = j.get<std::map<std::string, std::string>>();
        for (const auto& [k, v] : m) {
            std::cout << k << ": " << v << std::endl;
        }
    }

    {
        std::string s(
            R"({"analyzer":"stop","stop_words":["an","the"],"case_insensitive":false})");
        nlohmann::json j = nlohmann::json::parse(s);
        for (const auto& [key, value] : j.items()) {
            std::cout << key << ": " << value.dump() << std::endl;
        }
    }
}

TEST(ParseTokenizerParams, NoTokenizerParams) {
    TypeParams params{{"k", "v"}};
    auto p = ParseTokenizerParams(params);
    ASSERT_EQ("{}", std::string(p));
}

TEST(ParseTokenizerParams, Default) {
    TypeParams params{{"analyzer_params", R"({"tokenizer": "standard"})"}};
    auto p = ParseTokenizerParams(params);
    ASSERT_EQ(params.at("analyzer_params"), p);
}

TEST(TextMatch, Index) {
    using Index = index::TextMatchIndex;
    auto index = std::make_unique<Index>(std::numeric_limits<int64_t>::max(),
                                         "unique_id",
                                         "milvus_tokenizer",
                                         "{}",
                                         /*enable_background_merge=*/false);
    index->CreateReader(milvus::index::SetBitsetSealed);
    index->AddTextSealed("football, basketball, pingpang", true, 0);
    index->AddTextSealed("", false, 1);
    index->AddTextSealed("swimming, football", true, 2);
    index->Commit();
    index->Reload();

    {
        using namespace std::string_literals;
        auto matches = index->MatchQuery("football\0swimming"s, 2);
        ASSERT_EQ(matches.count(), 1);
        EXPECT_TRUE(matches[2]);
        EXPECT_EQ(index->PhraseMatchQuery("football\0swimming"s, 0).count(), 0);
        auto fuzzy = index->FuzzyMatchQuery("\0footbal"s, 1);
        ASSERT_EQ(fuzzy.count(), 2);
        EXPECT_TRUE(fuzzy[0]);
        EXPECT_TRUE(fuzzy[2]);
    }

    {
        auto res = index->MatchQuery("football", 1);
        ASSERT_EQ(res.size(), 3);
        ASSERT_TRUE(res[0]);
        ASSERT_FALSE(res[1]);
        ASSERT_TRUE(res[2]);
        auto res1 = index->IsNull();
        ASSERT_FALSE(res1[0]);
        ASSERT_TRUE(res1[1]);
        ASSERT_FALSE(res1[2]);
        auto res2 = index->IsNotNull();
        ASSERT_TRUE(res2[0]);
        ASSERT_FALSE(res2[1]);
        ASSERT_TRUE(res2[2]);
        res = index->MatchQuery("nothing", 1);
        ASSERT_EQ(res.size(), 3);
        ASSERT_FALSE(res[0]);
        ASSERT_FALSE(res[1]);
        ASSERT_FALSE(res[2]);
        auto res3 = index->MatchQuery("football pingpang cricket", 2);
        ASSERT_EQ(res3.size(), 3);
        ASSERT_TRUE(res3[0]);
        ASSERT_FALSE(res3[1]);
        ASSERT_FALSE(res3[2]);
    }

    {
        auto res = index->PhraseMatchQuery("football", 0);
        ASSERT_EQ(res.size(), 3);
        ASSERT_TRUE(res[0]);
        ASSERT_FALSE(res[1]);
        ASSERT_TRUE(res[2]);

        auto res1 = index->PhraseMatchQuery("swimming football", 0);
        ASSERT_EQ(res1.size(), 3);
        ASSERT_FALSE(res1[0]);
        ASSERT_FALSE(res1[1]);
        ASSERT_TRUE(res1[2]);

        auto res2 = index->PhraseMatchQuery("football swimming", 0);
        ASSERT_EQ(res2.size(), 3);
        ASSERT_FALSE(res2[0]);
        ASSERT_FALSE(res2[1]);
        ASSERT_FALSE(res2[2]);

        auto res3 = index->PhraseMatchQuery("football swimming", 1);
        ASSERT_EQ(res3.size(), 3);
        ASSERT_FALSE(res3[0]);
        ASSERT_FALSE(res3[1]);
        ASSERT_FALSE(res3[2]);

        auto res4 = index->PhraseMatchQuery("football swimming", 2);
        ASSERT_EQ(res4.size(), 3);
        ASSERT_FALSE(res4[0]);
        ASSERT_FALSE(res4[1]);
        ASSERT_TRUE(res4[2]);
    }
}

TEST(TextMatch, FuzzyIndex) {
    using Index = index::TextMatchIndex;
    auto index = std::make_unique<Index>(std::numeric_limits<int64_t>::max(),
                                         "unique_id",
                                         "milvus_tokenizer",
                                         "{}",
                                         false);
    index->CreateReader(milvus::index::SetBitsetSealed);
    index->AddTextSealed("football, basketball, pingpang", true, 0);
    index->AddTextSealed("", false, 1);
    index->AddTextSealed("swimming, football", true, 2);
    index->Commit();
    index->Reload();

    {
        // "footbal" is one edit from "football", so distance 1 matches rows 0 and 2.
        auto res = index->FuzzyMatchQuery("footbal", 1);
        ASSERT_EQ(res.size(), 3);
        ASSERT_TRUE(res[0]);
        ASSERT_FALSE(res[1]);
        ASSERT_TRUE(res[2]);

        // the same typo under exact text match finds nothing: fuzzy really differs.
        auto exact = index->MatchQuery("footbal", 1);
        ASSERT_EQ(exact.size(), 3);
        ASSERT_FALSE(exact[0]);
        ASSERT_FALSE(exact[2]);

        // distance 0 is exact, so the typo still finds nothing.
        auto res0 = index->FuzzyMatchQuery("footbal", 0);
        ASSERT_EQ(res0.size(), 3);
        ASSERT_FALSE(res0[0]);
        ASSERT_FALSE(res0[2]);

        // "fotbal" is two edits from "football": excluded at distance 1, matched at distance 2.
        auto miss = index->FuzzyMatchQuery("fotbal", 1);
        ASSERT_EQ(miss.size(), 3);
        ASSERT_FALSE(miss[0]);
        ASSERT_FALSE(miss[2]);
        auto hit = index->FuzzyMatchQuery("fotbal", 2);
        ASSERT_EQ(hit.size(), 3);
        ASSERT_TRUE(hit[0]);
        ASSERT_FALSE(hit[1]);
        ASSERT_TRUE(hit[2]);
    }
}

TEST(TextMatch, WhitespaceDistinguishesNulFromPrefixAndEscape) {
    using namespace std::string_literals;
    milvus::tantivy::TantivyIndexWrapper index(
        "text",
        true,
        "",
        milvus::index::TANTIVY_INDEX_LATEST_VERSION,
        "milvus_tokenizer",
        R"({"tokenizer":"whitespace"})");
    const std::vector<std::string> docs = {
        "alpha\0gamma"s, "alpha", R"(alpha\0gamma)"};
    index.add_data(docs.data(), docs.size(), 0);
    index.commit();
    index.create_reader(milvus::index::SetBitsetSealed);
    for (size_t i = 0; i < docs.size(); ++i) {
        TargetBitmap hits(docs.size());
        index.match_query(docs[i], 1, &hits);
        ASSERT_EQ(hits.count(), 1);
        EXPECT_TRUE(hits[i]);
    }
}

TEST(TextMatch, MissingStructTextBuildsOrdinaryIndexFromShape) {
    for (const bool manifest : {false, true}) {
        for (const bool has_sibling : {false, true}) {
            SCOPED_TRACE(manifest);
            SCOPED_TRACE(has_sibling);
            const auto build_id = 40001 + 2 * manifest + has_sibling;
            auto ctx = CreateTextMatchTestFileManagerContext(
                build_id, proto::schema::DataType::Array);
            const auto path = TestRemotePath + "/missing-struct-text-" +
                              std::to_string(build_id);
            boost::filesystem::remove_all(path);
            boost::filesystem::create_directories(path);
            ctx.set_stats_base_path(path + "/text");
            auto& field = ctx.fieldDataMeta.field_schema;
            field.set_fieldid(101);
            field.set_name("reviews[body]");
            field.set_element_type(proto::schema::DataType::VarChar);
            field.set_nullable(true);
            // An absent whole struct also supports the legacy Array layout.
            field.set_element_nullable(has_sibling);
            for (const auto* key :
                 {"enable_analyzer", "enable_match", "__array_text_match__"}) {
                auto* param = field.add_type_params();
                param->set_key(key);
                param->set_value("true");
            }
            ctx.struct_text_source.emplace();
            proto::schema::FieldSchema sibling;
            sibling.set_fieldid(102);
            sibling.set_name("reviews[score]");
            sibling.set_data_type(proto::schema::DataType::Array);
            sibling.set_element_type(proto::schema::DataType::Int32);
            sibling.set_nullable(true);
            const auto insert_path = path + "/insert/1";
            if (has_sibling) {
                ctx.struct_text_source->sibling_field_schema = sibling;
                ctx.struct_text_source->sibling_insert_files = {insert_path};
            }
            arrow::BinaryBuilder sibling_builder;
            std::vector<Array> sibling_rows;
            for (const int length : {2, 0, -1, 1}) {
                proto::schema::ScalarField row;
                row.mutable_int_data()->mutable_data()->Resize(
                    std::max(0, length), 7);
                sibling_rows.emplace_back(row);
                ASSERT_TRUE((length < 0 ? sibling_builder.AppendNull()
                                        : sibling_builder.Append(
                                              row.SerializeAsString()))
                                .ok());
            }
            Config config{{INSERT_FILES_KEY, std::vector<std::string>{}},
                          {INDEX_NUM_ROWS_KEY, 4},
                          {DATA_TYPE_KEY, DataType::ARRAY},
                          {ELEMENT_TYPE_KEY, DataType::VARCHAR},
                          {DIM_KEY, 1},
                          {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE},
                          {index::SCALAR_INDEX_ENGINE_VERSION, 2},
                          {index::TANTIVY_INDEX_VERSION,
                           index::TANTIVY_INDEX_LATEST_VERSION},
                          {"is_text_match", true}};
            if (manifest) {
                auto physical_schema = std::make_shared<Schema>();
                physical_schema->AddField(FieldMeta(FieldName("id"),
                                                    FieldId(100),
                                                    DataType::INT64,
                                                    false,
                                                    std::nullopt));
                if (has_sibling) {
                    physical_schema->AddField(FieldMeta::ParseFrom(sibling));
                }
                arrow::Int64Builder ids;
                ASSERT_TRUE(ids.AppendValues({0, 1, 2, 3}).ok());
                auto id_column = ids.Finish().ValueOrDie();
                auto sibling_column = sibling_builder.Finish().ValueOrDie();
                arrow::ArrayVector columns;
                for (const auto id : physical_schema->get_field_ids()) {
                    columns.push_back(id == FieldId(100) ? id_column
                                                         : sibling_column);
                }
                auto batch = arrow::RecordBatch::Make(
                    physical_schema->ConvertToLoonArrowSchema(),
                    4,
                    std::move(columns));
                const auto version = test::WriteRecordBatchesToV3(
                    physical_schema,
                    path + "/source",
                    {batch},
                    test::GenerateColumnGroupPattern(physical_schema));
                config[STORAGE_VERSION_KEY] = STORAGE_V3;
                config[SEGMENT_MANIFEST_KEY] = nlohmann::json{
                    {"base_path", path + "/source"},
                    {"ver", version}}.dump();
                auto props =
                    std::make_shared<milvus_storage::api::Properties>();
                milvus_storage::api::SetValue(
                    *props, PROPERTY_FS_STORAGE_TYPE, LOON_FS_TYPE_LOCAL);
                milvus_storage::api::SetValue(
                    *props, PROPERTY_FS_ROOT_PATH, kLoonLocalFSRootPath);
                ctx.set_loon_ffi_properties(props);
            } else if (has_sibling) {
                auto data =
                    std::make_shared<FieldData<Array>>(DataType::ARRAY, true);
                const uint8_t validity = 0x0b;
                data->FillFieldData(sibling_rows.data(), &validity, 4, 0);
                auto payload = std::make_shared<storage::PayloadReader>(data);
                storage::InsertData insert(payload);
                auto meta = ctx.fieldDataMeta;
                meta.field_id = sibling.fieldid();
                meta.field_schema = sibling;
                insert.SetFieldDataMeta(meta);
                insert.SetTimestamps(0, 100);
                auto bytes = insert.Serialize(storage::StorageType::Remote);
                ctx.chunkManagerPtr->Write(
                    insert_path, bytes.data(), bytes.size());
            }
            index::TextMatchIndex builder(ctx,
                                          index::TANTIVY_INDEX_LATEST_VERSION,
                                          "milvus_tokenizer",
                                          "{}",
                                          "");
            ASSERT_NO_THROW(builder.Build(config));
            auto stats = builder.Upload(config);
            ASSERT_FALSE(stats->GetSerializedIndexFileInfo().empty());
            std::vector<std::string> files;
            for (const auto& file : stats->GetSerializedIndexFileInfo()) {
                files.push_back(file.file_name);
            }
            Config load_config{{index::INDEX_FILES, files},
                               {STATS_BASE_PATH_KEY, ctx.stats_base_path}};
            index::TextMatchIndex loaded(ctx);
            loaded.Load(load_config);
            loaded.RegisterAnalyzer("milvus_tokenizer", "{}");
            const auto documents = has_sibling ? 3 : 0;
            EXPECT_EQ(loaded.Count(), documents);
            EXPECT_TRUE(loaded.MatchQuery("missing", 1).none());
            EXPECT_EQ(loaded.IsNull().count(), documents);
            EXPECT_TRUE(loaded.IsNotNull().none());
            if (has_sibling) {
                config[INDEX_NUM_ROWS_KEY] = 5;
                index::TextMatchIndex incomplete(
                    ctx,
                    index::TANTIVY_INDEX_LATEST_VERSION,
                    "milvus_tokenizer",
                    "{}",
                    "");
                EXPECT_THROW(incomplete.Build(config), SegcoreError);
                if (!manifest) {
                    config[INDEX_NUM_ROWS_KEY] = 4;
                    ctx.struct_text_source->sibling_insert_files = {
                        path + "/missing/9"};
                    index::TextMatchIndex unreadable(
                        ctx,
                        index::TANTIVY_INDEX_LATEST_VERSION,
                        "milvus_tokenizer",
                        "{}",
                        "");
                    EXPECT_THROW(unreadable.Build(config), SegcoreError);
                }
            }
            boost::filesystem::remove_all(path);
        }
    }
}

TEST(TextMatch, MissingStructTextUsesNullableVectorArraySiblingShape) {
    const auto build_id = 40011;
    auto ctx = CreateTextMatchTestFileManagerContext(
        build_id, proto::schema::DataType::Array);
    const auto path =
        TestRemotePath + "/missing-struct-text-" + std::to_string(build_id);
    boost::filesystem::remove_all(path);
    boost::filesystem::create_directories(path);
    ctx.set_stats_base_path(path + "/text");
    auto& field = ctx.fieldDataMeta.field_schema;
    field.set_fieldid(101);
    field.set_name("reviews[body]");
    field.set_element_type(proto::schema::DataType::VarChar);
    field.set_nullable(true);
    field.set_element_nullable(true);
    for (const auto* key :
         {"enable_analyzer", "enable_match", "__array_text_match__"}) {
        auto* param = field.add_type_params();
        param->set_key(key);
        param->set_value("true");
    }

    proto::schema::FieldSchema sibling;
    sibling.set_fieldid(102);
    sibling.set_name("reviews[vec]");
    sibling.set_data_type(proto::schema::DataType::ArrayOfVector);
    sibling.set_element_type(proto::schema::DataType::FloatVector);
    sibling.set_nullable(true);
    auto* dim_param = sibling.add_type_params();
    dim_param->set_key(knowhere::meta::DIM);
    dim_param->set_value("2");

    const auto insert_path = path + "/insert/1";
    ctx.struct_text_source.emplace();
    ctx.struct_text_source->sibling_field_schema = sibling;
    ctx.struct_text_source->sibling_insert_files = {insert_path};

    // 5 logical rows: [2 elements, null, 0 elements, null, 3 elements].
    // FieldData<milvus::VectorArray> stores only valid rows compactly.
    std::vector<milvus::VectorArray> valid_rows;
    for (const int len : {2, 0, 3}) {
        std::unique_ptr<char[]> bytes;
        if (len > 0) {
            const size_t nbytes = static_cast<size_t>(len) * 2 * sizeof(float);
            bytes = std::make_unique<char[]>(nbytes);
            std::memset(bytes.get(), 0, nbytes);
        }
        valid_rows.emplace_back(
            std::move(bytes), len, 2, DataType::VECTOR_FLOAT);
    }
    auto data = std::make_shared<FieldData<milvus::VectorArray>>(
        2, DataType::VECTOR_FLOAT, true);
    const uint8_t validity = 0x15;
    data->FillFieldData(valid_rows.data(), &validity, 5, 0);
    auto payload = std::make_shared<storage::PayloadReader>(data);
    storage::InsertData insert(payload);
    auto meta = ctx.fieldDataMeta;
    meta.field_id = sibling.fieldid();
    meta.field_schema = sibling;
    insert.SetFieldDataMeta(meta);
    insert.SetTimestamps(0, 100);
    auto bytes = insert.Serialize(storage::StorageType::Remote);
    ctx.chunkManagerPtr->Write(insert_path, bytes.data(), bytes.size());

    Config config{
        {INSERT_FILES_KEY, std::vector<std::string>{}},
        {INDEX_NUM_ROWS_KEY, 5},
        {DATA_TYPE_KEY, DataType::ARRAY},
        {ELEMENT_TYPE_KEY, DataType::VARCHAR},
        {DIM_KEY, 1},
        {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE},
        {index::SCALAR_INDEX_ENGINE_VERSION, 2},
        {index::TANTIVY_INDEX_VERSION, index::TANTIVY_INDEX_LATEST_VERSION},
        {"is_text_match", true}};
    index::TextMatchIndex builder(
        ctx, index::TANTIVY_INDEX_LATEST_VERSION, "milvus_tokenizer", "{}", "");
    ASSERT_NO_THROW(builder.Build(config));
    auto stats = builder.Upload(config);
    ASSERT_FALSE(stats->GetSerializedIndexFileInfo().empty());
    std::vector<std::string> files;
    for (const auto& file : stats->GetSerializedIndexFileInfo()) {
        files.push_back(file.file_name);
    }
    Config load_config{{index::INDEX_FILES, files},
                       {STATS_BASE_PATH_KEY, ctx.stats_base_path}};
    index::TextMatchIndex loaded(ctx);
    loaded.Load(load_config);
    loaded.RegisterAnalyzer("milvus_tokenizer", "{}");
    EXPECT_EQ(loaded.Count(), 5);
    EXPECT_EQ(loaded.IsNull().count(), 5);
    EXPECT_TRUE(loaded.IsNotNull().none());
    boost::filesystem::remove_all(path);
}

TEST(TextMatch, MissingStructTextManifestCandidateSiblings) {
    enum class Mode {
        PrimaryPresent,
        FallbackSecondCandidate,
        WholeStructAbsent
    };
    for (const auto mode : {Mode::PrimaryPresent,
                            Mode::FallbackSecondCandidate,
                            Mode::WholeStructAbsent}) {
        SCOPED_TRACE(static_cast<int>(mode));
        const auto build_id = 40020 + static_cast<int>(mode);
        auto ctx = CreateTextMatchTestFileManagerContext(
            build_id, proto::schema::DataType::Array);
        const auto path = TestRemotePath + "/candidate-struct-text-" +
                          std::to_string(build_id);
        boost::filesystem::remove_all(path);
        boost::filesystem::create_directories(path);
        ctx.set_stats_base_path(path + "/text");
        auto& field = ctx.fieldDataMeta.field_schema;
        field.set_fieldid(101);
        field.set_name("reviews[body]");
        field.set_element_type(proto::schema::DataType::VarChar);
        field.set_nullable(true);
        field.set_element_nullable(true);
        for (const auto* key :
             {"enable_analyzer", "enable_match", "__array_text_match__"}) {
            auto* param = field.add_type_params();
            param->set_key(key);
            param->set_value("true");
        }

        proto::schema::FieldSchema first_candidate;
        first_candidate.set_fieldid(102);
        first_candidate.set_name("reviews[tag]");
        first_candidate.set_data_type(proto::schema::DataType::Array);
        first_candidate.set_element_type(proto::schema::DataType::Int32);
        first_candidate.set_nullable(true);
        first_candidate.set_element_nullable(true);

        proto::schema::FieldSchema second_candidate;
        second_candidate.set_fieldid(103);
        second_candidate.set_name("reviews[score]");
        second_candidate.set_data_type(proto::schema::DataType::Array);
        second_candidate.set_element_type(proto::schema::DataType::Int32);
        second_candidate.set_nullable(true);

        ctx.struct_text_source.emplace();
        ctx.struct_text_source->candidate_sibling_schemas = {first_candidate,
                                                             second_candidate};

        auto physical_schema = std::make_shared<Schema>();
        physical_schema->AddField(FieldMeta(FieldName("id"),
                                            FieldId(100),
                                            DataType::INT64,
                                            false,
                                            std::nullopt));
        arrow::Int64Builder ids;
        ASSERT_TRUE(ids.AppendValues({0, 1, 2, 3}).ok());
        auto id_column = ids.Finish().ValueOrDie();
        arrow::ArrayVector columns{id_column};

        if (mode == Mode::PrimaryPresent) {
            physical_schema->AddField(FieldMeta::ParseFrom(field));
            auto str_builder = std::make_shared<arrow::StringBuilder>();
            arrow::ListBuilder list_builder(
                arrow::default_memory_pool(),
                str_builder,
                GetArrowDataType(FieldMeta::ParseFrom(field)));
            ASSERT_TRUE(list_builder.Append().ok());
            ASSERT_TRUE(str_builder->Append("hello").ok());
            ASSERT_TRUE(str_builder->AppendNull().ok());
            ASSERT_TRUE(list_builder.AppendNull().ok());
            ASSERT_TRUE(list_builder.Append().ok());
            ASSERT_TRUE(str_builder->Append("world").ok());
            ASSERT_TRUE(list_builder.Append().ok());
            columns.push_back(list_builder.Finish().ValueOrDie());
        } else if (mode == Mode::FallbackSecondCandidate) {
            physical_schema->AddField(FieldMeta::ParseFrom(second_candidate));
            arrow::BinaryBuilder sibling_builder;
            for (const int length : {2, 0, -1, 1}) {
                proto::schema::ScalarField row;
                row.mutable_int_data()->mutable_data()->Resize(
                    std::max(0, length), 7);
                ASSERT_TRUE((length < 0 ? sibling_builder.AppendNull()
                                        : sibling_builder.Append(
                                              row.SerializeAsString()))
                                .ok());
            }
            columns.push_back(sibling_builder.Finish().ValueOrDie());
        }

        auto batch = arrow::RecordBatch::Make(
            physical_schema->ConvertToLoonArrowSchema(), 4, std::move(columns));
        const auto version = test::WriteRecordBatchesToV3(
            physical_schema,
            path + "/source",
            {batch},
            test::GenerateColumnGroupPattern(physical_schema));
        Config config{
            {INSERT_FILES_KEY, std::vector<std::string>{}},
            {INDEX_NUM_ROWS_KEY, 4},
            {DATA_TYPE_KEY, DataType::ARRAY},
            {ELEMENT_TYPE_KEY, DataType::VARCHAR},
            {DIM_KEY, 1},
            {STORAGE_VERSION_KEY, STORAGE_V3},
            {SEGMENT_MANIFEST_KEY,
             nlohmann::json{{"base_path", path + "/source"}, {"ver", version}}
                 .dump()},
            {index::INDEX_TYPE, index::INVERTED_INDEX_TYPE},
            {index::SCALAR_INDEX_ENGINE_VERSION, 2},
            {index::TANTIVY_INDEX_VERSION, index::TANTIVY_INDEX_LATEST_VERSION},
            {"is_text_match", true}};
        auto props = std::make_shared<milvus_storage::api::Properties>();
        milvus_storage::api::SetValue(
            *props, PROPERTY_FS_STORAGE_TYPE, LOON_FS_TYPE_LOCAL);
        milvus_storage::api::SetValue(
            *props, PROPERTY_FS_ROOT_PATH, kLoonLocalFSRootPath);
        ctx.set_loon_ffi_properties(props);

        index::TextMatchIndex builder(ctx,
                                      index::TANTIVY_INDEX_LATEST_VERSION,
                                      "milvus_tokenizer",
                                      "{}",
                                      "");
        ASSERT_NO_THROW(builder.Build(config));
        auto stats = builder.Upload(config);
        ASSERT_FALSE(stats->GetSerializedIndexFileInfo().empty());
        std::vector<std::string> files;
        for (const auto& file : stats->GetSerializedIndexFileInfo()) {
            files.push_back(file.file_name);
        }
        Config load_config{{index::INDEX_FILES, files},
                           {STATS_BASE_PATH_KEY, ctx.stats_base_path}};
        index::TextMatchIndex loaded(ctx);
        loaded.Load(load_config);
        loaded.RegisterAnalyzer("milvus_tokenizer", "{}");
        if (mode == Mode::PrimaryPresent) {
            ASSERT_EQ(loaded.Count(), 3);
            EXPECT_EQ(loaded.MatchQuery("hello", 1).count(), 1);
            EXPECT_EQ(loaded.MatchQuery("world", 1).count(), 1);
            EXPECT_EQ(loaded.IsNull().count(), 1);
        } else if (mode == Mode::FallbackSecondCandidate) {
            ASSERT_EQ(loaded.Count(), 3);
            EXPECT_EQ(loaded.IsNull().count(), 3);
            EXPECT_TRUE(loaded.IsNotNull().none());
        } else {
            ASSERT_EQ(loaded.Count(), 0);
            EXPECT_TRUE(loaded.IsNull().none());
        }
        boost::filesystem::remove_all(path);
    }
}

TEST(TextMatch, StructSourceRejectsUnknownMissingRowPositions) {
    auto ctx = CreateTextMatchTestFileManagerContext(
        1007, proto::schema::DataType::Array);
    auto& field = ctx.fieldDataMeta.field_schema;
    field.set_fieldid(101);
    field.set_name("reviews[body]");
    field.set_element_type(proto::schema::DataType::VarChar);
    field.set_nullable(true);
    ctx.struct_text_source.emplace();
    std::vector<Array> rows;
    for (const auto* value : {"first", "last"}) {
        proto::schema::ScalarField array;
        array.mutable_string_data()->add_data(value);
        rows.emplace_back(array);
    }
    auto data = std::make_shared<FieldData<Array>>(DataType::ARRAY, false);
    data->FillFieldData(rows.data(), rows.size());
    auto payload = std::make_shared<storage::PayloadReader>(data);
    storage::InsertData insert(payload);
    insert.SetFieldDataMeta(ctx.fieldDataMeta);
    auto bytes = insert.Serialize(storage::StorageType::Remote);
    const auto path = TestRemotePath + "/partial_struct_text/1007/1";
    ctx.chunkManagerPtr->Write(path, bytes.data(), bytes.size());
    auto manager = std::make_shared<storage::MemFileManagerImpl>(ctx);
    Config config{{INSERT_FILES_KEY, std::vector<std::string>{path}},
                  {INDEX_NUM_ROWS_KEY, 4},
                  {DATA_TYPE_KEY, proto::schema::DataType::Array},
                  {ELEMENT_TYPE_KEY, proto::schema::DataType::VarChar},
                  {DIM_KEY, 1},
                  {"is_text_match", true}};
    try {
        storage::CacheRawDataAndFillMissing(manager, config);
        FAIL() << "partial struct text input must not be prefix padded";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), DataFormatBroken);
    }
    config[INDEX_NUM_ROWS_KEY] = 2;
    const auto complete = storage::CacheRawDataAndFillMissing(manager, config);
    ASSERT_EQ(complete.size(), 1);
    EXPECT_EQ(complete.front()->get_num_rows(), 2);
}

TEST(TextMatch, UploadReturnsRelativeTextLogPaths) {
    auto ctx = CreateTextMatchTestFileManagerContext(1000);
    auto index = BuildTextMatchIndexForUpload(ctx);

    auto stats = index->Upload({});

    AssertTextMatchUploadReturnsRelativePaths(
        stats->GetSerializedIndexFileInfo());
}

TEST(TextMatch, UploadUnifiedReturnsRelativeTextLogPaths) {
    auto ctx = CreateTextMatchTestFileManagerContext(1001);
    auto index = BuildTextMatchIndexForUpload(ctx);

    auto stats = index->UploadUnified({});

    AssertTextMatchUploadReturnsRelativePaths(
        stats->GetSerializedIndexFileInfo());
    ASSERT_EQ(stats->GetSerializedIndexFileInfo().size(), 1);
    ASSERT_NE(stats->GetSerializedIndexFileInfo()[0].file_name.find(".v3"),
              std::string::npos);
}

TEST(TextMatch, RawSealedFinalizationMaterializesOnlyWhenNeeded) {
    using Index = index::TextMatchIndex;

    auto with_null =
        std::make_unique<Index>(std::numeric_limits<int64_t>::max(),
                                "raw_sealed_with_null",
                                "milvus_tokenizer",
                                "{}",
                                /*enable_background_merge=*/false);
    with_null->AddTextSealed("alpha", true, 0);
    with_null->AddNullSealed(1);
    with_null->AddTextSealed("beta", true, 2);
    with_null->CreateReader(milvus::index::SetBitsetSealed);
    with_null->Finish();
    with_null->Reload();
    with_null->FinalizeSealed();
    with_null->FinalizeSealed();  // Idempotent for converging sealed paths.

    auto nulls = with_null->IsNull();
    ASSERT_EQ(nulls.size(), 3);
    EXPECT_FALSE(nulls[0]);
    EXPECT_TRUE(nulls[1]);
    EXPECT_FALSE(nulls[2]);
    EXPECT_EQ(with_null->ValidityBitmapByteSize(), sizeof(uint64_t));

    auto all_valid =
        std::make_unique<Index>(std::numeric_limits<int64_t>::max(),
                                "raw_sealed_all_valid",
                                "milvus_tokenizer",
                                "{}",
                                /*enable_background_merge=*/false);
    all_valid->AddTextSealed("alpha", true, 0);
    all_valid->AddTextSealed("beta", true, 1);
    all_valid->CreateReader(milvus::index::SetBitsetSealed);
    all_valid->Finish();
    all_valid->Reload();
    all_valid->FinalizeSealed();

    EXPECT_EQ(all_valid->ValidityBitmapByteSize(), 0);
    auto valid = all_valid->IsNotNull();
    ASSERT_EQ(valid.size(), 2);
    EXPECT_TRUE(valid[0]);
    EXPECT_TRUE(valid[1]);
    auto no_nulls = all_valid->IsNull();
    EXPECT_EQ(no_nulls.count(), 0);
}

TEST(TextMatch, ArrayElementDocumentsSurviveUploadAndLoad) {
    for (bool native : {false, true}) {
        SCOPED_TRACE(native);
        auto ctx = CreateTextMatchTestFileManagerContext(
            native ? 1032 : 1031, proto::schema::DataType::Array);
        auto& field = ctx.fieldDataMeta.field_schema;
        field.set_name("reviews[body]");
        field.set_element_type(proto::schema::DataType::VarChar);
        field.set_element_nullable(true);
        field.set_nullable(true);
        proto::schema::TypeSchema type;
        type.mutable_array_element()->set_leaf_type(
            proto::schema::DataType::VarChar);
        type.mutable_array_element()->set_nullable(true);
        auto make_batch = [&](const std::vector<ScalarFieldProto>& rows,
                              uint8_t validity) -> FieldDataPtr {
            if (native) {
                auto batch = std::make_shared<FieldData<ArrayValue>>(
                    type, true, rows.size());
                std::vector<ArrayValue> values;
                for (const auto& row : rows) {
                    values.emplace_back(row, type);
                }
                batch->FillFieldData(values.data(), &validity, rows.size(), 0);
                return batch;
            }
            auto batch = storage::CreateFieldData(
                DataType::ARRAY, DataType::VARCHAR, true, 1, rows.size());
            std::vector<Array> values;
            for (const auto& row : rows) {
                values.emplace_back(row, true);
            }
            batch->FillFieldData(values.data(), &validity, rows.size(), 0);
            return batch;
        };
        ScalarFieldProto split, empty, phrase;
        empty.mutable_string_data();
        for (const auto* word : {"new", "york"}) {
            split.mutable_string_data()->add_data(word);
            split.add_valid_data(true);
        }
        for (const auto* word : {"new york", ""}) {
            phrase.mutable_string_data()->add_data(word);
        }
        phrase.add_valid_data(true);
        phrase.add_valid_data(false);
        index::TextMatchIndex builder(ctx,
                                      index::TANTIVY_INDEX_LATEST_VERSION,
                                      "milvus_tokenizer",
                                      "{}",
                                      "");
        builder.BuildWithFieldData({make_batch({split, empty}, 0b01),
                                    make_batch({empty, phrase}, 0b11)});
        auto stats = builder.Upload({});
        std::vector<std::string> files;
        for (const auto& file : stats->GetSerializedIndexFileInfo()) {
            files.push_back(file.file_name);
        }
        storage::DiskFileManagerImpl manager(ctx);
        Config config;
        config[index::INDEX_FILES] = files;
        config[STATS_BASE_PATH_KEY] = manager.GetRemoteTextLogPrefix();
        index::TextMatchIndex loaded(ctx);
        loaded.Load(config);
        loaded.RegisterAnalyzer("milvus_tokenizer", "{}");
        const auto hits = loaded.PhraseMatchQuery("new york", 99);
        const auto valid = loaded.IsNotNull();
        ASSERT_EQ(hits.size(), 4);
        ASSERT_EQ(valid.size(), 4);
        EXPECT_EQ(hits.count(), 1);
        EXPECT_TRUE(hits[2]);
        EXPECT_EQ(valid.count(), 3);
        EXPECT_FALSE(valid[3]);
    }
}

TEST(TextMatch, V2LoadFinalizesValidityBitmap) {
    auto ctx = CreateTextMatchTestFileManagerContext(1003);
    auto builder = std::make_unique<index::TextMatchIndex>(
        ctx, index::TANTIVY_INDEX_LATEST_VERSION, "milvus_tokenizer", "{}", "");

    std::vector<std::string> texts = {"alpha", "", "beta"};
    std::vector<uint8_t> valid_bytes = {0b00000101};
    auto field_data = storage::CreateFieldData(
        DataType::VARCHAR, DataType::NONE, true, 1, texts.size());
    field_data->FillFieldData(
        texts.data(), valid_bytes.data(), texts.size(), 0);
    builder->BuildIndexFromFieldData({field_data}, true);
    auto stats = builder->Upload({});

    std::vector<std::string> files;
    for (const auto& file : stats->GetSerializedIndexFileInfo()) {
        files.push_back(file.file_name);
    }
    storage::DiskFileManagerImpl file_manager(ctx);

    for (bool mmap_enabled : {false, true}) {
        Config config;
        config[index::INDEX_FILES] = files;
        config[STATS_BASE_PATH_KEY] = file_manager.GetRemoteTextLogPrefix();
        config[index::ENABLE_MMAP] = mmap_enabled;

        auto loaded = std::make_unique<index::TextMatchIndex>(ctx);
        loaded->Load(config);

        EXPECT_EQ(loaded->ValidityBitmapByteSize(), sizeof(uint64_t));
        auto nulls = loaded->IsNull();
        ASSERT_EQ(nulls.size(), texts.size());
        EXPECT_FALSE(nulls[0]);
        EXPECT_TRUE(nulls[1]);
        EXPECT_FALSE(nulls[2]);

        std::string excluded = "alpha";
        auto not_in = loaded->NotIn(1, &excluded);
        ASSERT_EQ(not_in.size(), texts.size());
        EXPECT_FALSE(not_in[0]);
        EXPECT_FALSE(not_in[1]);
        EXPECT_TRUE(not_in[2]);
    }
}

TEST(TextMatch, V2LoadSlicedNullOffsets) {
    constexpr int64_t kSliceSize = 4 * 1024;
    constexpr size_t kRows = kSliceSize / sizeof(size_t) + 1;

    auto ctx = CreateTextMatchTestFileManagerContext(1004);
    auto builder = std::make_unique<index::TextMatchIndex>(
        ctx, index::TANTIVY_INDEX_LATEST_VERSION, "milvus_tokenizer", "{}", "");

    std::vector<std::string> texts(kRows);
    std::vector<uint8_t> valid_bytes((kRows + 7) / 8, 0);
    auto field_data = storage::CreateFieldData(
        DataType::VARCHAR, DataType::NONE, true, 1, texts.size());
    field_data->FillFieldData(
        texts.data(), valid_bytes.data(), texts.size(), 0);
    builder->BuildIndexFromFieldData({field_data}, true);
    auto stats = [&]() {
        FileSliceSizeGuard slice_size_guard(kSliceSize);
        return builder->Upload({});
    }();

    std::vector<std::string> files;
    bool found_null_offset_slice = false;
    bool found_slice_meta = false;
    for (const auto& file : stats->GetSerializedIndexFileInfo()) {
        files.push_back(file.file_name);
        auto file_name =
            boost::filesystem::path(file.file_name).filename().string();
        found_null_offset_slice |=
            file_name.find(index::INDEX_NULL_OFFSET_FILE_NAME +
                           std::string("_")) == 0;
        found_slice_meta |= file_name == INDEX_FILE_SLICE_META;
    }
    ASSERT_TRUE(found_null_offset_slice);
    ASSERT_TRUE(found_slice_meta);

    storage::DiskFileManagerImpl file_manager(ctx);
    for (bool mmap_enabled : {false, true}) {
        Config config;
        config[index::INDEX_FILES] = files;
        config[STATS_BASE_PATH_KEY] = file_manager.GetRemoteTextLogPrefix();
        config[index::ENABLE_MMAP] = mmap_enabled;

        auto loaded = std::make_unique<index::TextMatchIndex>(ctx);
        loaded->Load(config);

        EXPECT_EQ(loaded->ValidityBitmapByteSize(),
                  TargetBitmap(kRows).size_in_bytes());
        auto nulls = loaded->IsNull();
        ASSERT_EQ(nulls.size(), kRows);
        EXPECT_EQ(nulls.count(), kRows);

        auto valid = loaded->IsNotNull();
        ASSERT_EQ(valid.size(), kRows);
        EXPECT_EQ(valid.count(), 0);

        std::string excluded = "alpha";
        auto not_in = loaded->NotIn(1, &excluded);
        ASSERT_EQ(not_in.size(), kRows);
        EXPECT_EQ(not_in.count(), 0);
    }
}

TEST(TextMatch, TranslatorBudgetsStructArrayValidityByElementCount) {
    auto ctx =
        CreateTextMatchTestFileManagerContext(1005, proto::schema::Array);
    auto& schema = ctx.fieldDataMeta.field_schema;
    schema.set_name("reviews[body]");
    schema.set_element_type(proto::schema::VarChar);
    auto* capacity = schema.add_type_params();
    capacity->set_key("max_capacity");
    capacity->set_value("64");

    const storagev1translator::TextMatchIndexLoadInfo load_info{
        .enable_mmap = true,
        .segment_id = 3,
        .field_id = 101,
        .analyzer_params = "{}",
        .index_size = 1024,
        .num_rows = 64,
        .warmup_policy = "disable",
    };
    storagev1translator::TextMatchIndexTranslator translator(
        load_info, ctx, {});
    EXPECT_EQ(translator.estimated_loading_usage({0}).resident.memory_bytes,
              64 * 64 / 8);
}

TEST(TextMatch, TranslatorResourceAccountsForValidityBitmap) {
    auto ctx = CreateTextMatchTestFileManagerContext(1005);
    auto builder = std::make_unique<index::TextMatchIndex>(
        ctx, index::TANTIVY_INDEX_LATEST_VERSION, "milvus_tokenizer", "{}", "");

    std::vector<std::string> texts = {"alpha", "", "beta"};
    std::vector<uint8_t> valid_bytes = {0b00000101};
    auto field_data = storage::CreateFieldData(
        DataType::VARCHAR, DataType::NONE, true, 1, texts.size());
    field_data->FillFieldData(
        texts.data(), valid_bytes.data(), texts.size(), 0);
    builder->BuildIndexFromFieldData({field_data}, true);
    auto stats = builder->Upload({});

    std::vector<std::string> files;
    for (const auto& file : stats->GetSerializedIndexFileInfo()) {
        files.push_back(file.file_name);
    }
    auto index_size = stats->GetMemSize();
    auto bitmap_bytes =
        static_cast<int64_t>(TargetBitmap(texts.size()).size_in_bytes());
    storage::DiskFileManagerImpl file_manager(ctx);

    for (bool mmap_enabled : {false, true}) {
        Config config;
        config[index::INDEX_FILES] = files;
        config[STATS_BASE_PATH_KEY] = file_manager.GetRemoteTextLogPrefix();
        config[index::ENABLE_MMAP] = mmap_enabled;

        storagev1translator::TextMatchIndexLoadInfo load_info{
            mmap_enabled,
            3,
            101,
            "{}",
            index_size,
            static_cast<int64_t>(texts.size()),
            "",
            ""};
        storagev1translator::TextMatchIndexTranslator translator(
            load_info, ctx, config);

        auto [estimated_loaded, estimated_overhead, shared_overhead] =
            translator.estimated_loading_usage({0});
        if (mmap_enabled) {
            EXPECT_EQ(estimated_loaded.memory_bytes, bitmap_bytes);
            EXPECT_EQ(estimated_loaded.file_bytes, index_size);
            EXPECT_EQ(estimated_overhead.memory_bytes, index_size);
            EXPECT_EQ(estimated_overhead.file_bytes, 0);
        } else {
            EXPECT_EQ(estimated_loaded.memory_bytes, index_size + bitmap_bytes);
            EXPECT_EQ(estimated_loaded.file_bytes, 0);
            EXPECT_EQ(estimated_overhead.memory_bytes, 0);
            EXPECT_EQ(estimated_overhead.file_bytes, index_size);
        }

        auto cells = translator.get_cells(nullptr, {0});
        ASSERT_EQ(cells.size(), 1);
        auto* loaded = cells.front().second.get();
        ASSERT_NE(loaded, nullptr);
        EXPECT_EQ(loaded->ValidityBitmapByteSize(), bitmap_bytes);
        if (mmap_enabled) {
            EXPECT_EQ(loaded->CellByteSize().memory_bytes, bitmap_bytes);
            EXPECT_EQ(loaded->CellByteSize().file_bytes,
                      loaded->ByteSize() - bitmap_bytes);
        } else {
            EXPECT_EQ(loaded->CellByteSize().memory_bytes, loaded->ByteSize());
            EXPECT_EQ(loaded->CellByteSize().file_bytes, 0);
        }
    }
}

// Regression test: BuildIndexFromFieldData with multiple FieldData batches
// and nullable fields must record correct global offsets in null_offset_.
// Previously, null_offset_.push_back(i) used the batch-local index instead
// of the global accumulated offset, causing wrong null tracking for all
// batches after the first.
TEST(TextMatch, BuildIndexFromFieldDataMultiBatchNullable) {
    using Index = index::TextMatchIndex;

    // Helper to create a nullable FieldData<std::string> batch.
    auto make_batch =
        [](const std::vector<std::string>& texts,
           const std::vector<bool>& valids) -> milvus::FieldDataPtr {
        auto fd = storage::CreateFieldData(
            DataType::VARCHAR, DataType::NONE, true, 1, texts.size());
        // Pack valid bits into uint8_t array (LSB first).
        size_t byte_count = (texts.size() + 7) / 8;
        std::vector<uint8_t> valid_bytes(byte_count, 0);
        for (size_t i = 0; i < valids.size(); i++) {
            if (valids[i]) {
                valid_bytes[i >> 3] |= (1u << (i & 7));
            }
        }
        fd->FillFieldData(texts.data(), valid_bytes.data(), texts.size(), 0);
        return fd;
    };

    // Three batches, nulls scattered across all batches.
    // Batch 0 (3 rows): "hello", NULL,  "world"
    // Batch 1 (3 rows): NULL,   "foo",  NULL
    // Batch 2 (2 rows): "bar",  NULL
    //
    // Global layout (8 rows total):
    //   offset 0: "hello" (valid)
    //   offset 1: ""      (null)
    //   offset 2: "world" (valid)
    //   offset 3: ""      (null)
    //   offset 4: "foo"   (valid)
    //   offset 5: ""      (null)
    //   offset 6: "bar"   (valid)
    //   offset 7: ""      (null)
    auto batch0 = make_batch({"hello", "", "world"}, {true, false, true});
    auto batch1 = make_batch({"", "foo", ""}, {false, true, false});
    auto batch2 = make_batch({"bar", ""}, {true, false});

    std::vector<milvus::FieldDataPtr> field_datas = {batch0, batch1, batch2};

    auto index = std::make_unique<Index>(200,
                                         "test_multi_batch",
                                         "milvus_tokenizer",
                                         "{}",
                                         /*enable_background_merge=*/true);
    index->CreateReader(milvus::index::SetBitsetGrowing,
                        /*manual_reload=*/true);
    index->RegisterAnalyzer("milvus_tokenizer", "{}");

    index->BuildIndexFromFieldData(field_datas, true /* nullable */);
    index->Commit();
    index->Reload();

    // Verify null tracking: offsets 1, 3, 5, 7 should be null.
    {
        auto null_bits = index->IsNull();
        ASSERT_EQ(null_bits.size(), 8);
        ASSERT_FALSE(null_bits[0]);  // "hello"
        ASSERT_TRUE(null_bits[1]);   // null
        ASSERT_FALSE(null_bits[2]);  // "world"
        ASSERT_TRUE(null_bits[3]);   // null (batch 1, row 0)
        ASSERT_FALSE(null_bits[4]);  // "foo"
        ASSERT_TRUE(null_bits[5]);   // null (batch 1, row 2)
        ASSERT_FALSE(null_bits[6]);  // "bar"
        ASSERT_TRUE(null_bits[7]);   // null (batch 2, row 1)
    }

    // Verify not-null tracking.
    {
        auto not_null_bits = index->IsNotNull();
        ASSERT_EQ(not_null_bits.size(), 8);
        ASSERT_TRUE(not_null_bits[0]);
        ASSERT_FALSE(not_null_bits[1]);
        ASSERT_TRUE(not_null_bits[2]);
        ASSERT_FALSE(not_null_bits[3]);
        ASSERT_TRUE(not_null_bits[4]);
        ASSERT_FALSE(not_null_bits[5]);
        ASSERT_TRUE(not_null_bits[6]);
        ASSERT_FALSE(not_null_bits[7]);
    }

    // Verify text search still works on valid rows.
    {
        auto res = index->MatchQuery("hello", 1);
        ASSERT_EQ(res.size(), 8);
        ASSERT_TRUE(res[0]);
        for (int i = 1; i < 8; i++) {
            ASSERT_FALSE(res[i]) << "unexpected match at offset " << i;
        }
    }
    {
        auto res = index->MatchQuery("foo", 1);
        ASSERT_EQ(res.size(), 8);
        ASSERT_TRUE(res[4]);
        for (int i = 0; i < 8; i++) {
            if (i != 4) {
                ASSERT_FALSE(res[i]) << "unexpected match at offset " << i;
            }
        }
    }
    {
        auto res = index->MatchQuery("bar", 1);
        ASSERT_EQ(res.size(), 8);
        ASSERT_TRUE(res[6]);
        for (int i = 0; i < 8; i++) {
            if (i != 6) {
                ASSERT_FALSE(res[i]) << "unexpected match at offset " << i;
            }
        }
    }
}

TEST(TextMatch, BuildIndexFromTextFieldData) {
    auto ctx = CreateTextMatchTestFileManagerContext(
        1002, proto::schema::DataType::Text);
    auto index = std::make_unique<index::TextMatchIndex>(
        ctx, index::TANTIVY_INDEX_LATEST_VERSION, "milvus_tokenizer", "{}", "");

    std::vector<std::string> texts = {
        "football basketball", "swimming football", "table tennis"};
    auto field_data =
        storage::CreateFieldData(DataType::TEXT, DataType::NONE, false);
    field_data->FillFieldData(texts.data(), texts.size());

    ASSERT_NO_THROW(index->BuildIndexFromFieldData({field_data}, false));
}

TEST(TextMatch, SealedCreateTextIndexDecodesTextLobRefs) {
    constexpr int64_t collection_id = 10001;
    constexpr int64_t partition_id = 10002;
    constexpr int64_t segment_id = 10003;
    const FieldId text_field_id(101);
    const std::string unique_token = "zzlobuniqueterm";

    auto test_dir =
        TestLocalPath + "sealed_text_lob_index_" +
        std::to_string(
            std::chrono::steady_clock::now().time_since_epoch().count());
    boost::filesystem::remove_all(test_dir);

    auto schema = std::make_shared<Schema>();
    schema->AddField(FieldMeta(
        FieldName("pk"), FieldId(100), DataType::INT64, false, std::nullopt));
    schema->set_primary_field_id(FieldId(100));
    std::map<std::string, std::string> text_params = {
        {"enable_match", "true"},
        {"enable_analyzer", "true"},
        {"analyzer_params", R"({"tokenizer": "standard"})"},
    };
    schema->AddField(FieldMeta(FieldName("str"),
                               text_field_id,
                               DataType::TEXT,
                               65536,
                               false,
                               true,
                               true,
                               text_params,
                               std::nullopt));

    auto lob_base_path =
        test_dir + "/lobs/" + std::to_string(text_field_id.get());
    milvus_storage::lob_column::LobColumnConfig lob_config;
    lob_config.lob_base_path = lob_base_path;
    lob_config.field_id = text_field_id.get();
    lob_config.inline_threshold = 1;
    lob_config.max_lob_file_bytes = 256 * 1024;
    lob_config.flush_threshold_bytes = 64 * 1024;
    auto properties = milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
                          .GetProperties();
    ASSERT_NE(properties, nullptr);
    lob_config.properties = *properties;

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    auto manager_result =
        milvus_storage::lob_column::LobColumnManager::Create(fs, lob_config);
    ASSERT_TRUE(manager_result.ok()) << manager_result.status().ToString();
    auto manager = std::move(manager_result).ValueOrDie();
    auto writer_result = manager->CreateWriter();
    ASSERT_TRUE(writer_result.ok()) << writer_result.status().ToString();
    auto writer = std::move(writer_result).ValueOrDie();

    std::string large_text(72 * 1024, 'x');
    large_text += " " + unique_token;
    std::vector<std::string> texts = {
        "plain text without target token",
        large_text,
        "another row without target token",
    };

    std::vector<std::string> encoded_refs;
    encoded_refs.reserve(texts.size());
    for (const auto& text : texts) {
        auto ref_result = writer->WriteText(text);
        ASSERT_TRUE(ref_result.ok()) << ref_result.status().ToString();
        auto ref = std::move(ref_result).ValueOrDie();
        ASSERT_EQ(ref.size(), milvus_storage::lob_column::LOB_REFERENCE_SIZE);
        ASSERT_TRUE(milvus_storage::lob_column::IsLOBReference(ref.data()));
        encoded_refs.emplace_back(reinterpret_cast<const char*>(ref.data()),
                                  ref.size());
    }
    auto close_result = writer->Close();
    ASSERT_TRUE(close_result.ok()) << close_result.status().ToString();
    auto lob_files = std::move(close_result).ValueOrDie();
    ASSERT_FALSE(lob_files.empty());

    auto field_data =
        storage::CreateFieldData(DataType::TEXT, DataType::NONE, false);
    field_data->FillFieldData(encoded_refs.data(), encoded_refs.size());

    auto cm = storage::CreateChunkManager(get_default_local_storage_config());
    auto load_info = PrepareSingleFieldInsertBinlog(collection_id,
                                                    partition_id,
                                                    segment_id,
                                                    text_field_id.get(),
                                                    {field_data},
                                                    cm);

    auto segment = CreateSealedSegment(schema, empty_index_meta, segment_id);
    auto* sealed = dynamic_cast<ChunkedSegmentSealedImpl*>(segment.get());
    ASSERT_NE(sealed, nullptr);
    sealed->SetTextLobPathForTesting(text_field_id, lob_base_path);

    auto status = LoadFieldData(segment.get(), &load_info);
    ASSERT_EQ(status.error_code, Success) << status.error_msg;

    sealed->CreateTextIndex(text_field_id);
    auto index_pin = sealed->GetTextIndex(nullptr, text_field_id);
    auto hits = index_pin.get()->MatchQuery(unique_token, 1);
    ASSERT_EQ(hits.size(), texts.size());
    EXPECT_FALSE(hits[0]);
    EXPECT_TRUE(hits[1]);
    EXPECT_FALSE(hits[2]);

    boost::filesystem::remove_all(test_dir);
}

TEST(TextMatch, GrowingBuildTextIndexFromTextLobRefsDecodesText) {
    const FieldId text_field_id(101);
    const std::string large_token = "zzgrowingloblarge";
    const std::string second_batch_token = "zzgrowinglobbatch";
    const std::string null_token = "zzgrowinglobnull";
    constexpr int64_t row_count = 1030;

    auto test_dir =
        TestLocalPath + "growing_text_lob_index_" +
        std::to_string(
            std::chrono::steady_clock::now().time_since_epoch().count());
    boost::filesystem::remove_all(test_dir);

    auto schema = std::make_shared<Schema>();
    schema->AddField(FieldMeta(
        FieldName("pk"), FieldId(100), DataType::INT64, false, std::nullopt));
    schema->set_primary_field_id(FieldId(100));
    std::map<std::string, std::string> text_params = {
        {"enable_match", "true"},
        {"enable_analyzer", "true"},
        {"analyzer_params", R"({"tokenizer": "standard"})"},
    };
    schema->AddField(FieldMeta(FieldName("str"),
                               text_field_id,
                               DataType::TEXT,
                               65536,
                               true,
                               true,
                               true,
                               text_params,
                               std::nullopt));

    auto lob_base_path =
        test_dir + "/lobs/" + std::to_string(text_field_id.get());
    milvus_storage::lob_column::LobColumnConfig lob_config;
    lob_config.lob_base_path = lob_base_path;
    lob_config.field_id = text_field_id.get();
    lob_config.inline_threshold = 1;
    lob_config.max_lob_file_bytes = 256 * 1024;
    lob_config.flush_threshold_bytes = 64 * 1024;
    auto properties = milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
                          .GetProperties();
    ASSERT_NE(properties, nullptr);
    lob_config.properties = *properties;

    auto fs = milvus::segcore::GetDefaultArrowFileSystem();
    auto manager_result =
        milvus_storage::lob_column::LobColumnManager::Create(fs, lob_config);
    ASSERT_TRUE(manager_result.ok()) << manager_result.status().ToString();
    auto manager = std::move(manager_result).ValueOrDie();
    auto writer_result = manager->CreateWriter();
    ASSERT_TRUE(writer_result.ok()) << writer_result.status().ToString();
    auto writer = std::move(writer_result).ValueOrDie();

    std::vector<std::string> encoded_refs;
    encoded_refs.reserve(row_count);
    for (int64_t i = 0; i < row_count; ++i) {
        std::string text = "plain growing text row " + std::to_string(i);
        if (i == 3) {
            text = std::string(72 * 1024, 'x') + " " + large_token;
        } else if (i == 1025) {
            text = "second batch decoded text " + second_batch_token;
        } else if (i == 7) {
            text = "invalid nullable row " + null_token;
        }

        auto ref_result = writer->WriteText(text);
        ASSERT_TRUE(ref_result.ok()) << ref_result.status().ToString();
        auto ref = std::move(ref_result).ValueOrDie();
        ASSERT_EQ(ref.size(), milvus_storage::lob_column::LOB_REFERENCE_SIZE);
        ASSERT_TRUE(milvus_storage::lob_column::IsLOBReference(ref.data()));
        encoded_refs.emplace_back(reinterpret_cast<const char*>(ref.data()),
                                  ref.size());
    }
    auto close_result = writer->Close();
    ASSERT_TRUE(close_result.ok()) << close_result.status().ToString();
    auto lob_files = std::move(close_result).ValueOrDie();
    ASSERT_FALSE(lob_files.empty());

    auto field_data =
        storage::CreateFieldData(DataType::TEXT, DataType::NONE, true);
    std::vector<bool> valids(row_count, true);
    valids[7] = false;
    std::vector<uint8_t> valid_bytes((row_count + 7) / 8, 0);
    for (int64_t i = 0; i < row_count; ++i) {
        if (valids[i]) {
            valid_bytes[i >> 3] |= (1u << (i & 7));
        }
    }
    field_data->FillFieldData(
        encoded_refs.data(), valid_bytes.data(), row_count, 0);

    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    auto* growing = dynamic_cast<SegmentGrowingImpl*>(segment.get());
    ASSERT_NE(growing, nullptr);
    growing->SetTextLobPathForTesting(text_field_id, lob_base_path);
    growing->BuildTextIndexFromTextLobRefs(
        text_field_id, {field_data}, 0, (*schema)[text_field_id]);

    auto index_pin = growing->GetTextIndex(nullptr, text_field_id);
    auto large_hits = index_pin.get()->MatchQuery(large_token, 1);
    ASSERT_EQ(large_hits.size(), row_count);
    EXPECT_TRUE(large_hits[3]);

    auto second_batch_hits = index_pin.get()->MatchQuery(second_batch_token, 1);
    ASSERT_EQ(second_batch_hits.size(), row_count);
    EXPECT_TRUE(second_batch_hits[1025]);

    auto null_hits = index_pin.get()->MatchQuery(null_token, 1);
    ASSERT_EQ(null_hits.size(), row_count);
    EXPECT_FALSE(null_hits[7]);

    boost::filesystem::remove_all(test_dir);
}

// Regression test: BuildIndexFromFieldData with a single batch should still
// work correctly (i == offset in this case, so the old bug was hidden).
TEST(TextMatch, BuildIndexFromFieldDataSingleBatchNullable) {
    using Index = index::TextMatchIndex;

    auto fd =
        storage::CreateFieldData(DataType::VARCHAR, DataType::NONE, true, 1, 4);
    std::vector<std::string> texts = {"alpha", "", "beta", ""};
    std::vector<bool> valids = {true, false, true, false};
    size_t byte_count = (texts.size() + 7) / 8;
    std::vector<uint8_t> valid_bytes(byte_count, 0);
    for (size_t i = 0; i < valids.size(); i++) {
        if (valids[i]) {
            valid_bytes[i >> 3] |= (1u << (i & 7));
        }
    }
    fd->FillFieldData(texts.data(), valid_bytes.data(), texts.size(), 0);

    std::vector<milvus::FieldDataPtr> field_datas = {fd};

    auto index = std::make_unique<Index>(200,
                                         "test_single_batch",
                                         "milvus_tokenizer",
                                         "{}",
                                         /*enable_background_merge=*/true);
    index->CreateReader(milvus::index::SetBitsetGrowing,
                        /*manual_reload=*/true);
    index->RegisterAnalyzer("milvus_tokenizer", "{}");

    index->BuildIndexFromFieldData(field_datas, true);
    index->Commit();
    index->Reload();

    auto null_bits = index->IsNull();
    ASSERT_EQ(null_bits.size(), 4);
    ASSERT_FALSE(null_bits[0]);
    ASSERT_TRUE(null_bits[1]);
    ASSERT_FALSE(null_bits[2]);
    ASSERT_TRUE(null_bits[3]);

    auto res = index->MatchQuery("alpha", 1);
    ASSERT_EQ(res.size(), 4);
    ASSERT_TRUE(res[0]);
    ASSERT_FALSE(res[1]);
    ASSERT_FALSE(res[2]);
    ASSERT_FALSE(res[3]);

    auto res2 = index->MatchQuery("beta", 1);
    ASSERT_EQ(res2.size(), 4);
    ASSERT_FALSE(res2[0]);
    ASSERT_FALSE(res2[1]);
    ASSERT_TRUE(res2[2]);
    ASSERT_FALSE(res2[3]);
}

TEST(TextMatch, GrowingFirstBatchVisibleImmediately) {
    using Index = index::TextMatchIndex;
    auto index = std::make_unique<Index>(60000,
                                         "growing_first_batch_visible",
                                         "milvus_tokenizer",
                                         "{}",
                                         /*enable_background_merge=*/true);
    index->Commit();
    index->CreateReader(milvus::index::SetBitsetGrowing,
                        /*manual_reload=*/true);
    index->RegisterAnalyzer("milvus_tokenizer", "{}");

    const std::vector<std::string> batch1 = {"new york", "paris"};
    const std::array<bool, 2> valid1 = {true, true};
    index->AddTextsGrowing(batch1.size(), batch1.data(), valid1.data(), 0);

    auto match_res = index->MatchQuery("york", 1);
    ASSERT_EQ(match_res.size(), 2);
    ASSERT_TRUE(match_res[0]);
    ASSERT_FALSE(match_res[1]);

    auto phrase_res = index->PhraseMatchQuery("new york", 0);
    ASSERT_EQ(phrase_res.size(), 2);
    ASSERT_TRUE(phrase_res[0]);
    ASSERT_FALSE(phrase_res[1]);

    const std::vector<std::string> batch2 = {"tokyo"};
    const std::array<bool, 1> valid2 = {true};
    index->AddTextsGrowing(batch2.size(), batch2.data(), valid2.data(), 2);

    // Steady-state commits remain governed by commit_interval_in_ms_.
    auto second_res = index->MatchQuery("tokyo", 1);
    ASSERT_EQ(second_res.size(), 2);
    ASSERT_FALSE(second_res[0]);
    ASSERT_FALSE(second_res[1]);

    // A strict read must bypass the interval for the second batch.
    index->EnsureAddedDocumentsVisible();
    auto fresh = index->MatchQuery("tokyo", 1);
    ASSERT_EQ(fresh.size(), 3);
    EXPECT_TRUE(fresh[2]);
}

namespace milvus::index {
struct TextMatchIndexTestAccess {
    static void
    ExpireInterval(TextMatchIndex& index) {
        index.last_commit_time_.store(stdclock::now() - std::chrono::hours(2));
    }

    static std::unique_lock<std::mutex>
    HoldWriter(TextMatchIndex& index) {
        return std::unique_lock(index.mtx_);
    }
};
}  // namespace milvus::index

TEST(TextMatch, GrowingReadsStartedTogetherSeeAllRows) {
    using Access = milvus::index::TextMatchIndexTestAccess;
    class Index : public index::TextMatchIndex {
     public:
        using TextMatchIndex::TextMatchIndex;
        size_t
        CountInView(const std::string& term) {
            TargetBitmap hits(Count());
            wrapper_->match_query(term, 1, &hits);
            return hits.count();
        }
    };
    Index index(
        3600000, "reads_started_together", "milvus_tokenizer", "{}", true);
    index.Commit();
    index.CreateReader(milvus::index::SetBitsetGrowing, /*manual_reload=*/true);
    index.RegisterAnalyzer("milvus_tokenizer", "{}");

    const std::string text = "york";
    index.AddTextsGrowing(1, &text, nullptr, 0);
    Access::ExpireInterval(index);
    index.AddTextsGrowing(1, &text, nullptr, 1);
    ASSERT_EQ(index.CountInView(text), 2);
    index.AddTextsGrowing(1, &text, nullptr, 2);
    ASSERT_EQ(index.CountInView(text), 2);
    Access::ExpireInterval(index);

    // The floor requires the tail. Every reader must see it even if another
    // reader is already committing it.
    std::vector<std::future<size_t>> readers;
    auto writer = Access::HoldWriter(index);
    for (int i = 0; i < 8; ++i) {
        readers.push_back(std::async(std::launch::async, [&] {
            return index.MatchQuery(text, 1, /*required_end=*/3).count();
        }));
    }
    EXPECT_EQ(readers.front().wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);
    writer.unlock();
    for (auto& reader : readers) {
        EXPECT_EQ(reader.get(), 3);
    }
}

TEST(TextMatch, GrowingCoveredReadsSkipBusyWriterAndRetryTail) {
    using Access = milvus::index::TextMatchIndexTestAccess;
    index::TextMatchIndex index(
        3600000, "covered_reads", "milvus_tokenizer", "{}", true);
    index.Commit();
    index.CreateReader(milvus::index::SetBitsetGrowing, /*manual_reload=*/true);
    index.RegisterAnalyzer("milvus_tokenizer", "{}");
    const std::string text = "york";
    index.AddTextsGrowing(1, &text, nullptr, 0);
    index.AddTextsGrowing(1, &text, nullptr, 1);
    Access::ExpireInterval(index);

    auto writer = Access::HoldWriter(index);
    auto covered = std::async(std::launch::async, [&] {
        return std::array<size_t, 3>{index.MatchQuery(text, 1, 0).count(),
                                     index.PhraseMatchQuery(text, 0, 1).count(),
                                     index.FuzzyMatchQuery(text, 0, 1).count()};
    });
    auto status = covered.wait_for(std::chrono::seconds(5));
    writer.unlock();
    ASSERT_EQ(status, std::future_status::ready);
    for (auto count : covered.get()) {
        EXPECT_EQ(count, 1);
    }
    // No more inserts. Even a zero-floor read retries maintenance.
    EXPECT_EQ(index.MatchQuery(text, 1, 0).count(), 2);
}

TEST(TextMatch, GrowingPendingOffsetsSurviveCommitReloadGap) {
    index::TextMatchIndex index(
        3600000, "pending_offsets", "milvus_tokenizer", "{}", true);
    index.Commit();
    index.CreateReader(milvus::index::SetBitsetGrowing, /*manual_reload=*/true);
    index.RegisterAnalyzer("milvus_tokenizer", "{}");
    const std::string text = "york";
    index.AddTextsGrowing(1, &text, nullptr, 0);
    index.AddTextsGrowing(1, &text, nullptr, 1);
    index.Commit();
    // Reload covers the first two documents. The third was added after
    // commit and must still force publication when the floor reaches it.
    index.AddTextsGrowing(1, &text, nullptr, 2);
    index.Reload();
    EXPECT_EQ(index.MatchQuery(text, 1, 2).count(), 2);
    auto hits = index.MatchQuery(text, 1, 3);
    ASSERT_EQ(hits.size(), 3);
    EXPECT_TRUE(hits[2]);
    EXPECT_EQ(hits.count(), 3);
}

TEST(TextMatch, GrowingHitsAreLimitedToTheCollectedPrefix) {
    class IndexWithCount : public index::TextMatchIndex {
     public:
        using TextMatchIndex::TextMatchIndex;
        int64_t
        Count() override {
            return allocation_size;
        }
        int64_t allocation_size = 0;
    };
    IndexWithCount index(60000, "coverage", "milvus_tokenizer", "{}", false);
    index.Commit();
    index.CreateReader(milvus::index::SetBitsetGrowing, /*manual_reload=*/true);
    const std::array<std::string, 3> texts{"new york", "", "new york"};
    const std::array<bool, 3> valid{true, false, true};
    index.AddTextsGrowing(texts.size(), texts.data(), valid.data(), 0);
    index.Commit();
    index.Reload();

    // Count() can observe a commit before the searcher, or a reload can
    // advance the searcher after Count() has sized the collector's bitmap.
    for (const int64_t allocation_size : {4, 2}) {
        SCOPED_TRACE(allocation_size);
        index.allocation_size = allocation_size;
        const size_t covered = std::min<size_t>(allocation_size, texts.size());
        auto check = [&](const TargetBitmap& hits) {
            ASSERT_EQ(hits.size(), covered);
            EXPECT_TRUE(hits[0]);
            EXPECT_FALSE(hits[1]);
            if (covered == 3) {
                EXPECT_TRUE(hits[2]);
            }
        };
        check(index.MatchQuery("new", 1));
        check(index.MatchQuery("new york", 2));
        check(index.PhraseMatchQuery("new york", 0));
        check(index.FuzzyMatchQuery("york", 1));
        auto validity = index.IsNotNull();
        ASSERT_GE(validity.size(), covered);
        EXPECT_FALSE(validity[1]);
    }
}

TEST(TextMatch, GrowingNaive) {
    auto schema = GenTestSchema();
    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    std::vector<std::string> raw_str = {"football, basketball, pingpang",
                                        "swimming, football"};

    int64_t N = 2;
    uint64_t seed = 19190504;
    auto raw_data = DataGen(schema, N, seed);
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    for (int64_t i = 0; i < N; i++) {
        str_col->at(i) = raw_str[i];
    }

    seg->PreInsert(N);
    seg->Insert(0,
                N,
                raw_data.row_ids_.data(),
                raw_data.timestamps_.data(),
                raw_data.raw_);

    std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "football", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_TRUE(final[1]);
            auto expr1 = GetNotMatchExpr(schema, "football", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_FALSE(final[1]);
        }
    }

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "swimming", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_TRUE(final[1]);
            auto expr1 = GetNotMatchExpr(schema, "swimming", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_FALSE(final[1]);
        }
    }

    {
        auto expr =
            GetMatchExpr(schema, "basketball, swimming", OpType::TextMatch);
        BitsetType final;
        final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_TRUE(final[0]);
        ASSERT_TRUE(final[1]);
        auto expr1 =
            GetNotMatchExpr(schema, "basketball, swimming", OpType::TextMatch);
        final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_FALSE(final[1]);

        auto expr2 =
            GetMatchExpr(schema, "football, pingpang", OpType::PhraseMatch);
        final = ExecuteQueryExpr(expr2, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_FALSE(final[1]);
        auto expr3 =
            GetMatchExpr(schema, "football, pingpang", OpType::PhraseMatch, 1);
        final = ExecuteQueryExpr(expr3, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_TRUE(final[0]);
        ASSERT_FALSE(final[1]);
    }

    {
        // A typo (edit distance 1) matches the same rows as the exact term and
        // exercises the executor + growing commit/reload path for fuzzy match.
        BitsetType final;
        auto expr = GetFuzzyMatchExpr(schema, "footbal", 1);
        final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_TRUE(final[0]);
        ASSERT_TRUE(final[1]);
        auto expr1 =
            GetNotMatchExpr(schema, "footbal", OpType::TextMatchFuzzy, 1);
        final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_FALSE(final[1]);
    }

    {
        // The executor rejects an out-of-range or missing max_edit_distance
        // (the parser guarantees [0, 2], but a raw proto may not).
        auto bad = GetFuzzyMatchExpr(schema, "footbal", 3);
        ASSERT_ANY_THROW(ExecuteQueryExpr(bad, seg.get(), N, MAX_TIMESTAMP));
        auto missing = GetFuzzyMatchExprNoDistance(schema, "footbal");
        ASSERT_ANY_THROW(
            ExecuteQueryExpr(missing, seg.get(), N, MAX_TIMESTAMP));
    }
}

// Regression test for https://github.com/milvus-io/milvus/issues/48388
// On growing segments, the TextIndex may index rows beyond the query timestamp.
// ExecTextMatch must truncate the result bitmap to active_count to avoid
// FilterBitsNode assertion failure: col_vec_size != need_process_rows_.
TEST(TextMatch, GrowingIndexAheadOfActiveCount) {
    auto schema = GenTestSchema();
    auto seg = CreateGrowingSegment(schema, empty_index_meta);

    // Batch 1: 3 rows with timestamps 0,1,2
    int64_t N1 = 3;
    uint64_t seed = 19190504;
    auto data1 = DataGen(schema, N1, seed);
    auto str_col1 = data1.raw_->mutable_fields_data()
                        ->at(1)
                        .mutable_scalars()
                        ->mutable_string_data()
                        ->mutable_data();
    str_col1->at(0) = "football, basketball";
    str_col1->at(1) = "swimming, tennis";
    str_col1->at(2) = "football, swimming";
    seg->PreInsert(N1);
    seg->Insert(
        0, N1, data1.row_ids_.data(), data1.timestamps_.data(), data1.raw_);

    // Batch 2: 2 rows with timestamps 3,4 (later than batch 1)
    int64_t N2 = 2;
    auto data2 = DataGen(schema, N2, seed, N1);  // ts_offset=N1 → ts 3,4
    // Fix row_ids to continue from batch 1
    for (int i = 0; i < N2; i++) {
        data2.row_ids_[i] = N1 + i;
    }
    auto str_col2 = data2.raw_->mutable_fields_data()
                        ->at(1)
                        .mutable_scalars()
                        ->mutable_string_data()
                        ->mutable_data();
    str_col2->at(0) = "football, rugby";
    str_col2->at(1) = "football, cricket";
    seg->PreInsert(N2);
    seg->Insert(
        N1, N2, data2.row_ids_.data(), data2.timestamps_.data(), data2.raw_);

    // Wait for TextIndex to index all 5 rows
    std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);

    // Query with timestamp=2 so only batch 1 (3 rows) is visible,
    // but TextIndex has indexed all 5 rows.
    // Before fix: assertion failure (bitset size 5 != need_process_rows 3)
    // After fix: result is correctly truncated to 3 rows
    int64_t query_ts = N1 - 1;  // timestamp=2, active_count should be N1
    for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
        auto expr = GetMatchExpr(schema, "football", op);
        BitsetType result = ExecuteQueryExpr(expr, seg.get(), N1, query_ts);
        ASSERT_EQ(result.size(), N1)
            << "result bitmap size should equal active_count (N1=" << N1
            << "), not total indexed rows (" << N1 + N2 << ")";
        // Row 0 ("football, basketball") and row 2 ("football, swimming") match
        ASSERT_TRUE(result[0]);
        ASSERT_FALSE(result[1]);
        ASSERT_TRUE(result[2]);
    }

    // Also verify full-range query still works correctly
    for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
        auto expr = GetMatchExpr(schema, "football", op);
        BitsetType result =
            ExecuteQueryExpr(expr, seg.get(), N1 + N2, MAX_TIMESTAMP);
        ASSERT_EQ(result.size(), N1 + N2);
        ASSERT_TRUE(result[0]);   // "football, basketball"
        ASSERT_FALSE(result[1]);  // "swimming, tennis"
        ASSERT_TRUE(result[2]);   // "football, swimming"
        ASSERT_TRUE(result[3]);   // "football, rugby"
        ASSERT_TRUE(result[4]);   // "football, cricket"
    }
}

// Regression test for https://github.com/milvus-io/milvus/issues/56440
// The text index of a growing segment commits inserted rows on an interval. Only
// Bounded and Eventually reads may miss the rows that wait for it. A delete by
// filter depends on that too: it looks up the primary keys with a Strong read,
// and a row that this read misses is never deleted.
TEST(TextMatch, GrowingReadThatMustSeeItsRowsCommitsThem) {
    using proto::common::ConsistencyLevel;
    const FieldId text(101);
    auto schema = GenTestSchema();

    // Rows 0 and 1 are committed. Rows 2 and 3 have the same texts and wait for
    // a commit interval that does not end during the test.
    auto make_segment = [&] {
        ScopedSegcoreConfigRestore restore;
        SegcoreConfig::default_config().set_growing_text_commit_interval_ms(
            60 * 60 * 1000);
        auto seg = CreateGrowingSegment(schema, empty_index_meta);
        for (int64_t begin : {0, 2}) {
            auto data = DataGen(schema, 2, 0, begin);
            auto* strings = data.raw_->mutable_fields_data()
                                ->at(1)
                                .mutable_scalars()
                                ->mutable_string_data()
                                ->mutable_data();
            strings->at(0) = "football, basketball";
            strings->at(1) = "swimming";
            data.row_ids_[0] = begin;
            data.row_ids_[1] = begin + 1;
            seg->PreInsert(2);
            seg->Insert(begin,
                        2,
                        data.row_ids_.data(),
                        data.timestamps_.data(),
                        data.raw_);
            // Publish only the first batch so this is a steady-state read.
            if (begin == 0) {
                seg->GetTextIndex(nullptr, text).get()->Reload();
            }
            EXPECT_EQ(seg->GetTextIndex(nullptr, text).get()->Count(), 2);
        }
        return seg;
    };
    auto rows = [](const BitsetType& bits) {
        std::vector<int64_t> hits;
        for (size_t i = 0; i < bits.size(); ++i) {
            if (bits[i]) {
                hits.push_back(i);
            }
        }
        return hits;
    };
    using Rows = std::vector<int64_t>;

    struct Predicate {
        OpType op;
        std::string query;
        int64_t extra;
    };
    const std::vector<Predicate> predicates{
        {OpType::TextMatch, "football", 1},
        {OpType::TextMatch, "football basketball", 2},
        {OpType::PhraseMatch, "football basketball", 0},
        {OpType::PhraseMatch, "basketball football", 2},
        {OpType::TextMatchFuzzy, "footbal", 1},
    };
    for (const auto& [op, query, extra] : predicates) {
        SCOPED_TRACE(proto::plan::OpType_Name(op) + " " + query);
        auto match = GetMatchExpr(schema, query, op, extra);
        auto no_match = GetNotMatchExpr(schema, query, op, extra);

        for (auto level : {ConsistencyLevel::Strong,
                           ConsistencyLevel::Session,
                           ConsistencyLevel::Customized}) {
            SCOPED_TRACE(proto::common::ConsistencyLevel_Name(level));
            for (const auto& [expr, expected] :
                 {std::pair{match, Rows{0, 2}},
                  std::pair{no_match, Rows{1, 3}}}) {
                auto seg = make_segment();
                EXPECT_EQ(rows(ExecuteQueryExpr(
                              expr, seg.get(), 4, MAX_TIMESTAMP, level)),
                          expected);
                EXPECT_EQ(seg->GetTextIndex(nullptr, text).get()->Count(), 4);
            }

            // A newer reader must still respect an older query snapshot.
            auto seg = make_segment();
            EXPECT_EQ(rows(ExecuteQueryExpr(match, seg.get(), 2, 1, level)),
                      Rows{0});
        }

        // The waiting rows neither match nor fail to match.
        auto seg = make_segment();
        for (auto level :
             {ConsistencyLevel::Bounded, ConsistencyLevel::Eventually}) {
            SCOPED_TRACE(proto::common::ConsistencyLevel_Name(level));
            EXPECT_EQ(rows(ExecuteQueryExpr(
                          match, seg.get(), 4, MAX_TIMESTAMP, level)),
                      Rows{0});
            EXPECT_EQ(rows(ExecuteQueryExpr(
                          no_match, seg.get(), 4, MAX_TIMESTAMP, level)),
                      Rows{1});
        }
        EXPECT_EQ(seg->GetTextIndex(nullptr, text).get()->Count(), 2);
    }
}

TEST(TextMatch, GrowingTextUsesEffectiveGuaranteeTimestamp) {
    using proto::common::ConsistencyLevel;
    ScopedSegcoreConfigRestore restore;
    SegcoreConfig::default_config().set_growing_text_commit_interval_ms(
        60 * 60 * 1000);
    const FieldId text(101);
    auto schema = GenTestSchema();
    auto match = GetMatchExpr(schema, "needle", OpType::TextMatch, 1);

    for (auto level :
         {ConsistencyLevel::Bounded, ConsistencyLevel::Eventually}) {
        SCOPED_TRACE(proto::common::ConsistencyLevel_Name(level));
        auto seg = CreateGrowingSegment(schema, empty_index_meta);
        // Timestamp 10 is published. Timestamp 20 is in the query snapshot
        // but will not be committed by the interval during the test.
        for (int64_t row : {0, 1}) {
            auto data = DataGen(schema, 1, 0, row == 0 ? 10 : 20);
            data.raw_->mutable_fields_data(1)
                ->mutable_scalars()
                ->mutable_string_data()
                ->set_data(0, "needle");
            data.row_ids_[0] = row;
            seg->PreInsert(1);
            seg->Insert(row,
                        1,
                        data.row_ids_.data(),
                        data.timestamps_.data(),
                        data.raw_);
        }
        auto read = [&](Timestamp guarantee_ts) {
            PlanOptions options;
            options.guarantee_ts = guarantee_ts;
            return ExecuteQueryExprImpl(
                match, seg.get(), 2, 20, 0, true, level, options);
        };
        auto old = read(level == ConsistencyLevel::Eventually ? 1 : 10);
        ASSERT_EQ(old.size(), 2);
        EXPECT_TRUE(old[0]);
        EXPECT_FALSE(old[1]);
        EXPECT_EQ(seg->GetTextIndex(nullptr, text).get()->Count(), 1);

        // An iterator can pin the same timestamp for both levels.
        auto fresh = read(20);
        ASSERT_EQ(fresh.size(), 2);
        EXPECT_TRUE(fresh[0]);
        EXPECT_TRUE(fresh[1]);
        EXPECT_EQ(seg->GetTextIndex(nullptr, text).get()->Count(), 2);
    }
}

TEST(TextMatch, GrowingNaiveNullable) {
    auto schema = GenTestSchema({}, true);
    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    std::vector<std::string> raw_str = {
        "football, basketball, pingpang", "swimming, football", ""};
    std::vector<bool> raw_str_valid = {true, true, false};

    int64_t N = 3;
    uint64_t seed = 19190504;
    auto raw_data = DataGen(schema, N, seed);
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    auto str_col_valid = raw_data.raw_->mutable_fields_data()
                             ->at(1)
                             .mutable_scalars()
                             ->mutable_valid_data();
    for (int64_t i = 0; i < N; i++) {
        str_col->at(i) = raw_str[i];
    }
    for (int64_t i = 0; i < N; i++) {
        str_col_valid->at(i) = raw_str_valid[i];
    }

    seg->PreInsert(N);
    seg->Insert(0,
                N,
                raw_data.row_ids_.data(),
                raw_data.timestamps_.data(),
                raw_data.raw_);

    std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);
    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "football", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_TRUE(final[1]);
            ASSERT_FALSE(final[2]);
            auto expr1 = GetNotMatchExpr(schema, "football", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_FALSE(final[1]);
            ASSERT_FALSE(final[2]);
        }
    }

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "swimming", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_TRUE(final[1]);
            ASSERT_FALSE(final[2]);
            auto expr1 = GetNotMatchExpr(schema, "swimming", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_FALSE(final[1]);
            ASSERT_FALSE(final[2]);
        }
    }

    {
        auto expr =
            GetMatchExpr(schema, "basketball, swimming", OpType::TextMatch);
        BitsetType final;
        final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_TRUE(final[0]);
        ASSERT_TRUE(final[1]);
        ASSERT_FALSE(final[2]);
        auto expr1 =
            GetNotMatchExpr(schema, "basketball, swimming", OpType::TextMatch);
        final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_FALSE(final[1]);
        ASSERT_FALSE(final[2]);

        auto expr2 =
            GetMatchExpr(schema, "football, pingpang", OpType::PhraseMatch);
        final = ExecuteQueryExpr(expr2, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_FALSE(final[1]);
        ASSERT_FALSE(final[2]);
        auto expr3 =
            GetMatchExpr(schema, "football, pingpang", OpType::PhraseMatch, 1);
        final = ExecuteQueryExpr(expr3, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_TRUE(final[0]);
        ASSERT_FALSE(final[1]);
        ASSERT_FALSE(final[2]);
    }
}

TEST(TextMatch, SealedNaive) {
    auto schema = GenTestSchema();
    std::vector<std::string> raw_str = {"football, basketball, pingpang",
                                        "swimming, football"};

    int64_t N = 2;
    uint64_t seed = 19190504;
    auto raw_data = DataGen(schema, N, seed);
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    for (int64_t i = 0; i < N; i++) {
        str_col->at(i) = raw_str[i];
    }

    auto seg = CreateSealedWithFieldDataLoaded(schema, raw_data);
    seg->CreateTextIndex(FieldId(101));

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "football", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_TRUE(final[1]);
            auto expr1 = GetNotMatchExpr(schema, "football", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_FALSE(final[1]);
        }
    }

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "swimming", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_TRUE(final[1]);
            auto expr1 = GetNotMatchExpr(schema, "swimming", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_FALSE(final[1]);
        }
    }

    {
        auto expr =
            GetMatchExpr(schema, "basketball, swimming", OpType::TextMatch);
        BitsetType final;
        final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_TRUE(final[0]);
        ASSERT_TRUE(final[1]);
        auto expr1 =
            GetNotMatchExpr(schema, "basketball, swimming", OpType::TextMatch);
        final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_FALSE(final[1]);

        auto expr2 =
            GetMatchExpr(schema, "football, pingpang", OpType::PhraseMatch);
        final = ExecuteQueryExpr(expr2, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_FALSE(final[1]);
        auto expr3 =
            GetMatchExpr(schema, "football, pingpang", OpType::PhraseMatch, 1);
        final = ExecuteQueryExpr(expr3, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_TRUE(final[0]);
        ASSERT_FALSE(final[1]);
    }

    {
        // A typo (edit distance 1) matches the same rows as the exact term,
        // exercising the executor dispatch for fuzzy on a sealed segment.
        BitsetType final;
        auto expr = GetFuzzyMatchExpr(schema, "footbal", 1);
        final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_TRUE(final[0]);
        ASSERT_TRUE(final[1]);
        auto expr1 =
            GetNotMatchExpr(schema, "footbal", OpType::TextMatchFuzzy, 1);
        final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_FALSE(final[1]);
    }
}

TEST(TextMatch, SealedNaiveNullable) {
    auto schema = GenTestSchema({}, true);
    std::vector<std::string> raw_str = {
        "football, basketball, pingpang", "swimming, football", ""};
    std::vector<bool> raw_str_valid = {true, true, false};

    int64_t N = 3;
    uint64_t seed = 19190504;
    auto raw_data = DataGen(schema, N, seed);
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    for (int64_t i = 0; i < N; i++) {
        str_col->at(i) = raw_str[i];
    }
    auto str_col_valid = raw_data.raw_->mutable_fields_data()
                             ->at(1)
                             .mutable_scalars()
                             ->mutable_valid_data();
    for (int64_t i = 0; i < N; i++) {
        str_col_valid->at(i) = raw_str_valid[i];
    }

    auto seg = CreateSealedWithFieldDataLoaded(schema, raw_data);
    seg->CreateTextIndex(FieldId(101));
    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "football", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_TRUE(final[1]);
            ASSERT_FALSE(final[2]);
            auto expr1 = GetNotMatchExpr(schema, "football", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_FALSE(final[1]);
            ASSERT_FALSE(final[2]);
        }
    }

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "swimming", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_TRUE(final[1]);
            ASSERT_FALSE(final[2]);
            auto expr1 = GetNotMatchExpr(schema, "swimming", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_FALSE(final[1]);
            ASSERT_FALSE(final[2]);
        }
    }

    {
        auto expr =
            GetMatchExpr(schema, "basketball, swimming", OpType::TextMatch);
        BitsetType final;
        final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_TRUE(final[0]);
        ASSERT_TRUE(final[1]);
        ASSERT_FALSE(final[2]);
        auto expr1 =
            GetNotMatchExpr(schema, "basketball, swimming", OpType::TextMatch);
        final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_FALSE(final[1]);
        ASSERT_FALSE(final[2]);

        auto expr2 =
            GetMatchExpr(schema, "football, pingpang", OpType::PhraseMatch);
        final = ExecuteQueryExpr(expr2, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_FALSE(final[1]);
        ASSERT_FALSE(final[2]);
        auto expr3 =
            GetMatchExpr(schema, "football, pingpang", OpType::PhraseMatch, 1);
        final = ExecuteQueryExpr(expr3, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_TRUE(final[0]);
        ASSERT_FALSE(final[1]);
        ASSERT_FALSE(final[2]);
    }
}

TEST(TextMatch, GrowingJieBa) {
    auto schema = GenTestSchema({
        {"enable_match", "true"},
        {"enable_analyzer", "true"},
        {"analyzer_params", R"({"tokenizer": "jieba"})"},
    });
    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    std::vector<std::string> raw_str = {"青铜时代", "黄金时代"};

    int64_t N = 2;
    uint64_t seed = 19190504;
    auto raw_data = DataGen(schema, N, seed);
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    for (int64_t i = 0; i < N; i++) {
        str_col->at(i) = raw_str[i];
    }

    seg->PreInsert(N);
    seg->Insert(0,
                N,
                raw_data.row_ids_.data(),
                raw_data.timestamps_.data(),
                raw_data.raw_);

    std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "青铜", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_FALSE(final[1]);
            auto expr1 = GetNotMatchExpr(schema, "青铜", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_TRUE(final[1]);
        }
    }

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "黄金", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_TRUE(final[1]);
            auto expr1 = GetNotMatchExpr(schema, "黄金", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_FALSE(final[1]);
        }
    }

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "时代", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_TRUE(final[1]);
            auto expr1 = GetNotMatchExpr(schema, "时代", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_FALSE(final[1]);
        }
    }

    {
        BitsetType final;
        auto expr = GetMatchExpr(schema, "黄金时代", OpType::PhraseMatch);
        final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_TRUE(final[1]);
    }
}

TEST(TextMatch, GrowingJieBaNullable) {
    auto schema = GenTestSchema(
        {
            {"enable_match", "true"},
            {"enable_tokenizer", "true"},
            {"analyzer_params", R"({"tokenizer": "jieba"})"},
        },
        true);
    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    std::vector<std::string> raw_str = {"青铜时代", "黄金时代", ""};
    std::vector<bool> raw_str_valid = {true, true, false};

    int64_t N = 3;
    uint64_t seed = 19190504;
    auto raw_data = DataGen(schema, N, seed);
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    for (int64_t i = 0; i < N; i++) {
        str_col->at(i) = raw_str[i];
    }
    auto str_col_valid = raw_data.raw_->mutable_fields_data()
                             ->at(1)
                             .mutable_scalars()
                             ->mutable_valid_data();
    for (int64_t i = 0; i < N; i++) {
        str_col_valid->at(i) = raw_str_valid[i];
    }

    seg->PreInsert(N);
    seg->Insert(0,
                N,
                raw_data.row_ids_.data(),
                raw_data.timestamps_.data(),
                raw_data.raw_);

    std::this_thread::sleep_for(std::chrono::milliseconds(200) * 2);
    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "青铜", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_FALSE(final[1]);
            ASSERT_FALSE(final[2]);
            auto expr1 = GetNotMatchExpr(schema, "青铜", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_TRUE(final[1]);
            ASSERT_FALSE(final[2]);
        }
    }

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "黄金", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_TRUE(final[1]);
            ASSERT_FALSE(final[2]);
            auto expr1 = GetNotMatchExpr(schema, "黄金", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_FALSE(final[1]);
            ASSERT_FALSE(final[2]);
        }
    }

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "时代", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_TRUE(final[1]);
            ASSERT_FALSE(final[2]);
            auto expr1 = GetNotMatchExpr(schema, "时代", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_FALSE(final[1]);
            ASSERT_FALSE(final[2]);
        }
    }

    {
        BitsetType final;
        auto expr = GetMatchExpr(schema, "黄金时代", OpType::PhraseMatch);
        final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_TRUE(final[1]);
        ASSERT_FALSE(final[2]);
    }
}

TEST(TextMatch, SealedJieBa) {
    auto schema = GenTestSchema({
        {"enable_match", "true"},
        {"enable_analyzer", "true"},
        {"analyzer_params", R"({"tokenizer": "jieba"})"},
    });
    std::vector<std::string> raw_str = {"青铜时代", "黄金时代"};

    int64_t N = 2;
    uint64_t seed = 19190504;
    auto raw_data = DataGen(schema, N, seed);
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    for (int64_t i = 0; i < N; i++) {
        str_col->at(i) = raw_str[i];
    }

    auto seg = CreateSealedWithFieldDataLoaded(schema, raw_data);
    seg->CreateTextIndex(FieldId(101));

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "青铜", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_FALSE(final[1]);
            auto expr1 = GetNotMatchExpr(schema, "青铜", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_TRUE(final[1]);
        }
    }

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "黄金", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_TRUE(final[1]);
            auto expr1 = GetNotMatchExpr(schema, "黄金", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_FALSE(final[1]);
        }
    }

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "时代", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_TRUE(final[1]);
            auto expr1 = GetNotMatchExpr(schema, "时代", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_FALSE(final[1]);
        }
    }

    {
        BitsetType final;
        auto expr = GetMatchExpr(schema, "黄金时代", OpType::PhraseMatch);
        final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_TRUE(final[1]);
    }
}

TEST(TextMatch, SealedJieBaNullable) {
    auto schema = GenTestSchema(
        {
            {"enable_match", "true"},
            {"enable_tokenizer", "true"},
            {"analyzer_params", R"({"tokenizer": "jieba"})"},
        },
        true);
    std::vector<std::string> raw_str = {"青铜时代", "黄金时代", ""};
    std::vector<bool> raw_str_valid = {true, true, false};

    int64_t N = 3;
    uint64_t seed = 19190504;
    auto raw_data = DataGen(schema, N, seed);
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    for (int64_t i = 0; i < N; i++) {
        str_col->at(i) = raw_str[i];
    }
    auto str_col_valid = raw_data.raw_->mutable_fields_data()
                             ->at(1)
                             .mutable_scalars()
                             ->mutable_valid_data();
    for (int64_t i = 0; i < N; i++) {
        str_col_valid->at(i) = raw_str_valid[i];
    }

    auto seg = CreateSealedWithFieldDataLoaded(schema, raw_data);
    seg->CreateTextIndex(FieldId(101));

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "青铜", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_FALSE(final[1]);
            ASSERT_FALSE(final[2]);
            auto expr1 = GetNotMatchExpr(schema, "青铜", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_TRUE(final[1]);
            ASSERT_FALSE(final[2]);
        }
    }

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "黄金", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_TRUE(final[1]);
            ASSERT_FALSE(final[2]);
            auto expr1 = GetNotMatchExpr(schema, "黄金", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_FALSE(final[1]);
            ASSERT_FALSE(final[2]);
        }
    }

    {
        BitsetType final;
        for (auto op : {OpType::TextMatch, OpType::PhraseMatch}) {
            auto expr = GetMatchExpr(schema, "时代", op);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_TRUE(final[0]);
            ASSERT_TRUE(final[1]);
            ASSERT_FALSE(final[2]);
            auto expr1 = GetNotMatchExpr(schema, "时代", op);
            final = ExecuteQueryExpr(expr1, seg.get(), N, MAX_TIMESTAMP);
            ASSERT_EQ(final.size(), N);
            ASSERT_FALSE(final[0]);
            ASSERT_FALSE(final[1]);
            ASSERT_FALSE(final[2]);
        }
    }

    {
        BitsetType final;
        auto expr = GetMatchExpr(schema, "黄金时代", OpType::PhraseMatch);
        final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
        ASSERT_EQ(final.size(), N);
        ASSERT_FALSE(final[0]);
        ASSERT_TRUE(final[1]);
        ASSERT_FALSE(final[2]);
    }
}

// Test that growing segment loading flushed binlogs will build text match index.
TEST(TextMatch, GrowingLoadData) {
    milvus::exec::expression::FunctionFactory& factory =
        milvus::exec::expression::FunctionFactory::Instance();
    factory.Initialize();
    int64_t N = 7;
    auto schema = GenTestSchema({}, true);
    schema->AddField(
        FieldName("RowID"), FieldId(0), DataType::INT64, false, std::nullopt);
    schema->AddField(FieldName("Timestamp"),
                     FieldId(1),
                     DataType::INT64,
                     false,
                     std::nullopt);
    std::vector<std::string> raw_str = {"football, basketball, pingpang",
                                        "swimming, football",
                                        "golf",
                                        "",
                                        "baseball",
                                        "kungfu, football",
                                        ""};
    auto raw_data = DataGen(schema, N);
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    for (int64_t i = 0; i < N; i++) {
        str_col->at(i) = raw_str[i];
    }
    auto str_col_valid = raw_data.raw_->mutable_fields_data()
                             ->at(1)
                             .mutable_scalars()
                             ->mutable_valid_data();
    for (int64_t i = 0; i < N; i++) {
        str_col_valid->at(i) = true;
    }
    // so we cannot match the second row
    str_col_valid->at(1) = false;

    auto storage_config = get_default_local_storage_config();
    auto cm = storage::CreateChunkManager(storage_config);
    auto load_info = PrepareInsertBinlog(1, 2, 3, raw_data, cm);

    auto segment = CreateGrowingSegment(schema, empty_index_meta);
    auto status = LoadFieldData(segment.get(), &load_info);
    ASSERT_EQ(status.error_code, Success);
    ASSERT_EQ(segment->get_real_count(), N);
    ASSERT_NE(segment->get_field_avg_size(FieldId(101)), 0);

    // Check whether the text index has been built.
    auto expr = GetMatchExpr(schema, "football", OpType::TextMatch);
    BitsetType final;
    final = ExecuteQueryExpr(expr, segment.get(), N, MAX_TIMESTAMP);
    ASSERT_EQ(final.size(), N);
    ASSERT_TRUE(final[0]);
    ASSERT_FALSE(final[1]);
    ASSERT_FALSE(final[2]);
    ASSERT_FALSE(final[3]);
    ASSERT_FALSE(final[4]);
    ASSERT_TRUE(final[5]);
    ASSERT_FALSE(final[6]);
}

TEST(TextMatch, ConcurrentReadWriteWithNull) {
    auto schema = GenTestSchema({}, true);
    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    int64_t N = 1000;
    uint64_t seed = 19190504;
    auto raw_data = DataGen(schema, N, seed);
    auto str_col_valid = raw_data.raw_->mutable_fields_data()
                             ->at(1)
                             .mutable_scalars()
                             ->mutable_valid_data();
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    for (int64_t i = 0; i < N - 1; i++) {
        str_col->at(i) = "";
    }
    str_col->at(N - 1) = "football";
    for (int64_t i = 0; i < N - 1; i++) {
        str_col_valid->at(i) = false;
    }
    str_col_valid->at(N - 1) = true;

    std::thread writer([&seg, &raw_data, N]() {
        seg->PreInsert(N);
        seg->Insert(0,
                    N,
                    raw_data.row_ids_.data(),
                    raw_data.timestamps_.data(),
                    raw_data.raw_);
    });

    std::thread reader([&seg, N]() {
        auto start = std::chrono::high_resolution_clock::now();
        ;
        const std::chrono::seconds timeout_duration{2};
        while (true) {
            if (std::chrono::high_resolution_clock::now() - start >
                timeout_duration) {
                ASSERT_TRUE(false)
                    << "Failed to get valid results within timeout";
                break;
            }
            BitsetType final;
            auto expr =
                GetMatchExpr(GenTestSchema(), "football", OpType::TextMatch);
            final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
            if (final.size() != N || !final[N - 1]) {
                continue;
            }
            for (int64_t i = 0; i < N - 1; i++) {
                ASSERT_FALSE(final[i]);
            }
            ASSERT_TRUE(final[N - 1]);
            break;
        }
    });

    writer.join();
    reader.join();
}

TEST(TextMatch, ExprResCacheGrowingTextBypassesReadAndWrite) {
    using milvus::exec::ExprResCacheManager;
    auto& mgr = ExprResCacheManager::Instance();
    auto reset_cache = folly::makeGuard([&]() {
        mgr.Clear();
        EXPECT_TRUE(mgr.SetConfig(milvus::exec::CacheConfig{}));
        ExprResCacheManager::SetEnabled(false);
    });
    milvus::exec::CacheConfig config;
    config.mode = milvus::exec::CacheMode::Memory;
    config.admission_threshold = 1;
    config.mem_min_eval_duration_us = 0;
    ASSERT_TRUE(mgr.SetConfig(config));
    mgr.Clear();
    ExprResCacheManager::SetEnabled(true);

    auto schema = GenTestSchema();
    constexpr int64_t N = 2;
    auto raw_data = DataGen(schema, N);
    auto* strings = raw_data.raw_->mutable_fields_data()
                        ->at(1)
                        .mutable_scalars()
                        ->mutable_string_data();
    strings->set_data(0, "football basketball");
    strings->set_data(1, "swimming football");
    auto seg = CreateGrowingSegment(schema, empty_index_meta);
    auto offset = seg->PreInsert(N);
    seg->Insert(offset,
                N,
                raw_data.row_ids_.data(),
                raw_data.timestamps_.data(),
                raw_data.raw_);
    auto index = seg->GetTextIndex(nullptr, FieldId(101));
    index.get()->Commit();
    index.get()->Reload();
    ASSERT_EQ(seg->get_row_count(), N);
    ASSERT_EQ(index.get()->MatchQuery("football", 1).count(), N);

    for (auto op :
         {OpType::TextMatch, OpType::PhraseMatch, OpType::TextMatchFuzzy}) {
        SCOPED_TRACE(proto::plan::OpType_Name(op));
        auto expr = GetMatchExpr(schema, "football", op);
        auto result = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
        EXPECT_EQ(result.count(), N);
        EXPECT_EQ(mgr.GetEntryCount(), 0);
        mgr.Clear();

        // Entries without a sealed snapshot token must be rejected.
        ExprResCacheManager::Key key{seg->get_segment_id(),
                                     expr->filter()->CacheSignature()};
        ExprResCacheManager::Value stale;
        stale.result = std::make_shared<TargetBitmap>(N);
        stale.valid_result = std::make_shared<TargetBitmap>(N, true);
        stale.active_count = N;
        mgr.Put(key, stale);
        ASSERT_EQ(mgr.GetEntryCount(), 0);
        result = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
        EXPECT_EQ(result.count(), N);
        EXPECT_FALSE(mgr.Get(key, stale));
        mgr.Clear();
    }
}

TEST(TextMatch, ExprResCacheSealed) {
    using milvus::exec::ExprResCacheManager;
    auto& mgr = ExprResCacheManager::Instance();
    ExprResCacheManager::SetEnabled(true);
    mgr.Clear();
    mgr.SetCapacityBytes(1ULL << 20);

    auto schema = GenTestSchema();
    std::vector<std::string> raw_str = {"football, basketball, pingpang",
                                        "swimming, football"};

    int64_t N = 2;
    uint64_t seed = 19190504;
    auto raw_data = DataGen(schema, N, seed);
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    for (int64_t i = 0; i < N; i++) {
        str_col->at(i) = raw_str[i];
    }

    auto seg = CreateSealedWithFieldDataLoaded(schema, raw_data);
    seg->CreateTextIndex(FieldId(101));

    ASSERT_EQ(mgr.GetEntryCount(), 0);

    BitsetType final;
    auto expr = GetMatchExpr(schema, "football", OpType::TextMatch);
    final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
    ASSERT_EQ(final.size(), N);
    ASSERT_TRUE(final[0]);
    ASSERT_TRUE(final[1]);

    // Expect one cache entry inserted
    ASSERT_EQ(mgr.GetEntryCount(), 1);

    // Run again; should hit cache and not increase entries
    final = ExecuteQueryExpr(expr, seg.get(), N, MAX_TIMESTAMP);
    ASSERT_EQ(final.size(), N);
    ASSERT_TRUE(final[0]);
    ASSERT_TRUE(final[1]);
    ASSERT_EQ(mgr.GetEntryCount(), 1);

    // Cleanup
    mgr.Clear();
    ExprResCacheManager::SetEnabled(false);
}

TEST(TextMatch, ExprResCacheFilterBitsDoesNotDuplicateTextMatchEntry) {
    using milvus::exec::ExprResCacheManager;
    auto& mgr = ExprResCacheManager::Instance();
    ExprResCacheManager::SetEnabled(true);
    mgr.Clear();
    mgr.SetCapacityBytes(1ULL << 20);

    auto schema = GenTestSchema();
    std::vector<std::string> raw_str = {"football, basketball, pingpang",
                                        "swimming, football"};

    int64_t N = 2;
    uint64_t seed = 19190504;
    auto raw_data = DataGen(schema, N, seed);
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    for (int64_t i = 0; i < N; i++) {
        str_col->at(i) = raw_str[i];
    }

    auto seg = CreateSealedWithFieldDataLoaded(schema, raw_data);
    seg->CreateTextIndex(FieldId(101));

    auto expr = GetMatchExpr(schema, "football", OpType::TextMatch);
    auto plan_fragment = plan::PlanFragment(expr);
    auto query_context = std::make_shared<milvus::exec::QueryContext>(
        DEAFULT_QUERY_ID, seg.get(), N, MAX_TIMESTAMP);
    query_context->set_read_snapshot(
        query_context->get_segment()->CaptureReadSnapshot());
    query_context->set_enable_expr_cache(true);
    query_context->set_enable_sub_expr_cache_write(false);

    auto row = ExecPlanNodeVisitor::ExecuteTask(plan_fragment, query_context);
    ASSERT_NE(row, nullptr);
    ASSERT_EQ(mgr.GetEntryCount(), 1);

    ExprResCacheManager::Key filter_key{
        seg->get_segment_id(),
        expr->filter()->CacheSignature().Derive(3),
        seg->CaptureReadSnapshot()->GetExprCacheGeneration()};
    ExprResCacheManager::Value filter_value;
    filter_value.active_count = N;
    ASSERT_TRUE(mgr.Get(filter_key, filter_value));

    ExprResCacheManager::Key text_match_key{
        seg->get_segment_id(),
        expr->filter()->CacheSignature(),
        seg->CaptureReadSnapshot()->GetExprCacheGeneration()};
    ExprResCacheManager::Value text_match_value;
    text_match_value.active_count = N;
    ASSERT_FALSE(mgr.Get(text_match_key, text_match_value));

    mgr.Clear();
    ExprResCacheManager::SetEnabled(false);
}

namespace {

BitsetType
ExecuteFilterBitsWithFullCache(
    const std::shared_ptr<plan::FilterBitsNode>& filter_plan,
    const segcore::SegmentInternalInterface* segment,
    int64_t active_count,
    Timestamp timestamp,
    int64_t entity_ttl_physical_time_us) {
    auto plan_fragment = plan::PlanFragment(filter_plan);
    auto query_context = std::make_shared<milvus::exec::QueryContext>(
        DEAFULT_QUERY_ID,
        segment,
        active_count,
        timestamp,
        0,
        0,
        milvus::query::PlanOptions(),
        std::make_shared<milvus::exec::QueryConfig>(),
        nullptr,
        std::unordered_map<std::string,
                           std::shared_ptr<milvus::exec::BaseConfig>>(),
        entity_ttl_physical_time_us);
    query_context->set_read_snapshot(
        query_context->get_segment()->CaptureReadSnapshot());
    query_context->set_enable_expr_cache(true);
    query_context->set_enable_sub_expr_cache_write(false);

    auto row = ExecPlanNodeVisitor::ExecuteTask(plan_fragment, query_context);
    AssertInfo(row != nullptr,
               "ExecuteTask returned null row vector for query expression");
    auto col_vec = std::dynamic_pointer_cast<ColumnVector>(row->childrens()[0]);
    AssertInfo(col_vec != nullptr, "failed to cast to ColumnVector");
    BitsetTypeView view(col_vec->GetRawData(), col_vec->size());
    BitsetType query_view(view);
    query_view.flip();
    return query_view;
}

}  // namespace

TEST(TextMatch, ExprResCacheFilterBitsUsesCurrentFilterNodeKey) {
    using milvus::exec::ExprResCacheManager;
    auto& mgr = ExprResCacheManager::Instance();
    ExprResCacheManager::SetEnabled(true);
    mgr.Clear();
    mgr.SetCapacityBytes(1ULL << 20);

    auto schema = GenTestSchema();
    std::vector<std::string> raw_str = {"football, basketball, pingpang",
                                        "swimming, football"};

    int64_t N = 2;
    uint64_t seed = 19190504;
    auto raw_data = DataGen(schema, N, seed);
    auto str_col = raw_data.raw_->mutable_fields_data()
                       ->at(1)
                       .mutable_scalars()
                       ->mutable_string_data()
                       ->mutable_data();
    for (int64_t i = 0; i < N; i++) {
        str_col->at(i) = raw_str[i];
    }

    auto seg = CreateSealedWithFieldDataLoaded(schema, raw_data);
    seg->CreateTextIndex(FieldId(101));

    auto football = GetMatchExpr(schema, "football", OpType::TextMatch);
    auto swimming = GetMatchExpr(schema, "swimming", OpType::TextMatch);

    auto football_result = ExecuteFilterBitsWithFullCache(
        football, seg.get(), N, MAX_TIMESTAMP, 0);
    ASSERT_TRUE(football_result[0]);
    ASSERT_TRUE(football_result[1]);

    auto swimming_result = ExecuteFilterBitsWithFullCache(
        swimming, seg.get(), N, MAX_TIMESTAMP, 0);
    ASSERT_FALSE(swimming_result[0]);
    ASSERT_TRUE(swimming_result[1]);

    mgr.Clear();
    ExprResCacheManager::SetEnabled(false);
}

TEST(TextMatch, ExprResCacheFilterBitsIncludesEntityTTLPhysicalTime) {
    using milvus::exec::ExprResCacheManager;
    auto& mgr = ExprResCacheManager::Instance();
    ExprResCacheManager::SetEnabled(true);
    mgr.Clear();
    mgr.SetCapacityBytes(1ULL << 20);

    auto schema = std::make_shared<Schema>();
    auto pk_fid = schema->AddDebugField("pk", DataType::INT64);
    auto ttl_fid = schema->AddDebugField("ttl_field", DataType::TIMESTAMPTZ);
    schema->set_primary_field_id(pk_fid);
    schema->set_ttl_field_id(ttl_fid);

    int64_t N = 2;
    auto raw_data = DataGen(schema, N, 19190504);
    for (auto& field_data : *raw_data.raw_->mutable_fields_data()) {
        if (field_data.field_id() == ttl_fid.get()) {
            auto* data =
                field_data.mutable_scalars()->mutable_timestamptz_data();
            data->set_data(0, 150);
            data->set_data(1, 250);
        }
    }

    auto seg = CreateSealedWithFieldDataLoaded(schema, raw_data);

    auto always_true_expr = std::make_shared<expr::AlwaysTrueExpr>();
    auto plan = std::make_shared<plan::FilterBitsNode>(DEFAULT_PLANNODE_ID,
                                                       always_true_expr);

    auto before_expire =
        ExecuteFilterBitsWithFullCache(plan, seg.get(), N, MAX_TIMESTAMP, 100);
    ASSERT_TRUE(before_expire[0]);
    ASSERT_TRUE(before_expire[1]);

    auto after_expire =
        ExecuteFilterBitsWithFullCache(plan, seg.get(), N, MAX_TIMESTAMP, 200);
    ASSERT_FALSE(after_expire[0]);
    ASSERT_TRUE(after_expire[1]);

    mgr.Clear();
    ExprResCacheManager::SetEnabled(false);
}
