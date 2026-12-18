// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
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

#include "common/ArrayValue.h"

#include <arrow/api.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <initializer_list>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "common/StructElementOffsets.h"
#include "common/ChunkWriter.h"
#include "common/ColumnarArrayChunkBuilder.h"
#include "common/Consts.h"
#include "common/FieldData.h"
#include "common/FieldMeta.h"
#include "common/IndexMeta.h"
#include "common/Schema.h"
#include "common/Utils.h"
#include "folly/CancellationToken.h"
#include "google/protobuf/util/message_differencer.h"
#include "gtest/gtest.h"
#include "milvus-storage/common/arrow_util.h"
#include "milvus-storage/common/config.h"
#include "mmap/ChunkedColumn.h"
#include "mmap/ChunkedColumnGroup.h"
#include "plan/PlanNode.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/InsertRecord.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/segment_c.h"
#include "segcore/Utils.h"
#include "segcore/storagev2translator/GroupCTMeta.h"
#include "storage/MmapManager.h"
#include "storage/Util.h"
#include "test_utils/cachinglayer_test_utils.h"
#include "test_utils/ManifestTestUtil.h"

namespace milvus {
namespace {

proto::schema::TypeSchema
LeafArrayType(proto::schema::DataType leaf_type, bool nullable = false) {
    proto::schema::TypeSchema type;
    type.set_nullable(nullable);
    type.mutable_array_element()->set_leaf_type(leaf_type);
    return type;
}

proto::schema::TypeSchema
NestedArrayType(proto::schema::TypeSchema child, bool nullable = false) {
    proto::schema::TypeSchema type;
    type.set_nullable(nullable);
    *type.mutable_array_element() = std::move(child);
    return type;
}

FieldMeta
NestedArrayFieldMeta(FieldId field_id,
                     const proto::schema::TypeSchema& type,
                     bool nullable = true) {
    auto field_type = type;
    field_type.set_nullable(nullable);
    const bool element_nullable = field_type.array_element().nullable();
    return FieldMeta(FieldName("nested_array"),
                     field_id,
                     DataType::ARRAY,
                     DataType::ARRAY,
                     nullable,
                     element_nullable,
                     std::nullopt,
                     std::string{},
                     LOCAL_FORMAT_RAW,
                     std::make_optional(std::move(field_type)));
}

ScalarFieldProto
BoolArrayRow(std::initializer_list<bool> values) {
    ScalarFieldProto row;
    auto* data = row.mutable_bool_data();
    for (auto value : values) {
        data->add_data(value);
    }
    return row;
}

ScalarFieldProto
IntArrayRow(std::initializer_list<int32_t> values) {
    ScalarFieldProto row;
    auto* data = row.mutable_int_data();
    for (auto value : values) {
        data->add_data(value);
    }
    return row;
}

ScalarFieldProto
LongArrayRow(std::initializer_list<int64_t> values) {
    ScalarFieldProto row;
    auto* data = row.mutable_long_data();
    for (auto value : values) {
        data->add_data(value);
    }
    return row;
}

ScalarFieldProto
FloatArrayRow(std::initializer_list<float> values) {
    ScalarFieldProto row;
    auto* data = row.mutable_float_data();
    for (auto value : values) {
        data->add_data(value);
    }
    return row;
}

ScalarFieldProto
DoubleArrayRow(std::initializer_list<double> values) {
    ScalarFieldProto row;
    auto* data = row.mutable_double_data();
    for (auto value : values) {
        data->add_data(value);
    }
    return row;
}

ScalarFieldProto
StringArrayRow(std::initializer_list<std::string> values) {
    ScalarFieldProto row;
    auto* data = row.mutable_string_data();
    for (const auto& value : values) {
        data->add_data(value);
    }
    return row;
}

ScalarFieldProto
NestedArrayRow(proto::schema::DataType element_type,
               std::vector<ScalarFieldProto> rows) {
    ScalarFieldProto row;
    auto* data = row.mutable_array_data();
    data->set_element_type(element_type);
    for (auto& child : rows) {
        *data->add_data() = std::move(child);
    }
    return row;
}

void
AssertProtoEqual(const ScalarFieldProto& expected,
                 const ScalarFieldProto& actual) {
    ASSERT_TRUE(
        google::protobuf::util::MessageDifferencer::Equals(expected, actual));
}

void
AssertOffsets(std::span<const ArrayOffset> actual,
              std::initializer_list<ArrayOffset> expected) {
    ASSERT_EQ(actual.size(), expected.size());
    ASSERT_TRUE(std::equal(actual.begin(), actual.end(), expected.begin()));
}

bool
PointerInChunk(const ColumnarArrayChunk& root, const void* pointer) {
    const auto begin = reinterpret_cast<uintptr_t>(root.Data());
    const auto end = begin + root.Size();
    const auto value = reinterpret_cast<uintptr_t>(pointer);
    return value >= begin && value < end;
}

bool
PointerInArrayValue(const ArrayValue& array, const void* pointer) {
    const auto begin = reinterpret_cast<uintptr_t>(array.data());
    const auto end = begin + array.byte_size();
    const auto value = reinterpret_cast<uintptr_t>(pointer);
    return value >= begin && value < end;
}

class ScopedDirectoryCleanup {
 public:
    explicit ScopedDirectoryCleanup(std::string path) : path_(std::move(path)) {
        std::filesystem::remove_all(path_);
    }

    ~ScopedDirectoryCleanup() {
        std::filesystem::remove_all(path_);
    }

 private:
    std::string path_;
};

SchemaPtr
StorageV3NestedArraySchema(bool enable_mmap) {
    proto::schema::CollectionSchema schema_proto;
    schema_proto.set_name("storage_v3_nested_array");

    auto add_int64_field =
        [&](int64_t field_id, const std::string& name, bool primary = false) {
            auto* field = schema_proto.add_fields();
            field->set_fieldid(field_id);
            field->set_name(name);
            field->set_data_type(proto::schema::DataType::Int64);
            field->set_is_primary_key(primary);
        };
    add_int64_field(RowFieldID.get(), "RowID");
    add_int64_field(TimestampFieldID.get(), "Timestamp");
    add_int64_field(100, "pk", true);

    auto* nested = schema_proto.add_fields();
    nested->set_fieldid(101);
    nested->set_name("nested_array");
    nested->set_data_type(proto::schema::DataType::Array);
    nested->set_element_type(proto::schema::DataType::Array);
    nested->set_nullable(false);
    nested->set_element_nullable(true);
    auto type =
        NestedArrayType(LeafArrayType(proto::schema::DataType::VarChar, true));
    *nested->mutable_type_schema() = type;

    auto* mmap = nested->add_type_params();
    mmap->set_key(MMAP_ENABLED_KEY);
    mmap->set_value(enable_mmap ? "true" : "false");
    auto* warmup = nested->add_type_params();
    warmup->set_key(WARMUP_KEY);
    warmup->set_value("disable");

    return Schema::ParseFrom(schema_proto);
}

std::vector<ScalarFieldProto>
StorageV3NestedArrayRows() {
    // Give the Parquet writer enough data to flush a row group before it
    // reaches the end of this batch.
    std::string large_value(
        2 * milvus_storage::DEFAULT_MAX_ROW_GROUP_SIZE + 64 * 1024, 'x');
    std::vector<ScalarFieldProto> rows = {
        NestedArrayRow(proto::schema::DataType::VarChar,
                       {StringArrayRow({large_value, "bb"}),
                        StringArrayRow({}),
                        StringArrayRow({})}),
        NestedArrayRow(proto::schema::DataType::VarChar, {}),
        NestedArrayRow(proto::schema::DataType::VarChar,
                       {StringArrayRow({"c"})}),
        NestedArrayRow(proto::schema::DataType::VarChar,
                       {StringArrayRow({}), StringArrayRow({"d", "ee"})}),
    };
    for (const auto& valid : {true, false, true}) {
        rows[0].add_valid_data(valid);
    }
    rows[2].add_valid_data(true);
    rows[3].add_valid_data(true);
    rows[3].add_valid_data(true);
    return rows;
}

void
AssertStorageV3NestedArrayResult(const proto::segcore::RetrieveResults& result,
                                 const std::vector<ScalarFieldProto>& rows,
                                 const std::vector<int64_t>& offsets) {
    ASSERT_EQ(result.fields_data_size(), 1);
    const auto& field = result.fields_data(0);
    ASSERT_EQ(field.field_id(), 101);
    ASSERT_EQ(field.type(), proto::schema::DataType::Array);
    ASSERT_EQ(field.valid_data_size(), 0);

    const auto& arrays = field.scalars().array_data();
    ASSERT_EQ(arrays.element_type(), proto::schema::DataType::Array);
    ASSERT_EQ(arrays.data_size(), offsets.size());
    for (size_t i = 0; i < offsets.size(); ++i) {
        AssertProtoEqual(rows[offsets[i]], arrays.data(i));
    }
}

void
RunStorageV3SealedRetrieve(bool enable_mmap,
                           bool use_take,
                           bool lazy_manifest = false,
                           bool growing = false) {
    const auto unique =
        std::chrono::steady_clock::now().time_since_epoch().count();
    const auto segment_path =
        (std::filesystem::temp_directory_path() /
         ("milvus_nested_array_v3_" + std::to_string(unique) + "_" +
          (enable_mmap ? "mmap" : "memory") + "_" +
          (use_take ? "take" : "chunk")))
            .string();
    ScopedDirectoryCleanup cleanup(segment_path);

    auto schema = StorageV3NestedArraySchema(enable_mmap);
    const auto nested_field = FieldId(101);
    auto rows = StorageV3NestedArrayRows();
    const auto row_count = static_cast<int64_t>(rows.size());

    auto& segcore_config = segcore::SegcoreConfig::default_config();
    const auto original_lazy_manifest =
        segcore_config.get_lazy_column_group_enabled();
    Defer restore_lazy_column_group([&]() {
        segcore_config.set_lazy_column_group_enabled(original_lazy_manifest);
    });
    segcore_config.set_lazy_column_group_enabled(lazy_manifest);
    const auto original_chunk_rows = segcore_config.get_chunk_rows();
    DeferLambda([&]() { segcore_config.set_chunk_rows(original_chunk_rows); });
    segcore_config.set_chunk_rows(2);

    const auto original_cell_target_size =
        segcore::storagev2translator::GetCellTargetSizeBytes();
    Defer restore_cell_target_size([&]() {
        segcore::storagev2translator::SetCellTargetSizeBytes(
            original_cell_target_size);
    });
    // The default 4 MiB target may merge the row groups back into one cell.
    segcore::storagev2translator::SetCellTargetSizeBytes(1);

    std::vector<int64_t> row_ids(row_count);
    std::vector<int64_t> timestamps(row_count);
    std::vector<int64_t> pks(row_count);
    for (int64_t i = 0; i < row_count; ++i) {
        row_ids[i] = 1000 + i;
        timestamps[i] = 2000 + i;
        pks[i] = 3000 + i;
    }

    auto build_int64 = [](const std::vector<int64_t>& values) {
        arrow::Int64Builder builder;
        AssertInfo(builder.AppendValues(values).ok(),
                   "failed to append storage V3 int64 values");
        std::shared_ptr<arrow::Array> output;
        AssertInfo(builder.Finish(&output).ok(),
                   "failed to finish storage V3 int64 values");
        return output;
    };
    auto strings = std::make_shared<arrow::StringBuilder>();
    auto inner = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(),
        strings,
        arrow::list(arrow::field("item", arrow::utf8(), false)));
    arrow::ListBuilder outer(arrow::default_memory_pool(),
                             inner,
                             GetArrowDataType((*schema)[nested_field]));
    for (const auto& row : rows) {
        ASSERT_TRUE(outer.Append().ok());
        for (int i = 0; i < row.array_data().data_size(); ++i) {
            if (!row.valid_data(i)) {
                ASSERT_TRUE(inner->AppendNull().ok());
                continue;
            }
            ASSERT_TRUE(inner->Append().ok());
            for (const auto& value :
                 row.array_data().data(i).string_data().data()) {
                ASSERT_TRUE(strings->Append(value).ok());
            }
        }
    }
    std::shared_ptr<arrow::Array> nested_array;
    ASSERT_TRUE(outer.Finish(&nested_array).ok());
    auto loon_schema = schema->ConvertToLoonArrowSchema();
    std::unordered_map<FieldId, std::shared_ptr<arrow::Array>> columns = {
        {RowFieldID, build_int64(row_ids)},
        {TimestampFieldID, build_int64(timestamps)},
        {FieldId(100), build_int64(pks)},
        {nested_field, nested_array},
    };
    arrow::ArrayVector ordered_columns;
    for (const auto& id : schema->get_field_ids()) {
        ordered_columns.push_back(columns.at(id));
    }
    auto batch =
        arrow::RecordBatch::Make(loon_schema, row_count, ordered_columns);
    std::string column_group_pattern;
    for (const auto field_id : schema->get_field_ids()) {
        if (field_id == nested_field) {
            continue;
        }
        if (!column_group_pattern.empty()) {
            column_group_pattern += "|";
        }
        column_group_pattern += std::to_string(field_id.get());
    }
    // System fields and PK load eagerly. Keep the nested column in its own
    // group so the lazy-manifest branch can exercise deferred materialization.
    column_group_pattern += "," + std::to_string(nested_field.get());
    const auto committed_version = test::WriteRecordBatchesToV3(
        schema, segment_path, {batch}, column_group_pattern);
    ASSERT_GT(committed_version, 0);

    const auto manifest_path =
        "{\"base_path\":\"" + segment_path +
        "\",\"ver\":" + std::to_string(committed_version) + "}";
    proto::segcore::SegmentLoadInfo load_info;
    load_info.set_collectionid(1);
    load_info.set_partitionid(2);
    load_info.set_segmentid(3);
    load_info.set_storageversion(STORAGE_V3);
    load_info.set_num_of_rows(row_count);
    load_info.set_manifest_path(manifest_path);
    load_info.set_insert_channel("nested-array-v3-test");

    if (growing) {
        const auto uncompressed_bytes =
            milvus_storage::GetArrowArrayMemorySize(nested_array);
        (*load_info.mutable_field_uncompressed_sizes())[nested_field.get()] =
            uncompressed_bytes;
        auto segment = segcore::CreateGrowingSegment(
            schema, empty_index_meta, load_info.segmentid());
        segment->SetLoadInfo(load_info);
        milvus::tracer::TraceContext trace_ctx;
        ASSERT_NO_THROW(segment->Load(trace_ctx, nullptr));
        const int64_t field = nested_field.get();
        CFieldLogicalSize size{};
        int64_t read_count = 0;
        ASSERT_EQ(GetGrowingFieldLogicalSizes(
                      segment.get(), nullptr, &field, 1, &size, &read_count)
                      .error_code,
                  Success);
        ASSERT_EQ(read_count, 1);
        EXPECT_EQ(size.payload_bytes, uncompressed_bytes);
        EXPECT_EQ(size.validity_bits, 0);

        const auto arrow_projection = ArrowListToScalarFieldProto(
            *std::static_pointer_cast<arrow::ListArray>(nested_array),
            (*schema)[nested_field].get_array_type_schema());
        const std::vector<int64_t> offsets = {3, 0, 1, 2, 0};
        auto result = segment->bulk_subscript(
            nullptr, nested_field, offsets.data(), offsets.size());
        ASSERT_NE(result, nullptr);
        const auto& actual = result->scalars().array_data();
        ASSERT_EQ(actual.data_size(), offsets.size());
        for (size_t i = 0; i < offsets.size(); ++i) {
            AssertProtoEqual(rows[offsets[i]], actual.data(i));
            AssertProtoEqual(arrow_projection[offsets[i]], actual.data(i));
        }
        return;
    }

    auto sealed = segcore::CreateSealedSegment(schema, empty_index_meta, 3);
    ASSERT_NE(sealed, nullptr);
    sealed->SetLoadInfo(load_info);
    milvus::tracer::TraceContext trace_ctx;
    ASSERT_NO_THROW(sealed->Load(trace_ctx, nullptr));

    auto* chunked =
        dynamic_cast<segcore::ChunkedSegmentSealedImpl*>(sealed.get());
    ASSERT_NE(chunked, nullptr);
    if (lazy_manifest) {
        auto column =
            chunked->TestGetPublishedStateSnapshot()->runtime->fields.at(
                nested_field);
        ASSERT_NE(column, nullptr);
        auto proxy = std::dynamic_pointer_cast<ProxyChunkColumn>(column);
        ASSERT_NE(proxy, nullptr);
        ASSERT_TRUE(proxy->IsLazy());
        ASSERT_FALSE(proxy->IsMaterialized());
        if (enable_mmap) {
            EXPECT_EQ(static_cast<segcore::SegmentInterface*>(sealed.get())
                          ->get_field_avg_size(nested_field),
                      0);
            EXPECT_FALSE(proxy->IsMaterialized());
        }
        const std::vector<int64_t> lazy_offsets = {3, 0, 1, 2, 0};
        EXPECT_FALSE(
            column->CellsLoaded(lazy_offsets.data(), lazy_offsets.size()));

        // The first call must materialize through Take itself,
        // without a layout/size getter preparing the column beforehand.
        milvus::OpContext op_ctx;
        for (int attempt = 0; attempt < 2; ++attempt) {
            SCOPED_TRACE(attempt);
            std::vector<ScalarFieldProto> actual(lazy_offsets.size());
            auto take = column->Take(
                &op_ctx,
                {OffsetView::From(lazy_offsets.data(), lazy_offsets.size()),
                 TargetType::ArrayValueView,
                 nullptr,
                 TakePinPolicy::Batch});
            ASSERT_NE(take, nullptr);
            ASSERT_EQ(take->Size(), lazy_offsets.size());
            const auto items = take->Access<ArrayValueView>();
            for (size_t i = 0; i < lazy_offsets.size(); ++i) {
                const auto item = items[i];
                if (item.is_valid) {
                    actual[i] = item.value->output_data();
                }
            }
            for (size_t i = 0; i < lazy_offsets.size(); ++i) {
                AssertProtoEqual(rows[lazy_offsets[i]], actual[i]);
            }
            EXPECT_TRUE(
                column->CellsLoaded(lazy_offsets.data(), lazy_offsets.size()));
        }
        if (enable_mmap) {
            EXPECT_EQ(static_cast<segcore::SegmentInterface*>(sealed.get())
                          ->get_field_avg_size(nested_field),
                      0);
        }
    }
    ASSERT_GT(sealed->num_chunk(nested_field), 1);
    chunked->SetUseTakeForOutputForTesting(use_take);

    query::RetrievePlan plan(schema);
    plan.field_ids_ = {nested_field};
    std::vector<int64_t> offsets = {3, 0, 1, 2, 0};
    if (use_take) {
        auto result = std::make_unique<proto::segcore::RetrieveResults>();
        ASSERT_TRUE(chunked->TryTakeForRetrieve(
            &plan, result, offsets.data(), offsets.size(), false, false));
        AssertStorageV3NestedArrayResult(*result, rows, offsets);
        return;
    }

    auto result = chunked->Retrieve(nullptr,
                                    &plan,
                                    offsets.data(),
                                    offsets.size(),
                                    folly::CancellationToken());
    AssertStorageV3NestedArrayResult(*result, rows, offsets);
}

TEST(ArrayValue, ScalarLeavesRoundTrip) {
    {
        auto row = BoolArrayRow({true, false, true});
        auto array = ArrayValue::FromProto(
            row, LeafArrayType(proto::schema::DataType::Bool));
        ASSERT_TRUE(array.View().get_data_unchecked<bool>(0));
        ASSERT_FALSE(array.View().get_data_unchecked<bool>(1));
        AssertProtoEqual(row, array.output_data());
    }
    {
        auto row = IntArrayRow({-3, 7});
        auto array = ArrayValue::FromProto(
            row, LeafArrayType(proto::schema::DataType::Int16));
        ASSERT_EQ(array.size(), 2);
        ASSERT_EQ(array.child().RowNums(), 2);
        ASSERT_EQ(array.child().Data(), array.data());
        ASSERT_EQ(array.byte_size(), 2 * sizeof(int16_t) + MMAP_ARRAY_PADDING);
        ASSERT_EQ(array.View().get_data_unchecked<int16_t>(0), -3);
        ASSERT_EQ(array.View().get_data_unchecked<int16_t>(1), 7);
        ASSERT_EQ(array.View().get_data_unchecked<int64_t>(0), -3);
        ASSERT_EQ(array.View().get_data_unchecked<int64_t>(1), 7);
        AssertProtoEqual(row, array.output_data());
    }
    {
        auto row = LongArrayRow({-9, 11});
        auto array = ArrayValue::FromProto(
            row, LeafArrayType(proto::schema::DataType::Int64));
        ASSERT_EQ(array.View().get_data_unchecked<int64_t>(1), 11);
        AssertProtoEqual(row, array.output_data());
    }
    {
        auto row = FloatArrayRow({1.5F, -2.0F});
        auto array = ArrayValue::FromProto(
            row, LeafArrayType(proto::schema::DataType::Float));
        ASSERT_FLOAT_EQ(array.View().get_data_unchecked<float>(0), 1.5F);
        AssertProtoEqual(row, array.output_data());
    }
    {
        auto row = DoubleArrayRow({1.25, -4.5});
        auto array = ArrayValue::FromProto(
            row, LeafArrayType(proto::schema::DataType::Double));
        ASSERT_DOUBLE_EQ(array.View().get_data_unchecked<double>(1), -4.5);
        AssertProtoEqual(row, array.output_data());
    }
    {
        auto row = StringArrayRow({"a", "bb", "c"});
        auto array = ArrayValue::FromProto(
            row, LeafArrayType(proto::schema::DataType::VarChar));
        ASSERT_NE(dynamic_cast<const StringChunk*>(&array.child()), nullptr);
        ASSERT_EQ(array.View().get_data_unchecked<std::string_view>(1), "bb");
        AssertProtoEqual(row, array.output_data());
    }
}

TEST(ArrayValue, NativeInt16RawSizeUsesTwoByteElements) {
    FieldMeta field(FieldName("struct_array[values]"),
                    FieldId(100),
                    DataType::ARRAY,
                    DataType::INT16,
                    false,
                    true,
                    std::nullopt);
    proto::schema::FieldData data;
    data.set_type(proto::schema::DataType::Array);
    data.mutable_scalars()->mutable_array_data()->set_element_type(
        proto::schema::DataType::Int16);
    *data.mutable_scalars()->mutable_array_data()->add_data() =
        IntArrayRow({1, 0, 3});
    EXPECT_EQ(segcore::GetRawDataSizeOfDataArray(&data, field, 1),
              3 * sizeof(int16_t));
}

TEST(ArrayValue, NestedArrayRawDataSizeIncludesLeafAndOffsets) {
    auto type = NestedArrayType(LeafArrayType(proto::schema::DataType::Int32));
    auto field_meta = NestedArrayFieldMeta(FieldId(100), type);

    ScalarFieldProto leaf;
    for (int i = 0; i < 100; ++i) {
        leaf.mutable_int_data()->add_data(0);
    }
    auto row =
        NestedArrayRow(proto::schema::DataType::Int32, {std::move(leaf)});

    proto::schema::FieldData data;
    data.set_type(proto::schema::DataType::Array);
    auto* array_data = data.mutable_scalars()->mutable_array_data();
    array_data->set_element_type(proto::schema::DataType::Array);
    *array_data->add_data() = row;

    const auto leaf_size = static_cast<int64_t>(100 * sizeof(int));
    // Two Array levels, each containing one row plus its terminal offset.
    const auto expected_size =
        leaf_size + 2 * 2 * static_cast<int64_t>(sizeof(ArrayOffset));
    ASSERT_LT(static_cast<int64_t>(row.ByteSizeLong()), leaf_size);
    ASSERT_EQ(segcore::GetRawDataSizeOfDataArray(&data, field_meta, 1),
              expected_size);
}

TEST(ArrayValue, NestedStringArrayUsesRecursiveNodes) {
    auto type =
        NestedArrayType(LeafArrayType(proto::schema::DataType::VarChar, true));
    auto row = NestedArrayRow(proto::schema::DataType::VarChar,
                              {StringArrayRow({"a", "bb"}),
                               StringArrayRow({}),
                               StringArrayRow({"c"})});
    row.add_valid_data(true);
    row.add_valid_data(true);
    row.add_valid_data(true);

    auto array = ArrayValue::FromProto(row, type);
    auto root = array.View();

    ASSERT_EQ(root.size(), 3);
    ASSERT_TRUE(root.is_nested_array());
    ASSERT_EQ(root.array_at(0).get_data_unchecked<std::string_view>(1), "bb");
    ASSERT_TRUE(root.array_at(1).empty());
    ASSERT_EQ(root.array_at(2).get_data_unchecked<std::string_view>(0), "c");

    const auto* inner = dynamic_cast<const ColumnarArrayChunk*>(&array.child());
    ASSERT_NE(inner, nullptr);
    ASSERT_EQ(&inner->type(), &array.type().array_element());
    AssertOffsets(inner->offsets(), {0, 2, 2, 3});

    ASSERT_NE(array.data(), nullptr);
    ASSERT_EQ(inner->Data(), array.data());
    ASSERT_TRUE(PointerInArrayValue(array, inner->offsets().data()));
    ASSERT_TRUE(PointerInArrayValue(array, inner->child().Data()));
    AssertProtoEqual(row, array.output_data());
}

TEST(ArrayValue, RootNullRoundTripsWithoutMaterializingRootOffsets) {
    ScalarFieldProto row;
    auto array = ArrayValue::FromProto(
        row, LeafArrayType(proto::schema::DataType::Int32, true));

    ASSERT_TRUE(array.is_null());
    ASSERT_EQ(array.size(), 0);
    ASSERT_TRUE(array.View().is_null());
    ASSERT_TRUE(array.View().empty());
    ASSERT_EQ(array.output_data().data_case(), ScalarFieldProto::DATA_NOT_SET);
    AssertProtoEqual(row, array.output_data());
}

TEST(ArrayValue, NullAndEmptyArraysRemainDistinctAtEveryLevel) {
    auto type = NestedArrayType(NestedArrayType(
        LeafArrayType(proto::schema::DataType::Int32, true), true));
    auto row = NestedArrayRow(
        proto::schema::DataType::Array,
        {NestedArrayRow(proto::schema::DataType::Int32,
                        {IntArrayRow({1}), IntArrayRow({}), IntArrayRow({})}),
         NestedArrayRow(proto::schema::DataType::Int32, {}),
         NestedArrayRow(proto::schema::DataType::Int32, {IntArrayRow({4})})});
    row.add_valid_data(true);
    row.add_valid_data(false);
    row.add_valid_data(true);
    auto* first = row.mutable_array_data()->mutable_data(0);
    first->add_valid_data(true);
    first->add_valid_data(false);
    first->add_valid_data(true);
    row.mutable_array_data()->mutable_data(2)->add_valid_data(true);

    auto array = ArrayValue::FromProto(row, type);
    auto root = array.View();

    ASSERT_FALSE(root.is_null());
    ASSERT_FALSE(root.array_at(0).is_null());
    ASSERT_TRUE(root.array_at(1).is_null());
    ASSERT_TRUE(root.array_at(1).empty());
    ASSERT_TRUE(root.array_at(0).array_at(1).is_null());
    ASSERT_FALSE(root.array_at(0).array_at(2).is_null());
    ASSERT_TRUE(root.array_at(0).array_at(2).empty());
    ASSERT_EQ(root.array_at(2).array_at(0).get_data_unchecked<int32_t>(0), 4);

    const auto* level_one =
        dynamic_cast<const ColumnarArrayChunk*>(&array.child());
    ASSERT_NE(level_one, nullptr);
    AssertOffsets(level_one->offsets(), {0, 3, 3, 4});
    ASSERT_TRUE(level_one->is_valid(0));
    ASSERT_FALSE(level_one->is_valid(1));
    ASSERT_TRUE(level_one->is_valid(2));

    const auto* level_two =
        dynamic_cast<const ColumnarArrayChunk*>(&level_one->child());
    ASSERT_NE(level_two, nullptr);
    AssertOffsets(level_two->offsets(), {0, 1, 1, 1, 2});
    ASSERT_TRUE(level_two->is_valid(0));
    ASSERT_FALSE(level_two->is_valid(1));
    ASSERT_TRUE(level_two->is_valid(2));
    ASSERT_TRUE(level_two->is_valid(3));

    ASSERT_EQ(root.array_at(0).array_at(1).output_data().data_case(),
              ScalarFieldProto::DATA_NOT_SET);
    ASSERT_EQ(root.array_at(0).array_at(2).output_data().data_case(),
              ScalarFieldProto::kIntData);
    const auto output = array.output_data();
    ASSERT_EQ(output.array_data().data(0).array_data().data(1).data_case(),
              ScalarFieldProto::kIntData);
    AssertProtoEqual(row, output);
}

TEST(ArrayValue, NullableNestedChildRequiresTypedEmptyPlaceholder) {
    auto type =
        NestedArrayType(LeafArrayType(proto::schema::DataType::Int16, true));
    auto row =
        NestedArrayRow(proto::schema::DataType::Int16, {IntArrayRow({})});
    row.add_valid_data(false);
    EXPECT_NO_THROW(ArrayValue::FromProto(row, type));

    row.mutable_array_data()->mutable_data(0)->clear_int_data();
    EXPECT_ANY_THROW(ArrayValue::FromProto(row, type));

    *row.mutable_array_data()->mutable_data(0) = IntArrayRow({5});
    EXPECT_ANY_THROW(ArrayValue::FromProto(row, type));
}

TEST(ArrayValue, TripleNestedIntAccess) {
    auto type = NestedArrayType(
        NestedArrayType(LeafArrayType(proto::schema::DataType::Int32)));
    auto row = NestedArrayRow(
        proto::schema::DataType::Array,
        {NestedArrayRow(proto::schema::DataType::Int32,
                        {IntArrayRow({1}), IntArrayRow({2, 3})}),
         NestedArrayRow(proto::schema::DataType::Int32, {}),
         NestedArrayRow(proto::schema::DataType::Int32, {IntArrayRow({4})})});

    auto array = ArrayValue::FromProto(row, type);
    auto root = array.View();

    ASSERT_EQ(root.array_at(2).array_at(0).get_data_unchecked<int32_t>(0), 4);

    const auto* level_one =
        dynamic_cast<const ColumnarArrayChunk*>(&array.child());
    ASSERT_NE(level_one, nullptr);
    AssertOffsets(level_one->offsets(), {0, 2, 2, 3});
    const auto* level_two =
        dynamic_cast<const ColumnarArrayChunk*>(&level_one->child());
    ASSERT_NE(level_two, nullptr);
    AssertOffsets(level_two->offsets(), {0, 1, 3, 4});
    AssertProtoEqual(row, array.output_data());
}

TEST(ArrayValue, QuadrupleNestedIntAccess) {
    auto type = NestedArrayType(NestedArrayType(
        NestedArrayType(LeafArrayType(proto::schema::DataType::Int32))));
    auto row = NestedArrayRow(
        proto::schema::DataType::Array,
        {NestedArrayRow(
             proto::schema::DataType::Array,
             {NestedArrayRow(proto::schema::DataType::Int32,
                             {IntArrayRow({1, 2}), IntArrayRow({3})})}),
         NestedArrayRow(proto::schema::DataType::Array, {})});

    auto array = ArrayValue::FromProto(row, type);
    auto root = array.View();

    ASSERT_EQ(
        root.array_at(0).array_at(0).array_at(1).get_data_unchecked<int32_t>(0),
        3);
    const auto output = array.output_data();
    ASSERT_EQ(output.array_data().element_type(),
              proto::schema::DataType::Array);
    ASSERT_EQ(output.array_data().data(0).array_data().element_type(),
              proto::schema::DataType::Array);
    ASSERT_EQ(output.array_data()
                  .data(0)
                  .array_data()
                  .data(0)
                  .array_data()
                  .element_type(),
              proto::schema::DataType::Int32);
    AssertProtoEqual(row, output);
}

TEST(ArrayValue, RecursiveSchemaSelectsStorageFieldData) {
    auto type =
        NestedArrayType(LeafArrayType(proto::schema::DataType::Int32), true);
    auto* root_capacity = type.add_type_params();
    root_capacity->set_key("max_capacity");
    root_capacity->set_value("8");
    proto::schema::FieldSchema schema_proto;
    schema_proto.set_name("nested_array");
    schema_proto.set_fieldid(100);
    schema_proto.set_data_type(proto::schema::DataType::Array);
    schema_proto.set_element_type(proto::schema::DataType::Array);
    schema_proto.set_nullable(true);
    *schema_proto.mutable_type_schema() = type;

    auto field_meta = FieldMeta::ParseFrom(schema_proto);
    ASSERT_TRUE(field_meta.is_nested_array());
    ASSERT_EQ(field_meta.get_element_type(), DataType::ARRAY);
    ASSERT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
        type, field_meta.get_array_type_schema()));
    ASSERT_TRUE(google::protobuf::util::MessageDifferencer::Equals(
        schema_proto, field_meta.ToProto()));

    auto mismatched_data_type = schema_proto;
    mismatched_data_type.set_data_type(proto::schema::DataType::Int64);
    EXPECT_ANY_THROW(FieldMeta::ParseFrom(mismatched_data_type));

    auto mismatched_element_type = schema_proto;
    mismatched_element_type.set_element_type(proto::schema::DataType::Int32);
    EXPECT_ANY_THROW(FieldMeta::ParseFrom(mismatched_element_type));

    auto root_array_as_leaf = schema_proto;
    root_array_as_leaf.mutable_type_schema()->set_leaf_type(
        proto::schema::DataType::Array);
    EXPECT_ANY_THROW(FieldMeta::ParseFrom(root_array_as_leaf));

    auto nested_array_as_leaf = schema_proto;
    nested_array_as_leaf.mutable_type_schema()
        ->mutable_array_element()
        ->set_leaf_type(proto::schema::DataType::Array);
    EXPECT_ANY_THROW(FieldMeta::ParseFrom(nested_array_as_leaf));

    auto deeply_nested_array_as_leaf = schema_proto;
    deeply_nested_array_as_leaf.mutable_type_schema()
        ->mutable_array_element()
        ->mutable_array_element()
        ->set_leaf_type(proto::schema::DataType::Array);
    EXPECT_ANY_THROW(FieldMeta::ParseFrom(deeply_nested_array_as_leaf));

    auto row0 = NestedArrayRow(proto::schema::DataType::Int32,
                               {IntArrayRow({1}), IntArrayRow({2, 3})});
    auto row2 = NestedArrayRow(proto::schema::DataType::Int32, {});
    const auto bytes0 = row0.SerializeAsString();
    const auto bytes2 = row2.SerializeAsString();
    arrow::BinaryBuilder builder;
    ASSERT_TRUE(builder.Append(bytes0).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append(bytes2).ok());
    std::shared_ptr<arrow::Array> arrow_array;
    ASSERT_TRUE(builder.Finish(&arrow_array).ok());

    auto field_data = storage::CreateFieldData(
        DataType::ARRAY, DataType::NONE, true, 1, 0, type);
    auto nested_field_data =
        std::dynamic_pointer_cast<FieldData<ArrayValue>>(field_data);
    ASSERT_NE(nested_field_data, nullptr);
    field_data->FillFieldData(arrow_array);

    ASSERT_EQ(field_data->get_num_rows(), 3);
    ASSERT_TRUE(field_data->is_valid(0));
    ASSERT_FALSE(field_data->is_valid(1));
    ASSERT_TRUE(field_data->is_valid(2));
    const auto* values = static_cast<const ArrayValue*>(field_data->Data());
    ASSERT_EQ(&values[0].type(), &values[1].type());
    ASSERT_EQ(&values[0].type(), &values[2].type());
    AssertProtoEqual(row0, values[0].output_data());
    ASSERT_TRUE(values[1].is_null());
    AssertProtoEqual(row2, values[2].output_data());
}

TEST(ArrayValue, NullableBackfillSharesNullStorage) {
    auto type =
        NestedArrayType(LeafArrayType(proto::schema::DataType::Int32), true);
    auto field_data = storage::CreateFieldDataFromDefaultValue(
        DataType::ARRAY, true, 3, std::nullopt, type);

    ASSERT_EQ(field_data->get_num_rows(), 3);
    ASSERT_EQ(field_data->get_null_count(), 3);
    const auto* values = static_cast<const ArrayValue*>(field_data->Data());
    ASSERT_TRUE(values[0].is_null());
    ASSERT_TRUE(values[1].is_null());
    ASSERT_TRUE(values[2].is_null());
    ASSERT_EQ(values[0].data(), values[1].data());
    ASSERT_EQ(values[0].data(), values[2].data());
    ASSERT_EQ(&values[0].child(), &values[1].child());
    ASSERT_EQ(&values[0].child(), &values[2].child());
}

TEST(ArrayValue, GrowingSchemaUsesArrayValueAndDenseNullableRows) {
    auto type = NestedArrayType(LeafArrayType(proto::schema::DataType::Int32));
    const auto field_id = FieldId(100);
    Schema schema;
    schema.AddField(NestedArrayFieldMeta(field_id, type));
    const auto& field_meta = schema[field_id];

    segcore::InsertRecordGrowing record(schema, 4);
    auto* values = dynamic_cast<segcore::ConcurrentVector<ArrayValue>*>(
        record.get_data_base(field_id));
    ASSERT_NE(values, nullptr);

    auto row0 = NestedArrayRow(proto::schema::DataType::Int32,
                               {IntArrayRow({1}), IntArrayRow({2, 3})});
    auto row2 = NestedArrayRow(proto::schema::DataType::Int32, {});
    proto::schema::FieldData data;
    data.set_field_id(field_id.get());
    data.set_type(proto::schema::DataType::Array);
    data.add_valid_data(true);
    data.add_valid_data(false);
    data.add_valid_data(true);
    auto* array_data = data.mutable_scalars()->mutable_array_data();
    array_data->set_element_type(proto::schema::DataType::Array);
    *array_data->add_data() = row0;
    array_data->add_data();
    *array_data->add_data() = row2;

    record.get_valid_data(field_id)->set_data_raw(0, 3, &data, field_meta);
    record.get_data_base(field_id)->set_data_raw(0, 3, &data, field_meta);

    ASSERT_TRUE(record.get_valid_data(field_id)->is_valid(0));
    ASSERT_FALSE(record.get_valid_data(field_id)->is_valid(1));
    ASSERT_TRUE(record.get_valid_data(field_id)->is_valid(2));
    ASSERT_FALSE(values->is_mmap());
    AssertProtoEqual(row0, values->view_element(0).output_data());
    ASSERT_TRUE(values->view_element(1).is_null());
    AssertProtoEqual(row2, values->view_element(2).output_data());

    proto::schema::FieldData next_batch;
    next_batch.set_field_id(field_id.get());
    next_batch.set_type(proto::schema::DataType::Array);
    next_batch.add_valid_data(true);
    auto* next_array = next_batch.mutable_scalars()->mutable_array_data();
    next_array->set_element_type(proto::schema::DataType::Array);
    *next_array->add_data() = row2;

    record.get_valid_data(field_id)->set_data_raw(
        3, 1, &next_batch, field_meta);
    record.get_data_base(field_id)->set_data_raw(3, 1, &next_batch, field_meta);
    AssertProtoEqual(row0, values->view_element(0).output_data());
    AssertProtoEqual(row2, values->view_element(3).output_data());
    // Blocks from different batches and chunks share one TypeSchema.
    ASSERT_EQ(&values->view_element(0).type(), &values->view_element(3).type());
}

TEST(ArrayValue, GrowingBuildsColumnarBlocksDirectlyFromDataArray) {
    auto type = NestedArrayType(LeafArrayType(proto::schema::DataType::Int32));
    const auto field_id = FieldId(100);
    const auto field_meta = NestedArrayFieldMeta(field_id, type);

    auto row0 = NestedArrayRow(proto::schema::DataType::Int32,
                               {IntArrayRow({1}), IntArrayRow({2, 3})});
    auto row2 = NestedArrayRow(proto::schema::DataType::Int32, {});
    proto::schema::FieldData first_batch;
    first_batch.set_field_id(field_id.get());
    first_batch.set_type(proto::schema::DataType::Array);
    first_batch.add_valid_data(true);
    auto* first_array = first_batch.mutable_scalars()->mutable_array_data();
    first_array->set_element_type(proto::schema::DataType::Array);
    *first_array->add_data() = row0;

    proto::schema::FieldData second_batch;
    second_batch.set_field_id(field_id.get());
    second_batch.set_type(proto::schema::DataType::Array);
    second_batch.add_valid_data(false);
    second_batch.add_valid_data(true);
    auto* second_array = second_batch.mutable_scalars()->mutable_array_data();
    second_array->set_element_type(proto::schema::DataType::Array);
    second_array->add_data();
    *second_array->add_data() = row2;

    for (bool enable_mmap : {false, true}) {
        SCOPED_TRACE(enable_mmap ? "mmap" : "heap");
        storage::MmapChunkDescriptorPtr mmap_descriptor = nullptr;
        if (enable_mmap) {
            mmap_descriptor = storage::MmapManager::GetInstance()
                                  .GetMmapChunkManager()
                                  ->Register();
        }
        segcore::ConcurrentVector<ArrayValue> values(2, mmap_descriptor);
        values.set_data_raw(0, 1, &first_batch, field_meta);
        values.set_data_raw(1, 2, &second_batch, field_meta);

        ASSERT_EQ(values.is_mmap(), enable_mmap);
        ASSERT_EQ(values.num_chunk(), 2);
        AssertProtoEqual(row0, values.view_element(0).output_data());
        ASSERT_TRUE(values.view_element(1).is_null());
        AssertProtoEqual(row2, values.view_element(2).output_data());
        // Rows 0 and 2 come from different batches and chunks.
        ASSERT_EQ(&values.view_element(0).type(),
                  &values.view_element(2).type());
    }
}

TEST(ArrayValue, GrowingBuildsColumnarBlocksFromFieldDataValues) {
    auto type =
        NestedArrayType(LeafArrayType(proto::schema::DataType::Int32), true);

    auto row0 = NestedArrayRow(proto::schema::DataType::Int32,
                               {IntArrayRow({1}), IntArrayRow({2, 3})});
    auto row2 = NestedArrayRow(proto::schema::DataType::Int32, {});
    arrow::BinaryBuilder builder;
    ASSERT_TRUE(builder.Append(row0.SerializeAsString()).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append(row2.SerializeAsString()).ok());
    std::shared_ptr<arrow::Array> arrow_array;
    ASSERT_TRUE(builder.Finish(&arrow_array).ok());

    auto field_data = storage::CreateFieldData(
        DataType::ARRAY, DataType::NONE, true, 1, 0, type);
    field_data->FillFieldData(arrow_array);
    std::vector<FieldDataPtr> field_datas{field_data};

    for (bool enable_mmap : {false, true}) {
        SCOPED_TRACE(enable_mmap ? "mmap" : "heap");
        auto valid_data = std::make_shared<segcore::ThreadSafeValidData>(2);
        valid_data->set_data_raw(0, field_datas);
        storage::MmapChunkDescriptorPtr mmap_descriptor = nullptr;
        if (enable_mmap) {
            mmap_descriptor = storage::MmapManager::GetInstance()
                                  .GetMmapChunkManager()
                                  ->Register();
        }
        segcore::ConcurrentVector<ArrayValue> values(
            2, mmap_descriptor, valid_data);

        values.set_data_raw(0, field_datas);

        ASSERT_EQ(values.is_mmap(), enable_mmap);
        ASSERT_EQ(values.num_chunk(), 2);
        AssertProtoEqual(row0, values.view_element(0).output_data());
        ASSERT_TRUE(values.view_element(1).is_null());
        AssertProtoEqual(row2, values.view_element(2).output_data());
    }
}

TEST(ArrayValue, GrowingSegmentInsertAndRetrieveNestedArray) {
    auto type = NestedArrayType(LeafArrayType(proto::schema::DataType::Int32));
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    const auto array_field = FieldId(pk.get() + 1);
    schema->AddField(NestedArrayFieldMeta(array_field, type));

    auto config = segcore::SegcoreConfig::default_config();
    const auto original_chunk_rows = config.get_chunk_rows();
    DeferLambda([&]() { config.set_chunk_rows(original_chunk_rows); });
    config.set_chunk_rows(2);
    auto segment =
        segcore::CreateGrowingSegment(schema, empty_index_meta, 1, config);
    auto row0 = NestedArrayRow(proto::schema::DataType::Int32,
                               {IntArrayRow({1}), IntArrayRow({2, 3})});
    auto null_row_payload =
        NestedArrayRow(proto::schema::DataType::Int32, {IntArrayRow({99})});
    auto row2 = NestedArrayRow(proto::schema::DataType::Int32, {});

    auto insert = std::make_shared<InsertRecordProto>();
    insert->set_num_rows(3);
    auto* pk_data = insert->add_fields_data();
    pk_data->set_field_id(pk.get());
    pk_data->set_type(proto::schema::DataType::Int64);
    pk_data->mutable_scalars()->mutable_long_data()->add_data(10);
    pk_data->mutable_scalars()->mutable_long_data()->add_data(11);
    pk_data->mutable_scalars()->mutable_long_data()->add_data(12);

    auto* nested_data = insert->add_fields_data();
    nested_data->set_field_id(array_field.get());
    nested_data->set_type(proto::schema::DataType::Array);
    nested_data->mutable_scalars()->add_valid_data(true);
    nested_data->mutable_scalars()->add_valid_data(false);
    nested_data->mutable_scalars()->add_valid_data(true);
    auto* array_data = nested_data->mutable_scalars()->mutable_array_data();
    array_data->set_element_type(proto::schema::DataType::Array);
    *array_data->add_data() = row0;
    *array_data->add_data() = null_row_payload;
    *array_data->add_data() = row2;

    std::vector<int64_t> row_ids{100, 101, 102};
    std::vector<Timestamp> timestamps{1, 2, 3};
    const auto offset = segment->PreInsert(3);
    ASSERT_NO_THROW(
        segment->Insert(offset, 3, row_ids.data(), timestamps.data(), insert));

    std::vector<int64_t> result_offsets{0, 1, 2};
    auto result = segment->bulk_subscript(
        nullptr, array_field, result_offsets.data(), result_offsets.size());
    const auto& valid_data = GetFieldDataRowValidData(*result);
    ASSERT_EQ(valid_data.size(), 3);
    ASSERT_TRUE(valid_data[0]);
    ASSERT_FALSE(valid_data[1]);
    ASSERT_TRUE(valid_data[2]);
    const auto& result_arrays = result->scalars().array_data();
    ASSERT_EQ(result_arrays.element_type(), proto::schema::DataType::Array);
    ASSERT_EQ(result_arrays.data_size(), 3);
    AssertProtoEqual(row0, result_arrays.data(0));
    AssertProtoEqual(null_row_payload, result_arrays.data(1));
    AssertProtoEqual(row2, result_arrays.data(2));

    auto first_batch = segment->chunk_view<ArrayValueView>(
        nullptr, array_field, 0, std::make_pair(0, 2));
    const auto& [first_batch_views, first_batch_valid_data] = first_batch.get();
    ASSERT_EQ(first_batch_views.size(), 2);
    ASSERT_TRUE(first_batch_valid_data);
    ASSERT_TRUE(first_batch_valid_data[0]);
    ASSERT_FALSE(first_batch_valid_data[1]);
    AssertProtoEqual(row0, first_batch_views[0].output_data());
    ASSERT_FALSE(first_batch_views[1].is_null());
    AssertProtoEqual(null_row_payload, first_batch_views[1].output_data());

    auto selected = segment->chunk_views_by_offsets<ArrayValueView>(
        nullptr, array_field, 0, {1, 0});
    const auto& [selected_views, selected_valid_data] = selected.get();
    ASSERT_EQ(selected_views.size(), 2);
    ASSERT_EQ(selected_valid_data.size(), 2);
    ASSERT_FALSE(selected_views[0].is_null());
    AssertProtoEqual(null_row_payload, selected_views[0].output_data());
    ASSERT_FALSE(selected_valid_data[0]);
    AssertProtoEqual(row0, selected_views[1].output_data());
    ASSERT_TRUE(selected_valid_data[1]);

    auto second_batch = segment->chunk_view<ArrayValueView>(
        nullptr, array_field, 1, std::make_pair(0, 1));
    const auto& [second_batch_views, second_batch_valid_data] =
        second_batch.get();
    ASSERT_EQ(second_batch_views.size(), 1);
    ASSERT_TRUE(second_batch_valid_data);
    AssertProtoEqual(row2, second_batch_views[0].output_data());
    ASSERT_TRUE(second_batch_valid_data[0]);
}

TEST(ArrayValue, GrowingSegmentRetrievesNullableScalarElements) {
    auto schema = std::make_shared<Schema>();
    const auto pk = schema->AddDebugField("pk", DataType::INT64);
    schema->set_primary_field_id(pk);
    const auto array_field = FieldId(pk.get() + 1);
    schema->AddField(FieldMeta(FieldName("struct_array[values]"),
                               array_field,
                               DataType::ARRAY,
                               DataType::INT16,
                               false,
                               true,
                               std::nullopt));
    auto segment = segcore::CreateGrowingSegment(
        schema, empty_index_meta, 1, segcore::SegcoreConfig::default_config());

    InsertRecordProto insert;
    insert.set_num_rows(1);
    auto* pk_data = insert.add_fields_data();
    pk_data->set_field_id(pk.get());
    pk_data->set_type(proto::schema::DataType::Int64);
    pk_data->mutable_scalars()->mutable_long_data()->add_data(10);
    auto* array_data = insert.add_fields_data();
    array_data->set_field_id(array_field.get());
    array_data->set_type(proto::schema::DataType::Array);
    auto* values = array_data->mutable_scalars()->mutable_array_data();
    values->set_element_type(proto::schema::DataType::Int16);
    auto* row = values->add_data();
    row->mutable_int_data()->add_data(-8);
    row->mutable_int_data()->add_data(0);
    row->mutable_int_data()->add_data(16);
    row->add_valid_data(true);
    row->add_valid_data(false);
    row->add_valid_data(true);

    const int64_t row_id = 100;
    const Timestamp timestamp = 1;
    const auto offset = segment->PreInsert(1);
    ASSERT_NO_THROW(
        segment->Insert(offset,
                        1,
                        &row_id,
                        &timestamp,
                        std::make_shared<InsertRecordProto>(insert)));
    const int64_t result_offset = 0;
    auto result =
        segment->bulk_subscript(nullptr, array_field, &result_offset, 1);
    ASSERT_EQ(result->scalars().array_data().data_size(), 1);
    AssertProtoEqual(*row, result->scalars().array_data().data(0));
    // Row filters read element-nullable rows as ArrayValueView, which
    // exposes element validity.
    auto views = segment->chunk_view<ArrayValueView>(
        nullptr, array_field, 0, std::make_pair(0, 1));
    const auto& [view_rows, view_valid] = views.get();
    ASSERT_EQ(view_rows.size(), 1);
    ASSERT_EQ(view_rows[0].size(), 3);
    EXPECT_TRUE(view_rows[0].is_valid(0));
    EXPECT_FALSE(view_rows[0].is_valid(1));
    EXPECT_TRUE(view_rows[0].is_valid(2));
    EXPECT_EQ(view_rows[0].get_data_unchecked<int64_t>(2), 16);
    auto offsets = segment->GetStructElementOffsets(array_field);
    ASSERT_NE(offsets, nullptr);
    EXPECT_EQ(offsets->GetRowCount(), 1);
    EXPECT_EQ(offsets->ElementIDRangeOfRow(0), std::make_pair(0, 3));
}

TEST(ColumnarArrayChunk, WriterAndChunkShareOneContiguousBuffer) {
    auto type = NestedArrayType(
        LeafArrayType(proto::schema::DataType::VarChar, true), true);
    type.mutable_array_element()->mutable_array_element()->set_nullable(true);
    auto row0 = NestedArrayRow(proto::schema::DataType::VarChar,
                               {StringArrayRow({"a", "", "bb"}),
                                StringArrayRow({}),
                                StringArrayRow({}),
                                StringArrayRow({"c"})});
    auto row2 = NestedArrayRow(proto::schema::DataType::VarChar,
                               {StringArrayRow({"d"})});
    auto* first_leaf = row0.mutable_array_data()->mutable_data(0);
    for (const auto valid : {true, false, true}) {
        first_leaf->add_valid_data(valid);
    }
    row0.mutable_array_data()->mutable_data(3)->add_valid_data(true);
    row2.mutable_array_data()->mutable_data(0)->add_valid_data(true);
    for (const auto valid : {true, false, true, true}) {
        row0.add_valid_data(valid);
    }
    row2.add_valid_data(true);

    auto strings = std::make_shared<arrow::StringBuilder>();
    auto inner = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(),
        strings,
        arrow::list(arrow::field("item", arrow::utf8(), true)));
    arrow::ListBuilder builder(
        arrow::default_memory_pool(),
        inner,
        arrow::list(arrow::field("item", inner->type(), true)));
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(inner->Append().ok());
    ASSERT_TRUE(strings->Append("a").ok());
    ASSERT_TRUE(strings->AppendNull().ok());
    ASSERT_TRUE(strings->Append("bb").ok());
    ASSERT_TRUE(inner->AppendNull().ok());
    ASSERT_TRUE(inner->Append().ok());
    ASSERT_TRUE(inner->Append().ok());
    ASSERT_TRUE(strings->Append("c").ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.Append().ok());
    ASSERT_TRUE(inner->Append().ok());
    ASSERT_TRUE(strings->Append("d").ok());
    std::shared_ptr<arrow::Array> arrow_array;
    ASSERT_TRUE(builder.Finish(&arrow_array).ok());

    ColumnarArrayChunkWriter writer(type);
    arrow::ArrayVector arrays{arrow_array};
    const auto [size, row_count] = writer.calculate_size(arrays);
    const auto aligned_size = (size + ChunkTarget::ALIGNED_SIZE - 1) &
                              ~(ChunkTarget::ALIGNED_SIZE - 1);
    auto target = std::make_shared<MemChunkTarget>(aligned_size, true);
    writer.write_to_target(arrays, target);
    auto* data = target->release();
    auto guard = std::make_shared<ChunkMmapGuard>(data, size, "");
    target->TransferOwnership();
    ColumnarArrayChunk array_chunk(
        row_count,
        data,
        size,
        std::make_shared<const proto::schema::TypeSchema>(type),
        std::move(guard));

    ASSERT_EQ(array_chunk.row_count(), 3);
    ASSERT_TRUE(array_chunk.is_valid(0));
    ASSERT_FALSE(array_chunk.is_valid(1));
    ASSERT_TRUE(array_chunk.is_valid(2));
    AssertOffsets(array_chunk.offsets(), {0, 4, 4, 5});
    ASSERT_EQ(
        array_chunk.View(0).array_at(0).get_data_unchecked<std::string_view>(2),
        "bb");
    ASSERT_FALSE(array_chunk.View(0).array_at(0).is_valid(1));
    ASSERT_TRUE(array_chunk.View(0).array_at(1).is_null());
    ASSERT_FALSE(array_chunk.View(0).array_at(2).is_null());
    ASSERT_TRUE(array_chunk.View(0).array_at(2).empty());
    ASSERT_TRUE(array_chunk.View(1).is_null());
    ASSERT_TRUE(array_chunk.View(1).empty());
    ASSERT_EQ(
        array_chunk.View(2).array_at(0).get_data_unchecked<std::string_view>(0),
        "d");

    const auto* inner_chunk =
        dynamic_cast<const ColumnarArrayChunk*>(&array_chunk.child());
    ASSERT_NE(inner_chunk, nullptr);
    AssertOffsets(inner_chunk->offsets(), {0, 3, 3, 3, 4, 5});
    ASSERT_TRUE(inner_chunk->is_valid(0));
    ASSERT_FALSE(inner_chunk->is_valid(1));
    ASSERT_TRUE(inner_chunk->is_valid(2));
    ASSERT_TRUE(inner_chunk->is_valid(3));
    ASSERT_TRUE(inner_chunk->is_valid(4));
    ASSERT_TRUE(PointerInChunk(array_chunk, array_chunk.offsets().data()));
    ASSERT_TRUE(PointerInChunk(array_chunk, inner_chunk->Data()));
    ASSERT_TRUE(PointerInChunk(array_chunk, inner_chunk->child().Data()));
    ASSERT_EQ(array_chunk.output_data(1).data_case(),
              ScalarFieldProto::DATA_NOT_SET);
    AssertProtoEqual(row0, array_chunk.output_data(0));
    AssertProtoEqual(row2, array_chunk.output_data(2));
}

TEST(ColumnarArrayChunk, NativeScalarLeavesPreserveNullsAndSlicedOffsets) {
    const std::vector<DataType> leaf_types = {
        DataType::BOOL,
        DataType::INT8,
        DataType::INT16,
        DataType::INT32,
        DataType::INT64,
        DataType::FLOAT,
        DataType::DOUBLE,
        DataType::VARCHAR,
    };
    for (auto leaf_type : leaf_types) {
        SCOPED_TRACE(static_cast<int>(leaf_type));
        FieldMeta field(FieldName("native_array"),
                        FieldId(100),
                        DataType::ARRAY,
                        leaf_type,
                        true,
                        true,
                        std::nullopt);
        auto builder = storage::CreateArrowBuilder(field);
        auto* lists = dynamic_cast<arrow::ListBuilder*>(builder.get());
        ASSERT_NE(lists, nullptr);
        auto* values = lists->value_builder();
        std::shared_ptr<arrow::Scalar> sample;
        ScalarFieldProto expected;
        expected.add_valid_data(true);
        expected.add_valid_data(false);
        switch (leaf_type) {
            case DataType::BOOL:
                sample = std::make_shared<arrow::BooleanScalar>(true);
                expected.mutable_bool_data()->add_data(true);
                expected.mutable_bool_data()->add_data(false);
                break;
            case DataType::INT8:
            case DataType::INT16:
            case DataType::INT32: {
                const int32_t value = leaf_type == DataType::INT8    ? -8
                                      : leaf_type == DataType::INT16 ? -160
                                                                     : 32;
                sample = leaf_type == DataType::INT8
                             ? std::static_pointer_cast<arrow::Scalar>(
                                   std::make_shared<arrow::Int8Scalar>(value))
                         : leaf_type == DataType::INT16
                             ? std::static_pointer_cast<arrow::Scalar>(
                                   std::make_shared<arrow::Int16Scalar>(value))
                             : std::static_pointer_cast<arrow::Scalar>(
                                   std::make_shared<arrow::Int32Scalar>(value));
                expected.mutable_int_data()->add_data(value);
                expected.mutable_int_data()->add_data(0);
                break;
            }
            case DataType::INT64:
                sample = std::make_shared<arrow::Int64Scalar>(64);
                expected.mutable_long_data()->add_data(64);
                expected.mutable_long_data()->add_data(0);
                break;
            case DataType::FLOAT:
                sample = std::make_shared<arrow::FloatScalar>(1.25F);
                expected.mutable_float_data()->add_data(1.25F);
                expected.mutable_float_data()->add_data(0);
                break;
            case DataType::DOUBLE:
                sample = std::make_shared<arrow::DoubleScalar>(2.5);
                expected.mutable_double_data()->add_data(2.5);
                expected.mutable_double_data()->add_data(0);
                break;
            case DataType::VARCHAR:
                sample = std::make_shared<arrow::StringScalar>("x");
                expected.mutable_string_data()->add_data("x");
                expected.mutable_string_data()->add_data("");
                break;
            default:
                FAIL() << "unexpected leaf type";
        }
        ASSERT_TRUE(lists->Append().ok());
        ASSERT_TRUE(values->AppendScalar(*sample).ok());
        ASSERT_TRUE(lists->Append().ok());
        ASSERT_TRUE(values->AppendScalar(*sample).ok());
        ASSERT_TRUE(values->AppendNull().ok());
        ASSERT_TRUE(lists->Append().ok());
        ASSERT_TRUE(lists->AppendNull().ok());
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder->Finish(&array).ok());

        auto full_owner = create_chunk(field, {array});
        auto* full_chunk = dynamic_cast<ColumnarArrayChunk*>(full_owner.get());
        ASSERT_NE(full_chunk, nullptr);
        auto adapter = full_chunk->LegacyView(1);
        EXPECT_TRUE(adapter.is_element_valid(0));
        EXPECT_FALSE(adapter.is_element_valid(1));
        AssertProtoEqual(expected, adapter.output_data());
        Array owned;
        adapter.output_data(owned);
        AssertProtoEqual(expected, owned.output_data());

        arrow::ArrayVector slices = {array->Slice(1, 2), array->Slice(3, 1)};
        auto normalized = storage::NormalizeArrowForChunkWriter(slices, field);
        ASSERT_EQ(normalized.size(), slices.size());
        for (const auto& part : normalized) {
            EXPECT_EQ(part->type_id(), arrow::Type::LIST);
            EXPECT_TRUE(part->type()->field(0)->nullable());
        }
        ColumnarArrayChunkWriter writer(field.get_array_type_schema());
        const auto [size, row_count] = writer.calculate_size(normalized);
        auto target = std::make_shared<MemChunkTarget>(
            (size + ChunkTarget::ALIGNED_SIZE - 1) &
                ~(ChunkTarget::ALIGNED_SIZE - 1),
            true);
        writer.write_to_target(normalized, target);
        auto* data = target->release();
        auto guard = std::make_shared<ChunkMmapGuard>(data, size, "");
        target->TransferOwnership();
        ColumnarArrayChunk chunk(
            row_count,
            data,
            size,
            std::make_shared<const proto::schema::TypeSchema>(
                field.get_array_type_schema()),
            std::move(guard));
        ASSERT_EQ(row_count, 3);
        AssertOffsets(chunk.offsets(), {0, 2, 2, 2});
        EXPECT_TRUE(chunk.is_valid(0));
        EXPECT_TRUE(chunk.is_valid(1));
        EXPECT_FALSE(chunk.is_valid(2));
        EXPECT_TRUE(chunk.View(0).is_valid(0));
        EXPECT_FALSE(chunk.View(0).is_valid(1));
        AssertProtoEqual(expected, chunk.output_data(0));
        auto empty = chunk.output_data(1);
        EXPECT_EQ(empty.valid_data_size(), 0);
        EXPECT_NE(empty.data_case(), ScalarFieldProto::DATA_NOT_SET);
        EXPECT_EQ(chunk.output_data(2).data_case(),
                  ScalarFieldProto::DATA_NOT_SET);
    }
}

TEST(ColumnarArrayChunk, RoutingAndUnsupportedIndexInput) {
    FieldMeta native(FieldName("struct_array[values]"),
                     FieldId(100),
                     DataType::ARRAY,
                     DataType::INT8,
                     false,
                     true,
                     std::nullopt);
    auto builder = storage::CreateArrowBuilder(native);
    auto* list_builder = dynamic_cast<arrow::ListBuilder*>(builder.get());
    ASSERT_NE(list_builder, nullptr);
    ASSERT_TRUE(list_builder->Append().ok());
    ASSERT_TRUE(list_builder->value_builder()->AppendNull().ok());
    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(builder->Finish(&array).ok());

    auto chunk = create_chunk(native, {array});
    auto* columnar = dynamic_cast<ColumnarArrayChunk*>(chunk.get());
    ASSERT_NE(columnar, nullptr);
    EXPECT_FALSE(columnar->View(0).is_valid(0));

    auto legacy_field_data =
        storage::CreateFieldData(DataType::ARRAY, DataType::INT8, false, 1, 1);
    EXPECT_ANY_THROW(legacy_field_data->FillFieldData(array));

    FieldMeta legacy(FieldName("legacy"),
                     FieldId(101),
                     DataType::ARRAY,
                     DataType::INT8,
                     false,
                     false,
                     std::nullopt);
    ScalarFieldProto row = IntArrayRow({7});
    arrow::BinaryBuilder binary_builder;
    ASSERT_TRUE(binary_builder.Append(row.SerializeAsString()).ok());
    std::shared_ptr<arrow::Array> binary;
    ASSERT_TRUE(binary_builder.Finish(&binary).ok());
    EXPECT_NE(
        dynamic_cast<ColumnarArrayChunk*>(create_chunk(legacy, {binary}).get()),
        nullptr);
}

TEST(ColumnarArrayChunk, LegacyBinaryUsesColumnarLeavesAndBorrowedViews) {
    std::vector<std::pair<DataType, ScalarFieldProto>> samples;
    ScalarFieldProto row;
    row.mutable_bool_data()->add_data(true);
    row.mutable_bool_data()->add_data(false);
    samples.emplace_back(DataType::BOOL, row);
    for (auto type : {DataType::INT8, DataType::INT16, DataType::INT32}) {
        row.Clear();
        row.mutable_int_data()->add_data(-7);
        row.mutable_int_data()->add_data(type == DataType::INT8 ? 127 : 32000);
        samples.emplace_back(type, row);
    }
    row.Clear();
    row.mutable_long_data()->add_data(int64_t{1} << 40);
    row.mutable_long_data()->add_data(-12);
    samples.emplace_back(DataType::INT64, row);
    row.Clear();
    row.mutable_float_data()->add_data(1.25F);
    row.mutable_float_data()->add_data(-2.5F);
    samples.emplace_back(DataType::FLOAT, row);
    row.Clear();
    row.mutable_double_data()->add_data(1.25);
    row.mutable_double_data()->add_data(-2.5);
    samples.emplace_back(DataType::DOUBLE, row);
    row.Clear();
    row.mutable_string_data()->add_data(std::string("a\0b", 3));
    row.mutable_string_data()->add_data("");
    samples.emplace_back(DataType::VARCHAR, row);

    for (const auto& [leaf_type, expected] : samples) {
        SCOPED_TRACE(static_cast<int>(leaf_type));
        FieldMeta field(FieldName("legacy"),
                        FieldId(101),
                        DataType::ARRAY,
                        leaf_type,
                        true,
                        false,
                        std::nullopt);
        EXPECT_FALSE(field.is_native_list_array());
        EXPECT_FALSE(field.ToProto().has_type_schema());
        EXPECT_FALSE(field.get_array_type_schema().array_element().nullable());
        arrow::BinaryBuilder builder;
        ASSERT_TRUE(builder.Append(expected.SerializeAsString()).ok());
        ASSERT_TRUE(builder.Append(expected.SerializeAsString()).ok());
        ASSERT_TRUE(builder.Append("").ok());
        ASSERT_TRUE(builder.AppendNull().ok());
        ASSERT_TRUE(builder.Append(expected.SerializeAsString()).ok());
        std::shared_ptr<arrow::Array> input;
        ASSERT_TRUE(builder.Finish(&input).ok());
        for (bool file_backed : {false, true}) {
            SCOPED_TRACE(file_backed);
            const auto path =
                file_backed ? (std::filesystem::temp_directory_path() /
                               ("milvus_legacy_columnar_" +
                                std::to_string(std::chrono::steady_clock::now()
                                                   .time_since_epoch()
                                                   .count())))
                                  .string()
                            : "";
            auto owner = create_chunk(
                field, {input->Slice(1, 2), input->Slice(3, 2)}, true, path);
            auto* chunk = dynamic_cast<ColumnarArrayChunk*>(owner.get());
            ASSERT_NE(chunk, nullptr);
            AssertOffsets(chunk->offsets(), {0, 2, 2, 2, 4});
            EXPECT_FALSE(chunk->is_valid(2));
            auto [views, valid] = chunk->LegacyViews();
            ASSERT_EQ(views.size(), 4);
            AssertProtoEqual(expected, views[0].output_data());
            AssertProtoEqual(expected, views[3].output_data());
            EXPECT_TRUE(PointerInChunk(*chunk, views[3].data()));
            EXPECT_EQ(views[1].length(), 0);
            EXPECT_TRUE(valid[1]);
            EXPECT_FALSE(valid[2]);
            Array owned;
            views[3].output_data(owned);
            AssertProtoEqual(expected, owned.output_data());
            auto [selected, selected_valid] =
                chunk->LegacyViewsByOffsets({3, 2, 0});
            AssertProtoEqual(expected, selected[0].output_data());
            EXPECT_FALSE(selected_valid[1]);
            AssertProtoEqual(expected, selected[2].output_data());
            if (leaf_type == DataType::INT8 || leaf_type == DataType::INT16) {
                const auto width = leaf_type == DataType::INT8 ? 1 : 2;
                EXPECT_EQ(chunk->child().Size(), 4 * width);
            }
        }
    }
}

TEST(ColumnarArrayChunk, LegacyBinaryVariantsAndCorruption) {
    FieldMeta field(FieldName("legacy"),
                    FieldId(101),
                    DataType::ARRAY,
                    DataType::INT8,
                    true,
                    false,
                    std::nullopt);
    const auto expected = IntArrayRow({-7, 127});
    arrow::BinaryViewBuilder views;
    arrow::LargeBinaryBuilder large;
    ASSERT_TRUE(views.Append(expected.SerializeAsString()).ok());
    ASSERT_TRUE(views.AppendNull().ok());
    ASSERT_TRUE(large.AppendNull().ok());
    ASSERT_TRUE(large.Append(expected.SerializeAsString()).ok());
    std::shared_ptr<arrow::Array> view_array, large_array;
    ASSERT_TRUE(views.Finish(&view_array).ok());
    ASSERT_TRUE(large.Finish(&large_array).ok());
    auto owner = create_chunk(
        field, {view_array->Slice(0, 1), large_array->Slice(1, 1)});
    auto* chunk = dynamic_cast<ColumnarArrayChunk*>(owner.get());
    ASSERT_NE(chunk, nullptr);
    AssertProtoEqual(expected, chunk->LegacyView(1).output_data());

    auto expect_corrupt = [&](const std::string& payload) {
        arrow::BinaryBuilder builder;
        ASSERT_TRUE(builder.Append(payload).ok());
        std::shared_ptr<arrow::Array> input;
        ASSERT_TRUE(builder.Finish(&input).ok());
        try {
            create_chunk(field, {input});
            FAIL() << "corrupt Binary array accepted";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
        }
    };
    expect_corrupt(std::string(1, char(0xff)));
    ScalarFieldProto wrong_type;
    wrong_type.mutable_string_data()->add_data("wrong");
    expect_corrupt(wrong_type.SerializeAsString());
}

TEST(ColumnarArrayChunk, CanonicalizesLargeListAndRejectsNonemptyNullList) {
    FieldMeta field(FieldName("struct_array[values]"),
                    FieldId(100),
                    DataType::ARRAY,
                    DataType::INT8,
                    true,
                    true,
                    std::nullopt);
    auto values = std::make_shared<arrow::Int8Builder>();
    arrow::LargeListBuilder large(
        arrow::default_memory_pool(),
        values,
        arrow::large_list(arrow::field("item", arrow::int8(), true)));
    ASSERT_TRUE(large.Append().ok());
    ASSERT_TRUE(values->Append(-7).ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(large.AppendNull().ok());
    std::shared_ptr<arrow::Array> large_array;
    ASSERT_TRUE(large.Finish(&large_array).ok());
    auto chunk = create_chunk(field, {large_array});
    auto* columnar = dynamic_cast<ColumnarArrayChunk*>(chunk.get());
    ASSERT_NE(columnar, nullptr);
    auto expected = IntArrayRow({-7, 0});
    expected.add_valid_data(true);
    expected.add_valid_data(false);
    AssertProtoEqual(expected, columnar->output_data(0));
    EXPECT_FALSE(columnar->is_valid(1));

    arrow::Int8Builder child_builder;
    ASSERT_TRUE(child_builder.Append(9).ok());
    std::shared_ptr<arrow::Array> child;
    ASSERT_TRUE(child_builder.Finish(&child).ok());
    const int32_t offsets[] = {0, 1};
    auto malformed = std::make_shared<arrow::ListArray>(
        GetArrowDataType(field),
        1,
        arrow::Buffer::FromString(std::string(
            reinterpret_cast<const char*>(offsets), sizeof(offsets))),
        child,
        arrow::Buffer::FromString(std::string(1, '\0')),
        1);
    EXPECT_ANY_THROW(create_chunk(field, {malformed}));
}

TEST(ColumnarArrayChunk, SealedFactoriesUseRecursiveChunk) {
    auto type =
        NestedArrayType(LeafArrayType(proto::schema::DataType::VarChar));
    const auto field_id = FieldId(100);
    auto field_meta = NestedArrayFieldMeta(field_id, type);
    auto row0 =
        NestedArrayRow(proto::schema::DataType::VarChar,
                       {StringArrayRow({"a", "bb"}), StringArrayRow({})});
    auto row2 = NestedArrayRow(proto::schema::DataType::VarChar,
                               {StringArrayRow({"c"})});

    auto strings = std::make_shared<arrow::StringBuilder>();
    auto inner = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(),
        strings,
        arrow::list(arrow::field("item", arrow::utf8(), false)));
    arrow::ListBuilder builder(
        arrow::default_memory_pool(), inner, GetArrowDataType(field_meta));
    auto append_row = [&](const ScalarFieldProto& row) {
        ASSERT_TRUE(builder.Append().ok());
        for (const auto& child : row.array_data().data()) {
            ASSERT_TRUE(inner->Append().ok());
            for (const auto& value : child.string_data().data()) {
                ASSERT_TRUE(strings->Append(value).ok());
            }
        }
    };
    append_row(row0);
    ASSERT_TRUE(builder.AppendNull().ok());
    append_row(row2);
    std::shared_ptr<arrow::Array> arrow_array;
    ASSERT_TRUE(builder.Finish(&arrow_array).ok());
    arrow::ArrayVector arrays{arrow_array};

    auto chunk = create_chunk(field_meta, arrays);
    auto* array_chunk = dynamic_cast<ColumnarArrayChunk*>(chunk.get());
    ASSERT_NE(array_chunk, nullptr);
    AssertProtoEqual(row0, array_chunk->output_data(0));
    ASSERT_TRUE(array_chunk->View(1).is_null());
    AssertProtoEqual(row2, array_chunk->output_data(2));

    auto verify_views = [&](ChunkStorage& column) {
        auto batch = column.ArrayValueViews(nullptr, 0, std::make_pair(0, 3));
        auto selected = column.ArrayValueViewsByOffsets(nullptr, 0, {2, 0, 1});
        column.ManualEvictCache();

        const auto& [batch_views, batch_valid_data] = batch.get();
        ASSERT_EQ(batch_views.size(), 3);
        ASSERT_TRUE(batch_valid_data);
        AssertProtoEqual(row0, batch_views[0].output_data());
        ASSERT_TRUE(batch_valid_data[0]);
        ASSERT_TRUE(batch_views[1].is_null());
        ASSERT_FALSE(batch_valid_data[1]);
        AssertProtoEqual(row2, batch_views[2].output_data());
        ASSERT_TRUE(batch_valid_data[2]);

        const auto& [selected_views, selected_valid_data] = selected.get();
        ASSERT_EQ(selected_views.size(), 3);
        ASSERT_EQ(selected_valid_data.size(), 3);
        AssertProtoEqual(row2, selected_views[0].output_data());
        ASSERT_TRUE(selected_valid_data[0]);
        AssertProtoEqual(row0, selected_views[1].output_data());
        ASSERT_TRUE(selected_valid_data[1]);
        ASSERT_TRUE(selected_views[2].is_null());
        ASSERT_FALSE(selected_valid_data[2]);
    };

    std::vector<std::unique_ptr<Chunk>> chunks;
    chunks.push_back(std::move(chunk));
    auto translator =
        std::make_unique<TestChunkTranslator>(std::vector<int64_t>{3},
                                              "recursive_array_value_views_v1",
                                              std::move(chunks));
    auto slot = cachinglayer::Manager::GetInstance().CreateCacheSlot<Chunk>(
        std::move(translator), nullptr);
    ChunkedArrayColumn column(std::move(slot), field_meta);
    verify_views(column);

    std::vector<FieldId> field_ids{field_id};
    std::vector<FieldMeta> field_metas{field_meta};
    std::vector<arrow::ArrayVector> column_arrays{arrays};
    auto group_chunks =
        create_group_chunk(field_ids, field_metas, column_arrays);
    auto group_chunk = std::dynamic_pointer_cast<ColumnarArrayChunk>(
        group_chunks.at(field_id));
    ASSERT_NE(group_chunk, nullptr);
    AssertProtoEqual(row0, group_chunk->output_data(0));
    ASSERT_TRUE(group_chunk->View(1).is_null());
    AssertProtoEqual(row2, group_chunk->output_data(2));

    std::vector<std::unique_ptr<GroupChunk>> storage_v2_chunks;
    storage_v2_chunks.push_back(
        std::make_unique<GroupChunk>(std::move(group_chunks)));
    group_chunks.clear();
    group_chunk.reset();
    auto group_translator = std::make_unique<TestGroupChunkTranslator>(
        1,
        std::vector<int64_t>{3},
        "recursive_array_value_views_v2",
        std::move(storage_v2_chunks));
    auto group =
        std::make_shared<ChunkedColumnGroup>(std::move(group_translator));
    ProxyChunkColumn proxy_column(group, field_id, field_meta);
    verify_views(proxy_column);
}

TEST(ColumnarArrayChunk, SealedStructElementOffsetsUseRecursiveRootOffsets) {
    auto type = NestedArrayType(LeafArrayType(proto::schema::DataType::Int32));
    const auto field_id = FieldId(100);
    auto field_meta = NestedArrayFieldMeta(field_id, type);

    auto row0 = NestedArrayRow(proto::schema::DataType::Int32,
                               {IntArrayRow({1}), IntArrayRow({2, 3})});
    auto row2 =
        NestedArrayRow(proto::schema::DataType::Int32, {IntArrayRow({})});
    auto row3 = NestedArrayRow(proto::schema::DataType::Int32, {});
    auto row4 =
        NestedArrayRow(proto::schema::DataType::Int32, {IntArrayRow({4})});

    auto values = std::make_shared<arrow::Int32Builder>();
    auto inner = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(),
        values,
        arrow::list(arrow::field("item", arrow::int32(), false)));
    arrow::ListBuilder builder(
        arrow::default_memory_pool(), inner, GetArrowDataType(field_meta));
    auto append_row = [&](const ScalarFieldProto& row) {
        ASSERT_TRUE(builder.Append().ok());
        for (const auto& child : row.array_data().data()) {
            ASSERT_TRUE(inner->Append().ok());
            for (const auto value : child.int_data().data()) {
                ASSERT_TRUE(values->Append(value).ok());
            }
        }
    };
    append_row(row0);
    ASSERT_TRUE(builder.AppendNull().ok());
    append_row(row2);
    append_row(row3);
    append_row(row4);
    std::shared_ptr<arrow::Array> arrow_array;
    ASSERT_TRUE(builder.Finish(&arrow_array).ok());

    auto chunk = create_chunk(field_meta, arrow::ArrayVector{arrow_array});
    ASSERT_NE(dynamic_cast<ColumnarArrayChunk*>(chunk.get()), nullptr);

    std::unordered_map<FieldId, std::shared_ptr<Chunk>> fields;
    fields.emplace(field_id, std::shared_ptr<Chunk>(std::move(chunk)));
    std::vector<std::unique_ptr<GroupChunk>> group_chunks;
    group_chunks.push_back(std::make_unique<GroupChunk>(std::move(fields)));
    auto translator = std::make_unique<TestGroupChunkTranslator>(
        1,
        std::vector<int64_t>{5},
        "recursive_struct_element_offsets",
        std::move(group_chunks));
    auto group = std::make_shared<ChunkedColumnGroup>(std::move(translator));
    ProxyChunkColumn column(group, field_id, field_meta);

    EXPECT_THROW(
        StructElementOffsetsSealed::BuildFromColumn(column, field_meta, 4),
        SegcoreError);
    auto offsets =
        StructElementOffsetsSealed::BuildFromColumn(column, field_meta, 5);
    EXPECT_EQ(offsets->ElementIDRangeOfRow(0), std::make_pair(0, 2));
    EXPECT_EQ(offsets->ElementIDRangeOfRow(1), std::make_pair(2, 2));
    EXPECT_EQ(offsets->ElementIDRangeOfRow(2), std::make_pair(2, 3));
    EXPECT_EQ(offsets->ElementIDRangeOfRow(3), std::make_pair(3, 3));
    EXPECT_EQ(offsets->ElementIDRangeOfRow(4), std::make_pair(3, 4));
    EXPECT_EQ(offsets->GetTotalElementCount(), 4);
    ASSERT_TRUE(offsets->HasRowValidity());
    EXPECT_TRUE(offsets->IsRowValid(0));
    EXPECT_FALSE(offsets->IsRowValid(1));
    EXPECT_TRUE(offsets->IsRowValid(2));
    EXPECT_TRUE(offsets->IsRowValid(3));  // valid empty array
    EXPECT_TRUE(offsets->IsRowValid(4));
}

TEST(ColumnarArrayChunk, StructOffsetsBuildPropagatesContextAndReadFailures) {
    class FailOnceTranslator : public TestGroupChunkTranslator {
     public:
        using TestGroupChunkTranslator::TestGroupChunkTranslator;

        std::vector<std::pair<cid_t, std::unique_ptr<GroupChunk>>>
        get_cells(OpContext* ctx, const std::vector<cid_t>& cids) override {
            if (!failed_) {
                failed_ = true;
                ThrowInfo(FileReadFailed, "injected raw chunk read failure");
            }
            return TestGroupChunkTranslator::get_cells(ctx, cids);
        }

     private:
        bool failed_{false};
    };
    auto type = NestedArrayType(LeafArrayType(proto::schema::DataType::Int32));
    const auto field_id = FieldId(100);
    auto field_meta = NestedArrayFieldMeta(field_id, type);
    auto row0 = NestedArrayRow(proto::schema::DataType::Int32,
                               {IntArrayRow({1}), IntArrayRow({2, 3})});
    auto row2 = NestedArrayRow(proto::schema::DataType::Int32, {});
    auto values = std::make_shared<arrow::Int32Builder>();
    auto inner = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(),
        values,
        arrow::list(arrow::field("item", arrow::int32(), false)));
    arrow::ListBuilder builder(
        arrow::default_memory_pool(), inner, GetArrowDataType(field_meta));
    auto append_row = [&](const ScalarFieldProto& row) {
        ASSERT_TRUE(builder.Append().ok());
        for (const auto& child : row.array_data().data()) {
            ASSERT_TRUE(inner->Append().ok());
            for (const auto value : child.int_data().data()) {
                ASSERT_TRUE(values->Append(value).ok());
            }
        }
    };
    append_row(row0);
    ASSERT_TRUE(builder.AppendNull().ok());
    append_row(row2);
    std::shared_ptr<arrow::Array> arrow_array;
    ASSERT_TRUE(builder.Finish(&arrow_array).ok());
    std::unordered_map<FieldId, std::shared_ptr<Chunk>> fields;
    fields.emplace(
        field_id,
        std::shared_ptr<Chunk>(create_chunk(field_meta, {arrow_array})));
    std::vector<std::unique_ptr<GroupChunk>> chunks;
    chunks.push_back(std::make_unique<GroupChunk>(std::move(fields)));
    int opens = 0;
    OpContext* observed = nullptr;
    auto group = std::make_shared<ChunkedColumnGroup>(
        3, 1, [&](OpContext* ctx) -> std::unique_ptr<Translator<GroupChunk>> {
            observed = ctx;
            if (++opens == 1) {
                ThrowInfo(DataFormatBroken, "injected manifest open failure");
            }
            return std::make_unique<FailOnceTranslator>(
                1,
                std::vector<int64_t>{3},
                "lazy_struct_offsets_context",
                std::move(chunks));
        });
    ProxyChunkColumn column(group, field_id, field_meta);
    OpContext ctx;
    ctx.runtime_load_priority = 1;
    auto build = [&] {
        return StructElementOffsetsSealed::BuildFromColumn(
            column, field_meta, 3, &ctx);
    };
    try {
        build();
        FAIL() << "expected manifest open failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
    }
    EXPECT_EQ(observed, &ctx);
    EXPECT_FALSE(group->IsMaterialized());
    try {
        build();
        FAIL() << "expected raw chunk read failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FileReadFailed);
    }
    EXPECT_TRUE(group->IsMaterialized());
    auto offsets = build();
    EXPECT_EQ(observed, &ctx);
    EXPECT_EQ(opens, 2);
    ASSERT_TRUE(offsets->HasRowValidity());
    EXPECT_EQ(offsets->GetTotalElementCount(), 2);
    EXPECT_TRUE(offsets->IsRowValid(0));
    EXPECT_FALSE(offsets->IsRowValid(1));
    EXPECT_TRUE(offsets->IsRowValid(2));
    EXPECT_EQ(opens, 2);
}

TEST(ArrayValue, SealedElementNullableOffsetsUseLogicalLengths) {
    auto build_offsets = [](const FieldMeta& meta,
                            const std::shared_ptr<arrow::Array>& rows) {
        auto chunk = create_chunk(meta, arrow::ArrayVector{rows});
        std::unordered_map<FieldId, std::shared_ptr<Chunk>> fields;
        fields.emplace(meta.get_id(), std::shared_ptr<Chunk>(std::move(chunk)));
        std::vector<std::unique_ptr<GroupChunk>> chunks;
        chunks.push_back(std::make_unique<GroupChunk>(std::move(fields)));
        auto translator = std::make_unique<TestGroupChunkTranslator>(
            1,
            std::vector<int64_t>{3},
            "element_nullable_offsets",
            std::move(chunks));
        auto group =
            std::make_shared<ChunkedColumnGroup>(std::move(translator));
        ProxyChunkColumn column(group, meta.get_id(), meta);
        return StructElementOffsetsSealed::BuildFromColumn(column, meta, 3);
    };

    FieldMeta scalar(FieldName("s[scalar]"),
                     FieldId(100),
                     DataType::ARRAY,
                     DataType::INT64,
                     true,
                     true,
                     std::nullopt);
    auto scalar_values = std::make_shared<arrow::Int64Builder>();
    arrow::ListBuilder scalar_rows(
        arrow::default_memory_pool(), scalar_values, GetArrowDataType(scalar));
    ASSERT_TRUE(scalar_rows.Append().ok());
    ASSERT_TRUE(scalar_values->AppendNull().ok());
    ASSERT_TRUE(scalar_values->Append(7).ok());
    ASSERT_TRUE(scalar_values->AppendNull().ok());
    ASSERT_TRUE(scalar_rows.AppendNull().ok());
    ASSERT_TRUE(scalar_rows.Append().ok());
    std::shared_ptr<arrow::Array> scalar_array;
    ASSERT_TRUE(scalar_rows.Finish(&scalar_array).ok());
    auto scalar_offsets = build_offsets(scalar, scalar_array);
    EXPECT_EQ(scalar_offsets->ElementIDRangeOfRow(0), std::make_pair(0, 3));
    EXPECT_EQ(scalar_offsets->ElementIDRangeOfRow(1), std::make_pair(3, 3));
    EXPECT_EQ(scalar_offsets->ElementIDRangeOfRow(2), std::make_pair(3, 3));

    auto nested_type =
        NestedArrayType(LeafArrayType(proto::schema::DataType::Int32), true);
    nested_type.mutable_array_element()->set_nullable(true);
    auto nested = NestedArrayFieldMeta(FieldId(101), nested_type);
    auto nested_values = std::make_shared<arrow::Int32Builder>();
    auto inner_rows = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(),
        nested_values,
        arrow::list(arrow::field("item", arrow::int32(), false)));
    arrow::ListBuilder nested_rows(
        arrow::default_memory_pool(), inner_rows, GetArrowDataType(nested));
    ASSERT_TRUE(nested_rows.Append().ok());
    ASSERT_TRUE(inner_rows->AppendNull().ok());
    ASSERT_TRUE(inner_rows->Append().ok());
    ASSERT_TRUE(nested_values->Append(9).ok());
    ASSERT_TRUE(nested_rows.AppendNull().ok());
    ASSERT_TRUE(nested_rows.Append().ok());
    std::shared_ptr<arrow::Array> nested_array;
    ASSERT_TRUE(nested_rows.Finish(&nested_array).ok());
    auto nested_offsets = build_offsets(nested, nested_array);
    EXPECT_EQ(nested_offsets->ElementIDRangeOfRow(0), std::make_pair(0, 2));
    EXPECT_EQ(nested_offsets->ElementIDRangeOfRow(1), std::make_pair(2, 2));
    EXPECT_EQ(nested_offsets->ElementIDRangeOfRow(2), std::make_pair(2, 2));

    FieldMeta vectors(FieldName("s[vectors]"),
                      FieldId(102),
                      DataType::VECTOR_ARRAY,
                      DataType::VECTOR_FLOAT,
                      2,
                      knowhere::metric::L2,
                      true,
                      true);
    auto vector_values = std::make_shared<arrow::BinaryBuilder>();
    arrow::ListBuilder vector_rows(
        arrow::default_memory_pool(), vector_values, GetArrowDataType(vectors));
    ASSERT_TRUE(vector_rows.Append().ok());
    ASSERT_TRUE(vector_values->AppendNull().ok());
    const float one_vector[2] = {1.0F, 2.0F};
    ASSERT_TRUE(vector_values
                    ->Append(reinterpret_cast<const uint8_t*>(one_vector),
                             sizeof(one_vector))
                    .ok());
    ASSERT_TRUE(vector_values->AppendNull().ok());
    ASSERT_TRUE(vector_rows.AppendNull().ok());
    ASSERT_TRUE(vector_rows.Append().ok());
    std::shared_ptr<arrow::Array> vector_array;
    ASSERT_TRUE(vector_rows.Finish(&vector_array).ok());
    auto vector_offsets = build_offsets(vectors, vector_array);
    EXPECT_EQ(vector_offsets->ElementIDRangeOfRow(0), std::make_pair(0, 3));
    EXPECT_EQ(vector_offsets->ElementIDRangeOfRow(1), std::make_pair(3, 3));
    EXPECT_EQ(vector_offsets->ElementIDRangeOfRow(2), std::make_pair(3, 3));
}

TEST(ArrayValue, SealedStorageV3RetrieveNestedArrayFromMemoryChunk) {
    RunStorageV3SealedRetrieve(false, false);
}

TEST(ArrayValue, SealedStorageV3RetrieveNestedArrayFromMmapChunk) {
    RunStorageV3SealedRetrieve(true, false);
}

TEST(ArrayValue, LazyManifestTakeFromMemoryChunk) {
    RunStorageV3SealedRetrieve(false, false, true);
}

TEST(ArrayValue, LazyManifestTakeFromMmapChunk) {
    RunStorageV3SealedRetrieve(true, false, true);
}

TEST(ArrayValue, SealedStorageV3TakeNestedArray) {
    RunStorageV3SealedRetrieve(false, true);
}

TEST(ArrayValue, GrowingStorageV3LoadsNativeListArray) {
    RunStorageV3SealedRetrieve(false, false, false, true);
}

TEST(ArrayValue, GrowingStorageV3LoadsElementNullableVectorArray) {
    proto::schema::CollectionSchema schema_proto;
    schema_proto.set_name("nullable_vector_array_v3");
    auto add_i64 = [&](int64_t id, const char* name, bool primary = false) {
        auto* field = schema_proto.add_fields();
        field->set_fieldid(id);
        field->set_name(name);
        field->set_data_type(proto::schema::Int64);
        field->set_is_primary_key(primary);
    };
    add_i64(RowFieldID.get(), "RowID");
    add_i64(TimestampFieldID.get(), "Timestamp");
    add_i64(100, "pk", true);
    auto* vector_field = schema_proto.add_fields();
    vector_field->set_fieldid(101);
    vector_field->set_name("profile[embeddings]");
    vector_field->set_data_type(proto::schema::ArrayOfVector);
    vector_field->set_element_type(proto::schema::FloatVector);
    vector_field->set_nullable(true);
    vector_field->set_element_nullable(true);
    auto* dim = vector_field->add_type_params();
    dim->set_key("dim");
    dim->set_value("2");
    auto schema = Schema::ParseFrom(schema_proto);
    const auto path =
        (std::filesystem::temp_directory_path() /
         ("milvus_nullable_vector_v3_" +
          std::to_string(
              std::chrono::steady_clock::now().time_since_epoch().count())))
            .string();
    ScopedDirectoryCleanup cleanup(path);
    auto i64 = [](std::initializer_list<int64_t> values) {
        arrow::Int64Builder builder;
        for (auto value : values) {
            EXPECT_TRUE(builder.Append(value).ok());
        }
        std::shared_ptr<arrow::Array> result;
        EXPECT_TRUE(builder.Finish(&result).ok());
        return result;
    };
    arrow::ListBuilder list(arrow::default_memory_pool(),
                            std::make_shared<arrow::BinaryBuilder>());
    auto* values = static_cast<arrow::BinaryBuilder*>(list.value_builder());
    const float vector[] = {1.0F, 2.0F};
    ASSERT_TRUE(list.Append().ok());
    ASSERT_TRUE(values->AppendNull().ok());
    ASSERT_TRUE(
        values->Append(reinterpret_cast<const uint8_t*>(vector), sizeof(vector))
            .ok());
    ASSERT_TRUE(list.AppendNull().ok());
    ASSERT_TRUE(list.Append().ok());
    std::shared_ptr<arrow::Array> vectors;
    ASSERT_TRUE(list.Finish(&vectors).ok());
    const std::unordered_map<FieldId, std::shared_ptr<arrow::Array>> columns = {
        {RowFieldID, i64({10, 11, 12})},
        {TimestampFieldID, i64({20, 21, 22})},
        {FieldId(100), i64({30, 31, 32})},
        {FieldId(101), vectors},
    };
    arrow::ArrayVector ordered;
    for (const auto& id : schema->get_field_ids()) {
        ordered.push_back(columns.at(id));
    }
    auto batch = arrow::RecordBatch::Make(
        schema->ConvertToLoonArrowSchema(), 3, ordered);
    auto version = test::WriteRecordBatchesToV3(
        schema, path, {batch}, test::GenerateColumnGroupPattern(schema));
    ASSERT_GT(version, 0);
    proto::segcore::SegmentLoadInfo load_info;
    load_info.set_collectionid(1);
    load_info.set_partitionid(2);
    load_info.set_segmentid(3);
    load_info.set_storageversion(STORAGE_V3);
    load_info.set_num_of_rows(3);
    load_info.set_manifest_path("{\"base_path\":\"" + path +
                                "\",\"ver\":" + std::to_string(version) + "}");
    load_info.set_insert_channel("nullable-vector-v3-test");
    auto segment = segcore::CreateGrowingSegment(
        schema, empty_index_meta, load_info.segmentid());
    segment->SetLoadInfo(load_info);
    milvus::tracer::TraceContext trace_ctx;
    ASSERT_NO_THROW(segment->Load(trace_ctx, nullptr));
    const std::vector<int64_t> offsets{0, 1, 2};
    auto result = segment->bulk_subscript(
        nullptr, FieldId(101), offsets.data(), offsets.size());
    ASSERT_NE(result, nullptr);
    const auto& output = result->vectors().vector_array();
    ASSERT_EQ(output.data_size(), 3);
    EXPECT_EQ(output.data(0).valid_data_size(), 2);
    EXPECT_FALSE(output.data(0).valid_data(0));
    EXPECT_TRUE(output.data(0).valid_data(1));
    EXPECT_EQ(output.data(0).float_vector().data_size(), 2);
    EXPECT_FALSE(GetFieldDataRowValidData(*result)[1]);
    EXPECT_EQ(output.data(2).valid_data_size(), 0);
}

TEST(ColumnarArrayChunk, RejectsMalformedSchema) {
    proto::schema::TypeSchema missing_leaf;
    missing_leaf.mutable_array_element();
    ASSERT_ANY_THROW(ArrayValue::FromProto(IntArrayRow({1}), missing_leaf));

    auto nested = LeafArrayType(proto::schema::DataType::Array);
    ASSERT_ANY_THROW(ArrayValue::FromProto(IntArrayRow({1}), nested));

    arrow::BinaryBuilder null_builder;
    ASSERT_TRUE(null_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> null_array;
    ASSERT_TRUE(null_builder.Finish(&null_array).ok());
    ColumnarArrayChunkWriter non_nullable_writer(
        LeafArrayType(proto::schema::DataType::Int32));
    ASSERT_ANY_THROW(
        non_nullable_writer.calculate_size(arrow::ArrayVector{null_array}));

    arrow::BinaryBuilder empty_payload_builder;
    ASSERT_TRUE(empty_payload_builder.Append("", 0).ok());
    std::shared_ptr<arrow::Array> empty_payload_array;
    ASSERT_TRUE(empty_payload_builder.Finish(&empty_payload_array).ok());
    ColumnarArrayChunkWriter nullable_writer(
        LeafArrayType(proto::schema::DataType::Int32, true));
    ASSERT_ANY_THROW(nullable_writer.calculate_size(
        arrow::ArrayVector{empty_payload_array}));

    auto type_with_non_nullable_child =
        NestedArrayType(LeafArrayType(proto::schema::DataType::Int32), true);
    auto row_with_null_child =
        NestedArrayRow(proto::schema::DataType::Int32, {ScalarFieldProto{}});
    ASSERT_ANY_THROW(ArrayValue::FromProto(row_with_null_child,
                                           type_with_non_nullable_child));
}

TEST(ColumnarArrayChunk, RejectsNonemptyNullLargeListAndListView) {
    FieldMeta field(FieldName("native_array"),
                    FieldId(100),
                    DataType::ARRAY,
                    DataType::INT8,
                    true,
                    true,
                    std::nullopt);
    arrow::Int8Builder child_builder;
    ASSERT_TRUE(child_builder.Append(9).ok());
    std::shared_ptr<arrow::Array> child;
    ASSERT_TRUE(child_builder.Finish(&child).ok());

    const int64_t large_offsets[] = {0, 1};
    auto large_list = std::make_shared<arrow::LargeListArray>(
        arrow::large_list(arrow::field("item", arrow::int8(), true)),
        1,
        arrow::Buffer::FromString(
            std::string(reinterpret_cast<const char*>(large_offsets),
                        sizeof(large_offsets))),
        child,
        arrow::Buffer::FromString(std::string(1, '\0')),
        1);
    EXPECT_ANY_THROW(create_chunk(field, {large_list}));

    const int32_t view_offsets[] = {0};
    const int32_t view_sizes[] = {1};
    auto list_view = std::make_shared<arrow::ListViewArray>(
        arrow::list_view(arrow::field("item", arrow::int8(), true)),
        1,
        arrow::Buffer::FromString(std::string(
            reinterpret_cast<const char*>(view_offsets), sizeof(view_offsets))),
        arrow::Buffer::FromString(std::string(
            reinterpret_cast<const char*>(view_sizes), sizeof(view_sizes))),
        child,
        arrow::Buffer::FromString(std::string(1, '\0')),
        1);
    EXPECT_ANY_THROW(create_chunk(field, {list_view}));
}

TEST(ColumnarArrayChunk, RejectsShortArrowLeafAndListBuffers) {
    const int32_t list_offsets[] = {0, 1};
    auto list_offsets_buffer = arrow::Buffer::FromString(std::string(
        reinterpret_cast<const char*>(list_offsets), sizeof(list_offsets)));

    auto short_fixed_data = arrow::ArrayData::Make(
        arrow::int32(),
        1,
        {nullptr, arrow::Buffer::FromString(std::string(2, '\0'))});
    auto fixed_child = arrow::MakeArray(short_fixed_data);
    auto fixed_list = std::make_shared<arrow::ListArray>(
        arrow::list(arrow::field("item", arrow::int32(), false)),
        1,
        list_offsets_buffer,
        fixed_child);
    ColumnarArrayChunkWriter fixed_writer(
        LeafArrayType(proto::schema::DataType::Int32));
    EXPECT_ANY_THROW(fixed_writer.calculate_size({fixed_list}));

    const int32_t string_offsets[] = {0, 4};
    auto short_string_data = arrow::ArrayData::Make(
        arrow::utf8(),
        1,
        {nullptr,
         arrow::Buffer::FromString(
             std::string(reinterpret_cast<const char*>(string_offsets),
                         sizeof(string_offsets))),
         arrow::Buffer::FromString("x")});
    auto string_child = arrow::MakeArray(short_string_data);
    auto string_list = std::make_shared<arrow::ListArray>(
        arrow::list(arrow::field("item", arrow::utf8(), false)),
        1,
        list_offsets_buffer,
        string_child);
    ColumnarArrayChunkWriter string_writer(
        LeafArrayType(proto::schema::DataType::VarChar));
    EXPECT_ANY_THROW(string_writer.calculate_size({string_list}));

    arrow::Int32Builder child_builder;
    ASSERT_TRUE(child_builder.Append(7).ok());
    std::shared_ptr<arrow::Array> valid_child;
    ASSERT_TRUE(child_builder.Finish(&valid_child).ok());
    auto short_list = std::make_shared<arrow::ListArray>(
        arrow::list(arrow::field("item", arrow::int32(), false)),
        1,
        arrow::Buffer::FromString(std::string(
            reinterpret_cast<const char*>(list_offsets), sizeof(int32_t))),
        valid_child);
    ColumnarArrayChunkWriter list_writer(
        LeafArrayType(proto::schema::DataType::Int32));
    EXPECT_ANY_THROW(list_writer.calculate_size({short_list}));
}

TEST(ColumnarArrayChunk, ClassifiesMalformedArrowInputAsDataFormatBroken) {
    auto expect_broken = [](const std::shared_ptr<arrow::Array>& array,
                            const proto::schema::TypeSchema& type) {
        ColumnarArrayChunkWriter writer(type);
        try {
            writer.calculate_size({array});
            FAIL() << "malformed Arrow array was accepted";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
        }
    };
    const int32_t empty_offsets[] = {0, 0};
    const int32_t one_offsets[] = {0, 1};
    auto offsets_buffer = [](const int32_t* offsets) {
        return arrow::Buffer::FromString(std::string(
            reinterpret_cast<const char*>(offsets), 2 * sizeof(int32_t)));
    };
    const auto null_bitmap = arrow::Buffer::FromString(std::string(1, '\0'));

    arrow::Int8Builder int8_builder;
    std::shared_ptr<arrow::Array> empty_child;
    ASSERT_TRUE(int8_builder.Finish(&empty_child).ok());
    auto null_row =
        std::make_shared<arrow::ListArray>(arrow::list(arrow::int8()),
                                           1,
                                           offsets_buffer(empty_offsets),
                                           empty_child,
                                           null_bitmap,
                                           1);
    expect_broken(null_row, LeafArrayType(proto::schema::DataType::Int8));

    ASSERT_TRUE(int8_builder.Append(7).ok());
    std::shared_ptr<arrow::Array> child;
    ASSERT_TRUE(int8_builder.Finish(&child).ok());
    auto null_with_values =
        std::make_shared<arrow::ListArray>(arrow::list(arrow::int8()),
                                           1,
                                           offsets_buffer(one_offsets),
                                           child,
                                           null_bitmap,
                                           1);
    expect_broken(null_with_values,
                  LeafArrayType(proto::schema::DataType::Int8, true));

    arrow::Int16Builder int16_builder;
    ASSERT_TRUE(int16_builder.Append(7).ok());
    std::shared_ptr<arrow::Array> wrong_child;
    ASSERT_TRUE(int16_builder.Finish(&wrong_child).ok());
    auto wrong_leaf =
        std::make_shared<arrow::ListArray>(arrow::list(arrow::int16()),
                                           1,
                                           offsets_buffer(one_offsets),
                                           wrong_child);
    expect_broken(wrong_leaf, LeafArrayType(proto::schema::DataType::Int8));

    ASSERT_TRUE(int8_builder.AppendNull().ok());
    std::shared_ptr<arrow::Array> null_child;
    ASSERT_TRUE(int8_builder.Finish(&null_child).ok());
    auto null_leaf = std::make_shared<arrow::ListArray>(
        arrow::list(arrow::int8()), 1, offsets_buffer(one_offsets), null_child);
    expect_broken(null_leaf, LeafArrayType(proto::schema::DataType::Int8));
}

}  // namespace
}  // namespace milvus
