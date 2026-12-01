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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// either express or implied. See the License for the specific
// language governing permissions and limitations under the License.

#pragma once

#include <chrono>
#include <filesystem>
#include "common/VectorArray.h"
#include "test_utils/ManifestTestUtil.h"
#include "test_utils/storage_test_utils.h"

namespace milvus::segcore::reader {
// Preserve both row and element validity when constructing native Arrow lists.
inline void
AppendReaderTestList(arrow::ListBuilder& builder,
                     const proto::schema::ScalarField& row) {
    AssertInfo(builder.Append().ok(), "append test list");
    auto* values = builder.value_builder();
    auto valid = [&](int i) {
        return row.valid_data_size() == 0 || row.valid_data(i);
    };
    auto append = [&](const auto& data) {
        for (int i = 0; i < data.size(); ++i) {
            if (!valid(i)) {
                AssertInfo(values->AppendNull().ok(), "append NULL element");
                continue;
            }
            if constexpr (std::is_same_v<std::decay_t<decltype(data.Get(i))>,
                                         std::string>) {
                auto* strings = dynamic_cast<arrow::StringBuilder*>(values);
                AssertInfo(strings && strings->Append(data.Get(i)).ok(),
                           "append test string");
            } else {
                auto scalar = arrow::MakeScalar(values->type(), data.Get(i));
                AssertInfo(scalar.ok(),
                           "construct test scalar: {}",
                           scalar.status().ToString());
                AssertInfo(values->AppendScalar(*scalar.ValueOrDie()).ok(),
                           "append test scalar");
            }
        }
    };
    if (row.has_array_data()) {
        auto* children = dynamic_cast<arrow::ListBuilder*>(values);
        AssertInfo(children, "expected nested list builder");
        for (int i = 0; i < row.array_data().data_size(); ++i) {
            if (valid(i))
                AppendReaderTestList(*children, row.array_data().data(i));
            else
                AssertInfo(children->AppendNull().ok(), "append NULL list");
        }
    } else if (row.has_long_data())
        append(row.long_data().data());
    else if (row.has_string_data())
        append(row.string_data().data());
    else if (row.has_int_data())
        append(row.int_data().data());
    else if (row.has_bool_data())
        append(row.bool_data().data());
    else if (row.has_float_data())
        append(row.float_data().data());
    else if (row.has_double_data())
        append(row.double_data().data());
    else
        AssertInfo(false, "test array requires a typed payload");
}

// Use the real V3 writer for native lists, which V1 cannot represent. Keep the
// temporary manifest alive throughout the sealed segment lifetime.
inline std::shared_ptr<segcore::SegmentSealed>
CreateReaderTestSealed(const SchemaPtr& schema,
                       const segcore::GeneratedData& data) {
    bool native = false;
    for (const auto& [id, field] : schema->get_fields())
        native = native || field.is_native_list_array();
    if (!native)
        return CreateSealedWithFieldDataLoaded(schema, data);
    const auto count = data.row_ids_.size();
    const auto path =
        (std::filesystem::temp_directory_path() /
         ("scalar-native-array-" +
          std::to_string(
              std::chrono::steady_clock::now().time_since_epoch().count())))
            .string();
    auto cleanup = std::shared_ptr<const std::string>(
        new std::string(path), [](const std::string* value) {
            std::filesystem::remove_all(*value);
            delete value;
        });
    auto& config = segcore::SegcoreConfig::default_config();
    const auto lazy = config.get_lazy_column_group_enabled();
    config.set_lazy_column_group_enabled(false);
    auto restore_lazy =
        folly::makeGuard([&] { config.set_lazy_column_group_enabled(lazy); });
    // Preserve the fixture's field metadata and add V3 system columns.
    auto load_schema = std::make_shared<Schema>(*schema);
    for (auto [id, name] : {std::pair{RowFieldID, "RowID"},
                            std::pair{TimestampFieldID, "Timestamp"}}) {
        if (!load_schema->get_fields().count(id))
            load_schema->AddField(FieldMeta(
                FieldName(name), id, DataType::INT64, false, std::nullopt));
    }
    arrow::ArrayVector columns;
    for (auto id : load_schema->get_field_ids()) {
        const auto& meta = (*load_schema)[id];
        auto builder = storage::CreateArrowBuilder(meta);
        if (id == RowFieldID || id == TimestampFieldID) {
            auto* integers = dynamic_cast<arrow::Int64Builder*>(builder.get());
            AssertInfo(integers, "expected system INT64 field");
            for (size_t i = 0; i < count; ++i)
                AssertInfo(integers
                               ->Append(id == RowFieldID ? data.row_ids_[i]
                                                         : data.timestamps_[i])
                               .ok(),
                           "append test system value");
        } else {
            const proto::schema::FieldData* column = nullptr;
            for (const auto& field : data.raw_->fields_data())
                if (field.field_id() == id.get())
                    column = &field;
            AssertInfo(column, "missing test field {}", id.get());
            const auto& valid = meta.get_data_type() == DataType::VECTOR_ARRAY
                                    ? column->vectors().valid_data()
                                    : column->scalars().valid_data();
            for (size_t row = 0; row < count; ++row) {
                if (valid.size() && !valid.Get(row)) {
                    AssertInfo(builder->AppendNull().ok(), "append NULL row");
                } else if (meta.get_data_type() == DataType::ARRAY) {
                    auto* lists =
                        dynamic_cast<arrow::ListBuilder*>(builder.get());
                    AssertInfo(lists, "expected native list builder");
                    AppendReaderTestList(
                        *lists, column->scalars().array_data().data(row));
                } else if (meta.get_data_type() == DataType::VECTOR_ARRAY) {
                    VectorArray value(
                        column->vectors().vector_array().data(row),
                        meta.is_element_nullable());
                    storage::AddPayloadToArrowBuilder(
                        builder,
                        {DataType::VECTOR_ARRAY,
                         reinterpret_cast<const uint8_t*>(&value),
                         nullptr,
                         1,
                         std::nullopt,
                         false});
                } else {
                    // Native-list fixtures only have an INT64 primary key.
                    auto* integers =
                        dynamic_cast<arrow::Int64Builder*>(builder.get());
                    AssertInfo(integers, "expected test INT64 primary key");
                    AssertInfo(
                        integers
                            ->Append(column->scalars().long_data().data(row))
                            .ok(),
                        "append test primary key");
                }
            }
        }
        std::shared_ptr<arrow::Array> array;
        AssertInfo(builder->Finish(&array).ok(), "finish test column");
        columns.push_back(std::move(array));
    }
    auto batch = arrow::RecordBatch::Make(
        load_schema->ConvertToLoonArrowSchema(), count, std::move(columns));
    const auto version = test::WriteRecordBatchesToV3(
        load_schema,
        path,
        {batch},
        test::GenerateColumnGroupPattern(load_schema));
    proto::segcore::SegmentLoadInfo load;
    load.set_collectionid(1);
    load.set_partitionid(2);
    load.set_segmentid(3);
    load.set_storageversion(STORAGE_V3);
    load.set_num_of_rows(count);
    load.set_manifest_path("{\"base_path\":\"" + path +
                           "\",\"ver\":" + std::to_string(version) + "}");
    load.set_insert_channel("scalar-recursive-array-test");
    auto sealed = std::shared_ptr<segcore::SegmentSealed>(
        segcore::CreateSealedSegment(load_schema, empty_index_meta, 3)
            .release(),
        [cleanup](segcore::SegmentSealed* segment) { delete segment; });
    sealed->SetLoadInfo(load);
    milvus::tracer::TraceContext trace;
    sealed->Load(trace, nullptr);
    return sealed;
}
}  // namespace milvus::segcore::reader
