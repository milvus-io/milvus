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

#include "mmap/ColumnGetter.h"
#include "mmap/VortexColumn.h"

#include <array>
#include <cstdint>
#include <cmath>
#include <exception>
#include <filesystem>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <vector>
#include <unistd.h>

#include "arrow/api.h"
#include "arrow/array/concatenate.h"
#include "arrow/filesystem/localfs.h"
#include "arrow/util/base64.h"
#include "folly/ScopeGuard.h"
#include "common/ChunkWriter.h"
#include "common/Common.h"
#include "common/FieldMeta.h"
#include "common/Geometry.h"
#include "common/OpContext.h"
#include "common/StructElementOffsets.h"
#include "gtest/gtest.h"
#include "mmap/ChunkedColumnFilter.h"
#include "mmap/SparseVortexFileSystem.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/column_group_writer.h"
#include "milvus-storage/format/vortex/vortex_translator.h"
#include "milvus-storage/format/vortex/vortex_types.h"
#include "milvus-storage/format/vortex/vortex_writer.h"
#include "milvus-storage/properties.h"
#include "storage/KeyRetriever.h"
#include "storage/Util.h"
#include "common/TypesPlanPb.h"

namespace milvus {
namespace {

constexpr int64_t kIntFieldId = 101;
constexpr int64_t kStringFieldId = 102;
constexpr int64_t kNullableFieldIdBase = 200;
constexpr int64_t kNormalizedFieldIdBase = 300;
constexpr int64_t kNullableRows = 16;

TEST(SparseVortexFileSystemTest, DisjointWritesPreserveCachedReads) {
    const std::string path = "concurrent-cells.vortex";
    auto fs = MakeSparseVortexFileSystem(path, {});
    auto file_result = milvus_storage::vortex::GetVortexRangeFile(fs, path);
    ASSERT_TRUE(file_result.ok());
    auto file = std::move(file_result).ValueOrDie();
    constexpr int64_t cell_size = 4096;
    file->Resize(2 * cell_size);
    const std::string cached(cell_size, 'c');
    auto cached_data = arrow::Buffer::FromString(cached);
    auto cold_data = arrow::Buffer::FromString(std::string(cell_size, 'w'));
    ASSERT_TRUE(file->WriteAt(0, cached_data).ok());

    std::promise<void> start;
    auto ready = start.get_future().share();
    auto writer = std::async(std::launch::async, [&] {
        ready.wait();
        for (int i = 0; i < 100; ++i) {
            auto status = file->WriteAt(cell_size, cold_data);
            if (!status.ok()) {
                return status;
            }
        }
        return arrow::Status::OK();
    });
    auto reader = std::async(std::launch::async, [&] {
        ready.wait();
        std::string copied(cell_size, '\0');
        for (int i = 0; i < 100; ++i) {
            auto view = file->ReadAt(0, cell_size);
            if (!view.ok() || (*view)->ToString() != cached) {
                return false;
            }
            auto count = file->ReadAt(0, cell_size, copied.data());
            if (!count.ok() || *count != cell_size || copied != cached) {
                return false;
            }
        }
        return true;
    });
    start.set_value();
    EXPECT_TRUE(writer.get().ok());
    EXPECT_TRUE(reader.get());
    file->Punch(cell_size, cell_size);
    auto view = file->ReadAt(0, cell_size);
    ASSERT_TRUE(view.ok());
    EXPECT_EQ((*view)->ToString(), cached);
}

bool
IsScanRowValid(const ColumnInterface::ScanBatch& batch, int64_t offset) {
    return !batch.validity || batch.validity[offset];
}

std::shared_ptr<arrow::Schema>
MakeSchema() {
    return arrow::schema({
        arrow::field(std::to_string(kIntFieldId), arrow::int32(), false),
        arrow::field(std::to_string(kStringFieldId), arrow::utf8(), false),
    });
}

std::shared_ptr<arrow::RecordBatch>
MakeRecordBatch(int64_t begin, int64_t count) {
    arrow::Int32Builder int_builder;
    arrow::StringBuilder string_builder;
    EXPECT_TRUE(int_builder.Reserve(count).ok());
    EXPECT_TRUE(string_builder.Reserve(count).ok());
    for (int64_t i = begin; i < begin + count; ++i) {
        EXPECT_TRUE(int_builder.Append(static_cast<int32_t>(i * 10)).ok());
        auto value = "v" + std::to_string(i);
        EXPECT_TRUE(string_builder.Append(value).ok());
    }

    std::shared_ptr<arrow::Array> int_array;
    std::shared_ptr<arrow::Array> string_array;
    EXPECT_TRUE(int_builder.Finish(&int_array).ok());
    EXPECT_TRUE(string_builder.Finish(&string_array).ok());
    return arrow::RecordBatch::Make(
        MakeSchema(), count, {std::move(int_array), std::move(string_array)});
}

milvus_storage::api::Properties
MakeProperties() {
    milvus_storage::api::Properties properties;
    properties[PROPERTY_FS_STORAGE_TYPE] = std::string("local");
    properties[PROPERTY_FS_ROOT_PATH] = std::string("/");
    return properties;
}

void
CheckSparseVortexFileBacking(SparseVortexFileBacking backing) {
    const auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_sparse_fs_test_" + std::to_string(::getpid()) + "_" +
         std::to_string(static_cast<int>(backing)));
    std::filesystem::create_directories(dir);
    const auto file_path = dir / "sparse.vx";
    const std::string logical_path = "sparse-test.vx";

    SparseVortexFileSystemOptions options;
    options.backing = backing;
    options.file_path = file_path.string();
    options.mmap_populate = true;
    auto fs = MakeSparseVortexFileSystem(logical_path, std::move(options));
    auto range_result =
        milvus_storage::vortex::GetVortexRangeFile(fs, logical_path);
    ASSERT_TRUE(range_result.ok()) << range_result.status().ToString();
    auto range_file = std::move(range_result).ValueOrDie();

    range_file->Resize(4096);
    if (backing == SparseVortexFileBacking::Memory) {
        ASSERT_FALSE(std::filesystem::exists(file_path));
    } else {
        ASSERT_TRUE(std::filesystem::exists(file_path));
    }
    auto status = range_file->WriteAt(128, arrow::Buffer::FromString("abc"));
    ASSERT_TRUE(status.ok()) << status.ToString();

    std::array<char, 3> out{};
    auto read_result = range_file->ReadAt(128, out.size(), out.data());
    ASSERT_TRUE(read_result.ok()) << read_result.status().ToString();
    ASSERT_EQ(read_result.ValueOrDie(), static_cast<int64_t>(out.size()));
    ASSERT_EQ(std::string(out.data(), out.size()), "abc");

    range_file->Punch(128, out.size());
    out.fill('\1');
    read_result = range_file->ReadAt(128, out.size(), out.data());
    ASSERT_TRUE(read_result.ok()) << read_result.status().ToString();
    ASSERT_EQ(read_result.ValueOrDie(), static_cast<int64_t>(out.size()));
    ASSERT_EQ(std::string(out.data(), out.size()), std::string(out.size(), 0));

    status = range_file->WriteAt(128, arrow::Buffer::FromString("abc"));
    ASSERT_TRUE(status.ok()) << status.ToString();
    auto buffer_result = range_file->ReadAt(128, out.size());
    ASSERT_TRUE(buffer_result.ok()) << buffer_result.status().ToString();
    auto buffer = std::move(buffer_result).ValueOrDie();
    auto input_result = fs->OpenInputFile(logical_path);
    ASSERT_TRUE(input_result.ok()) << input_result.status().ToString();
    auto input = std::move(input_result).ValueOrDie();
    fs.reset();
    ASSERT_FALSE(std::filesystem::exists(file_path));

    SparseVortexFileSystemOptions replacement_options;
    replacement_options.backing = backing;
    replacement_options.file_path = file_path.string();
    auto replacement = MakeSparseVortexFileSystem(
        logical_path, std::move(replacement_options));

    out.fill('\0');
    read_result = range_file->ReadAt(128, out.size(), out.data());
    ASSERT_TRUE(read_result.ok()) << read_result.status().ToString();
    ASSERT_EQ(read_result.ValueOrDie(), static_cast<int64_t>(out.size()));
    ASSERT_EQ(std::string(out.data(), out.size()), "abc");
    range_file.reset();
    out.fill('\0');
    read_result = input->ReadAt(128, out.size(), out.data());
    ASSERT_TRUE(read_result.ok()) << read_result.status().ToString();
    ASSERT_EQ(read_result.ValueOrDie(), static_cast<int64_t>(out.size()));
    ASSERT_EQ(std::string(out.data(), out.size()), "abc");
    input.reset();
    EXPECT_EQ(buffer->ToString(), "abc");
    buffer.reset();
    EXPECT_EQ(std::filesystem::exists(file_path),
              backing != SparseVortexFileBacking::Memory);
    replacement.reset();
    EXPECT_FALSE(std::filesystem::exists(file_path));
    std::filesystem::remove_all(dir);
}

VortexColumn::FileInfo
WriteVortexFile(const std::string& path,
                const std::shared_ptr<arrow::Schema>& schema,
                const milvus_storage::api::Properties& properties,
                int64_t begin = 0) {
    auto fs = std::make_shared<arrow::fs::LocalFileSystem>();
    auto writer_result = milvus_storage::vortex::VortexFileWriter::Open(
        fs,
        schema,
        path,
        std::make_shared<const milvus_storage::api::Properties>(properties));
    EXPECT_TRUE(writer_result.ok()) << writer_result.status().ToString();
    if (!writer_result.ok()) {
        return {};
    }
    auto writer = std::move(writer_result).ValueOrDie();
    EXPECT_TRUE(writer->Write(MakeRecordBatch(begin, 8)).ok());
    EXPECT_TRUE(writer->Write(MakeRecordBatch(begin + 8, 8)).ok());
    EXPECT_TRUE(writer->Flush().ok());
    auto close_result = writer->Close();
    EXPECT_TRUE(close_result.ok());
    return std::move(close_result).ValueOrDie();
}

VortexColumn::FileInfo
WriteVortexBatches(
    const std::string& path,
    const std::shared_ptr<arrow::Schema>& schema,
    const milvus_storage::api::Properties& properties,
    const std::vector<std::shared_ptr<arrow::RecordBatch>>& batches) {
    auto fs = std::make_shared<arrow::fs::LocalFileSystem>();
    auto writer_result = milvus_storage::vortex::VortexFileWriter::Open(
        fs,
        schema,
        path,
        std::make_shared<const milvus_storage::api::Properties>(properties));
    EXPECT_TRUE(writer_result.ok()) << writer_result.status().ToString();
    if (!writer_result.ok()) {
        return {};
    }
    auto writer = std::move(writer_result).ValueOrDie();
    for (const auto& batch : batches) {
        EXPECT_TRUE(writer->Write(batch).ok());
    }
    EXPECT_TRUE(writer->Flush().ok());
    auto close_result = writer->Close();
    EXPECT_TRUE(close_result.ok());
    if (!close_result.ok()) {
        return {};
    }
    return std::move(close_result).ValueOrDie();
}

std::vector<int32_t>
CollectIntScanValues(VortexColumn& column, int64_t start, int64_t length) {
    auto options = ColumnInterface::ScanOptions::ForData(
        start, ColumnInterface::TargetType::Int32);

    auto result = column.Scan(nullptr, options);
    EXPECT_NE(result, nullptr);
    std::vector<int32_t> values;
    if (result == nullptr) {
        return values;
    }

    int64_t processed = 0;
    while (processed < length) {
        ColumnInterface::ScanBatch batch;
        EXPECT_TRUE(result->Next(length - processed,
                                 ColumnInterface::ScanReadMode::DataAndValidity,
                                 &batch));
        const auto* data = batch.values.data_as<int32_t>();
        values.insert(values.end(), data, data + batch.size);
        processed += batch.size;
    }
    return values;
}

std::vector<std::string>
CollectStringScanValues(VortexColumn& column, int64_t start, int64_t length) {
    auto options = ColumnInterface::ScanOptions::ForData(
        start, ColumnInterface::TargetType::StringView);

    auto result = column.Scan(nullptr, options);
    EXPECT_NE(result, nullptr);
    std::vector<std::string> values;
    if (result == nullptr) {
        return values;
    }

    int64_t processed = 0;
    while (processed < length) {
        ColumnInterface::ScanBatch batch;
        EXPECT_TRUE(result->Next(length - processed,
                                 ColumnInterface::ScanReadMode::DataAndValidity,
                                 &batch));
        const auto* data = batch.values.data_as<std::string_view>();
        for (int64_t i = 0; i < batch.size; ++i) {
            values.emplace_back(data[i]);
        }
        processed += batch.size;
    }
    return values;
}

std::vector<int64_t>
CollectFilteredRowIdPayload(VortexColumn& column,
                            const ColumnInterface::ScanOptions& options,
                            int64_t length) {
    auto result = column.Scan(nullptr, options);
    EXPECT_NE(result, nullptr);
    std::vector<int64_t> row_ids;
    if (result == nullptr) {
        return row_ids;
    }

    ColumnInterface::ScanBatch batch;
    EXPECT_TRUE(result->Next(
        length, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_TRUE(batch.values.empty());
    EXPECT_EQ(batch.size, static_cast<int64_t>(batch.row_ids.size()));
    for (size_t i = 0; i < batch.row_ids.size(); ++i) {
        if (i > 0) {
            EXPECT_LE(batch.row_ids[i - 1], batch.row_ids[i]);
        }
    }
    row_ids.insert(row_ids.end(), batch.row_ids.begin(), batch.row_ids.end());
    return row_ids;
}

proto::plan::GenericValue
IntValue(int64_t value) {
    proto::plan::GenericValue generic_value;
    generic_value.set_int64_val(value);
    return generic_value;
}

proto::plan::GenericValue
StringValue(std::string_view value) {
    proto::plan::GenericValue generic_value;
    generic_value.set_string_val(std::string(value));
    return generic_value;
}

bool
ExpectedValid(int64_t row) {
    return row % 4 != 1;
}

std::string
ExpectedString(DataType type, int64_t row);

bool
IsVortexStringPushdownType(DataType type) {
    return type == DataType::STRING || type == DataType::VARCHAR;
}

void
CheckNullableFilteredScanReturnsValidity(VortexColumn& column, DataType type) {
    const auto value = StringValue(ExpectedString(type, 8));
    auto options = ColumnInterface::ScanOptions::ForUnary(
        0, proto::plan::OpType::Equal, value);
    EXPECT_TRUE(column.SupportsScanPushdown(options));
    auto scan_result = column.Scan(nullptr, options);
    ASSERT_NE(scan_result, nullptr);

    std::vector<int64_t> row_ids;
    ColumnInterface::ScanBatch scan_batch;
    ASSERT_TRUE(
        scan_result->Next(kNullableRows,
                          ColumnInterface::ScanReadMode::DataAndValidity,
                          &scan_batch));
    EXPECT_TRUE(scan_batch.values.empty());
    EXPECT_EQ(scan_batch.size, static_cast<int64_t>(scan_batch.row_ids.size()));
    row_ids.insert(
        row_ids.end(), scan_batch.row_ids.begin(), scan_batch.row_ids.end());
    for (size_t i = 0; i < scan_batch.row_ids.size(); ++i) {
        if (i > 0) {
            EXPECT_LE(scan_batch.row_ids[i - 1], scan_batch.row_ids[i]);
        }
        const auto row = scan_batch.row_ids[i];
        EXPECT_EQ(IsScanRowValid(scan_batch, static_cast<int64_t>(i)),
                  ExpectedValid(row))
            << row;
    }
    EXPECT_EQ(row_ids, (std::vector<int64_t>{1, 5, 8, 9, 13}));

    auto offset_options = ColumnInterface::ScanOptions::ForUnary(
        3, proto::plan::OpType::Equal, value);
    EXPECT_EQ(CollectFilteredRowIdPayload(column, offset_options, 10),
              (std::vector<int64_t>{5, 8, 9}));
}

std::string
ExpectedString(DataType type, int64_t row) {
    switch (type) {
        case DataType::STRING:
            return "string_" + std::to_string(row);
        case DataType::VARCHAR:
            // Exercise a valid empty view immediately before a null.
            return row == 0 ? "" : "varchar_" + std::to_string(row);
        case DataType::TEXT:
            return "text_" + std::to_string(row);
        case DataType::JSON:
            return "{\"row\":" + std::to_string(row) + "}";
        case DataType::GEOMETRY:
            return "geometry_wkb_" + std::to_string(row);
        default:
            return {};
    }
}

FieldMeta
MakeNullableFieldMeta(FieldId field_id, DataType type) {
    auto name = FieldName("nullable_" + std::to_string(field_id.get()));
    switch (type) {
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            return FieldMeta(name, field_id, type, 256, true, std::nullopt);
        case DataType::ARRAY:
            return FieldMeta(name,
                             field_id,
                             type,
                             DataType::INT64,
                             true,
                             false,
                             std::nullopt);
        default:
            return FieldMeta(name, field_id, type, true, std::nullopt);
    }
}

std::shared_ptr<arrow::DataType>
ArrowTypeForNullableField(DataType type) {
    switch (type) {
        case DataType::BOOL:
            return arrow::boolean();
        case DataType::INT8:
            return arrow::int8();
        case DataType::INT16:
            return arrow::int16();
        case DataType::INT32:
            return arrow::int32();
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            return arrow::int64();
        case DataType::FLOAT:
            return arrow::float32();
        case DataType::DOUBLE:
            return arrow::float64();
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            return arrow::utf8();
        case DataType::JSON:
        case DataType::GEOMETRY:
            return arrow::binary();
        case DataType::ARRAY:
            return arrow::list(arrow::int64());
        default:
            return arrow::null();
    }
}

std::vector<DataType>
NullableLocalVortexTypes() {
    return {DataType::BOOL,
            DataType::INT8,
            DataType::INT16,
            DataType::INT32,
            DataType::INT64,
            DataType::FLOAT,
            DataType::DOUBLE,
            DataType::TIMESTAMPTZ,
            DataType::STRING,
            DataType::VARCHAR,
            DataType::TEXT,
            DataType::JSON,
            DataType::GEOMETRY,
            DataType::ARRAY};
}

std::shared_ptr<arrow::Schema>
MakeNullableSchema() {
    std::vector<std::shared_ptr<arrow::Field>> fields;
    auto types = NullableLocalVortexTypes();
    fields.reserve(types.size());
    for (size_t i = 0; i < types.size(); ++i) {
        const auto field_id = kNullableFieldIdBase + static_cast<int64_t>(i);
        fields.emplace_back(arrow::field(std::to_string(field_id),
                                         ArrowTypeForNullableField(types[i]),
                                         true));
    }
    return arrow::schema(std::move(fields));
}

std::shared_ptr<arrow::Array>
BuildNullableArray(DataType type, int64_t begin, int64_t count) {
    switch (type) {
        case DataType::BOOL: {
            arrow::BooleanBuilder builder;
            for (int64_t row = begin; row < begin + count; ++row) {
                if (!ExpectedValid(row)) {
                    EXPECT_TRUE(builder.AppendNull().ok());
                } else {
                    EXPECT_TRUE(builder.Append(row % 2 == 0).ok());
                }
            }
            std::shared_ptr<arrow::Array> array;
            EXPECT_TRUE(builder.Finish(&array).ok());
            return array;
        }
        case DataType::INT8: {
            arrow::Int8Builder builder;
            for (int64_t row = begin; row < begin + count; ++row) {
                if (!ExpectedValid(row)) {
                    EXPECT_TRUE(builder.AppendNull().ok());
                } else {
                    EXPECT_TRUE(
                        builder.Append(static_cast<int8_t>(row - 8)).ok());
                }
            }
            std::shared_ptr<arrow::Array> array;
            EXPECT_TRUE(builder.Finish(&array).ok());
            return array;
        }
        case DataType::INT16: {
            arrow::Int16Builder builder;
            for (int64_t row = begin; row < begin + count; ++row) {
                if (!ExpectedValid(row)) {
                    EXPECT_TRUE(builder.AppendNull().ok());
                } else {
                    EXPECT_TRUE(
                        builder.Append(static_cast<int16_t>(row * 10)).ok());
                }
            }
            std::shared_ptr<arrow::Array> array;
            EXPECT_TRUE(builder.Finish(&array).ok());
            return array;
        }
        case DataType::INT32: {
            arrow::Int32Builder builder;
            for (int64_t row = begin; row < begin + count; ++row) {
                if (!ExpectedValid(row)) {
                    EXPECT_TRUE(builder.AppendNull().ok());
                } else {
                    EXPECT_TRUE(
                        builder.Append(static_cast<int32_t>(row * 100)).ok());
                }
            }
            std::shared_ptr<arrow::Array> array;
            EXPECT_TRUE(builder.Finish(&array).ok());
            return array;
        }
        case DataType::INT64:
        case DataType::TIMESTAMPTZ: {
            arrow::Int64Builder builder;
            for (int64_t row = begin; row < begin + count; ++row) {
                if (!ExpectedValid(row)) {
                    EXPECT_TRUE(builder.AppendNull().ok());
                } else {
                    const auto value = type == DataType::TIMESTAMPTZ
                                           ? 1700000000000000LL + row
                                           : row * 1000;
                    EXPECT_TRUE(builder.Append(value).ok());
                }
            }
            std::shared_ptr<arrow::Array> array;
            EXPECT_TRUE(builder.Finish(&array).ok());
            return array;
        }
        case DataType::FLOAT: {
            arrow::FloatBuilder builder;
            for (int64_t row = begin; row < begin + count; ++row) {
                if (!ExpectedValid(row)) {
                    EXPECT_TRUE(builder.AppendNull().ok());
                } else {
                    EXPECT_TRUE(
                        builder.Append(static_cast<float>(row) * 1.5f).ok());
                }
            }
            std::shared_ptr<arrow::Array> array;
            EXPECT_TRUE(builder.Finish(&array).ok());
            return array;
        }
        case DataType::DOUBLE: {
            arrow::DoubleBuilder builder;
            for (int64_t row = begin; row < begin + count; ++row) {
                if (!ExpectedValid(row)) {
                    EXPECT_TRUE(builder.AppendNull().ok());
                } else {
                    EXPECT_TRUE(
                        builder.Append(static_cast<double>(row) * 2.25).ok());
                }
            }
            std::shared_ptr<arrow::Array> array;
            EXPECT_TRUE(builder.Finish(&array).ok());
            return array;
        }
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT: {
            arrow::StringBuilder builder;
            for (int64_t row = begin; row < begin + count; ++row) {
                if (!ExpectedValid(row)) {
                    EXPECT_TRUE(builder.AppendNull().ok());
                } else {
                    EXPECT_TRUE(builder.Append(ExpectedString(type, row)).ok());
                }
            }
            std::shared_ptr<arrow::Array> array;
            EXPECT_TRUE(builder.Finish(&array).ok());
            return array;
        }
        case DataType::JSON:
        case DataType::GEOMETRY: {
            arrow::BinaryBuilder builder;
            for (int64_t row = begin; row < begin + count; ++row) {
                if (!ExpectedValid(row)) {
                    EXPECT_TRUE(builder.AppendNull().ok());
                } else {
                    EXPECT_TRUE(builder.Append(ExpectedString(type, row)).ok());
                }
            }
            std::shared_ptr<arrow::Array> array;
            EXPECT_TRUE(builder.Finish(&array).ok());
            return array;
        }
        case DataType::ARRAY: {
            auto value_builder = std::make_shared<arrow::Int64Builder>();
            arrow::ListBuilder builder(arrow::default_memory_pool(),
                                       value_builder);
            auto* values =
                static_cast<arrow::Int64Builder*>(builder.value_builder());
            for (int64_t row = begin; row < begin + count; ++row) {
                if (!ExpectedValid(row)) {
                    EXPECT_TRUE(builder.AppendNull().ok());
                } else {
                    EXPECT_TRUE(builder.Append().ok());
                    if (row != 0) {
                        EXPECT_TRUE(values->Append(row).ok());
                        EXPECT_TRUE(values->Append(row + 1).ok());
                        EXPECT_TRUE(values->Append(row + 2).ok());
                    }
                }
            }
            std::shared_ptr<arrow::Array> array;
            EXPECT_TRUE(builder.Finish(&array).ok());
            return array;
        }
        default:
            return nullptr;
    }
}

std::shared_ptr<arrow::RecordBatch>
MakeNullableRecordBatch(int64_t begin, int64_t count) {
    auto types = NullableLocalVortexTypes();
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    arrays.reserve(types.size());
    for (auto type : types) {
        arrays.emplace_back(BuildNullableArray(type, begin, count));
    }
    return arrow::RecordBatch::Make(
        MakeNullableSchema(), count, std::move(arrays));
}

VortexColumn::FileInfo
WriteNullableVortexFile(const std::string& path,
                        const std::shared_ptr<arrow::Schema>& schema,
                        const milvus_storage::api::Properties& properties,
                        int64_t begin = 0) {
    auto fs = std::make_shared<arrow::fs::LocalFileSystem>();
    auto writer_result = milvus_storage::vortex::VortexFileWriter::Open(
        fs,
        schema,
        path,
        std::make_shared<const milvus_storage::api::Properties>(properties));
    EXPECT_TRUE(writer_result.ok()) << writer_result.status().ToString();
    if (!writer_result.ok()) {
        return {};
    }
    auto writer = std::move(writer_result).ValueOrDie();
    EXPECT_TRUE(writer->Write(MakeNullableRecordBatch(begin, 8)).ok());
    EXPECT_TRUE(writer->Write(MakeNullableRecordBatch(begin + 8, 8)).ok());
    EXPECT_TRUE(writer->Flush().ok());
    auto close_result = writer->Close();
    EXPECT_TRUE(close_result.ok());
    return std::move(close_result).ValueOrDie();
}

ColumnInterface::TargetType
TargetTypeForDataType(DataType type) {
    switch (type) {
        case DataType::BOOL:
            return ColumnInterface::TargetType::Bool;
        case DataType::INT8:
            return ColumnInterface::TargetType::Int8;
        case DataType::INT16:
            return ColumnInterface::TargetType::Int16;
        case DataType::INT32:
            return ColumnInterface::TargetType::Int32;
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            return ColumnInterface::TargetType::Int64;
        case DataType::FLOAT:
            return ColumnInterface::TargetType::Float;
        case DataType::DOUBLE:
            return ColumnInterface::TargetType::Double;
        case DataType::JSON:
            return ColumnInterface::TargetType::Json;
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
        case DataType::GEOMETRY:
            return ColumnInterface::TargetType::StringView;
        case DataType::ARRAY:
            return ColumnInterface::TargetType::ArrayView;
        default:
            ThrowInfo(DataTypeInvalid,
                      "unsupported test data type {}",
                      static_cast<int>(type));
    }
}

std::shared_ptr<VortexColumnGroup>
MakeColumnGroup(
    std::vector<VortexColumn::FileInfo> files,
    const std::shared_ptr<milvus_storage::api::Properties>& properties,
    std::vector<std::string> field_names) {
    return std::make_shared<VortexColumnGroup>(
        files,
        properties,
        field_names,
        field_names.size(),
        CacheWarmupPolicy::CacheWarmupPolicy_Disable,
        nullptr);
}

VortexColumn
MakeNullableColumn(
    DataType type,
    FieldId field_id,
    const VortexColumn::FileInfo& file_info,
    const std::shared_ptr<milvus_storage::api::Properties>& properties) {
    auto column_group = MakeColumnGroup(
        {file_info}, properties, {std::to_string(field_id.get())});
    return VortexColumn(field_id,
                        MakeNullableFieldMeta(field_id, type),
                        std::to_string(field_id.get()),
                        column_group);
}

void
CheckNoDataScan(VortexColumn& column) {
    auto options = ColumnInterface::ScanOptions::ForData(
        0, ColumnInterface::TargetType::None);

    auto result = column.Scan(nullptr, options);
    ASSERT_NE(result, nullptr);
    int64_t seen = 0;
    while (seen < kNullableRows) {
        ColumnInterface::ScanBatch batch;
        ASSERT_TRUE(result->Next(kNullableRows - seen,
                                 ColumnInterface::ScanReadMode::ValidityOnly,
                                 &batch));
        EXPECT_TRUE(batch.values.empty());
        for (int64_t i = 0; i < batch.size; ++i) {
            const auto row = batch.row_id_start + i;
            EXPECT_EQ(IsScanRowValid(batch, i), ExpectedValid(row)) << row;
        }
        seen += batch.size;
    }
    EXPECT_EQ(seen, kNullableRows);

    auto all_valid_cursor =
        column.Scan(nullptr,
                    ColumnInterface::ScanOptions::ForData(
                        2, ColumnInterface::TargetType::None));
    ASSERT_NE(all_valid_cursor, nullptr);
    ColumnInterface::ScanBatch all_valid_batch;
    ASSERT_TRUE(all_valid_cursor->Next(
        1, ColumnInterface::ScanReadMode::ValidityOnly, &all_valid_batch));
    EXPECT_TRUE(all_valid_batch.values.empty());
    EXPECT_FALSE(all_valid_batch.validity);
    EXPECT_TRUE(IsScanRowValid(all_valid_batch, 0));
}

void
CheckApplyValidDataInChunk(VortexColumn& column) {
    constexpr int64_t offset = 3;
    constexpr int64_t size = 9;
    TargetBitmap valid(size, true);
    TargetBitmapView valid_view(valid);

    column.ApplyValidDataInChunk(nullptr, 0, offset, size, valid_view);

    for (int64_t i = 0; i < size; ++i) {
        EXPECT_EQ(valid[i], ExpectedValid(offset + i)) << offset + i;
    }
}

template <typename T>
void
CheckFixedWidthBatch(DataType type, const ColumnInterface::ScanBatch& batch) {
    const auto* values = batch.values.data_as<T>();
    for (int64_t i = 0; i < batch.size; ++i) {
        const auto row = batch.row_id_start + i;
        EXPECT_EQ(IsScanRowValid(batch, i), ExpectedValid(row)) << row;
        if (!ExpectedValid(row)) {
            continue;
        }
        if constexpr (std::is_same_v<T, bool>) {
            EXPECT_EQ(values[i], row % 2 == 0) << row;
        } else if constexpr (std::is_same_v<T, int8_t>) {
            EXPECT_EQ(values[i], static_cast<int8_t>(row - 8)) << row;
        } else if constexpr (std::is_same_v<T, int16_t>) {
            EXPECT_EQ(values[i], static_cast<int16_t>(row * 10)) << row;
        } else if constexpr (std::is_same_v<T, int32_t>) {
            EXPECT_EQ(values[i], static_cast<int32_t>(row * 100)) << row;
        } else if constexpr (std::is_same_v<T, int64_t>) {
            const auto expected = type == DataType::TIMESTAMPTZ
                                      ? 1700000000000000LL + row
                                      : row * 1000;
            EXPECT_EQ(values[i], expected) << row;
        } else if constexpr (std::is_same_v<T, float>) {
            EXPECT_NEAR(values[i], static_cast<float>(row) * 1.5f, 1e-5) << row;
        } else if constexpr (std::is_same_v<T, double>) {
            EXPECT_NEAR(values[i], static_cast<double>(row) * 2.25, 1e-9)
                << row;
        }
    }
}

void
CheckStringLikeBatch(DataType type, const ColumnInterface::ScanBatch& batch) {
    if (type == DataType::JSON) {
        const auto* values = batch.values.data_as<Json>();
        for (int64_t i = 0; i < batch.size; ++i) {
            const auto row = batch.row_id_start + i;
            EXPECT_EQ(IsScanRowValid(batch, i), ExpectedValid(row)) << row;
            if (ExpectedValid(row)) {
                std::string_view view = values[i];
                EXPECT_EQ(view, ExpectedString(type, row)) << row;
                EXPECT_NO_THROW((void)values[i].doc()) << row;
            }
        }
        return;
    }

    const auto* values = batch.values.data_as<std::string_view>();
    for (int64_t i = 0; i < batch.size; ++i) {
        const auto row = batch.row_id_start + i;
        EXPECT_EQ(IsScanRowValid(batch, i), ExpectedValid(row)) << row;
        if (ExpectedValid(row)) {
            EXPECT_EQ(values[i], ExpectedString(type, row)) << row;
        }
    }
}

void
CheckArrayBatch(const ColumnInterface::ScanBatch& batch) {
    const auto* values = batch.values.data_as<ArrayView>();
    for (int64_t i = 0; i < batch.size; ++i) {
        const auto row = batch.row_id_start + i;
        EXPECT_EQ(IsScanRowValid(batch, i), ExpectedValid(row)) << row;
        if (!ExpectedValid(row)) {
            continue;
        }
        if (row == 0) {
            EXPECT_EQ(values[i].length(), 0);
            EXPECT_NE(values[i].data(), nullptr);
            continue;
        }
        EXPECT_EQ(values[i].length(), 3) << row;
        EXPECT_EQ(values[i].get_data_unchecked<int64_t>(0), row) << row;
        EXPECT_EQ(values[i].get_data_unchecked<int64_t>(1), row + 1) << row;
        EXPECT_EQ(values[i].get_data_unchecked<int64_t>(2), row + 2) << row;
    }
}

void
CheckDataScan(VortexColumn& column, DataType type) {
    auto options =
        ColumnInterface::ScanOptions::ForData(0, TargetTypeForDataType(type));

    auto result = column.Scan(nullptr, options);
    ASSERT_NE(result, nullptr);

    int64_t seen = 0;
    while (seen < kNullableRows) {
        ColumnInterface::ScanBatch batch;
        ASSERT_TRUE(result->Next(kNullableRows - seen,
                                 ColumnInterface::ScanReadMode::DataAndValidity,
                                 &batch));
        ASSERT_GT(batch.size, 0);
        EXPECT_TRUE(batch.row_ids.empty());
        switch (type) {
            case DataType::BOOL:
                CheckFixedWidthBatch<bool>(type, batch);
                break;
            case DataType::INT8:
                CheckFixedWidthBatch<int8_t>(type, batch);
                break;
            case DataType::INT16:
                CheckFixedWidthBatch<int16_t>(type, batch);
                break;
            case DataType::INT32:
                CheckFixedWidthBatch<int32_t>(type, batch);
                break;
            case DataType::INT64:
            case DataType::TIMESTAMPTZ:
                CheckFixedWidthBatch<int64_t>(type, batch);
                break;
            case DataType::FLOAT:
                CheckFixedWidthBatch<float>(type, batch);
                break;
            case DataType::DOUBLE:
                CheckFixedWidthBatch<double>(type, batch);
                break;
            case DataType::STRING:
            case DataType::VARCHAR:
            case DataType::TEXT:
            case DataType::JSON:
            case DataType::GEOMETRY:
                CheckStringLikeBatch(type, batch);
                break;
            case DataType::ARRAY:
                CheckArrayBatch(batch);
                break;
            default:
                FAIL() << "unexpected data type";
        }
        seen += batch.size;
    }
    EXPECT_EQ(seen, kNullableRows);

    if (type == DataType::INT32) {
        auto skip_file = std::make_shared<const detail::ColumnFilter>(
            detail::ColumnFilter::MetricsSource::PreloadedStatistics,
            [](int64_t cell_id) { return cell_id == 0; });
        auto filtered_options = ColumnInterface::ScanOptions::ForData(
            0, TargetTypeForDataType(type));
        filtered_options.filter = std::move(skip_file);
        auto filtered = column.Scan(nullptr, filtered_options);
        ASSERT_NE(filtered, nullptr);
        int64_t filtered_seen = 0;
        while (filtered_seen < kNullableRows) {
            ColumnInterface::ScanBatch batch;
            ASSERT_TRUE(
                filtered->Next(kNullableRows - filtered_seen,
                               ColumnInterface::ScanReadMode::DataAndValidity,
                               &batch));
            EXPECT_TRUE(batch.data_skipped);
            EXPECT_TRUE(batch.values.empty());
            for (int64_t i = 0; i < batch.size; ++i) {
                const auto row = batch.row_id_start + i;
                EXPECT_EQ(IsScanRowValid(batch, i), ExpectedValid(row)) << row;
            }
            filtered_seen += batch.size;
        }
    }
}

void
CheckOrderedTake(VortexColumn& column, DataType type, TakePinPolicy policy) {
    std::vector<int64_t> offsets{15, 1, 8, 1, 0};
    // Exercise packed validity and skip masks across multiple bitmap words.
    while (offsets.size() < 129) {
        offsets.push_back((offsets.size() * 7) % kNullableRows);
    }
    auto take = column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(offsets.data(), offsets.size()),
            TargetTypeForDataType(type),
            nullptr,
            policy});
    ASSERT_NE(take, nullptr);
    ASSERT_EQ(take->Size(), static_cast<int64_t>(offsets.size()));
    EXPECT_TRUE(take->IsOwned());
    auto owned = take->GetOwn();
    EXPECT_NE(owned.owner, nullptr);
    EXPECT_EQ(owned.size, static_cast<int64_t>(offsets.size()));

    TakeBatch batch;
    ASSERT_TRUE(take->NextBatch(&batch));
    EXPECT_EQ(batch.size, offsets.size());
    EXPECT_EQ(batch.values.data, owned.values.data);
    for (int64_t i = 0; i < batch.size; ++i) {
        EXPECT_EQ(batch.validity[i], ExpectedValid(offsets[i]));
    }
    EXPECT_FALSE(take->NextBatch(&batch));

    for (int64_t i = 0; i < take->Size(); ++i) {
        const auto row = offsets[i];
        const auto valid = take->IsValid(i);
        EXPECT_EQ(valid, ExpectedValid(row)) << row;
        EXPECT_EQ(owned.validity[i], valid) << i;
        if (!valid) {
            continue;
        }
        switch (type) {
            case DataType::BOOL:
                EXPECT_EQ(*take->Get<bool>(i).value, row % 2 == 0) << row;
                break;
            case DataType::INT8:
                EXPECT_EQ(*take->Get<int8_t>(i).value,
                          static_cast<int8_t>(row - 8))
                    << row;
                break;
            case DataType::INT16:
                EXPECT_EQ(*take->Get<int16_t>(i).value,
                          static_cast<int16_t>(row * 10))
                    << row;
                break;
            case DataType::INT32:
                EXPECT_EQ(*take->Get<int32_t>(i).value,
                          static_cast<int32_t>(row * 100))
                    << row;
                break;
            case DataType::INT64:
                EXPECT_EQ(*take->Get<int64_t>(i).value, row * 1000) << row;
                break;
            case DataType::TIMESTAMPTZ:
                EXPECT_EQ(*take->Get<int64_t>(i).value,
                          1700000000000000LL + row)
                    << row;
                break;
            case DataType::FLOAT:
                EXPECT_NEAR(*take->Get<float>(i).value,
                            static_cast<float>(row) * 1.5f,
                            1e-5)
                    << row;
                break;
            case DataType::DOUBLE:
                EXPECT_NEAR(*take->Get<double>(i).value,
                            static_cast<double>(row) * 2.25,
                            1e-9)
                    << row;
                break;
            case DataType::STRING:
            case DataType::VARCHAR:
            case DataType::TEXT:
            case DataType::GEOMETRY:
                EXPECT_EQ(*take->Get<std::string_view>(i).value,
                          ExpectedString(type, row))
                    << row;
                break;
            case DataType::JSON: {
                const auto value = *take->Get<Json>(i).value;
                EXPECT_NO_THROW((void)value.doc()) << row;
                EXPECT_EQ(std::string_view(value), ExpectedString(type, row))
                    << row;
                break;
            }
            case DataType::ARRAY: {
                const auto value = *take->Get<ArrayView>(i).value;
                if (row == 0) {
                    EXPECT_EQ(value.length(), 0);
                    EXPECT_NE(value.data(), nullptr);
                    break;
                }
                EXPECT_EQ(value.length(), 3) << row;
                EXPECT_EQ(value.get_data_unchecked<int64_t>(0), row) << row;
                EXPECT_EQ(value.get_data_unchecked<int64_t>(1), row + 1) << row;
                EXPECT_EQ(value.get_data_unchecked<int64_t>(2), row + 2) << row;
                break;
            }
            default:
                FAIL() << "unexpected take data type";
        }
    }

    std::vector<bool> validity(offsets.size());
    std::vector<int> validity_callbacks(offsets.size());
    column.BulkIsValid(
        nullptr,
        [&](bool valid, size_t index) {
            ASSERT_LT(index, offsets.size());
            validity[index] = valid;
            ++validity_callbacks[index];
        },
        offsets.data(),
        offsets.size());
    for (size_t i = 0; i < offsets.size(); ++i) {
        EXPECT_EQ(validity_callbacks[i], 1);
        EXPECT_EQ(validity[i], ExpectedValid(offsets[i]));
    }

    if (type == DataType::JSON) {
        size_t visited_rows = 0;
        auto json_scan = column.Scan(nullptr,
                                     ColumnInterface::ScanOptions::ForData(
                                         0, ColumnInterface::TargetType::Json));
        ASSERT_NE(json_scan, nullptr);
        ColumnInterface::ScanBatch batch;
        while (json_scan->Next(
            3, ColumnInterface::ScanReadMode::DataAndValidity, &batch)) {
            const auto* values = batch.values.data_as<Json>();
            for (int64_t i = 0; i < batch.size; ++i) {
                const auto row = batch.row_id_start + i;
                EXPECT_EQ(row, visited_rows++);
                const auto valid = !batch.validity || batch.validity[i];
                EXPECT_EQ(valid, ExpectedValid(row));
                if (valid) {
                    EXPECT_EQ(std::string_view(values[i]),
                              ExpectedString(type, row));
                    EXPECT_NO_THROW((void)values[i].doc());
                }
            }
        }
        EXPECT_EQ(visited_rows, kNullableRows);
        auto json_take = column.Take(
            nullptr,
            ColumnInterface::TakeOptions{ColumnInterface::OffsetView::From(
                                             offsets.data(), offsets.size()),
                                         ColumnInterface::TargetType::Json,
                                         nullptr,
                                         policy});
        ASSERT_NE(json_take, nullptr);
        const auto owned_json = json_take->GetOwn();
        json_take.reset();
        const auto* bulk_values = owned_json.values.data_as<Json>();
        for (size_t i = 0; i < offsets.size(); ++i) {
            const auto valid = !owned_json.validity || owned_json.validity[i];
            EXPECT_EQ(valid, ExpectedValid(offsets[i]));
            if (valid) {
                EXPECT_NO_THROW((void)bulk_values[i].doc());
                EXPECT_EQ(std::string_view(bulk_values[i]),
                          ExpectedString(type, offsets[i]));
            }
        }

        const FixedVector<int32_t> chunk_offsets{15, 1, 8, 1, 0};
        auto views = column.StringViewsByOffsets(nullptr, 0, chunk_offsets);
        for (size_t i = 0; i < chunk_offsets.size(); ++i) {
            const auto valid = ExpectedValid(chunk_offsets[i]);
            EXPECT_EQ(views.get().second[i], valid);
            if (valid) {
                Json json(views.get().first[i]);
                EXPECT_NO_THROW((void)json.doc());
                EXPECT_EQ(views.get().first[i],
                          ExpectedString(type, chunk_offsets[i]));
            }
        }
    }

    if (type == DataType::INT32) {
        auto skip_file = std::make_shared<const detail::ColumnFilter>(
            detail::ColumnFilter::MetricsSource::PreloadedStatistics,
            [](int64_t cell_id) { return cell_id == 0; });
        auto filtered = column.Take(
            nullptr,
            ColumnInterface::TakeOptions{ColumnInterface::OffsetView::From(
                                             offsets.data(), offsets.size()),
                                         TargetTypeForDataType(type),
                                         std::move(skip_file),
                                         policy});
        ASSERT_NE(filtered, nullptr);
        const auto filtered_owned = filtered->GetOwn();
        ASSERT_TRUE(filtered_owned.data_skipped);
        for (int64_t i = 0; i < filtered->Size(); ++i) {
            EXPECT_EQ(filtered->IsValid(i), ExpectedValid(offsets[i]));
            EXPECT_TRUE(filtered_owned.data_skipped[i]);
            const auto item = filtered->Get<int32_t>(i);
            EXPECT_EQ(item.is_valid, ExpectedValid(offsets[i]));
            EXPECT_TRUE(item.data_skipped);
            EXPECT_FALSE(item.value.has_value());
        }
    }
}

template <typename T>
void
CheckSlicedGetter(VortexColumn& column, DataType type) {
    const int64_t physical[] = {8, 9, 10, 11, 2, 3, 4, 5};
    ColumnGetter<T> cached(nullptr, column);
    const auto first = cached.Get(0);
    ASSERT_TRUE(first);
    EXPECT_FALSE(cached.Get(1));
    const auto second = cached.Get(4);
    ASSERT_TRUE(second);
    EXPECT_FALSE(cached.Get(7));

    // Both decoded results must serve new rows without reloading the cells.
    const int64_t offsets[] = {2, 6};
    EXPECT_TRUE(column.CellsLoaded(offsets, 2));
    column.ManualEvictCache();
    for (const auto row : offsets) {
        EXPECT_FALSE(column.CellsLoaded(&row, 1));
        const auto hit = cached.Get(row);
        ASSERT_TRUE(hit);
        EXPECT_EQ(std::string_view(*hit), ExpectedString(type, physical[row]));
        EXPECT_FALSE(column.CellsLoaded(&row, 1));
    }
    EXPECT_EQ(std::string_view(*first), ExpectedString(type, physical[0]));
    EXPECT_EQ(std::string_view(*second), ExpectedString(type, physical[4]));

    ColumnGetter<T> transient(nullptr, column, GetterPinPolicy::Transient);
    const auto saved = transient.GetOwn(4);
    ASSERT_TRUE(saved);
    EXPECT_FALSE(transient.GetOwn(1));
    column.ManualEvictCache();
    EXPECT_EQ(std::string_view(*saved), ExpectedString(type, physical[4]));
}

template <typename T>
void
CheckCandidateTake(VortexColumn& column,
                   TakePinPolicy policy,
                   std::vector<int64_t> offsets) {
    auto reference =
        column.Take(nullptr,
                    {OffsetView::From(offsets.data(), offsets.size()),
                     TargetTypeOf<T>(),
                     nullptr,
                     policy});
    ASSERT_NE(reference, nullptr);
    const auto expected = reference->GetOwn();
    reference.reset();
    auto check_value = [](const T& value, const T& reference) {
        if constexpr (std::is_same_v<T, Json>) {
            EXPECT_EQ(value.data(), reference.data());
            EXPECT_NO_THROW((void)value.doc());
        } else if constexpr (std::is_same_v<T, ArrayView>) {
            ASSERT_EQ(value.length(), reference.length());
            for (int i = 0; i < value.length(); ++i) {
                EXPECT_EQ(value.template get_data_unchecked<int64_t>(i),
                          reference.template get_data_unchecked<int64_t>(i));
            }
        } else {
            EXPECT_EQ(value, reference);
        }
    };

    TargetBitmap mask(offsets.size(), false);
    for (size_t i = 0; i < offsets.size(); ++i) {
        if (i % 3 == 0) {
            mask.set(i);
        } else {
            // Excluded offsets must not reach planning or decoding.
            offsets[i] = -1;
        }
    }
    auto mask_view = mask.view();
    for (bool skip : {false, true}) {
        auto filter =
            skip ? std::make_shared<const detail::ColumnFilter>(
                       detail::ColumnFilter::MetricsSource::PreloadedStatistics,
                       [](int64_t) { return true; })
                 : nullptr;
        auto take =
            column.Take(nullptr,
                        {OffsetView::From(offsets.data(), offsets.size()),
                         TargetTypeOf<T>(),
                         std::move(filter),
                         policy,
                         &mask_view});
        ASSERT_NE(take, nullptr);
        EXPECT_FALSE(take->IsOwned());
        EXPECT_EQ(take->Size(), offsets.size());
        EXPECT_ANY_THROW((void)take->template Get<T>(1));
        EXPECT_ANY_THROW((void)take->IsValid(1));
        for (size_t i = 0; i < offsets.size(); i += 3) {
            const auto valid = !expected.validity || expected.validity[i];
            EXPECT_EQ(take->IsValid(i), valid);
            const auto item = take->template Get<T>(i);
            EXPECT_EQ(item.is_valid, valid);
            EXPECT_EQ(item.data_skipped, skip);
            if (valid && !skip) {
                ASSERT_TRUE(item.value);
                check_value(*item.value,
                            expected.values.template data_as<T>()[i]);
            } else {
                EXPECT_FALSE(item.value);
            }
        }
        EXPECT_FALSE(take->IsOwned());
        if constexpr (std::is_same_v<T, std::string_view> ||
                      std::is_same_v<T, Json> || std::is_same_v<T, ArrayView>) {
            const char* json_bytes = nullptr;
            if constexpr (std::is_same_v<T, Json>) {
                const auto first = take->template Get<T>(0);
                if (first.value)
                    json_bytes = first.value->data().data();
            }
            TakeBatch batch;
            ASSERT_TRUE(take->NextBatch(&batch));
            ASSERT_EQ(batch.size, offsets.size());
            const auto* views = batch.values.template data_as<T>();
            for (size_t i = 0; i < offsets.size(); i += 3) {
                const bool valid = !expected.validity || expected.validity[i];
                EXPECT_EQ(!batch.validity || batch.validity[i], valid);
                EXPECT_EQ(batch.data_skipped && batch.data_skipped[i], skip);
                if (valid && !skip)
                    check_value(views[i],
                                expected.values.template data_as<T>()[i]);
            }
            if constexpr (std::is_same_v<T, Json>) {
                if (json_bytes)
                    EXPECT_EQ(views[0].data().data(), json_bytes);
            }
            EXPECT_FALSE(take->IsOwned());
            EXPECT_FALSE(take->NextBatch(&batch));
            EXPECT_EQ(batch.size, 0);
        }
        const auto owned = take->GetOwn();
        EXPECT_TRUE(take->IsOwned());
        EXPECT_EQ(take->GetOwn().values.data, owned.values.data);
        EXPECT_EQ(take->GetOwn().owner, owned.owner);
        // Get keeps original logical indexing even after dense materialization.
        const auto after = take->template Get<T>(6);
        EXPECT_EQ(after.is_valid, !expected.validity || expected.validity[6]);
        if (after.value) {
            check_value(*after.value, expected.values.template data_as<T>()[6]);
        }
        if constexpr (std::is_same_v<T, Json>) {
            if (after.value) {
                const auto& value = owned.values.template data_as<Json>()[6];
                const Json copy(value);
                EXPECT_NE(copy.c_str(), value.c_str());
                EXPECT_EQ(copy.data(), value.data());
            }
        }
        take.reset();
        column.ManualEvictCache();
        ASSERT_EQ(owned.size, offsets.size());
        ASSERT_TRUE(owned.owner);
        ASSERT_TRUE(owned.data_skipped);
        for (size_t i = 0; i < offsets.size(); ++i) {
            EXPECT_EQ(owned.data_skipped[i], skip || i % 3 != 0);
            if (i % 3 != 0) {
                continue;
            }
            const auto valid = !expected.validity || expected.validity[i];
            EXPECT_EQ(!owned.validity || owned.validity[i], valid);
            if (valid && !skip) {
                check_value(owned.values.template data_as<T>()[i],
                            expected.values.template data_as<T>()[i]);
            }
        }
    }

    mask = TargetBitmap(offsets.size(), false);
    mask_view = mask.view();
    auto empty = column.Take(nullptr,
                             {OffsetView::From(offsets.data(), offsets.size()),
                              TargetTypeOf<T>(),
                              nullptr,
                              policy,
                              &mask_view});
    ASSERT_NE(empty, nullptr);
    EXPECT_FALSE(empty->IsOwned());
    const auto owned = empty->GetOwn();
    EXPECT_EQ(owned.size, offsets.size());
    ASSERT_TRUE(owned.data_skipped);
    for (size_t i = 0; i < offsets.size(); ++i) {
        EXPECT_TRUE(owned.data_skipped[i]);
    }
}

}  // namespace

TEST(VortexColumnTest, SparseFileSystemBackingModes) {
    CheckSparseVortexFileBacking(SparseVortexFileBacking::Memory);
    CheckSparseVortexFileBacking(SparseVortexFileBacking::Mmap);
    CheckSparseVortexFileBacking(SparseVortexFileBacking::Disk);
}

TEST(SparseVortexFileSystemTest, MmapCreationReportsInvalidParent) {
    const auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_invalid_parent_" + std::to_string(::getpid()));
    std::filesystem::create_directories(dir);
    auto local_fs = std::make_shared<arrow::fs::LocalFileSystem>();
    auto file_result =
        local_fs->OpenOutputStream((dir / "regular-file").string());
    ASSERT_TRUE(file_result.ok());
    ASSERT_TRUE(file_result.ValueOrDie()->Close().ok());

    SparseVortexFileSystemOptions options;
    options.backing = SparseVortexFileBacking::Mmap;
    options.file_path = (dir / "regular-file" / "cache.vortex").string();
    try {
        MakeSparseVortexFileSystem("invalid-parent.vortex", std::move(options));
        FAIL() << "expected sparse-file creation failure";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FileCreateFailed);
    }
    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, MmapScanTakeReloadAndCleanup) {
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    const auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_mmap_column_" + std::to_string(::getpid()));
    const auto cache_dir = dir / "cache";
    std::filesystem::create_directories(dir);
    auto file_info = WriteVortexFile(
        (dir / "source.vx").string(), MakeSchema(), *properties);
    for (const int64_t window : {0, 16}) {
        SCOPED_TRACE(window);
        VortexColumnGroup::Options options;
        options.async_read_window_bytes = window;
        options.sparse_file_backing = SparseVortexFileBacking::Mmap;
        options.mmap_dir_path = cache_dir.string();
        options.segment_id = 123;
        auto group = std::make_shared<VortexColumnGroup>(
            std::vector<VortexColumn::FileInfo>{file_info},
            properties,
            std::vector<std::string>{std::to_string(kIntFieldId)},
            1,
            CacheWarmupPolicy::CacheWarmupPolicy_Disable,
            nullptr,
            options);
        ++options.column_group_index;
        ASSERT_TRUE(group->CanReproject(
            CacheWarmupPolicy::CacheWarmupPolicy_Disable, options));
        EXPECT_FALSE(group->CanReproject(
            CacheWarmupPolicy::CacheWarmupPolicy_Sync, options));
        ++options.async_read_window_bytes;
        EXPECT_FALSE(group->CanReproject(
            CacheWarmupPolicy::CacheWarmupPolicy_Disable, options));
        --options.async_read_window_bytes;
        options.load_priority = LoadSchedulingPriority::Low;
        EXPECT_FALSE(group->CanReproject(
            CacheWarmupPolicy::CacheWarmupPolicy_Disable, options));
        auto moved = group->Reproject(1);
        ASSERT_NE(moved, nullptr);
        EXPECT_EQ(moved->files().front().slot, group->files().front().slot);
        moved.reset();
        FieldMeta meta(FieldName("int_field"),
                       FieldId(kIntFieldId),
                       DataType::INT32,
                       false,
                       std::nullopt);
        VortexColumn column(
            FieldId(kIntFieldId), meta, std::to_string(kIntFieldId), group);
        ASSERT_TRUE(std::filesystem::is_directory(cache_dir / "vortex"));
        EXPECT_FALSE(std::filesystem::is_empty(cache_dir / "vortex"));
        EXPECT_EQ(CollectIntScanValues(column, 3, 5),
                  (std::vector<int32_t>{30, 40, 50, 60, 70}));

        const std::vector<int64_t> offsets{15, 0, 15, 8};
        group->ManualEvictCache();
        const ColumnInterface& logical = column;
        auto warmup = ScanOptions::ForData(0, TargetType::None);
        warmup.prefetch = true;
        ASSERT_NE(logical.Scan(nullptr, warmup), nullptr);
        EXPECT_FALSE(column.CellsLoaded(offsets.data(), 1));
        ColumnGetter<int32_t> getter(nullptr, logical, GetterPinPolicy::Auto);
        EXPECT_EQ(getter.GetOwn(15), 150);
        group->ManualEvictCache();
        // Another row from the same file reuses the getter's decoded values.
        EXPECT_EQ(getter.Get(0), 0);
        EXPECT_FALSE(column.CellsLoaded(offsets.data(), offsets.size()));
        auto take = column.Take(
            nullptr,
            ColumnInterface::TakeOptions{ColumnInterface::OffsetView::From(
                                             offsets.data(), offsets.size()),
                                         ColumnInterface::TargetType::Int32});
        ASSERT_NE(take, nullptr);
        ASSERT_EQ(take->Size(), offsets.size());
        group->ManualEvictCache();
        EXPECT_FALSE(column.CellsLoaded(offsets.data(), offsets.size()));
        for (size_t i = 0; i < offsets.size(); ++i) {
            const auto item = take->Get<int32_t>(i);
            ASSERT_TRUE(item.is_valid);
            ASSERT_TRUE(item.value.has_value());
            EXPECT_EQ(*item.value, offsets[i] * 10);
        }
    }
    EXPECT_TRUE(std::filesystem::is_empty(cache_dir / "vortex"));
    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, ScanAndTake) {
    auto schema = MakeSchema();
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());

    auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_column_test_" + std::to_string(::getpid()) + "_" +
         std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);
    auto path = (dir / "cg0.vx").string();

    auto file_info = WriteVortexFile(path, schema, *properties);
    auto column_group = MakeColumnGroup(
        {file_info},
        properties,
        {std::to_string(kIntFieldId), std::to_string(kStringFieldId)});

    FieldMeta int_meta(FieldName("int_field"),
                       FieldId(kIntFieldId),
                       DataType::INT32,
                       false,
                       std::nullopt);
    int_meta.set_external_field("logical_alias_not_in_vortex_file");
    VortexColumn int_column(FieldId(kIntFieldId),
                            int_meta,
                            std::to_string(kIntFieldId),
                            column_group);
    EXPECT_EQ(int_column.NumRows(), 16);
    EXPECT_EQ(int_column.num_chunks(), 1);
    EXPECT_EQ(int_column.DataByteSize(),
              std::filesystem::file_size(file_info.path));

    std::vector<int64_t> offsets{7, 1, 7, 15};

    column_group->ManualEvictCache();
    EXPECT_FALSE(int_column.CellsLoaded(offsets.data(), offsets.size()));
    auto take_result = int_column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(offsets.data(), offsets.size()),
            ColumnInterface::TargetType::Int32});
    ASSERT_NE(take_result, nullptr);
    ASSERT_EQ(take_result->Size(), static_cast<int64_t>(offsets.size()));
    EXPECT_TRUE(int_column.CellsLoaded(offsets.data(), offsets.size()));
    column_group->ManualEvictCache();
    EXPECT_FALSE(int_column.CellsLoaded(offsets.data(), offsets.size()));
    EXPECT_EQ(*take_result->Get<int32_t>(0).value, 70);
    EXPECT_EQ(*take_result->Get<int32_t>(1).value, 10);
    EXPECT_EQ(*take_result->Get<int32_t>(2).value, 70);
    EXPECT_EQ(*take_result->Get<int32_t>(3).value, 150);
    take_result.reset();
    column_group->ManualEvictCache();
    EXPECT_FALSE(int_column.CellsLoaded(offsets.data(), offsets.size()));

    auto scan_values = CollectIntScanValues(int_column, 3, 5);
    EXPECT_EQ(scan_values, (std::vector<int32_t>{30, 40, 50, 60, 70}));

    FieldMeta string_meta(FieldName("string_field"),
                          FieldId(kStringFieldId),
                          DataType::VARCHAR,
                          128,
                          false,
                          std::nullopt);
    VortexColumn string_column(FieldId(kStringFieldId),
                               string_meta,
                               std::to_string(kStringFieldId),
                               column_group);

    std::vector<std::string> strings(offsets.size());
    auto string_take =
        string_column.Take(nullptr,
                           {OffsetView::From(offsets.data(), offsets.size()),
                            TargetType::StringView});
    ASSERT_NE(string_take, nullptr);
    ASSERT_EQ(string_take->Size(), offsets.size());
    const auto string_items = string_take->Access<std::string_view>();
    for (size_t i = 0; i < offsets.size(); ++i) {
        const auto item = string_items[i];
        EXPECT_TRUE(item.is_valid);
        ASSERT_TRUE(item.value);
        strings[i] = *item.value;
    }
    EXPECT_EQ(strings, (std::vector<std::string>{"v7", "v1", "v7", "v15"}));

    take_result = string_column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(offsets.data(), offsets.size()),
            ColumnInterface::TargetType::StringView});
    ASSERT_NE(take_result, nullptr);
    EXPECT_EQ(*take_result->Get<std::string_view>(0).value, "v7");
    EXPECT_EQ(*take_result->Get<std::string_view>(1).value, "v1");
    EXPECT_EQ(*take_result->Get<std::string_view>(2).value, "v7");
    EXPECT_EQ(*take_result->Get<std::string_view>(3).value, "v15");

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, UnsupportedInt32FilteredScanThrows) {
    auto schema = MakeSchema();
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());

    auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_column_filter_test_" + std::to_string(::getpid()) +
         "_" + std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);

    auto file_info =
        WriteVortexFile((dir / "cg0.vx").string(), schema, *properties);
    auto column_group =
        MakeColumnGroup({file_info}, properties, {std::to_string(kIntFieldId)});

    FieldMeta int_meta(FieldName("int_field"),
                       FieldId(kIntFieldId),
                       DataType::INT32,
                       false,
                       std::nullopt);
    VortexColumn int_column(FieldId(kIntFieldId),
                            int_meta,
                            std::to_string(kIntFieldId),
                            column_group);

    auto unary_options = ColumnInterface::ScanOptions::ForUnary(
        3, proto::plan::OpType::GreaterThan, IntValue(80));
    EXPECT_FALSE(int_column.SupportsScanPushdown(unary_options));
    EXPECT_THROW(CollectFilteredRowIdPayload(int_column, unary_options, 10),
                 std::exception);

    auto range_options = ColumnInterface::ScanOptions::ForBinaryRange(
        2, IntValue(40), false, IntValue(90), true);
    EXPECT_FALSE(int_column.SupportsScanPushdown(range_options));
    EXPECT_THROW(CollectFilteredRowIdPayload(int_column, range_options, 10),
                 std::exception);

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, DataScanIsBoundedAndHonorsCursorPinPolicy) {
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir = std::filesystem::temp_directory_path() /
               ("milvus_vortex_full_scan_" + std::to_string(::getpid()));
    std::filesystem::create_directories(dir);
    const auto schema = MakeNullableSchema();
    auto first = WriteNullableVortexFile(
        (dir / "first.vx").string(), schema, *properties);
    auto second = WriteNullableVortexFile(
        (dir / "second.vx").string(), schema, *properties, kNullableRows);
    const auto types = NullableLocalVortexTypes();
    const auto string_type =
        std::find(types.begin(), types.end(), DataType::VARCHAR);
    ASSERT_NE(string_type, types.end());
    const FieldId field_id(kNullableFieldIdBase +
                           std::distance(types.begin(), string_type));
    auto group = MakeColumnGroup(
        {first, second}, properties, {std::to_string(field_id.get())});
    VortexColumn column(field_id,
                        MakeNullableFieldMeta(field_id, DataType::VARCHAR),
                        std::to_string(field_id.get()),
                        group);
    const auto unsupported = ScanOptions::ForUnary(0,
                                                   proto::plan::OpType::Equal,
                                                   StringValue("v0"),
                                                   ScanPinPolicy::AllCells);
    EXPECT_FALSE(column.SupportsScanPushdown(unsupported));
    EXPECT_EQ(column.Scan(nullptr, unsupported), nullptr);
    const int64_t first_offset[]{0};
    const int64_t second_offset[]{kNullableRows};
    for (const auto policy :
         {ScanPinPolicy::CursorOwned, ScanPinPolicy::AllCells}) {
        const auto all_cells = policy == ScanPinPolicy::AllCells;
        const auto options =
            ScanOptions::ForData(0, TargetType::StringView, policy);
        auto cursor = column.Scan(nullptr, options);
        ASSERT_NE(cursor, nullptr);
        EXPECT_EQ(column.CellsLoaded(first_offset, 1), all_cells);
        EXPECT_EQ(column.CellsLoaded(second_offset, 1), all_cells);
        ScanBatch batch;
        int64_t position = 0;
        while (cursor->Next(3, ScanReadMode::DataAndValidity, &batch)) {
            ASSERT_EQ(batch.row_id_start, position);
            ASSERT_GT(batch.size, 0);
            ASSERT_LE(batch.size, 3);
            const auto file_end =
                position < kNullableRows ? kNullableRows : 2 * kNullableRows;
            ASSERT_LE(position + batch.size, file_end);
            for (int64_t i = 0; i < batch.size; ++i) {
                EXPECT_EQ(IsScanRowValid(batch, i),
                          ExpectedValid(position + i));
                if (ExpectedValid(position + i)) {
                    EXPECT_EQ(batch.values.data_as<std::string_view>()[i],
                              ExpectedString(DataType::VARCHAR, position + i));
                }
            }
            group->ManualEvictCache();
            EXPECT_EQ(column.CellsLoaded(first_offset, 1),
                      all_cells || position < kNullableRows);
            EXPECT_EQ(column.CellsLoaded(second_offset, 1),
                      all_cells || position >= kNullableRows);
            position += batch.size;
        }
        EXPECT_EQ(position, 2 * kNullableRows);
        group->ManualEvictCache();
        EXPECT_EQ(column.CellsLoaded(first_offset, 1), all_cells);
        EXPECT_EQ(column.CellsLoaded(second_offset, 1), all_cells);
        cursor.reset();
        group->ManualEvictCache();
        EXPECT_FALSE(column.CellsLoaded(first_offset, 1));
        EXPECT_FALSE(column.CellsLoaded(second_offset, 1));

        cursor = column.Scan(nullptr, options);
        ASSERT_TRUE(cursor->Next(1, ScanReadMode::DataAndValidity, &batch));
        cursor->Seek(7);
        ASSERT_TRUE(cursor->Next(2, ScanReadMode::ValidityOnly, &batch));
        EXPECT_EQ(batch.row_id_start, 7);
        EXPECT_EQ(batch.size, 2);
        EXPECT_TRUE(batch.values.empty());
        EXPECT_EQ(IsScanRowValid(batch, 0), ExpectedValid(7));
        EXPECT_EQ(IsScanRowValid(batch, 1), ExpectedValid(8));
        ASSERT_TRUE(cursor->Next(1, ScanReadMode::DataAndValidity, &batch));
        EXPECT_EQ(batch.row_id_start, 9);
        EXPECT_EQ(batch.size, 1);
        EXPECT_EQ(IsScanRowValid(batch, 0), ExpectedValid(9));
        cursor.reset();
        group->ManualEvictCache();
    }

    int64_t visited = 0;
    column.BulkIsValid(
        nullptr,
        [&](bool valid, size_t offset) {
            EXPECT_EQ(offset, visited++);
            EXPECT_EQ(valid, ExpectedValid(offset));
        },
        nullptr,
        0);
    EXPECT_EQ(visited, 2 * kNullableRows);
    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, MultiFileTakeAndScan) {
    auto schema = MakeSchema();
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());

    auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_column_multifile_test_" + std::to_string(::getpid()) +
         "_" + std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);

    (*properties)[PROPERTY_WRITER_FILE_ROLLING_SIZE] = uint64_t{1};
    auto group = std::make_shared<milvus_storage::api::ColumnGroup>();
    group->columns = schema->field_names();
    group->format = "vortex";
    auto writer = milvus_storage::api::ColumnGroupWriter::create(
        dir.string(), 0, group, schema, properties);
    ASSERT_TRUE(writer.ok()) << writer.status();
    ASSERT_TRUE((*writer)->Write(MakeRecordBatch(0, 16)).ok());
    ASSERT_TRUE((*writer)->Flush().ok());  // roll the first file
    ASSERT_TRUE((*writer)->Write(MakeRecordBatch(16, 16)).ok());
    auto closed = (*writer)->Close();
    ASSERT_TRUE(closed.ok()) << closed.status();
    ASSERT_EQ(closed->size(), 2);
    const auto& file0 = (*closed)[0];
    const auto& file1 = (*closed)[1];
    auto column_group = MakeColumnGroup(
        {file0, file1}, properties, {std::to_string(kIntFieldId)});

    FieldMeta int_meta(FieldName("int_field"),
                       FieldId(kIntFieldId),
                       DataType::INT32,
                       false,
                       std::nullopt);
    VortexColumn int_column(FieldId(kIntFieldId),
                            int_meta,
                            std::to_string(kIntFieldId),
                            column_group);
    EXPECT_EQ(int_column.NumRows(), 32);
    EXPECT_EQ(int_column.num_chunks(), 2);
    EXPECT_EQ(int_column.DataByteSize(),
              file0.Get<uint64_t>(milvus_storage::api::kPropertyFileSize) +
                  file1.Get<uint64_t>(milvus_storage::api::kPropertyFileSize));
    EXPECT_EQ(int_column.chunk_row_nums(0), 16);
    EXPECT_EQ(int_column.chunk_row_nums(1), 16);

    const int64_t first_file_offset[] = {0};
    const int64_t second_file_offset[] = {16};
    const int64_t cross_file_offsets[] = {0, 16};
    EXPECT_TRUE(int_column.CellsLoaded(nullptr, 0));
    EXPECT_FALSE(int_column.CellsLoaded(first_file_offset, 1));
    EXPECT_FALSE(int_column.CellsLoaded(second_file_offset, 1));

    auto first_take = int_column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(first_file_offset, 1),
            ColumnInterface::TargetType::Int32});
    ASSERT_NE(first_take, nullptr);
    EXPECT_EQ(*first_take->Get<int32_t>(0).value, 0);
    EXPECT_TRUE(int_column.CellsLoaded(first_file_offset, 1));
    EXPECT_FALSE(int_column.CellsLoaded(second_file_offset, 1));
    EXPECT_FALSE(int_column.CellsLoaded(cross_file_offsets, 2));

    int_column.ManualEvictCache();
    EXPECT_FALSE(int_column.CellsLoaded(first_file_offset, 1));

    std::vector<int64_t> offsets{0, 15, 16, 17, 31, 16};

    {
        using Policy = GetterPinPolicy;
        for (const auto policy : {Policy::Cache, Policy::Transient}) {
            EXPECT_THROW(ColumnGetter<double>(nullptr, int_column, policy),
                         SegcoreError);
        }
        ColumnGetter<int32_t> cached(nullptr, int_column);
        EXPECT_EQ(cached.Get(17), 170);
        EXPECT_FALSE(int_column.CellsLoaded(first_file_offset, 1));
        int_column.ManualEvictCache();
        EXPECT_EQ(cached.GetOwn(16), 160);
        EXPECT_FALSE(int_column.CellsLoaded(second_file_offset, 1));
        EXPECT_EQ(cached.Get(1), 10);
        ColumnGetter<int32_t> transient(nullptr, int_column, Policy::Transient);
        EXPECT_THROW(transient.Get(31), SegcoreError);
        EXPECT_EQ(transient.GetOwn(31), 310);
    }

    auto take_result = int_column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(offsets.data(), offsets.size()),
            ColumnInterface::TargetType::Int32});
    ASSERT_NE(take_result, nullptr);
    ASSERT_EQ(take_result->Size(), static_cast<int64_t>(offsets.size()));
    std::vector<int32_t> taken_values;
    for (int64_t i = 0; i < take_result->Size(); ++i) {
        taken_values.emplace_back(*take_result->Get<int32_t>(i).value);
    }
    EXPECT_EQ(taken_values, (std::vector<int32_t>{0, 150, 160, 170, 310, 160}));

    auto skip_second_file = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [](int64_t cell_id) { return cell_id == 1; });
    for (const auto policy :
         {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
        int_column.ManualEvictCache();
        auto filtered_take = int_column.Take(
            nullptr,
            ColumnInterface::TakeOptions{ColumnInterface::OffsetView::From(
                                             offsets.data(), offsets.size()),
                                         ColumnInterface::TargetType::Int32,
                                         skip_second_file,
                                         policy});
        ASSERT_NE(filtered_take, nullptr);
        for (int64_t i = 0; i < filtered_take->Size(); ++i) {
            const auto item = filtered_take->Get<int32_t>(i);
            EXPECT_TRUE(item.is_valid);
            const auto expected_skip = offsets[i] >= 16;
            EXPECT_EQ(item.data_skipped, expected_skip);
            EXPECT_EQ(item.value.has_value(), !expected_skip);
        }
        EXPECT_TRUE(int_column.CellsLoaded(first_file_offset, 1));
        EXPECT_FALSE(int_column.CellsLoaded(second_file_offset, 1));
    }

    auto scan_values = CollectIntScanValues(int_column, 18, 4);
    EXPECT_EQ(scan_values, (std::vector<int32_t>{180, 190, 200, 210}));

    int_column.ManualEvictCache();
    EXPECT_FALSE(int_column.CellsLoaded(first_file_offset, 1));
    EXPECT_FALSE(int_column.CellsLoaded(second_file_offset, 1));
    auto all_valid_cursor =
        int_column.Scan(nullptr,
                        ColumnInterface::ScanOptions::ForData(
                            14, ColumnInterface::TargetType::Int32));
    ASSERT_NE(all_valid_cursor, nullptr);
    EXPECT_FALSE(int_column.CellsLoaded(first_file_offset, 1));
    EXPECT_FALSE(int_column.CellsLoaded(second_file_offset, 1));
    auto cross_chunk_options = ColumnInterface::ScanOptions::ForData(
        14, ColumnInterface::TargetType::Int32);
    auto scan_result = int_column.Scan(nullptr, cross_chunk_options);
    ASSERT_NE(scan_result, nullptr);
    EXPECT_FALSE(int_column.CellsLoaded(first_file_offset, 1));
    EXPECT_FALSE(int_column.CellsLoaded(second_file_offset, 1));

    std::vector<ColumnInterface::ScanBatch> scan_batches;
    int64_t processed = 0;
    while (processed < 5) {
        ColumnInterface::ScanBatch batch;
        ASSERT_TRUE(
            scan_result->Next(5 - processed,
                              ColumnInterface::ScanReadMode::DataAndValidity,
                              &batch));
        processed += batch.size;
        scan_batches.emplace_back(std::move(batch));
    }
    EXPECT_TRUE(int_column.CellsLoaded(cross_file_offsets, 2));

    std::vector<int64_t> batch_starts;
    std::vector<int64_t> batch_sizes;
    std::vector<int32_t> cross_chunk_values;
    for (const auto& batch : scan_batches) {
        batch_starts.emplace_back(batch.row_id_start);
        batch_sizes.emplace_back(batch.size);
        const auto* data = batch.values.data_as<int32_t>();
        cross_chunk_values.insert(
            cross_chunk_values.end(), data, data + batch.size);
    }
    EXPECT_EQ(batch_starts, (std::vector<int64_t>{14, 16}));
    EXPECT_EQ(batch_sizes, (std::vector<int64_t>{2, 3}));
    EXPECT_EQ(cross_chunk_values,
              (std::vector<int32_t>{140, 150, 160, 170, 180}));

    auto filtered_scan_options = ColumnInterface::ScanOptions::ForData(
        14, ColumnInterface::TargetType::Int32);
    filtered_scan_options.filter = skip_second_file;
    auto filtered_scan = int_column.Scan(nullptr, filtered_scan_options);
    ASSERT_NE(filtered_scan, nullptr);
    ColumnInterface::ScanBatch filtered_batch;
    ASSERT_TRUE(filtered_scan->Next(
        5, ColumnInterface::ScanReadMode::DataAndValidity, &filtered_batch));
    EXPECT_EQ(filtered_batch.row_id_start, 14);
    EXPECT_EQ(filtered_batch.size, 2);
    EXPECT_FALSE(filtered_batch.data_skipped);
    ASSERT_TRUE(filtered_scan->Next(
        3, ColumnInterface::ScanReadMode::DataAndValidity, &filtered_batch));
    EXPECT_EQ(filtered_batch.row_id_start, 16);
    EXPECT_EQ(filtered_batch.size, 3);
    EXPECT_TRUE(filtered_batch.data_skipped);
    EXPECT_TRUE(filtered_batch.values.empty());

    auto filter_options = ColumnInterface::ScanOptions::ForUnary(
        14, proto::plan::OpType::GreaterThan, IntValue(160));
    EXPECT_THROW(CollectFilteredRowIdPayload(int_column, filter_options, 6),
                 std::exception);

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, ManifestSlicesUsePhysicalFileRows) {
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    const auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_manifest_slices_" + std::to_string(::getpid()));
    std::filesystem::create_directories(dir);
    const FieldId id(kStringFieldId);
    const auto name = std::to_string(id.get());
    const auto schema =
        arrow::schema({arrow::field(name, arrow::utf8(), true)});
    const auto type = DataType::VARCHAR;
    const auto array = BuildNullableArray(type, 0, 16);
    auto first =
        WriteVortexBatches((dir / "source.vx").string(),
                           schema,
                           *properties,
                           {arrow::RecordBatch::Make(schema, 16, {array})});
    auto second = first;
    // Out-of-order slices overlap at rows 8 and 9 (a value and a NULL).
    first.start_index = 8;
    first.end_index = 12;
    second.start_index = 6;
    second.end_index = 10;
    auto group = MakeColumnGroup({first, second}, properties, {name});
    ASSERT_EQ(group->files().size(), 1);
    // A cancelled estimate must not poison the next projection of this file.
    folly::CancellationSource cancelled_load;
    OpContext load_ctx(cancelled_load.getToken());
    cancelled_load.requestCancellation();
    const auto& file = group->files().front();
    EXPECT_THROW(file.PlanFor(name).SelectedBytes(file, &load_ctx),
                 SegcoreError);
    VortexColumn column(id, MakeNullableFieldMeta(id, type), name, group);
    EXPECT_EQ(column.DataByteSize(), std::filesystem::file_size(first.path));
    EXPECT_EQ(column.EstimatedFieldBytes(),
              group->files().front().PlanFor(name).planner->memory_bytes() / 2);
    EXPECT_EQ(group->files().front().selected_cells, std::vector<uint64_t>{0});
    EXPECT_EQ(group->files().front().rows_per_cell, std::vector<uint64_t>{8});
    auto left = first, right = second;
    left.start_index = 0;
    right.start_index = left.end_index;
    right.end_index = 16;
    auto adjacent = MakeColumnGroup({right, left}, properties, {name});
    EXPECT_TRUE(adjacent->files().front().rows_per_cell.empty());
    EXPECT_TRUE(adjacent->files().front().selected_cells.empty());
    const std::vector<int64_t> physical{8, 9, 10, 11, 6, 7, 8, 9};
    ASSERT_EQ(column.NumRows(), physical.size());
    // The two slices share the single physical Cell written above.
    const int64_t second_start = 4;
    EXPECT_FALSE(column.CellsLoaded(&second_start, 1));
    column.PrefetchChunks(nullptr, {0});
    EXPECT_TRUE(column.CellsLoaded(&second_start, 1));
    group->ManualEvictCache();
    EXPECT_FALSE(column.CellsLoaded(&second_start, 1));
    for (auto policy : {ScanPinPolicy::AllCells, ScanPinPolicy::CursorOwned}) {
        auto scan = column.Scan(
            nullptr,
            ColumnInterface::ScanOptions::ForData(
                0, ColumnInterface::TargetType::StringView, policy));
        scan->Seek(1);
        for (int64_t pos = 1; pos < static_cast<int64_t>(physical.size());) {
            ColumnInterface::ScanBatch batch;
            ASSERT_TRUE(scan->Next(
                32, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
            ASSERT_EQ(batch.row_id_start, pos);
            ASSERT_GT(batch.size, 0);
            ASSERT_LE(pos + batch.size, physical.size());
            for (int64_t i = 0; i < batch.size; ++i) {
                const auto row = physical[pos + i];
                EXPECT_EQ(IsScanRowValid(batch, i), ExpectedValid(row));
                if (ExpectedValid(row)) {
                    EXPECT_EQ(batch.values.data_as<std::string_view>()[i],
                              ExpectedString(type, row));
                }
            }
            pos += batch.size;
        }
    }
    const std::vector<int64_t> offsets{7, 0, 4, 1, 4, 6};
    for (auto policy : {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
        auto result = column.Take(
            nullptr,
            {ColumnInterface::OffsetView::From(offsets.data(), offsets.size()),
             ColumnInterface::TargetType::StringView,
             nullptr,
             policy});
        for (size_t i = 0; i < offsets.size(); ++i) {
            const auto row = physical[offsets[i]];
            const auto item = result->Get<std::string_view>(i);
            EXPECT_EQ(item.is_valid, ExpectedValid(row));
            if (item.is_valid) {
                ASSERT_TRUE(item.value.has_value());
                EXPECT_EQ(*item.value, ExpectedString(type, row));
            }
        }
        // Both pin policies decode an overlapping physical row only once.
        EXPECT_EQ(result->Get<std::string_view>(1).value->data(),
                  result->Get<std::string_view>(5).value->data());
    }
    // These slices overlap, but the requested rows are disjoint and reversed.
    const int64_t reversed[] = {2, 5};
    auto disjoint = column.Take(nullptr,
                                {ColumnInterface::OffsetView::From(reversed, 2),
                                 ColumnInterface::TargetType::StringView,
                                 nullptr,
                                 TakePinPolicy::CurrentCell});
    EXPECT_EQ(disjoint->Get<std::string_view>(0).value,
              ExpectedString(type, 10));
    EXPECT_EQ(disjoint->Get<std::string_view>(1).value,
              ExpectedString(type, 7));
    // Skipping one slice must not suppress data from an overlapping slice.
    int calls = 0;
    auto filter = std::make_shared<const detail::ColumnFilter>(
        detail::ColumnFilter::MetricsSource::PreloadedStatistics,
        [&](int64_t slice) {
            ++calls;
            return slice == 0;
        });
    auto filtered = column.Take(
        nullptr,
        {ColumnInterface::OffsetView::From(offsets.data(), offsets.size()),
         ColumnInterface::TargetType::StringView,
         filter,
         TakePinPolicy::Batch});
    EXPECT_EQ(calls, 2);
    for (size_t i = 0; i < offsets.size(); ++i) {
        const auto item = filtered->Get<std::string_view>(i);
        EXPECT_EQ(item.data_skipped, offsets[i] < second_start);
        EXPECT_EQ(item.is_valid, ExpectedValid(physical[offsets[i]]));
        EXPECT_EQ(item.value.has_value(), item.is_valid && !item.data_skipped);
    }
    std::vector<int> callbacks(offsets.size());
    column.BulkIsValid(
        nullptr,
        [&](bool valid, size_t i) {
            ASSERT_LT(i, offsets.size());
            ++callbacks[i];
            EXPECT_EQ(valid, ExpectedValid(physical[offsets[i]]));
        },
        offsets.data(),
        offsets.size());
    EXPECT_EQ(callbacks, std::vector<int>(offsets.size(), 1));
    const auto options = ColumnInterface::ScanOptions::ForUnary(
        1, proto::plan::OpType::Equal, StringValue(ExpectedString(type, 7)));
    EXPECT_EQ(CollectFilteredRowIdPayload(column, options, 7),
              (std::vector<int64_t>{1, 5, 7}));  // two NULLs, one match

    folly::CancellationSource cancellation;
    OpContext op_ctx(cancellation.getToken());
    auto row_ids = column.Scan(&op_ctx, options);
    ASSERT_NE(row_ids, nullptr);
    cancellation.requestCancellation();
    try {
        VortexColumnGroup cancelled_group(
            {first, second},
            properties,
            {name},
            1,
            CacheWarmupPolicy::CacheWarmupPolicy_Disable,
            &op_ctx);
        FAIL() << "expected cancelled Vortex group load";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
    }
    ColumnInterface::ScanBatch cancelled;
    try {
        row_ids->Next(7, ScanReadMode::DataAndValidity, &cancelled);
        FAIL() << "expected cancelled row ID scan";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
        EXPECT_EQ(row_ids->Position(), 1);
    }

    // Duplicate rows straddle the validity decode boundary in physical order.
    constexpr int64_t count = 1031;
    auto full = WriteVortexBatches(
        (dir / "validity.vx").string(),
        schema,
        *properties,
        {arrow::RecordBatch::Make(
            schema, count, {BuildNullableArray(type, 0, count)})});
    auto tail = full;
    tail.start_index = 1022;
    VortexColumn repeated(id,
                          MakeNullableFieldMeta(id, type),
                          name,
                          MakeColumnGroup({tail, full}, properties, {name}));
    std::vector<int64_t> reversed_rows;
    for (int64_t row = repeated.NumRows(); row > 0; --row) {
        reversed_rows.push_back(row - 1);
    }
    auto validity =
        repeated.Take(nullptr,
                      {ColumnInterface::OffsetView::From(reversed_rows.data(),
                                                         reversed_rows.size()),
                       ColumnInterface::TargetType::None,
                       nullptr,
                       TakePinPolicy::Batch});
    for (size_t i = 0; i < reversed_rows.size(); ++i) {
        EXPECT_EQ(validity->IsValid(i), ExpectedValid(count - 1 - i % count));
    }

    first.properties.erase(milvus_storage::api::kPropertyFileSize);
    second.Set(milvus_storage::api::kPropertyFileSize,
               std::filesystem::file_size(second.path) + 1);
    try {
        MakeColumnGroup({first, second}, properties, {name});
        FAIL() << "conflicting size for the same physical file";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
    }
    second.properties.erase(milvus_storage::api::kPropertyFileSize);
    // A tail-read hint, not the physical footer length.
    second.Set(milvus_storage::api::kPropertyFooterSize, 1);
    EXPECT_NO_THROW(MakeColumnGroup({first, second}, properties, {name}));

    for (const auto& [start, end] :
         {std::pair{-1, 2}, {2, 2}, {3, 2}, {0, 17}}) {
        second.start_index = start;
        second.end_index = end;
        EXPECT_THROW(MakeColumnGroup({second}, properties, {name}),
                     SegcoreError);
    }
    second.start_index = 0;
    second.end_index = 17;
    EXPECT_THROW(MakeColumnGroup({first, second}, properties, {name}),
                 SegcoreError);
    second.end_index = std::numeric_limits<int64_t>::max();
    EXPECT_THROW(MakeColumnGroup({first, second}, properties, {name}),
                 SegcoreError);
    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, TakePinPoliciesControlSourceLifetime) {
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_take_pin_policy_" + std::to_string(::getpid()) + "_" +
         std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);
    const auto field_name = std::to_string(kStringFieldId);
    auto schema =
        arrow::schema({arrow::field(field_name, arrow::utf8(), true)});
    std::vector<VortexColumn::FileInfo> files;
    for (int64_t file_id = 0; file_id < 3; ++file_id) {
        arrow::StringBuilder builder;
        ASSERT_TRUE(
            builder.Append(file_id == 0 ? "invalid WKT" : "POINT(1 2)").ok());
        ASSERT_TRUE(builder.AppendNull().ok());
        std::shared_ptr<arrow::Array> array;
        ASSERT_TRUE(builder.Finish(&array).ok());
        auto file = WriteVortexBatches(
            (dir / ("cg" + std::to_string(file_id) + ".vx")).string(),
            schema,
            *properties,
            {arrow::RecordBatch::Make(schema, 2, {std::move(array)})});
        files.push_back(std::move(file));
    }
    // The repeated first file must still be decoded before the single-slice second.
    files.push_back(files.front());
    auto group = MakeColumnGroup(files, properties, {field_name});
    FieldMeta meta(FieldName("geometry"),
                   FieldId(kStringFieldId),
                   DataType::GEOMETRY,
                   true,
                   std::nullopt);
    VortexColumn column(FieldId(kStringFieldId), meta, field_name, group);
    const int64_t first[]{0};
    const int64_t second[]{2};
    const int64_t unrelated[]{4};
    const int64_t offsets[]{2, 0, 3, 2, 1};
    ScopedGeosResources geos("Take pin policy test");
    const auto expected = Geometry(geos.ctx, "POINT(1 2)").to_wkb_string();
    // The malformed file only contributes via its last slice, after row 2.
    const int64_t late_failure[]{6, 2};
    group->ManualEvictCache();
    EXPECT_THROW(column.Take(nullptr,
                             {OffsetView::From(late_failure, 2),
                              TargetType::StringView,
                              nullptr,
                              TakePinPolicy::CurrentCell}),
                 SegcoreError);
    EXPECT_TRUE(column.CellsLoaded(second, 1));
    for (const auto policy :
         {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
        SCOPED_TRACE(static_cast<int>(policy));
        group->ManualEvictCache();
        // Failure after the first file is decoded reveals whether the second
        // file was pre-pinned, without adding a test hook to the reader.
        EXPECT_THROW(column.Take(nullptr,
                                 {OffsetView::From(offsets, std::size(offsets)),
                                  TargetType::StringView,
                                  nullptr,
                                  policy}),
                     SegcoreError);
        EXPECT_TRUE(column.CellsLoaded(first, 1));
        EXPECT_EQ(column.CellsLoaded(second, 1),
                  policy == TakePinPolicy::Batch);
        EXPECT_FALSE(column.CellsLoaded(unrelated, 1));
        group->ManualEvictCache();
        EXPECT_FALSE(column.CellsLoaded(first, 1));
        EXPECT_FALSE(column.CellsLoaded(second, 1));

        auto skip_first = std::make_shared<const detail::ColumnFilter>(
            detail::ColumnFilter::MetricsSource::PreloadedStatistics,
            [](int64_t cell_id) { return cell_id == 0; });
        auto take = column.Take(nullptr,
                                {OffsetView::From(offsets, std::size(offsets)),
                                 TargetType::StringView,
                                 skip_first,
                                 policy});
        ASSERT_NE(take, nullptr);
        EXPECT_TRUE(take->IsOwned());
        EXPECT_TRUE(column.CellsLoaded(first, 1));
        EXPECT_TRUE(column.CellsLoaded(second, 1));
        EXPECT_FALSE(column.CellsLoaded(unrelated, 1));
        group->ManualEvictCache();
        EXPECT_FALSE(column.CellsLoaded(first, 1));
        EXPECT_FALSE(column.CellsLoaded(second, 1));
        EXPECT_TRUE(take->Get<std::string_view>(1).is_valid);
        EXPECT_TRUE(take->Get<std::string_view>(1).data_skipped);
        EXPECT_FALSE(take->IsValid(4));
        EXPECT_TRUE(take->Get<std::string_view>(4).data_skipped);
        EXPECT_FALSE(take->IsValid(2));
        EXPECT_EQ(*take->Get<std::string_view>(0).value,
                  *take->Get<std::string_view>(3).value);
        auto owned = take->GetOwn();
        take.reset();
        EXPECT_FALSE(owned.validity[2]);
        EXPECT_FALSE(owned.validity[4]);
        EXPECT_EQ(owned.values.data_as<std::string_view>()[0], expected);
        EXPECT_FALSE(column.CellsLoaded(second, 1));

        const int64_t masked_offsets[]{2, -1, 3, 2};
        TargetBitmap mask(std::size(masked_offsets), true);
        mask.set(1, false);
        auto mask_view = mask.view();
        auto selected = column.Take(
            nullptr,
            {OffsetView::From(masked_offsets, std::size(masked_offsets)),
             TargetType::StringView,
             nullptr,
             policy,
             &mask_view});
        ASSERT_NE(selected, nullptr);
        EXPECT_FALSE(column.CellsLoaded(first, 1));
        EXPECT_TRUE(column.CellsLoaded(second, 1));
        EXPECT_FALSE(column.CellsLoaded(unrelated, 1));
        group->ManualEvictCache();
        EXPECT_EQ(*selected->Get<std::string_view>(0).value, expected);
        EXPECT_FALSE(selected->IsValid(2));
        EXPECT_FALSE(column.CellsLoaded(second, 1));
    }
    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, CursorOwnedScanReleasesOldFileBeforePinningNextFile) {
    auto schema = MakeSchema();
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir = std::filesystem::temp_directory_path() /
               ("milvus_vortex_cursor_pin_transition_test_" +
                std::to_string(::getpid()) + "_" +
                std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);

    auto file0 =
        WriteVortexFile((dir / "cg0.vx").string(), schema, *properties, 0);
    auto file1 =
        WriteVortexFile((dir / "cg1.vx").string(), schema, *properties, 16);
    auto column_group = MakeColumnGroup(
        {file0, file1}, properties, {std::to_string(kIntFieldId)});
    FieldMeta field_meta(FieldName("int_field"),
                         FieldId(kIntFieldId),
                         DataType::INT32,
                         false,
                         std::nullopt);
    VortexColumn column(FieldId(kIntFieldId),
                        field_meta,
                        std::to_string(kIntFieldId),
                        column_group);

    folly::CancellationSource cancellation_source;
    OpContext op_ctx(cancellation_source.getToken());
    auto cursor = column.Scan(&op_ctx,
                              ColumnInterface::ScanOptions::ForData(
                                  14,
                                  ColumnInterface::TargetType::Int32,
                                  ColumnInterface::ScanPinPolicy::CursorOwned));
    ASSERT_NE(cursor, nullptr);

    const int64_t first_file_offset[]{14};
    const int64_t second_file_offset[]{16};
    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(
        2, ColumnInterface::ScanReadMode::DataAndValidity, &batch));
    EXPECT_TRUE(column.CellsLoaded(first_file_offset, 1));
    EXPECT_FALSE(column.CellsLoaded(second_file_offset, 1));
    batch = {};

    cancellation_source.requestCancellation();
    EXPECT_THROW(
        column.Scan(&op_ctx,
                    ScanOptions::ForData(
                        0, TargetType::Int32, ScanPinPolicy::AllCells)),
        SegcoreError);
    EXPECT_THROW(
        cursor->Next(1, ColumnInterface::ScanReadMode::DataAndValidity, &batch),
        std::exception);

    // A non-nullable validity request has no file reads to check cancellation.
    for (const auto type : {TargetType::Int32, TargetType::None}) {
        for (auto policy : {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
            try {
                column.Take(&op_ctx,
                            {OffsetView::From(first_file_offset, 1),
                             type,
                             nullptr,
                             policy});
                FAIL() << "expected cancelled Take";
            } catch (const SegcoreError& error) {
                EXPECT_EQ(error.get_error_code(), ErrorCode::FollyCancel);
            }
        }
    }
    column.ManualEvictCache();
    EXPECT_FALSE(column.CellsLoaded(first_file_offset, 1));
    EXPECT_FALSE(column.CellsLoaded(second_file_offset, 1));

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, MultiFieldColumnsShareColumnGroup) {
    auto schema = MakeSchema();
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());

    auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_column_group_test_" + std::to_string(::getpid()) + "_" +
         std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);

    auto file_info =
        WriteVortexFile((dir / "cg0.vx").string(), schema, *properties);
    auto column_group = std::make_shared<VortexColumnGroup>(
        std::vector<VortexColumn::FileInfo>{file_info},
        properties,
        std::vector<std::string>{std::to_string(kIntFieldId),
                                 std::to_string(kStringFieldId)},
        3,
        CacheWarmupPolicy::CacheWarmupPolicy_Disable,
        nullptr);
    ASSERT_EQ(column_group->files().size(), 1);
    EXPECT_EQ(column_group->num_fields(), 3);
    const auto& planners = column_group->files()[0].field_plans;
    EXPECT_EQ(planners.size(), 2);
    EXPECT_EQ(planners.at(std::to_string(kIntFieldId)).planner->rows(), 16);
    EXPECT_EQ(planners.at(std::to_string(kStringFieldId)).planner->rows(), 16);

    FieldMeta int_meta(FieldName("int_field"),
                       FieldId(kIntFieldId),
                       DataType::INT32,
                       false,
                       std::nullopt);
    VortexColumn int_column(FieldId(kIntFieldId),
                            int_meta,
                            std::to_string(kIntFieldId),
                            column_group);

    FieldMeta string_meta(FieldName("string_field"),
                          FieldId(kStringFieldId),
                          DataType::VARCHAR,
                          128,
                          false,
                          std::nullopt);
    VortexColumn string_column(FieldId(kStringFieldId),
                               string_meta,
                               std::to_string(kStringFieldId),
                               column_group);

    EXPECT_TRUE(int_column.IsInMultiFieldColumnGroup());
    EXPECT_TRUE(string_column.IsInMultiFieldColumnGroup());
    EXPECT_EQ(int_column.NumRows(), 16);
    EXPECT_EQ(string_column.NumRows(), 16);
    EXPECT_EQ(CollectIntScanValues(int_column, 4, 4),
              (std::vector<int32_t>{40, 50, 60, 70}));
    EXPECT_EQ(CollectStringScanValues(string_column, 4, 4),
              (std::vector<std::string>{"v4", "v5", "v6", "v7"}));

    auto string_filter_options = ColumnInterface::ScanOptions::ForUnary(
        0, proto::plan::OpType::Equal, StringValue("v4"));
    EXPECT_TRUE(string_column.SupportsScanPushdown(string_filter_options));
    EXPECT_EQ(
        CollectFilteredRowIdPayload(string_column, string_filter_options, 16),
        (std::vector<int64_t>{4}));

    auto filter_options = ColumnInterface::ScanOptions::ForBinaryRange(
        0, IntValue(30), true, IntValue(60), true);
    EXPECT_FALSE(int_column.SupportsScanPushdown(filter_options));
    EXPECT_THROW(CollectFilteredRowIdPayload(int_column, filter_options, 16),
                 std::exception);

    const int64_t loaded_offset = 4;
    EXPECT_TRUE(int_column.CellsLoaded(&loaded_offset, 1));
    EXPECT_TRUE(string_column.CellsLoaded(&loaded_offset, 1));
    int_column.ManualEvictCache();
    EXPECT_TRUE(int_column.CellsLoaded(&loaded_offset, 1));
    EXPECT_TRUE(string_column.CellsLoaded(&loaded_offset, 1));
    column_group->ManualEvictCache();
    EXPECT_FALSE(int_column.CellsLoaded(&loaded_offset, 1));
    EXPECT_FALSE(string_column.CellsLoaded(&loaded_offset, 1));

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, RejectsIncompatibleArrowTypeAtConstruction) {
    auto schema = MakeSchema();
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir = std::filesystem::temp_directory_path() /
               ("milvus_vortex_column_type_mismatch_test_" +
                std::to_string(::getpid()) + "_" +
                std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);

    auto file_info = WriteVortexFile(
        (dir / "type_mismatch.vx").string(), schema, *properties);
    auto column_group =
        MakeColumnGroup({file_info}, properties, {std::to_string(kIntFieldId)});
    FieldMeta mismatched_meta(FieldName("int_field"),
                              FieldId(kIntFieldId),
                              DataType::INT64,
                              false,
                              std::nullopt);

    try {
        VortexColumn column(FieldId(kIntFieldId),
                            mismatched_meta,
                            std::to_string(kIntFieldId),
                            column_group);
        FAIL() << "expected incompatible Arrow type to be rejected";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
    }

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, RejectsNullRowsForNonNullableField) {
    auto schema = MakeNullableSchema();
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir = std::filesystem::temp_directory_path() /
               ("milvus_vortex_column_nullability_mismatch_test_" +
                std::to_string(::getpid()) + "_" +
                std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);

    auto file_info = WriteNullableVortexFile(
        (dir / "nullability_mismatch.vx").string(), schema, *properties);
    const FieldId field_id(kNullableFieldIdBase + 4);
    auto column_group = MakeColumnGroup(
        {file_info}, properties, {std::to_string(field_id.get())});
    FieldMeta non_nullable_meta(FieldName("non_nullable_int64"),
                                field_id,
                                DataType::INT64,
                                false,
                                std::nullopt);
    VortexColumn column(field_id,
                        non_nullable_meta,
                        std::to_string(field_id.get()),
                        column_group);

    std::vector<int64_t> offsets{0, 1, 2, 3};
    try {
        column.Take(
            nullptr,
            ColumnInterface::TakeOptions{ColumnInterface::OffsetView::From(
                                             offsets.data(), offsets.size()),
                                         ColumnInterface::TargetType::Int64});
        FAIL() << "expected take to reject physical nulls";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
    }

    auto cursor = column.Scan(nullptr,
                              ColumnInterface::ScanOptions::ForData(
                                  0, ColumnInterface::TargetType::Int64));
    ASSERT_NE(cursor, nullptr);

    ColumnInterface::ScanBatch scan_batch;
    try {
        cursor->Next(kNullableRows,
                     ColumnInterface::ScanReadMode::DataAndValidity,
                     &scan_batch);
        FAIL() << "expected physical nulls to be rejected";
    } catch (const SegcoreError& error) {
        EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
    }

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, PreservesNormalizationForDataScan) {
    constexpr int64_t timestamp_field_id = kNormalizedFieldIdBase;
    constexpr int64_t geometry_field_id = kNormalizedFieldIdBase + 1;
    const auto timestamp_type = arrow::timestamp(arrow::TimeUnit::MILLI);
    auto schema = arrow::schema(
        {arrow::field(
             std::to_string(timestamp_field_id), timestamp_type, false),
         arrow::field(
             std::to_string(geometry_field_id), arrow::utf8(), false)});

    arrow::TimestampBuilder timestamp_builder(timestamp_type,
                                              arrow::default_memory_pool());
    arrow::StringBuilder geometry_builder;
    const std::vector<int64_t> timestamp_millis{1700000000000LL,
                                                1700000000123LL};
    const std::vector<std::string> geometry_wkt{"POINT (1 2)", "POINT (3 4)"};
    for (size_t i = 0; i < timestamp_millis.size(); ++i) {
        ASSERT_TRUE(timestamp_builder.Append(timestamp_millis[i]).ok());
        ASSERT_TRUE(geometry_builder.Append(geometry_wkt[i]).ok());
    }
    std::shared_ptr<arrow::Array> timestamps;
    std::shared_ptr<arrow::Array> geometries;
    ASSERT_TRUE(timestamp_builder.Finish(&timestamps).ok());
    ASSERT_TRUE(geometry_builder.Finish(&geometries).ok());
    auto batch = arrow::RecordBatch::Make(
        schema, timestamp_millis.size(), {timestamps, geometries});

    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir = std::filesystem::temp_directory_path() /
               ("milvus_vortex_column_normalization_test_" +
                std::to_string(::getpid()) + "_" +
                std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);
    auto file_info = WriteVortexBatches(
        (dir / "normalization.vx").string(), schema, *properties, {batch});
    auto column_group = MakeColumnGroup({file_info},
                                        properties,
                                        {std::to_string(timestamp_field_id),
                                         std::to_string(geometry_field_id)});

    FieldMeta timestamp_meta(FieldName("timestamp_field"),
                             FieldId(timestamp_field_id),
                             DataType::TIMESTAMPTZ,
                             false,
                             std::nullopt);
    VortexColumn timestamp_column(FieldId(timestamp_field_id),
                                  timestamp_meta,
                                  std::to_string(timestamp_field_id),
                                  column_group);
    auto timestamp_scan =
        timestamp_column.Scan(nullptr,
                              ColumnInterface::ScanOptions::ForData(
                                  0, ColumnInterface::TargetType::Int64));
    ASSERT_NE(timestamp_scan, nullptr);
    ColumnInterface::ScanBatch timestamp_batch;
    ASSERT_TRUE(
        timestamp_scan->Next(1024,
                             ColumnInterface::ScanReadMode::DataAndValidity,
                             &timestamp_batch));
    EXPECT_EQ(timestamp_batch.size, 2);
    const auto* timestamp_values = timestamp_batch.values.data_as<int64_t>();
    EXPECT_EQ(timestamp_values[0], timestamp_millis[0] * 1000);
    EXPECT_EQ(timestamp_values[1], timestamp_millis[1] * 1000);
    EXPECT_FALSE(
        timestamp_scan->Next(1024,
                             ColumnInterface::ScanReadMode::DataAndValidity,
                             &timestamp_batch));
    const std::vector<int64_t> timestamp_offsets{1, 0};
    auto timestamp_take = timestamp_column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(timestamp_offsets.data(),
                                              timestamp_offsets.size()),
            ColumnInterface::TargetType::Int64});
    ASSERT_NE(timestamp_take, nullptr);
    ASSERT_EQ(timestamp_take->Size(),
              static_cast<int64_t>(timestamp_offsets.size()));
    EXPECT_EQ(*timestamp_take->Get<int64_t>(0).value,
              timestamp_millis[1] * 1000);
    EXPECT_EQ(*timestamp_take->Get<int64_t>(1).value,
              timestamp_millis[0] * 1000);

    FieldMeta geometry_meta(FieldName("geometry_field"),
                            FieldId(geometry_field_id),
                            DataType::GEOMETRY,
                            false,
                            std::nullopt);
    VortexColumn geometry_column(FieldId(geometry_field_id),
                                 geometry_meta,
                                 std::to_string(geometry_field_id),
                                 column_group);
    const auto geometry_values = CollectStringScanValues(geometry_column, 0, 2);
    ASSERT_EQ(geometry_values.size(), geometry_wkt.size());
    auto ctx = GetThreadLocalGEOSContext();
    for (size_t i = 0; i < geometry_values.size(); ++i) {
        EXPECT_EQ(geometry_values[i],
                  Geometry(ctx, geometry_wkt[i].c_str()).to_wkb_string());
    }

    FixedVector<int32_t> geometry_offsets{1, 0};
    auto offset_views =
        geometry_column.StringViewsByOffsets(nullptr, 0, geometry_offsets);
    ASSERT_EQ(offset_views.get().first.size(), geometry_offsets.size());
    EXPECT_EQ(offset_views.get().first[0],
              Geometry(ctx, geometry_wkt[1].c_str()).to_wkb_string());
    EXPECT_EQ(offset_views.get().first[1],
              Geometry(ctx, geometry_wkt[0].c_str()).to_wkb_string());

    std::vector<std::string> bulk_geometry_values;
    auto geometry_cursor = geometry_column.Scan(
        nullptr,
        ScanOptions::ForData(
            0, TargetType::StringView, ScanPinPolicy::CursorOwned));
    ASSERT_NE(geometry_cursor, nullptr);
    ScanBatch geometry_batch;
    while (geometry_cursor->Next(
        1, ScanReadMode::DataAndValidity, &geometry_batch)) {
        ASSERT_EQ(geometry_batch.row_id_start, bulk_geometry_values.size());
        ASSERT_EQ(geometry_batch.size, 1);
        ASSERT_TRUE(IsScanRowValid(geometry_batch, 0));
        bulk_geometry_values.emplace_back(
            geometry_batch.values.data_as<std::string_view>()[0]);
    }
    ASSERT_EQ(bulk_geometry_values.size(), geometry_wkt.size());
    for (size_t i = 0; i < bulk_geometry_values.size(); ++i) {
        EXPECT_EQ(bulk_geometry_values[i],
                  Geometry(ctx, geometry_wkt[i].c_str()).to_wkb_string());
    }

    const std::vector<int64_t> taken_geometry_offsets{1, 0};
    bulk_geometry_values.clear();
    auto bulk_geometry_take =
        geometry_column.Take(nullptr,
                             {OffsetView::From(taken_geometry_offsets.data(),
                                               taken_geometry_offsets.size()),
                              TargetType::StringView});
    ASSERT_NE(bulk_geometry_take, nullptr);
    ASSERT_EQ(bulk_geometry_take->Size(), taken_geometry_offsets.size());
    const auto geometry_items = bulk_geometry_take->Access<std::string_view>();
    for (size_t i = 0; i < taken_geometry_offsets.size(); ++i) {
        const auto item = geometry_items[i];
        ASSERT_TRUE(item.is_valid);
        ASSERT_TRUE(item.value);
        bulk_geometry_values.emplace_back(*item.value);
    }
    EXPECT_EQ(bulk_geometry_values,
              (std::vector<std::string>{
                  Geometry(ctx, geometry_wkt[1].c_str()).to_wkb_string(),
                  Geometry(ctx, geometry_wkt[0].c_str()).to_wkb_string()}));

    auto geometry_take = geometry_column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(taken_geometry_offsets.data(),
                                              taken_geometry_offsets.size()),
            ColumnInterface::TargetType::StringView});
    ASSERT_NE(geometry_take, nullptr);
    ASSERT_EQ(geometry_take->Size(),
              static_cast<int64_t>(taken_geometry_offsets.size()));
    EXPECT_EQ(*geometry_take->Get<std::string_view>(0).value,
              Geometry(ctx, geometry_wkt[1].c_str()).to_wkb_string());
    EXPECT_EQ(*geometry_take->Get<std::string_view>(1).value,
              Geometry(ctx, geometry_wkt[0].c_str()).to_wkb_string());

    std::filesystem::remove_all(dir);
}

namespace {

std::filesystem::path
MakeVortexTestDir(const std::string& name,
                  const std::shared_ptr<milvus_storage::api::Properties>& p) {
    auto dir = std::filesystem::temp_directory_path() /
               (name + "_" + std::to_string(::getpid()) + "_" +
                std::to_string(reinterpret_cast<uintptr_t>(p.get())));
    std::filesystem::create_directories(dir);
    return dir;
}

// One row of a single-level element-nullable Array<Int64>: nullopt is a NULL
// row, a nullopt element is a NULL element.
using Int64ListRow = std::optional<std::vector<std::optional<int64_t>>>;

std::shared_ptr<arrow::Array>
BuildInt64ListArray(const std::vector<Int64ListRow>& rows) {
    auto values = std::make_shared<arrow::Int64Builder>();
    arrow::ListBuilder builder(arrow::default_memory_pool(), values);
    for (const auto& row : rows) {
        if (!row.has_value()) {
            EXPECT_TRUE(builder.AppendNull().ok());
            continue;
        }
        EXPECT_TRUE(builder.Append().ok());
        for (const auto& value : *row) {
            if (value.has_value()) {
                EXPECT_TRUE(values->Append(*value).ok());
            } else {
                EXPECT_TRUE(values->AppendNull().ok());
            }
        }
    }
    std::shared_ptr<arrow::Array> array;
    EXPECT_TRUE(builder.Finish(&array).ok());
    return array;
}

// One row of a nested Array<Array<Int64>> with nullable inner arrays and
// leaves.
using Int64NestedRow = std::optional<
    std::vector<std::optional<std::vector<std::optional<int64_t>>>>>;

std::shared_ptr<arrow::Array>
BuildInt64NestedArray(const std::vector<Int64NestedRow>& rows) {
    auto values = std::make_shared<arrow::Int64Builder>();
    auto inner = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(), values);
    arrow::ListBuilder outer(arrow::default_memory_pool(), inner);
    for (const auto& row : rows) {
        if (!row.has_value()) {
            EXPECT_TRUE(outer.AppendNull().ok());
            continue;
        }
        EXPECT_TRUE(outer.Append().ok());
        for (const auto& element : *row) {
            if (!element.has_value()) {
                EXPECT_TRUE(inner->AppendNull().ok());
                continue;
            }
            EXPECT_TRUE(inner->Append().ok());
            for (const auto& value : *element) {
                if (value.has_value()) {
                    EXPECT_TRUE(values->Append(*value).ok());
                } else {
                    EXPECT_TRUE(values->AppendNull().ok());
                }
            }
        }
    }
    std::shared_ptr<arrow::Array> array;
    EXPECT_TRUE(outer.Finish(&array).ok());
    return array;
}

// ARRAY lengths in input order; nullopt is a NULL row.
using ArrayLengths = std::vector<std::optional<int64_t>>;

// Reads lengths and checks that the batches cover the input once, in order.
ArrayLengths
CollectArrayLengths(const ColumnInterface& column,
                    const ColumnInterface::ArrayLengthRows& rows) {
    ArrayLengths lengths;
    column.ReadArrayLengths(
        nullptr, rows, [&](const ColumnInterface::ArrayLengthBatch& batch) {
            EXPECT_EQ(batch.out_pos, static_cast<int64_t>(lengths.size()));
            EXPECT_GT(batch.size, 0);
            for (int64_t i = 0; i < batch.size; ++i) {
                lengths.push_back(!batch.validity || batch.validity[i]
                                      ? std::optional<int64_t>(batch.lengths[i])
                                      : std::nullopt);
            }
        });
    return lengths;
}

VortexColumn::FileInfo
WriteSingleColumnVortexFile(const std::filesystem::path& path,
                            int64_t field_id,
                            const std::shared_ptr<arrow::Array>& array,
                            const milvus_storage::api::Properties& properties) {
    auto schema = arrow::schema(
        {arrow::field(std::to_string(field_id), array->type(), true)});
    auto batch = arrow::RecordBatch::Make(schema, array->length(), {array});
    return WriteVortexBatches(path.string(), schema, properties, {batch});
}

template <typename Fn>
void
ExpectNotImplemented(Fn&& fn, const std::string& what) {
    try {
        fn();
        ADD_FAILURE() << what << " did not throw";
    } catch (const SegcoreError& e) {
        EXPECT_EQ(e.get_error_code(), ErrorCode::NotImplemented)
            << what << ": " << e.what();
    }
}

// ArrayValueView rows read back from an ArrayValue built from the output
// proto produced by Take.
std::vector<ArrayValue>
BulkArrayValues(const VortexColumn& column,
                const FieldMeta& field_meta,
                const std::vector<int64_t>& offsets) {
    std::vector<ArrayValue> values;
    auto take = column.Take(nullptr,
                            {OffsetView::From(offsets.data(), offsets.size()),
                             TargetType::ArrayValueView});
    EXPECT_NE(take, nullptr);
    if (!take) {
        return values;
    }
    const auto items = take->Access<ArrayValueView>();
    for (int64_t i = 0; i < items.Size(); ++i) {
        const auto item = items[i];
        values.emplace_back(
            item.is_valid ? item.value->output_data() : ScalarFieldProto{},
            field_meta.get_array_type_schema());
    }
    EXPECT_EQ(values.size(), offsets.size());
    return values;
}

// Every ArrayValueView read path of a native-list column: a full data scan,
// a take with repeated and unordered offsets, per-chunk views (whole chunk and
// a sub-range) and per-chunk views by offsets. check_row(view, row) asserts a
// valid row. NULL rows must come back invalid; scans and chunk views also
// return a NULL view for them, while take results carry no value.
template <typename CheckRow>
void
CheckArrayValueViewReads(const VortexColumn& column,
                         const std::vector<int64_t>& take_offsets,
                         const std::function<bool(int64_t)>& row_valid,
                         CheckRow&& check_row) {
    using TargetType = ColumnInterface::TargetType;
    const auto rows = static_cast<int64_t>(column.NumRows());
    const auto check = [&](const ArrayValueView& view,
                           bool valid,
                           int64_t row,
                           const std::string& path,
                           bool null_view = true) {
        SCOPED_TRACE(path + " row " + std::to_string(row));
        EXPECT_EQ(valid, row_valid(row));
        if (row_valid(row)) {
            check_row(view, row);
        } else if (null_view) {
            EXPECT_TRUE(view.is_null());
        }
    };

    auto cursor = column.Scan(
        nullptr,
        ColumnInterface::ScanOptions::ForData(0, TargetType::ArrayValueView));
    ASSERT_NE(cursor, nullptr);
    int64_t scanned = 0;
    while (scanned < rows) {
        ColumnInterface::ScanBatch batch;
        ASSERT_TRUE(cursor->Next(rows - scanned,
                                 ColumnInterface::ScanReadMode::DataAndValidity,
                                 &batch));
        ASSERT_GT(batch.size, 0);
        ASSERT_EQ(batch.row_id_start, scanned);
        ASSERT_EQ(batch.values.target_type, TargetType::ArrayValueView);
        const auto* values = batch.values.data_as<ArrayValueView>();
        for (int64_t i = 0; i < batch.size; ++i) {
            const auto valid = !batch.validity || batch.validity[i];
            check(values[i], valid, batch.row_id_start + i, "scan");
        }
        scanned += batch.size;
    }
    EXPECT_EQ(scanned, rows);

    auto take = column.Take(nullptr,
                            ColumnInterface::TakeOptions{
                                ColumnInterface::OffsetView::From(
                                    take_offsets.data(), take_offsets.size()),
                                TargetType::ArrayValueView});
    ASSERT_NE(take, nullptr);
    ASSERT_EQ(take->Size(), static_cast<int64_t>(take_offsets.size()));
    for (int64_t i = 0; i < take->Size(); ++i) {
        const auto valid = take->IsValid(i);
        const auto item = take->Get<ArrayValueView>(i);
        EXPECT_EQ(item.value.has_value(), valid);
        check(valid ? *item.value : ArrayValueView{},
              valid,
              take_offsets[i],
              "take",
              false);
    }

    int64_t chunk_start = 0;
    for (int64_t chunk = 0; chunk < column.num_chunks(); ++chunk) {
        const auto chunk_rows = column.chunk_row_nums(chunk);
        auto views = column.ArrayValueViews(nullptr, chunk, std::nullopt);
        ASSERT_EQ(views.get().first.size(), chunk_rows);
        for (int64_t i = 0; i < chunk_rows; ++i) {
            const auto valid = !views.get().second || views.get().second[i];
            check(views.get().first[i], valid, chunk_start + i, "chunk views");
        }
        if (chunk_rows > 1) {
            auto sub = column.ArrayValueViews(
                nullptr,
                chunk,
                std::make_pair<int64_t, int64_t>(1, chunk_rows - 1));
            ASSERT_EQ(sub.get().first.size(), chunk_rows - 1);
            for (int64_t i = 0; i < chunk_rows - 1; ++i) {
                const auto valid = !sub.get().second || sub.get().second[i];
                check(sub.get().first[i],
                      valid,
                      chunk_start + 1 + i,
                      "chunk sub-range views");
            }
        }
        FixedVector<int32_t> local;
        for (int64_t i = chunk_rows - 1; i >= 0; --i) {
            local.push_back(static_cast<int32_t>(i));
        }
        local.push_back(0);
        auto by_offsets =
            column.ArrayValueViewsByOffsets(nullptr, chunk, local);
        ASSERT_EQ(by_offsets.get().first.size(), local.size());
        for (size_t i = 0; i < local.size(); ++i) {
            check(by_offsets.get().first[i],
                  by_offsets.get().second[i],
                  chunk_start + local[i],
                  "views by offsets",
                  false);
        }
        chunk_start += chunk_rows;
    }
    EXPECT_EQ(chunk_start, rows);
}

}  // namespace

TEST(VortexColumnTest, OrdinaryStructChildUsesRawProjection) {
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    const auto dir = MakeVortexTestDir("vortex_struct_projection", properties);
    const FieldId id(301);
    const FieldMeta meta(FieldName("items[score]"),
                         id,
                         DataType::ARRAY,
                         DataType::INT64,
                         true,
                         true,
                         std::nullopt,
                         "events[score]");
    arrow::Int64Builder builder;
    ASSERT_TRUE(builder.Append(7).ok());
    ASSERT_TRUE(builder.AppendNull().ok());
    ASSERT_TRUE(builder.AppendValues({23, 41}).ok());
    auto scores = builder.Finish().ValueOrDie();
    ASSERT_TRUE(builder.AppendValues({1, 2, 3, 4}).ok());
    auto unused = builder.Finish().ValueOrDie();
    const std::vector<std::string> children{"unused", "score"};
    const auto null_last = arrow::Buffer::FromString(std::string(1, '\x07'));
    auto singletons =
        arrow::StructArray::Make({unused, scores}, children, null_last, 1)
            .ValueOrDie();
    auto objects =
        arrow::StructArray::Make({unused, scores}, children).ValueOrDie();
    arrow::Int32Builder offsets;
    ASSERT_TRUE(offsets.AppendValues({0, 2, 2, 4, 4}).ok());
    auto lists = arrow::ListArray::FromArrays(*offsets.Finish().ValueOrDie(),
                                              *objects,
                                              arrow::default_memory_pool(),
                                              null_last,
                                              1)
                     .ValueOrDie();
    for (const auto& source : arrow::ArrayVector{singletons, lists}) {
        SCOPED_TRACE(source->type()->ToString());
        auto schema = arrow::schema({arrow::field("events", source->type())});
        auto file = WriteVortexBatches(
            (dir / (source == lists ? "list.vx" : "struct.vx")).string(),
            schema,
            *properties,
            {arrow::RecordBatch::Make(schema, 4, {source})});
        auto group = MakeColumnGroup({file}, properties, {"events"});
        VortexColumn column(id, meta, "events", group, std::nullopt, true);
        auto raw = std::static_pointer_cast<arrow::ListArray>(
            storage::NormalizeArrowForChunkWriter({source}, meta, "events")
                .front());
        auto cursor =
            column.Scan(nullptr, ScanOptions::ForData(1, TargetType::None));
        ASSERT_NE(cursor, nullptr);
        ColumnInterface::ScanBatch batch;
        for (int64_t row = 1; row < raw->length();) {
            ASSERT_TRUE(cursor->Next(
                raw->length() - row, ScanReadMode::ValidityOnly, &batch));
            ASSERT_GT(batch.size, 0);
            EXPECT_EQ(batch.values.data, nullptr);
            for (int64_t i = 0; i < batch.size; ++i) {
                EXPECT_EQ(IsScanRowValid(batch, i), raw->IsValid(row + i));
            }
            row += batch.size;
        }
        auto values =
            std::static_pointer_cast<arrow::Int64Array>(raw->values());
        const std::vector<int64_t> order{3, 1, 0, 2, 0};
        CheckArrayValueViewReads(
            column,
            order,
            [&](int64_t row) { return raw->IsValid(row); },
            [&](const ArrayValueView& view, int64_t row) {
                ASSERT_EQ(view.size(), raw->value_length(row));
                for (int64_t i = 0; i < view.size(); ++i) {
                    const auto flat = raw->value_offset(row) + i;
                    ASSERT_EQ(view.is_valid(i), values->IsValid(flat));
                    if (view.is_valid(i)) {
                        EXPECT_EQ(view.get_data_unchecked<int64_t>(i),
                                  values->Value(flat));
                    }
                }
            });
        auto validity = column.Take(
            nullptr,
            {OffsetView::From(order.data(), order.size()), TargetType::None});
        ASSERT_NE(validity, nullptr);
        for (size_t i = 0; i < order.size(); ++i) {
            EXPECT_EQ(validity->IsValid(i), raw->IsValid(order[i]));
            EXPECT_EQ(column.IsValid(nullptr, order[i]),
                      raw->IsValid(order[i]));
        }
    }
    // Project across a parent decode boundary, preserving caller order and duplicates.
    constexpr int64_t rows = 1027;
    std::vector<int64_t> order;
    for (int64_t i = 0; i < rows; ++i) {
        ASSERT_TRUE(builder.Append(i).ok());
        order.push_back(rows - 1 - i);
    }
    order.push_back(rows - 1);
    auto dense = builder.Finish().ValueOrDie();
    auto parent =
        arrow::StructArray::Make({dense, dense}, children).ValueOrDie();
    auto schema = arrow::schema({arrow::field("events", parent->type())});
    auto file =
        WriteVortexBatches((dir / "dense.vx").string(),
                           schema,
                           *properties,
                           {arrow::RecordBatch::Make(schema, rows, {parent})});
    VortexColumn column(id,
                        meta,
                        "events",
                        MakeColumnGroup({file}, properties, {"events"}),
                        std::nullopt,
                        true);
    auto result = column.Take(nullptr,
                              {OffsetView::From(order.data(), order.size()),
                               TargetType::ArrayValueView,
                               nullptr,
                               TakePinPolicy::Batch});
    ASSERT_NE(result, nullptr);
    for (size_t i = 0; i < order.size(); ++i) {
        const auto item = result->Get<ArrayValueView>(i);
        ASSERT_TRUE(item.value);
        ASSERT_EQ(item.value->size(), 1);
        EXPECT_EQ(item.value->get_data_unchecked<int64_t>(0), order[i]);
    }
    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, OrdinaryStructRejectsInvalidFooterBinding) {
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    const auto dir = MakeVortexTestDir("vortex_invalid_struct", properties);
    const FieldId id(301);
    const FieldMeta meta(FieldName("items[score]"),
                         id,
                         DataType::ARRAY,
                         DataType::INT64,
                         true,
                         true,
                         std::nullopt,
                         "events[score]");
    arrow::Int64Builder ints;
    ASSERT_TRUE(ints.Append(7).ok());
    auto number = ints.Finish().ValueOrDie();
    arrow::StringBuilder strings;
    ASSERT_TRUE(strings.Append("seven").ok());
    auto word = strings.Finish().ValueOrDie();
    const arrow::ArrayVector invalid{
        BuildInt64ListArray({std::vector<std::optional<int64_t>>{7}}),
        arrow::StructArray::Make({number}, std::vector<std::string>{"other"})
            .ValueOrDie(),
        arrow::StructArray::Make({word}, std::vector<std::string>{"score"})
            .ValueOrDie()};
    for (size_t i = 0; i < invalid.size(); ++i) {
        SCOPED_TRACE(invalid[i]->type()->ToString());
        auto schema =
            arrow::schema({arrow::field("events", invalid[i]->type())});
        auto file = WriteVortexBatches(
            (dir / (std::to_string(i) + ".vx")).string(),
            schema,
            *properties,
            {arrow::RecordBatch::Make(schema, 1, {invalid[i]})});
        auto group = MakeColumnGroup({file}, properties, {"events"});
        try {
            VortexColumn column(id, meta, "events", group, std::nullopt, true);
            FAIL() << "invalid Struct binding was accepted";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
            EXPECT_NE(std::string(error.what()).find("score"),
                      std::string::npos);
        }
    }
    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, RepeatedSlicesPinOnlyRequestedPhysicalCells) {
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    milvus_storage::api::SetValue(
        *properties, PROPERTY_WRITER_VORTEX_FORMAT_VERSION, "2");
    milvus_storage::api::SetValue(
        *properties, PROPERTY_WRITER_VORTEX_V2_ROW_GROUP_MAX_SIZE, "131072");
    auto dir = MakeVortexTestDir("vortex_repeated_cells", properties);
    const FieldId id(kIntFieldId);
    const auto name = std::to_string(id.get());
    auto schema = arrow::schema({arrow::field(name, arrow::int64(), true)});
    constexpr int64_t rows = 1 << 17;
    constexpr int64_t batch = rows / 4;
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
    for (int64_t start = 0; start < rows; start += batch) {
        batches.push_back(arrow::RecordBatch::Make(
            schema,
            batch,
            {BuildNullableArray(DataType::INT64, start, batch)}));
    }
    auto full = WriteVortexBatches(
        (dir / "source.vx").string(), schema, *properties, batches);
    auto tail = full;
    tail.start_index = rows - 2;
    auto group = MakeColumnGroup({tail, full}, properties, {name});
    const auto& cells =
        group->files().front().PlanFor(name).planner->cell_metas();
    ASSERT_GT(cells.size(), 2);
    VortexColumn column(
        id, MakeNullableFieldMeta(id, DataType::INT64), name, group);
    const int64_t offsets[] = {2, 0, 3, 1, 2};
    auto result = column.Take(nullptr,
                              {OffsetView::From(offsets, 5),
                               ColumnInterface::TargetType::Int64,
                               nullptr,
                               TakePinPolicy::CurrentCell});
    ASSERT_NE(result, nullptr);
    auto values = result->Access<int64_t>();
    EXPECT_EQ(*values[0].value, 0);
    EXPECT_EQ(*values[1].value, (rows - 2) * 1000);
    EXPECT_FALSE(values[2].is_valid);
    EXPECT_EQ(*values[3].value, (rows - 1) * 1000);
    EXPECT_EQ(*values[4].value, 0);
    EXPECT_TRUE(column.CellsLoaded(offsets, 5));
    const int64_t middle = 2 + cells[1].row_offset;
    EXPECT_FALSE(column.CellsLoaded(&middle, 1));

    // Consecutive destinations, but a gap between the two physical Cells.
    auto head = full;
    head.end_index = 1;
    tail.start_index = rows - 1;
    auto sparse = MakeColumnGroup({head, tail}, properties, {name});
    const auto& file = sparse->files().front();
    EXPECT_EQ(file.selected_cells,
              (std::vector<uint64_t>{0, cells.back().cell_id}));
    EXPECT_EQ(file.rows_per_cell, (std::vector<uint64_t>{1, 1}));
    VortexColumn endpoints(
        id, MakeNullableFieldMeta(id, DataType::INT64), name, sparse);
    const int64_t ordered[] = {0, 0, 1, 1};
    auto split = endpoints.Take(nullptr,
                                {OffsetView::From(ordered, 4),
                                 ColumnInterface::TargetType::Int64,
                                 nullptr,
                                 TakePinPolicy::CurrentCell});
    ASSERT_NE(split, nullptr);
    auto items = split->Access<int64_t>();
    for (int i = 0; i < 4; ++i) {
        ASSERT_TRUE(items[i].is_valid);
        EXPECT_EQ(*items[i].value, i < 2 ? 0 : (rows - 1) * 1000);
    }
    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, OwnedTakeRetainsPayloadAcrossBatches) {
    constexpr int64_t field_id = kNormalizedFieldIdBase + 11;
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir =
        MakeVortexTestDir("milvus_vortex_owned_take_batches", properties);
    const auto name = std::to_string(field_id);
    const char* point = "POINT (1 2)";
    const auto wkb =
        Geometry(GetThreadLocalGEOSContext(), point).to_wkb_string();
    for (const auto type : {DataType::INT64,
                            DataType::ARRAY,
                            DataType::JSON,
                            DataType::GEOMETRY}) {
        // Cross the 1 MiB primitive or 1024-row variable-width batch boundary.
        const int64_t rows = type == DataType::INT64 ? (1 << 17) + 4 : 1028;
        std::vector<int64_t> offsets(rows);
        std::iota(offsets.rbegin(), offsets.rend(), 0);
        offsets.push_back(rows - 1);
        std::shared_ptr<arrow::Array> input;
        if (type == DataType::GEOMETRY) {
            arrow::StringBuilder builder;
            for (int64_t i = 0; i < rows; ++i) {
                ASSERT_TRUE((ExpectedValid(i) ? builder.Append(point)
                                              : builder.AppendNull())
                                .ok());
            }
            ASSERT_TRUE(builder.Finish(&input).ok());
        } else {
            input = BuildNullableArray(type, 0, rows);
        }
        auto file = WriteSingleColumnVortexFile(
            dir / (std::to_string(static_cast<int>(type)) + ".vx"),
            field_id,
            input,
            *properties);
        VortexColumn column(FieldId(field_id),
                            MakeNullableFieldMeta(FieldId(field_id), type),
                            name,
                            MakeColumnGroup({file}, properties, {name}));
        auto take = column.Take(
            nullptr,
            TakeOptions{OffsetView::From(offsets.data(), offsets.size()),
                        TargetTypeForDataType(type),
                        nullptr,
                        TakePinPolicy::Batch});
        ASSERT_NE(take, nullptr);
        auto data = take->GetOwn();
        take.reset();
        if (type == DataType::JSON) {
            const auto* json = data.values.data_as<Json>();
            EXPECT_EQ(json[0].c_str(), json[rows].c_str());
        }
        for (size_t i = 0; i < offsets.size(); ++i) {
            const auto row = offsets[i];
            ASSERT_EQ(data.validity[i], ExpectedValid(row));
            if (!data.validity[i]) {
                continue;
            }
            if (type == DataType::INT64) {
                EXPECT_EQ(data.values.data_as<int64_t>()[i], row * 1000);
            } else if (type == DataType::JSON) {
                const auto& json = data.values.data_as<Json>()[i];
                EXPECT_EQ(std::string_view(json), ExpectedString(type, row));
                EXPECT_NO_THROW((void)json.doc());
            } else if (type == DataType::GEOMETRY) {
                EXPECT_EQ(data.values.data_as<std::string_view>()[i], wkb);
            } else if (row != 0) {
                const auto& array = data.values.data_as<ArrayView>()[i];
                ASSERT_EQ(array.length(), 3);
                EXPECT_EQ(array.get_data_unchecked<int64_t>(0), row);
            }
        }
    }
    std::filesystem::remove_all(dir);
}

// Single-level element-nullable Array<Int64> stored as a native Arrow list,
// split over two Vortex files.
//   0 [10, NULL, 30]   1 [NULL]   2 NULL row
//   3 [50, NULL]       4 []       5 [60]
TEST(VortexColumnTest, ElementNullableArrayScanAndTake) {
    constexpr int64_t field_id = kNormalizedFieldIdBase + 11;
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir = MakeVortexTestDir("milvus_vortex_element_nullable_array_test",
                                 properties);

    auto first = WriteSingleColumnVortexFile(
        dir / "first.vx",
        field_id,
        BuildInt64ListArray(
            {std::vector<std::optional<int64_t>>{10, std::nullopt, 30},
             std::vector<std::optional<int64_t>>{std::nullopt},
             std::nullopt}),
        *properties);
    auto second = WriteSingleColumnVortexFile(
        dir / "second.vx",
        field_id,
        BuildInt64ListArray(
            {std::vector<std::optional<int64_t>>{50, std::nullopt},
             std::vector<std::optional<int64_t>>{},
             std::vector<std::optional<int64_t>>{60}}),
        *properties);

    auto column_group = MakeColumnGroup(
        {first, second}, properties, {std::to_string(field_id)});
    FieldMeta field_meta(FieldName("element_nullable_array"),
                         FieldId(field_id),
                         DataType::ARRAY,
                         DataType::INT64,
                         true,
                         true,
                         std::nullopt);
    ASSERT_TRUE(field_meta.is_native_list_array());
    ASSERT_TRUE(field_meta.has_nullable_array_element());
    VortexColumn column(
        FieldId(field_id), field_meta, std::to_string(field_id), column_group);
    ASSERT_EQ(column.NumRows(), 6);

    const auto check_row = [](const ArrayValueView& value, int64_t row) {
        ASSERT_FALSE(value.is_nested_array());
        if (row == 2) {
            EXPECT_TRUE(value.is_null());
            return;
        }
        ASSERT_FALSE(value.is_null());
        if (row == 0) {
            ASSERT_EQ(value.size(), 3);
            EXPECT_TRUE(value.is_valid(0));
            EXPECT_FALSE(value.is_valid(1));
            EXPECT_TRUE(value.is_valid(2));
            EXPECT_EQ(value.get_data_unchecked<int64_t>(0), 10);
            EXPECT_EQ(value.get_data_unchecked<int64_t>(2), 30);
        } else if (row == 1) {
            ASSERT_EQ(value.size(), 1);
            EXPECT_FALSE(value.is_valid(0));
        } else if (row == 3) {
            ASSERT_EQ(value.size(), 2);
            EXPECT_TRUE(value.is_valid(0));
            EXPECT_FALSE(value.is_valid(1));
            EXPECT_EQ(value.get_data_unchecked<int64_t>(0), 50);
        } else if (row == 4) {
            EXPECT_TRUE(value.empty());
        } else {
            ASSERT_EQ(row, 5);
            ASSERT_EQ(value.size(), 1);
            EXPECT_TRUE(value.is_valid(0));
            EXPECT_EQ(value.get_data_unchecked<int64_t>(0), 60);
        }
    };

    for (int64_t row = 0; row < 6; ++row) {
        EXPECT_EQ(column.IsValid(nullptr, row), row != 2) << row;
    }

    // Output preserves null elements, repeated and cross-file offsets.
    const std::vector<int64_t> offsets{5, 0, 2, 3, 1, 4, 0};
    auto values = BulkArrayValues(column, field_meta, offsets);
    for (size_t i = 0; i < offsets.size(); ++i) {
        check_row(values[i].View(), offsets[i]);
    }

    CheckArrayValueViewReads(
        column, offsets, [](int64_t row) { return row != 2; }, check_row);

    // The legacy ArrayView cannot carry element validity: rejected with the
    // same error ChunkedArrayColumn raises.
    const auto take = [&](ColumnInterface::TargetType target) {
        column.Take(
            nullptr,
            ColumnInterface::TakeOptions{ColumnInterface::OffsetView::From(
                                             offsets.data(), offsets.size()),
                                         target});
    };
    ExpectNotImplemented(
        [&] {
            column.Scan(nullptr,
                        ColumnInterface::ScanOptions::ForData(
                            0, ColumnInterface::TargetType::ArrayView));
        },
        "ArrayView scan");
    ExpectNotImplemented([&] { take(ColumnInterface::TargetType::ArrayView); },
                         "ArrayView take");
    ExpectNotImplemented([&] { column.ArrayViews(nullptr, 0, std::nullopt); },
                         "ArrayViews");
    ExpectNotImplemented(
        [&] {
            column.ArrayViewsByOffsets(nullptr, 0, FixedVector<int32_t>{0});
        },
        "ArrayViewsByOffsets");

    std::filesystem::remove_all(dir);
}

// Nested Array<Array<Int64>> with validity at every level: NULL row, NULL
// inner array, empty inner array, NULL leaf.
//   0 [[1, NULL], NULL, []]   1 NULL row   2 []   3 [[NULL], [4, 5]]
TEST(VortexColumnTest, NestedArrayValidityAtEveryLevel) {
    constexpr int64_t field_id = kNormalizedFieldIdBase + 12;
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir =
        MakeVortexTestDir("milvus_vortex_nested_validity_test", properties);
    using Leaf = std::vector<std::optional<int64_t>>;
    using Row = std::vector<std::optional<Leaf>>;
    auto nested = std::static_pointer_cast<arrow::ListArray>(
        BuildInt64NestedArray({Row{Leaf{1, std::nullopt}, std::nullopt, Leaf{}},
                               std::nullopt,
                               Row{},
                               Row{Leaf{std::nullopt}, Leaf{4, 5}}}));
    auto file = WriteSingleColumnVortexFile(
        dir / "nested.vx", field_id, nested, *properties);
    auto column_group =
        MakeColumnGroup({file}, properties, {std::to_string(field_id)});

    proto::schema::FieldSchema field_schema;
    field_schema.set_name("nested_validity");
    field_schema.set_fieldid(field_id);
    field_schema.set_data_type(proto::schema::DataType::Array);
    field_schema.set_element_type(proto::schema::DataType::Array);
    field_schema.set_nullable(true);
    field_schema.set_element_nullable(true);
    auto* root = field_schema.mutable_type_schema();
    root->set_nullable(true);
    auto* inner = root->mutable_array_element();
    inner->set_nullable(true);
    auto* leaf = inner->mutable_array_element();
    leaf->set_nullable(true);
    leaf->set_leaf_type(proto::schema::DataType::Int64);
    auto field_meta = FieldMeta::ParseFrom(field_schema);
    ASSERT_TRUE(field_meta.is_nested_array());
    ASSERT_TRUE(field_meta.has_nullable_array_element());
    VortexColumn column(
        FieldId(field_id), field_meta, std::to_string(field_id), column_group);

    const auto check_row = [](const ArrayValueView& value, int64_t row) {
        if (row == 1) {
            EXPECT_TRUE(value.is_null());
            return;
        }
        ASSERT_FALSE(value.is_null());
        ASSERT_TRUE(value.is_nested_array());
        if (row == 2) {
            EXPECT_TRUE(value.empty());
        } else if (row == 0) {
            ASSERT_EQ(value.size(), 3);
            EXPECT_TRUE(value.is_valid(0));
            auto first = value.array_at(0);
            ASSERT_EQ(first.size(), 2);
            EXPECT_TRUE(first.is_valid(0));
            EXPECT_FALSE(first.is_valid(1));
            EXPECT_EQ(first.get_data_unchecked<int64_t>(0), 1);
            EXPECT_FALSE(value.is_valid(1));
            EXPECT_TRUE(value.array_at(1).is_null());
            EXPECT_TRUE(value.is_valid(2));
            EXPECT_FALSE(value.array_at(2).is_null());
            EXPECT_TRUE(value.array_at(2).empty());
        } else {
            ASSERT_EQ(row, 3);
            ASSERT_EQ(value.size(), 2);
            auto first = value.array_at(0);
            ASSERT_EQ(first.size(), 1);
            EXPECT_FALSE(first.is_valid(0));
            auto second = value.array_at(1);
            ASSERT_EQ(second.size(), 2);
            EXPECT_TRUE(second.is_valid(0));
            EXPECT_TRUE(second.is_valid(1));
            EXPECT_EQ(second.get_data_unchecked<int64_t>(0), 4);
            EXPECT_EQ(second.get_data_unchecked<int64_t>(1), 5);
        }
    };

    const std::vector<int64_t> offsets{3, 1, 0, 2, 3};
    auto values = BulkArrayValues(column, field_meta, offsets);
    for (size_t i = 0; i < offsets.size(); ++i) {
        check_row(values[i].View(), offsets[i]);
    }

    CheckArrayValueViewReads(
        column, offsets, [](int64_t row) { return row != 1; }, check_row);
    ExpectNotImplemented(
        [&] {
            column.Scan(nullptr,
                        ColumnInterface::ScanOptions::ForData(
                            0, ColumnInterface::TargetType::ArrayView));
        },
        "ArrayView scan");

    // The same rows stored under a physical Struct parent keep all three
    // validity levels, not just the outer row bitmap.
    auto objects = arrow::StructArray::Make({nested->values()},
                                            std::vector<std::string>{"tags"})
                       .ValueOrDie();
    auto parent = arrow::ListArray::FromArrays(*nested->offsets(),
                                               *objects,
                                               arrow::default_memory_pool(),
                                               nested->null_bitmap(),
                                               nested->null_count())
                      .ValueOrDie();
    auto schema = arrow::schema({arrow::field("events", parent->type())});
    // Cross the 1024-row projection boundary with nullable nested Lists.
    auto repeated =
        arrow::Concatenate(arrow::ArrayVector(257, parent)).ValueOrDie();
    auto parent_file = WriteVortexBatches(
        (dir / "struct.vx").string(),
        schema,
        *properties,
        {arrow::RecordBatch::Make(schema, repeated->length(), {repeated})});
    field_schema.set_name("items[tags]");
    field_schema.set_external_field("events[tags]");
    VortexColumn projected(
        FieldId(field_id),
        FieldMeta::ParseFrom(field_schema),
        "events",
        MakeColumnGroup({parent_file}, properties, {"events"}),
        std::nullopt,
        true);
    std::vector<int64_t> selected(repeated->length());
    std::iota(selected.rbegin(), selected.rend(), 0);
    selected.push_back(0);
    CheckArrayValueViewReads(
        projected,
        selected,
        [](int64_t row) { return row % 4 != 1; },
        [&](const ArrayValueView& value, int64_t row) {
            check_row(value, row % 4);
        });

    std::filesystem::remove_all(dir);
}

// Struct element offsets are built from a native-list sub-field on a Vortex
// column, which has no Chunk access.
TEST(VortexColumnTest, NativeListStructElementOffsets) {
    constexpr int64_t field_id = kNormalizedFieldIdBase + 13;
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir =
        MakeVortexTestDir("milvus_vortex_struct_offsets_test", properties);
    using Leaf = std::vector<std::optional<int64_t>>;
    using Row = std::vector<std::optional<Leaf>>;
    auto first = WriteSingleColumnVortexFile(
        dir / "first.vx",
        field_id,
        BuildInt64NestedArray({Row{Leaf{1}, Leaf{2, 3}}, std::nullopt, Row{}}),
        *properties);
    auto second = WriteSingleColumnVortexFile(
        dir / "second.vx",
        field_id,
        BuildInt64NestedArray({Row{Leaf{}, Leaf{4}, Leaf{5}}}),
        *properties);
    auto column_group = MakeColumnGroup(
        {first, second}, properties, {std::to_string(field_id)});

    proto::schema::FieldSchema field_schema;
    field_schema.set_name("s[nested]");
    field_schema.set_fieldid(field_id);
    field_schema.set_data_type(proto::schema::DataType::Array);
    field_schema.set_element_type(proto::schema::DataType::Array);
    field_schema.set_nullable(true);
    field_schema.mutable_type_schema()->set_nullable(true);
    field_schema.mutable_type_schema()
        ->mutable_array_element()
        ->mutable_array_element()
        ->set_leaf_type(proto::schema::DataType::Int64);
    auto field_meta = FieldMeta::ParseFrom(field_schema);
    ASSERT_TRUE(field_meta.is_native_list_array());
    VortexColumn column(
        FieldId(field_id), field_meta, std::to_string(field_id), column_group);

    const int32_t selected[]{3, 1, 0, 2, 3};
    EXPECT_EQ(CollectArrayLengths(column, OffsetView::From(selected, 5)),
              (ArrayLengths{3, std::nullopt, 2, 0, 3}));

    auto offsets =
        StructElementOffsetsSealed::BuildFromColumn(column, field_meta, 4);
    ASSERT_EQ(offsets->GetRowCount(), 4);
    EXPECT_EQ(offsets->GetTotalElementCount(), 5);
    const std::vector<std::pair<int32_t, int32_t>> expected{
        {0, 2}, {2, 2}, {2, 2}, {2, 5}};
    for (int32_t row = 0; row < 4; ++row) {
        auto range = offsets->ElementIDRangeOfRow(row);
        EXPECT_EQ(range.first, expected[row].first) << row;
        EXPECT_EQ(range.second, expected[row].second) << row;
    }

    std::filesystem::remove_all(dir);
}

// Struct element offsets from an element-nullable sub-field on a Vortex
// column: a NULL element keeps its slot, a NULL row has no element.
//   0 [7, NULL]   1 NULL row   2 [NULL]   3 []   4 [8, 9, NULL]
TEST(VortexColumnTest, ElementNullableStructElementOffsets) {
    constexpr int64_t field_id = kNormalizedFieldIdBase + 14;
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir = MakeVortexTestDir("milvus_vortex_element_nullable_offsets_test",
                                 properties);
    using Elements = std::vector<std::optional<int64_t>>;
    auto file = WriteSingleColumnVortexFile(
        dir / "values.vx",
        field_id,
        BuildInt64ListArray({Elements{7, std::nullopt},
                             std::nullopt,
                             Elements{std::nullopt},
                             Elements{},
                             Elements{8, 9, std::nullopt}}),
        *properties);
    auto column_group =
        MakeColumnGroup({file}, properties, {std::to_string(field_id)});
    FieldMeta field_meta(FieldName("s[values]"),
                         FieldId(field_id),
                         DataType::ARRAY,
                         DataType::INT64,
                         true,
                         true,
                         std::nullopt);
    VortexColumn column(
        FieldId(field_id), field_meta, std::to_string(field_id), column_group);

    auto offsets =
        StructElementOffsetsSealed::BuildFromColumn(column, field_meta, 5);
    ASSERT_EQ(offsets->GetRowCount(), 5);
    EXPECT_EQ(offsets->GetTotalElementCount(), 6);
    const std::vector<std::pair<int32_t, int32_t>> expected{
        {0, 2}, {2, 2}, {2, 3}, {3, 3}, {3, 6}};
    for (int32_t row = 0; row < 5; ++row) {
        auto range = offsets->ElementIDRangeOfRow(row);
        EXPECT_EQ(range.first, expected[row].first) << row;
        EXPECT_EQ(range.second, expected[row].second) << row;
    }

    std::filesystem::remove_all(dir);
}

// Ranges and offsets cross the 8192-row read bound, the 1024-row batch bound
// and a file bound; validity and positions follow the input rows.
TEST(VortexColumnTest, ArrayLengthsAcrossReadAndFileBounds) {
    constexpr int64_t field_id = kNormalizedFieldIdBase + 15;
    constexpr int64_t first_rows = 8300;
    constexpr int64_t total = first_rows + 1100;
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir =
        MakeVortexTestDir("milvus_vortex_array_lengths_test", properties);
    ArrayLengths expected(total);
    std::vector<Int64ListRow> rows(total);
    for (int64_t row = 0; row < total; ++row) {
        if (row % 5 == 3) {
            continue;
        }
        expected[row] = row * 7 % 13;
        rows[row].emplace();
        for (int64_t k = 0; k < *expected[row]; ++k) {
            rows[row]->push_back(k % 3 == 1 ? std::nullopt
                                            : std::optional<int64_t>(k));
        }
    }
    auto first = WriteSingleColumnVortexFile(
        dir / "first.vx",
        field_id,
        BuildInt64ListArray(
            std::vector<Int64ListRow>(rows.begin(), rows.begin() + first_rows)),
        *properties);
    auto second = WriteSingleColumnVortexFile(
        dir / "second.vx",
        field_id,
        BuildInt64ListArray(
            std::vector<Int64ListRow>(rows.begin() + first_rows, rows.end())),
        *properties);
    auto column_group = MakeColumnGroup(
        {first, second}, properties, {std::to_string(field_id)});
    FieldMeta field_meta(FieldName("s[values]"),
                         FieldId(field_id),
                         DataType::ARRAY,
                         DataType::INT64,
                         true,
                         true,
                         std::nullopt);
    VortexColumn column(
        FieldId(field_id), field_meta, std::to_string(field_id), column_group);
    ASSERT_EQ(static_cast<int64_t>(column.NumRows()), total);

    for (const auto& [start, count] : std::vector<std::pair<int64_t, int64_t>>{
             {0, total}, {100, 8200}, {8191, 2}, {8250, 100}, {total, 0}}) {
        EXPECT_EQ(CollectArrayLengths(column,
                                      ColumnInterface::RowRange{start, count}),
                  ArrayLengths(expected.begin() + start,
                               expected.begin() + start + count))
            << "range " << start << "+" << count;
    }

    std::vector<int64_t> offsets{8299, 3, 8300, 0, total - 1, 8299};
    for (int64_t row = 7000; row < 9000; ++row) {
        offsets.push_back(row);
    }
    ArrayLengths expected_offsets;
    for (const auto row : offsets) {
        expected_offsets.push_back(expected[row]);
    }
    EXPECT_EQ(CollectArrayLengths(
                  column,
                  OffsetView::From(offsets.data(),
                                   static_cast<int64_t>(offsets.size()))),
              expected_offsets);

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, RecursiveArrayUsesExactTargetType) {
    constexpr int64_t field_id = kNormalizedFieldIdBase + 10;
    auto value_builder = std::make_shared<arrow::Int64Builder>();
    auto inner_builder = std::make_shared<arrow::ListBuilder>(
        arrow::default_memory_pool(), value_builder);
    arrow::ListBuilder outer_builder(arrow::default_memory_pool(),
                                     inner_builder);
    auto& inner =
        dynamic_cast<arrow::ListBuilder&>(*outer_builder.value_builder());
    auto& values = dynamic_cast<arrow::Int64Builder&>(*inner.value_builder());

    ASSERT_TRUE(outer_builder.Append().ok());
    ASSERT_TRUE(inner.Append().ok());
    ASSERT_TRUE(values.AppendValues({1, 2}).ok());
    ASSERT_TRUE(inner.Append().ok());
    ASSERT_TRUE(values.Append(3).ok());

    ASSERT_TRUE(outer_builder.Append().ok());
    ASSERT_TRUE(inner.Append().ok());
    ASSERT_TRUE(inner.Append().ok());
    ASSERT_TRUE(values.AppendValues({4, 5}).ok());

    ASSERT_TRUE(outer_builder.Append().ok());
    ASSERT_TRUE(inner.Append().ok());
    ASSERT_TRUE(values.Append(6).ok());

    ASSERT_TRUE(outer_builder.AppendNull().ok());

    std::shared_ptr<arrow::Array> array;
    ASSERT_TRUE(outer_builder.Finish(&array).ok());
    auto schema =
        arrow::schema({arrow::field(std::to_string(field_id),
                                    arrow::list(arrow::list(arrow::int64())),
                                    true)});
    auto batch = arrow::RecordBatch::Make(schema, 4, {array});

    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_recursive_array_test_" + std::to_string(::getpid()) +
         "_" + std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);
    auto file_info = WriteVortexBatches(
        (dir / "recursive_array.vx").string(), schema, *properties, {batch});
    auto column_group =
        MakeColumnGroup({file_info}, properties, {std::to_string(field_id)});

    proto::schema::FieldSchema field_schema;
    field_schema.set_name("recursive_array");
    field_schema.set_fieldid(field_id);
    field_schema.set_data_type(proto::schema::DataType::Array);
    field_schema.set_element_type(proto::schema::DataType::Array);
    field_schema.set_nullable(true);
    // The TypeSchema root mirrors FieldSchema.nullable.
    field_schema.mutable_type_schema()->set_nullable(true);
    field_schema.mutable_type_schema()
        ->mutable_array_element()
        ->mutable_array_element()
        ->set_leaf_type(proto::schema::DataType::Int64);
    auto field_meta = FieldMeta::ParseFrom(field_schema);
    ASSERT_TRUE(field_meta.is_nested_array());
    VortexColumn column(
        FieldId(field_id), field_meta, std::to_string(field_id), column_group);

    // Even an all-NULL file must match the declared LIST depth and leaf type.
    const std::vector<std::shared_ptr<arrow::DataType>> invalid_types{
        arrow::binary(),
        arrow::list(arrow::int64()),
        arrow::list(arrow::list(arrow::list(arrow::int64()))),
        arrow::list(arrow::list(arrow::int32()))};
    for (size_t i = 0; i < invalid_types.size(); ++i) {
        SCOPED_TRACE(invalid_types[i]->ToString());
        auto invalid = arrow::MakeArrayOfNull(invalid_types[i], 1).ValueOrDie();
        EXPECT_THROW(create_chunk(field_meta,
                                  storage::NormalizeArrowForChunkWriter(
                                      {invalid}, field_meta)),
                     SegcoreError);
        auto file = WriteSingleColumnVortexFile(
            dir / (std::to_string(i) + ".vx"), field_id, invalid, *properties);
        auto group =
            MakeColumnGroup({file}, properties, {std::to_string(field_id)});
        try {
            VortexColumn bad(
                FieldId(field_id), field_meta, std::to_string(field_id), group);
            ADD_FAILURE() << "invalid ARRAY footer was accepted";
        } catch (const SegcoreError& error) {
            EXPECT_EQ(error.get_error_code(), ErrorCode::DataFormatBroken);
        }
    }

    auto check_row = [](ArrayValueView value, int64_t row) {
        ASSERT_TRUE(value.is_nested_array());
        if (row == 0) {
            ASSERT_EQ(value.size(), 2);
            EXPECT_EQ(value.array_at(0).get_data_unchecked<int64_t>(0), 1);
            EXPECT_EQ(value.array_at(0).get_data_unchecked<int64_t>(1), 2);
            EXPECT_EQ(value.array_at(1).get_data_unchecked<int64_t>(0), 3);
        } else if (row == 1) {
            ASSERT_EQ(value.size(), 2);
            EXPECT_TRUE(value.array_at(0).empty());
            EXPECT_EQ(value.array_at(1).get_data_unchecked<int64_t>(0), 4);
            EXPECT_EQ(value.array_at(1).get_data_unchecked<int64_t>(1), 5);
        } else {
            ASSERT_EQ(row, 2);
            ASSERT_EQ(value.size(), 1);
            EXPECT_EQ(value.array_at(0).get_data_unchecked<int64_t>(0), 6);
        }
    };

    auto cursor =
        column.Scan(nullptr,
                    ColumnInterface::ScanOptions::ForData(
                        0, ColumnInterface::TargetType::ArrayValueView));
    ASSERT_NE(cursor, nullptr);
    int64_t scanned = 0;
    while (scanned < 4) {
        ColumnInterface::ScanBatch scan_batch;
        ASSERT_TRUE(cursor->Next(4 - scanned,
                                 ColumnInterface::ScanReadMode::DataAndValidity,
                                 &scan_batch));
        const auto* scanned_values =
            scan_batch.values.data_as<ArrayValueView>();
        for (int64_t i = 0; i < scan_batch.size; ++i) {
            const auto row = scan_batch.row_id_start + i;
            if (row == 3) {
                ASSERT_TRUE(scan_batch.validity);
                EXPECT_FALSE(scan_batch.validity[i]);
            } else {
                check_row(scanned_values[i], row);
            }
        }
        scanned += scan_batch.size;
    }

    const std::vector<int64_t> offsets{3, 2, 0, 1, 3};
    auto take = column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(offsets.data(), offsets.size()),
            ColumnInterface::TargetType::ArrayValueView});
    ASSERT_NE(take, nullptr);
    for (int64_t i = 0; i < take->Size(); ++i) {
        if (offsets[i] == 3) {
            EXPECT_FALSE(take->IsValid(i));
        } else {
            EXPECT_TRUE(take->IsValid(i));
            check_row(*take->Get<ArrayValueView>(i).value, offsets[i]);
        }
    }

    auto chunk_views = column.ArrayValueViews(nullptr, 0, std::nullopt);
    ASSERT_EQ(chunk_views.get().first.size(), 4);
    for (int64_t i = 0; i < 3; ++i) {
        check_row(chunk_views.get().first[i], i);
    }
    ASSERT_TRUE(chunk_views.get().second);
    EXPECT_FALSE(chunk_views.get().second[3]);
    EXPECT_TRUE(chunk_views.get().first[3].is_null());

    const FixedVector<int32_t> chunk_offsets{3, 2, 0, 3};
    auto offset_views =
        column.ArrayValueViewsByOffsets(nullptr, 0, chunk_offsets);
    ASSERT_EQ(offset_views.get().first.size(), chunk_offsets.size());
    for (size_t i = 0; i < chunk_offsets.size(); ++i) {
        if (chunk_offsets[i] == 3) {
            EXPECT_FALSE(offset_views.get().second[i]);
        } else {
            EXPECT_TRUE(offset_views.get().second[i]);
            check_row(offset_views.get().first[i], chunk_offsets[i]);
        }
    }

    auto owned = take->GetOwn();
    const auto* owned_values = owned.values.data_as<ArrayValueView>();
    ASSERT_EQ(owned.size, offsets.size());
    for (size_t i = 0; i < offsets.size(); ++i) {
        if (offsets[i] == 3) {
            EXPECT_FALSE(owned.validity[i]);
        } else {
            check_row(owned_values[i], offsets[i]);
        }
    }

    EXPECT_THROW(column.Scan(nullptr,
                             ColumnInterface::ScanOptions::ForData(
                                 0, ColumnInterface::TargetType::ArrayView)),
                 std::exception);
    EXPECT_THROW(column.Take(nullptr,
                             ColumnInterface::TakeOptions{
                                 ColumnInterface::OffsetView::From(
                                     offsets.data(), offsets.size()),
                                 ColumnInterface::TargetType::ArrayView}),
                 std::exception);
    EXPECT_THROW(column.ArrayViews(nullptr, 0, std::nullopt), std::exception);
    EXPECT_THROW(column.ArrayViewsByOffsets(nullptr, 0, chunk_offsets),
                 std::exception);

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, MixedFileRepresentationsNormalizePerFile) {
    constexpr int64_t timestamp_field_id = kNormalizedFieldIdBase + 2;
    constexpr int64_t geometry_field_id = kNormalizedFieldIdBase + 3;
    const auto timestamp_type = arrow::timestamp(arrow::TimeUnit::MILLI);
    auto direct_schema = arrow::schema(
        {arrow::field(
             std::to_string(timestamp_field_id), arrow::int64(), false),
         arrow::field(
             std::to_string(geometry_field_id), arrow::binary(), false)});
    auto normalized_schema = arrow::schema(
        {arrow::field(
             std::to_string(timestamp_field_id), timestamp_type, false),
         arrow::field(
             std::to_string(geometry_field_id), arrow::utf8(), false)});

    const std::vector<int64_t> timestamp_millis{
        1700000000000LL, 1700000000123LL, 1700000000456LL, 1700000000789LL};
    std::vector<int64_t> timestamp_micros;
    timestamp_micros.reserve(timestamp_millis.size());
    for (auto value : timestamp_millis) {
        timestamp_micros.emplace_back(value * 1000);
    }
    const std::vector<std::string> geometry_wkt{
        "POINT (1 2)", "POINT (3 4)", "POINT (5 6)", "POINT (7 8)"};
    auto ctx = GetThreadLocalGEOSContext();
    std::vector<std::string> geometry_wkb;
    geometry_wkb.reserve(geometry_wkt.size());
    for (const auto& value : geometry_wkt) {
        geometry_wkb.emplace_back(Geometry(ctx, value.c_str()).to_wkb_string());
    }

    arrow::Int64Builder direct_timestamp_builder;
    arrow::BinaryBuilder direct_geometry_builder;
    for (size_t i = 0; i < 2; ++i) {
        ASSERT_TRUE(direct_timestamp_builder.Append(timestamp_micros[i]).ok());
        ASSERT_TRUE(direct_geometry_builder.Append(geometry_wkb[i]).ok());
    }
    std::shared_ptr<arrow::Array> direct_timestamps;
    std::shared_ptr<arrow::Array> direct_geometries;
    ASSERT_TRUE(direct_timestamp_builder.Finish(&direct_timestamps).ok());
    ASSERT_TRUE(direct_geometry_builder.Finish(&direct_geometries).ok());
    auto direct_batch = arrow::RecordBatch::Make(
        direct_schema, 2, {direct_timestamps, direct_geometries});

    arrow::TimestampBuilder normalized_timestamp_builder(
        timestamp_type, arrow::default_memory_pool());
    arrow::StringBuilder normalized_geometry_builder;
    for (size_t i = 2; i < timestamp_millis.size(); ++i) {
        ASSERT_TRUE(
            normalized_timestamp_builder.Append(timestamp_millis[i]).ok());
        ASSERT_TRUE(normalized_geometry_builder.Append(geometry_wkt[i]).ok());
    }
    std::shared_ptr<arrow::Array> normalized_timestamps;
    std::shared_ptr<arrow::Array> normalized_geometries;
    ASSERT_TRUE(
        normalized_timestamp_builder.Finish(&normalized_timestamps).ok());
    ASSERT_TRUE(
        normalized_geometry_builder.Finish(&normalized_geometries).ok());
    auto normalized_batch = arrow::RecordBatch::Make(
        normalized_schema, 2, {normalized_timestamps, normalized_geometries});

    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir = std::filesystem::temp_directory_path() /
               ("milvus_vortex_mixed_file_representation_test_" +
                std::to_string(::getpid()) + "_" +
                std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);
    auto direct_file = WriteVortexBatches((dir / "direct.vx").string(),
                                          direct_schema,
                                          *properties,
                                          {direct_batch});
    auto normalized_file = WriteVortexBatches((dir / "normalized.vx").string(),
                                              normalized_schema,
                                              *properties,
                                              {normalized_batch});
    auto column_group = MakeColumnGroup({direct_file, normalized_file},
                                        properties,
                                        {std::to_string(timestamp_field_id),
                                         std::to_string(geometry_field_id)});

    FieldMeta timestamp_meta(FieldName("timestamp_field"),
                             FieldId(timestamp_field_id),
                             DataType::TIMESTAMPTZ,
                             false,
                             std::nullopt);
    VortexColumn timestamp_column(FieldId(timestamp_field_id),
                                  timestamp_meta,
                                  std::to_string(timestamp_field_id),
                                  column_group);
    auto timestamp_scan =
        timestamp_column.Scan(nullptr,
                              ColumnInterface::ScanOptions::ForData(
                                  0, ColumnInterface::TargetType::Int64));
    ASSERT_NE(timestamp_scan, nullptr);
    std::vector<int64_t> scanned_timestamps;
    const auto row_count = static_cast<int64_t>(timestamp_micros.size());
    int64_t processed = 0;
    while (processed < row_count) {
        ColumnInterface::ScanBatch batch;
        ASSERT_TRUE(
            timestamp_scan->Next(row_count - processed,
                                 ColumnInterface::ScanReadMode::DataAndValidity,
                                 &batch));
        EXPECT_EQ(batch.row_id_start, processed);
        const auto* values = batch.values.data_as<int64_t>();
        scanned_timestamps.insert(
            scanned_timestamps.end(), values, values + batch.size);
        processed += batch.size;
    }
    EXPECT_EQ(scanned_timestamps, timestamp_micros);

    const std::vector<int64_t> offsets{3, 0, 2, 1, 3};
    auto timestamp_take = timestamp_column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(offsets.data(), offsets.size()),
            ColumnInterface::TargetType::Int64});
    ASSERT_NE(timestamp_take, nullptr);
    ASSERT_EQ(timestamp_take->Size(), static_cast<int64_t>(offsets.size()));
    std::vector<int64_t> taken_timestamps;
    for (int64_t i = 0; i < timestamp_take->Size(); ++i) {
        taken_timestamps.emplace_back(*timestamp_take->Get<int64_t>(i).value);
    }
    EXPECT_EQ(taken_timestamps,
              (std::vector<int64_t>{timestamp_micros[3],
                                    timestamp_micros[0],
                                    timestamp_micros[2],
                                    timestamp_micros[1],
                                    timestamp_micros[3]}));

    FieldMeta geometry_meta(FieldName("geometry_field"),
                            FieldId(geometry_field_id),
                            DataType::GEOMETRY,
                            false,
                            std::nullopt);
    VortexColumn geometry_column(FieldId(geometry_field_id),
                                 geometry_meta,
                                 std::to_string(geometry_field_id),
                                 column_group);
    column_group->ManualEvictCache();
    const int64_t direct_file_offset[]{0};
    const int64_t normalized_file_offset[]{2};
    {
        auto direct_views = geometry_column.StringViews(nullptr, 0);
        auto normalized_views = geometry_column.StringViews(nullptr, 1);
        EXPECT_EQ(
            direct_views.get().first,
            (std::vector<std::string_view>{geometry_wkb[0], geometry_wkb[1]}));
        EXPECT_EQ(
            normalized_views.get().first,
            (std::vector<std::string_view>{geometry_wkb[2], geometry_wkb[3]}));

        // Direct views retain the reader Cell pin. The normalization path
        // returns an independent materialized Chunk, so its source Cell is
        // evictable while the returned views remain alive.
        column_group->ManualEvictCache();
        EXPECT_TRUE(geometry_column.CellsLoaded(direct_file_offset, 1));
        EXPECT_FALSE(geometry_column.CellsLoaded(normalized_file_offset, 1));
    }
    column_group->ManualEvictCache();
    EXPECT_EQ(CollectStringScanValues(geometry_column, 0, row_count),
              geometry_wkb);
    auto geometry_take = geometry_column.Take(
        nullptr,
        ColumnInterface::TakeOptions{
            ColumnInterface::OffsetView::From(offsets.data(), offsets.size()),
            ColumnInterface::TargetType::StringView});
    ASSERT_NE(geometry_take, nullptr);
    ASSERT_EQ(geometry_take->Size(), static_cast<int64_t>(offsets.size()));
    std::vector<std::string> taken_geometries;
    for (int64_t i = 0; i < geometry_take->Size(); ++i) {
        taken_geometries.emplace_back(
            *geometry_take->Get<std::string_view>(i).value);
    }
    EXPECT_EQ(taken_geometries,
              (std::vector<std::string>{geometry_wkb[3],
                                        geometry_wkb[0],
                                        geometry_wkb[2],
                                        geometry_wkb[1],
                                        geometry_wkb[3]}));

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, RejectsMismatchedTargetType) {
    auto schema = MakeSchema();
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_column_scan_kind_test_" + std::to_string(::getpid()) +
         "_" + std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);

    auto file_info =
        WriteVortexFile((dir / "scan_kind.vx").string(), schema, *properties);
    auto column_group =
        MakeColumnGroup({file_info}, properties, {std::to_string(kIntFieldId)});
    FieldMeta field_meta(FieldName("int_field"),
                         FieldId(kIntFieldId),
                         DataType::INT32,
                         false,
                         std::nullopt);
    VortexColumn column(FieldId(kIntFieldId),
                        field_meta,
                        std::to_string(kIntFieldId),
                        column_group);

    auto options = ColumnInterface::ScanOptions::ForData(
        0, ColumnInterface::TargetType::StringView);
    EXPECT_THROW(column.Scan(nullptr, options), std::exception);

    const std::vector<int64_t> offsets{0};
    EXPECT_THROW(column.Take(nullptr,
                             ColumnInterface::TakeOptions{
                                 ColumnInterface::OffsetView::From(
                                     offsets.data(), offsets.size()),
                                 ColumnInterface::TargetType::StringView}),
                 std::exception);

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, ScanPlansAndPinsOnlyForTheRequestedRange) {
    auto schema = MakeNullableSchema();
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    milvus_storage::api::SetValue(
        *properties, PROPERTY_WRITER_VORTEX_FORMAT_VERSION, "2");
    milvus_storage::api::SetValue(
        *properties, PROPERTY_WRITER_VORTEX_ENABLE_STATISTICS, "true");
    milvus_storage::api::SetValue(*properties,
                                  PROPERTY_WRITER_VORTEX_V2_ROW_GROUP_MAX_SIZE,
                                  std::to_string(128 * 1024).c_str());
    auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_column_pin_plan_test_" + std::to_string(::getpid()) +
         "_" + std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);
    auto file_info = WriteNullableVortexFile(
        (dir / "pin_plan.vx").string(), schema, *properties);

    const auto types = NullableLocalVortexTypes();
    const auto string_it =
        std::find(types.begin(), types.end(), DataType::VARCHAR);
    ASSERT_NE(string_it, types.end());
    const FieldId field_id(kNullableFieldIdBase +
                           std::distance(types.begin(), string_it));
    auto column_group = MakeColumnGroup(
        {file_info}, properties, {std::to_string(field_id.get())});
    VortexColumn column(field_id,
                        MakeNullableFieldMeta(field_id, DataType::VARCHAR),
                        std::to_string(field_id.get()),
                        column_group);

    const int64_t first_offset[]{0};
    const int64_t planned_offsets[]{0, kNullableRows - 1};
    column.ManualEvictCache();
    EXPECT_FALSE(column.CellsLoaded(planned_offsets, 2));
    auto validity_cursor =
        column.Scan(nullptr,
                    ColumnInterface::ScanOptions::ForData(
                        0, ColumnInterface::TargetType::None));
    ASSERT_NE(validity_cursor, nullptr);
    EXPECT_FALSE(column.CellsLoaded(planned_offsets, 2));

    ColumnInterface::ScanBatch validity_batch;
    ASSERT_TRUE(
        validity_cursor->Next(kNullableRows,
                              ColumnInterface::ScanReadMode::ValidityOnly,
                              &validity_batch));
    EXPECT_TRUE(column.CellsLoaded(first_offset, 1));
    validity_cursor.reset();
    column.ManualEvictCache();
    EXPECT_TRUE(column.CellsLoaded(first_offset, 1));
    validity_batch = {};
    column.ManualEvictCache();
    EXPECT_FALSE(column.CellsLoaded(first_offset, 1));

    auto skipped_cursor =
        column.Scan(nullptr,
                    ColumnInterface::ScanOptions::ForData(
                        0, ColumnInterface::TargetType::None));
    ASSERT_NE(skipped_cursor, nullptr);
    skipped_cursor->Seek(kNullableRows);
    EXPECT_FALSE(skipped_cursor->Next(
        0, ColumnInterface::ScanReadMode::ValidityOnly, &validity_batch));
    EXPECT_FALSE(column.CellsLoaded(planned_offsets, 2));

    // Use a value outside every row-group zonemap so the predicate plan is
    // deterministically empty. The nullable validity plan must still pin and
    // read the complete range because data and validity share the same Cells.
    const auto predicate = StringValue("zzzzzzzz");
    const auto row_id_options = ColumnInterface::ScanOptions::ForUnary(
        0, proto::plan::OpType::Equal, predicate);
    auto row_id_cursor = column.Scan(nullptr, row_id_options);
    ASSERT_NE(row_id_cursor, nullptr);
    EXPECT_FALSE(column.CellsLoaded(planned_offsets, 2));
    ColumnInterface::ScanBatch row_id_batch;
    ASSERT_TRUE(
        row_id_cursor->Next(kNullableRows,
                            ColumnInterface::ScanReadMode::DataAndValidity,
                            &row_id_batch));
    // The unfiltered validity plan covers both readers with one pin.
    EXPECT_TRUE(column.CellsLoaded(planned_offsets, 2));
    std::vector<int64_t> unknown_rows;
    for (size_t i = 0; i < row_id_batch.row_ids.size(); ++i) {
        EXPECT_FALSE(IsScanRowValid(row_id_batch, static_cast<int64_t>(i)));
        unknown_rows.emplace_back(row_id_batch.row_ids[i]);
    }
    EXPECT_EQ(unknown_rows, (std::vector<int64_t>{1, 5, 9, 13}));

    row_id_batch = {};
    row_id_cursor.reset();
    column.ManualEvictCache();
    EXPECT_FALSE(column.CellsLoaded(planned_offsets, 2));

    auto advancing_row_id_cursor =
        column.Scan(nullptr,
                    ColumnInterface::ScanOptions::ForUnary(
                        0,
                        proto::plan::OpType::Equal,
                        StringValue(ExpectedString(DataType::VARCHAR, 8))));
    ASSERT_NE(advancing_row_id_cursor, nullptr);
    ASSERT_TRUE(advancing_row_id_cursor->Next(
        4, ColumnInterface::ScanReadMode::DataAndValidity, &row_id_batch));
    EXPECT_EQ(row_id_batch.row_ids, (std::vector<int64_t>{1}));
    EXPECT_FALSE(IsScanRowValid(row_id_batch, 0));
    row_id_batch = {};
    column.ManualEvictCache();
    const int64_t skipped_offset[]{5};
    EXPECT_FALSE(column.CellsLoaded(skipped_offset, 1));

    advancing_row_id_cursor->Seek(8);
    ASSERT_TRUE(advancing_row_id_cursor->Next(
        4, ColumnInterface::ScanReadMode::DataAndValidity, &row_id_batch));
    EXPECT_EQ(row_id_batch.row_ids, (std::vector<int64_t>{8, 9}));
    EXPECT_TRUE(IsScanRowValid(row_id_batch, 0));
    EXPECT_FALSE(IsScanRowValid(row_id_batch, 1));
    // The skipped logical rows share one physical Cell with the requested
    // range. Pinning rows [8, 12) therefore makes offset 5 resident too; skip
    // planning avoids decoding rows, not loading a fraction of one Cell.
    EXPECT_TRUE(column.CellsLoaded(skipped_offset, 1));
    row_id_batch = {};

    auto result_owned_cursor =
        column.Scan(nullptr,
                    ColumnInterface::ScanOptions::ForData(
                        0, ColumnInterface::TargetType::None));
    ASSERT_NE(result_owned_cursor, nullptr);
    ColumnInterface::ScanBatch pin_batch;
    ASSERT_TRUE(result_owned_cursor->Next(
        2, ColumnInterface::ScanReadMode::ValidityOnly, &pin_batch));
    pin_batch = {};
    column.ManualEvictCache();
    EXPECT_FALSE(column.CellsLoaded(first_offset, 1));

    auto cursor_owned_options = ColumnInterface::ScanOptions::ForData(
        0,
        ColumnInterface::TargetType::None,
        ColumnInterface::ScanPinPolicy::CursorOwned);
    auto cursor_owned = column.Scan(nullptr, cursor_owned_options);
    ASSERT_NE(cursor_owned, nullptr);
    ASSERT_TRUE(cursor_owned->Next(
        2, ColumnInterface::ScanReadMode::ValidityOnly, &pin_batch));
    pin_batch = {};
    column.ManualEvictCache();
    EXPECT_TRUE(column.CellsLoaded(first_offset, 1));

    ASSERT_TRUE(cursor_owned->Next(
        2, ColumnInterface::ScanReadMode::ValidityOnly, &pin_batch));
    pin_batch = {};
    column.ManualEvictCache();
    EXPECT_TRUE(column.CellsLoaded(first_offset, 1));

    // A forward seek releases the retained Cell before handling the next
    // request. A zero-length request performs no planning or pinning.
    cursor_owned->Seek(kNullableRows);
    EXPECT_FALSE(cursor_owned->Next(
        0, ColumnInterface::ScanReadMode::ValidityOnly, &pin_batch));
    column.ManualEvictCache();
    EXPECT_FALSE(column.CellsLoaded(first_offset, 1));

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, PlannerSkipCellIdsRemainFileScopedAcrossFiles) {
    auto schema = MakeNullableSchema();
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    milvus_storage::api::SetValue(
        *properties, PROPERTY_WRITER_VORTEX_FORMAT_VERSION, "2");
    milvus_storage::api::SetValue(
        *properties, PROPERTY_WRITER_VORTEX_ENABLE_STATISTICS, "true");
    milvus_storage::api::SetValue(*properties,
                                  PROPERTY_WRITER_VORTEX_V2_ROW_GROUP_MAX_SIZE,
                                  std::to_string(128 * 1024).c_str());
    auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_scoped_skip_cells_test_" + std::to_string(::getpid()) +
         "_" + std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);
    auto file0 = WriteNullableVortexFile(
        (dir / "cg0.vx").string(), schema, *properties, 0);
    auto file1 = WriteNullableVortexFile(
        (dir / "cg1.vx").string(), schema, *properties, kNullableRows);

    const auto types = NullableLocalVortexTypes();
    const auto string_it =
        std::find(types.begin(), types.end(), DataType::VARCHAR);
    ASSERT_NE(string_it, types.end());
    const FieldId field_id(kNullableFieldIdBase +
                           std::distance(types.begin(), string_it));
    auto column_group = MakeColumnGroup(
        {file0, file1}, properties, {std::to_string(field_id.get())});
    VortexColumn column(field_id,
                        MakeNullableFieldMeta(field_id, DataType::VARCHAR),
                        std::to_string(field_id.get()),
                        column_group);

    const auto predicate = StringValue(ExpectedString(DataType::VARCHAR, 20));
    auto cursor = column.Scan(nullptr,
                              ColumnInterface::ScanOptions::ForUnary(
                                  0, proto::plan::OpType::Equal, predicate));
    ASSERT_NE(cursor, nullptr);
    ColumnInterface::ScanBatch batch;
    ASSERT_TRUE(cursor->Next(2 * kNullableRows,
                             ColumnInterface::ScanReadMode::DataAndValidity,
                             &batch));
    const auto& rows = batch.row_ids;
    EXPECT_EQ(rows, (std::vector<int64_t>{1, 5, 9, 13, 17, 20, 21, 25, 29}));
    for (size_t i = 0; i < rows.size(); ++i) {
        EXPECT_EQ(IsScanRowValid(batch, i), ExpectedValid(rows[i]));
    }
    EXPECT_EQ(cursor->Position(), 2 * kNullableRows);

    const std::vector<int64_t> validity_offsets{17, 0, 24, 5, 0, 17, 8, 16};
    std::vector<bool> validity(validity_offsets.size());
    std::vector<int> callbacks(validity_offsets.size());
    column.BulkIsValid(
        nullptr,
        [&](bool valid, size_t index) {
            ASSERT_LT(index, validity_offsets.size());
            validity[index] = valid;
            ++callbacks[index];
        },
        validity_offsets.data(),
        validity_offsets.size());
    for (size_t i = 0; i < validity_offsets.size(); ++i) {
        EXPECT_EQ(callbacks[i], 1);
        EXPECT_EQ(validity[i], ExpectedValid(validity_offsets[i]));
    }
    column.BulkIsValid(
        nullptr,
        [](bool, size_t) { FAIL() << "empty validity input invoked callback"; },
        validity_offsets.data(),
        0);

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, CandidateTakePreservesLogicalPositions) {
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    const auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_candidate_take_" + std::to_string(::getpid()));
    std::filesystem::create_directories(dir);
    auto schema = MakeNullableSchema();
    auto first = WriteNullableVortexFile(
        (dir / "first.vx").string(), schema, *properties);
    auto second = WriteNullableVortexFile(
        (dir / "second.vx").string(), schema, *properties, kNullableRows);
    const auto types = NullableLocalVortexTypes();
    for (int file_count : {1, 2}) {
        const auto rows = file_count * kNullableRows;
        std::vector<int64_t> offsets{rows - 1, 1, 8, 1, 0};
        while (offsets.size() < 129) {
            offsets.push_back(offsets.size() * 7 % rows);
        }
        for (size_t i = 0; i < types.size(); ++i) {
            const auto type = types[i];
            SCOPED_TRACE(std::to_string(file_count) + ":" +
                         std::to_string(static_cast<int>(type)));
            const FieldId field_id(kNullableFieldIdBase + i);
            std::vector<VortexColumn::FileInfo> files{first};
            if (file_count == 2) {
                files.push_back(second);
            }
            auto group = MakeColumnGroup(
                std::move(files), properties, {std::to_string(field_id.get())});
            VortexColumn column(field_id,
                                MakeNullableFieldMeta(field_id, type),
                                std::to_string(field_id.get()),
                                std::move(group));
            auto check = [&]<typename T>() {
                for (auto policy :
                     {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
                    CheckCandidateTake<T>(column, policy, offsets);
                }
            };
            switch (TargetTypeForDataType(type)) {
                case TargetType::Bool:
                    check.template operator()<bool>();
                    break;
                case TargetType::Int8:
                    check.template operator()<int8_t>();
                    break;
                case TargetType::Int16:
                    check.template operator()<int16_t>();
                    break;
                case TargetType::Int32:
                    check.template operator()<int32_t>();
                    if (file_count == 2) {
                        // The mask keeps 0,16,18,18,21 in order, unlike the reference.
                        CheckCandidateTake<int32_t>(
                            column,
                            TakePinPolicy::Batch,
                            {0, 31, 7, 16, 0, 0, 18, 0, 0, 18, 0, 0, 21});
                    }
                    break;
                case TargetType::Int64:
                    check.template operator()<int64_t>();
                    break;
                case TargetType::Float:
                    check.template operator()<float>();
                    break;
                case TargetType::Double:
                    check.template operator()<double>();
                    break;
                case TargetType::StringView:
                    check.template operator()<std::string_view>();
                    break;
                case TargetType::Json:
                    check.template operator()<Json>();
                    break;
                case TargetType::ArrayView:
                    check.template operator()<ArrayView>();
                    break;
                default:
                    FAIL() << "unexpected candidate Take target";
            }
        }
    }
    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, NullableAllScalarTypesScanCorrectness) {
    auto schema = MakeNullableSchema();
    auto properties =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());

    auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_column_nullable_test_" + std::to_string(::getpid()) +
         "_" + std::to_string(reinterpret_cast<uintptr_t>(properties.get())));
    std::filesystem::create_directories(dir);

    auto file_info = WriteNullableVortexFile(
        (dir / "nullable.vx").string(), schema, *properties);

    auto types = NullableLocalVortexTypes();
    for (size_t i = 0; i < types.size(); ++i) {
        const auto type = types[i];
        FieldId field_id(kNullableFieldIdBase + static_cast<int64_t>(i));
        auto column = MakeNullableColumn(type, field_id, file_info, properties);

        ASSERT_EQ(column.NumRows(), kNullableRows);
        ASSERT_TRUE(column.IsNullable());
        for (const auto policy :
             {TakePinPolicy::Batch, TakePinPolicy::CurrentCell}) {
            const int64_t offsets[] = {8, 1, 0, 8, kNullableRows + 1};
            TargetBitmap mask(5, true);
            mask[4] = false;
            const auto mask_view = mask.view();
            TakeOptions options;
            options.offsets = OffsetView::From(offsets, 5);
            options.pin_policy = policy;
            options.candidate_mask = &mask_view;
            auto result = column.Take(nullptr, options);
            ASSERT_NE(result, nullptr);
            for (int i = 0; i < 4; ++i) {
                EXPECT_EQ(result->IsValid(i), ExpectedValid(offsets[i]));
            }
            EXPECT_THROW(result->IsValid(4), std::exception);
            auto owned = result->GetOwn();
            EXPECT_TRUE(owned.values.empty());
            EXPECT_EQ(owned.size, 5);
            result.reset();
            for (int i = 0; i < 4; ++i) {
                EXPECT_EQ(!owned.validity || owned.validity[i],
                          ExpectedValid(offsets[i]));
            }
        }
        CheckNoDataScan(column);
        CheckApplyValidDataInChunk(column);
        CheckDataScan(column, type);
        for (const auto policy :
             {TakePinPolicy::CurrentCell, TakePinPolicy::Batch}) {
            CheckOrderedTake(column, type, policy);
        }
        if (type == DataType::VARCHAR || type == DataType::JSON) {
            auto first = file_info;
            first.start_index = 8;
            first.end_index = 12;
            auto second = file_info;
            second.start_index = 2;
            second.end_index = 6;
            const auto name = std::to_string(field_id.get());
            auto group = MakeColumnGroup({first, second}, properties, {name});
            VortexColumn sliced(
                field_id, MakeNullableFieldMeta(field_id, type), name, group);
            if (type == DataType::VARCHAR) {
                CheckSlicedGetter<std::string_view>(sliced, type);
            } else {
                CheckSlicedGetter<Json>(sliced, type);
            }
        }
        if (type == DataType::JSON) {
            auto pinned = column.StringViews(nullptr, 0);
            const auto& [views, validity] = pinned.get();
            ASSERT_EQ(views.size(), kNullableRows);
            ASSERT_TRUE(validity);
            const int64_t json_offsets[] = {0, kNullableRows - 1};
            EXPECT_TRUE(column.CellsLoaded(json_offsets, 2));
            column.ManualEvictCache();
            EXPECT_FALSE(column.CellsLoaded(json_offsets, 2));
            for (int64_t row = 0; row < kNullableRows; ++row) {
                EXPECT_EQ(validity[row], ExpectedValid(row));
                if (!ExpectedValid(row)) {
                    continue;
                }
                const auto view = views[row];
                EXPECT_EQ(view, ExpectedString(type, row));
                // Read the complete padding so sanitizers check its allocation.
                EXPECT_EQ(std::string_view(view.data() + view.size(),
                                           simdjson::SIMDJSON_PADDING),
                          std::string(simdjson::SIMDJSON_PADDING, '\0'));
                EXPECT_NO_THROW((void)Json(view).doc());
            }
            auto all_valid =
                column.StringViews(nullptr, 0, std::make_pair(2, 3));
            ASSERT_TRUE(all_valid.get().second);
            for (int i = 0; i < 3; ++i) {
                EXPECT_TRUE(all_valid.get().second[i]);
            }
        }
        if (type == DataType::STRING) {
            const uint32_t offsets[] = {8, 1, 8, 0};
            auto result = column.Take(nullptr,
                                      TakeOptions{OffsetView::From(offsets, 4),
                                                  TargetType::StringView});
            ASSERT_NE(result, nullptr);
            const auto values = result->Access<std::string_view>();
            for (int i = 0; i < 4; ++i) {
                EXPECT_EQ(values[i].is_valid, ExpectedValid(offsets[i]));
                if (ExpectedValid(offsets[i])) {
                    EXPECT_EQ(*values[i].value,
                              ExpectedString(type, offsets[i]));
                }
            }
            const auto empty = column.Take(
                nullptr,
                TakeOptions{
                    OffsetView::From(static_cast<const uint32_t*>(nullptr), 0),
                    TargetType::StringView});
            ASSERT_NE(empty, nullptr);
            EXPECT_EQ(empty->Size(), 0);
            TakeBatch batch;
            EXPECT_FALSE(empty->NextBatch(&batch));
        }
        if (IsVortexStringPushdownType(type)) {
            CheckNullableFilteredScanReturnsValidity(column, type);
        } else if (type == DataType::TEXT) {
            auto options = ColumnInterface::ScanOptions::ForUnary(
                0,
                proto::plan::OpType::Equal,
                StringValue(ExpectedString(type, 8)));
            EXPECT_FALSE(column.SupportsScanPushdown(options));
        }
    }

    std::filesystem::remove_all(dir);
}

TEST(VortexColumnTest, EncryptedReadWithKeyRetriever) {
    const auto dir =
        std::filesystem::temp_directory_path() /
        ("milvus_vortex_cmek_column_" + std::to_string(::getpid()));
    std::filesystem::create_directories(dir);
    auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(dir); });

    const std::string key_16 = "0123456789abcdef";
    const std::string key_32 = "0123456789abcdef0123456789abcdef";
    const std::string meta_gcm = "ez1_col1_gcm";
    const std::string meta_ctr = "ez1_col1_ctr";

    auto make_enc_props = [&](const std::string& key,
                              const std::string& meta,
                              const std::string& algorithm) {
        auto props = MakeProperties();
        props[PROPERTY_WRITER_ENC_ENABLE] = true;
        props[PROPERTY_WRITER_ENC_KEY] = arrow::util::base64_encode(key);
        props[PROPERTY_WRITER_ENC_META] = meta;
        props[PROPERTY_WRITER_ENC_ALGORITHM] = algorithm;
        return props;
    };

    const auto read_props =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    const auto gcm_file =
        WriteVortexFile((dir / "gcm.vx").string(),
                        MakeSchema(),
                        make_enc_props(key_16, meta_gcm, "AES_GCM_V1"),
                        0);
    const auto ctr_file =
        WriteVortexFile((dir / "ctr.vx").string(),
                        MakeSchema(),
                        make_enc_props(key_32, meta_ctr, "AES_GCM_CTR_V1"),
                        16);
    const auto plain_file = WriteVortexFile(
        (dir / "plain.vx").string(), MakeSchema(), *read_props, 32);

    auto retriever = [&](const std::string& meta) -> std::string {
        if (meta == meta_gcm) {
            return key_16;
        }
        if (meta == meta_ctr) {
            return key_32;
        }
        ThrowInfo(ErrorCode::DataFormatBroken, "unexpected key meta {}", meta);
    };

    const FieldMeta int_meta(FieldName("int_field"),
                             FieldId(kIntFieldId),
                             DataType::INT32,
                             false,
                             std::nullopt);
    const FieldMeta str_meta(FieldName("str_field"),
                             FieldId(kStringFieldId),
                             DataType::VARCHAR,
                             false,
                             std::nullopt);
    const std::vector<std::string> field_names = {
        std::to_string(kIntFieldId), std::to_string(kStringFieldId)};

    // Exercise both Memory (AES_GCM_V1 + plaintext mix) and Mmap (AES_GCM_CTR_V1).
    for (bool use_mmap : {false, true}) {
        VortexColumnGroup::Options options;
        options.segment_id = use_mmap ? 202 : 201;
        options.key_retriever = retriever;
        if (use_mmap) {
            options.sparse_file_backing = SparseVortexFileBacking::Mmap;
            options.mmap_dir_path = (dir / "mmap_cache").string();
        }
        const std::vector<VortexColumn::FileInfo> files =
            use_mmap
                ? std::vector<VortexColumn::FileInfo>{ctr_file}
                : std::vector<VortexColumn::FileInfo>{gcm_file, plain_file};
        auto group = std::make_shared<VortexColumnGroup>(
            files,
            read_props,
            field_names,
            field_names.size(),
            CacheWarmupPolicy::CacheWarmupPolicy_Disable,
            nullptr,
            options);

        // CanReproject must reject mismatched key_retriever presence.
        EXPECT_TRUE(group->CanReproject(
            CacheWarmupPolicy::CacheWarmupPolicy_Disable, options));
        auto no_key_options = options;
        no_key_options.key_retriever = nullptr;
        EXPECT_FALSE(group->CanReproject(
            CacheWarmupPolicy::CacheWarmupPolicy_Disable, no_key_options));

        VortexColumn int_col(
            FieldId(kIntFieldId), int_meta, std::to_string(kIntFieldId), group);
        VortexColumn str_col(FieldId(kStringFieldId),
                             str_meta,
                             std::to_string(kStringFieldId),
                             group);

        if (use_mmap) {
            EXPECT_EQ(CollectIntScanValues(int_col, 0, 4),
                      (std::vector<int32_t>{160, 170, 180, 190}));
            EXPECT_EQ(CollectStringScanValues(str_col, 12, 4),
                      (std::vector<std::string>{"v28", "v29", "v30", "v31"}));
            auto filter = ColumnInterface::ScanOptions::ForUnary(
                0, proto::plan::OpType::Equal, StringValue("v25"));
            EXPECT_EQ(CollectFilteredRowIdPayload(str_col, filter, 16),
                      (std::vector<int64_t>{9}));
            const uint32_t offsets[] = {15, 0, 5};
            auto taken =
                str_col.Take(nullptr,
                             ColumnInterface::TakeOptions{
                                 OffsetView::From(offsets, 3),
                                 ColumnInterface::TargetType::StringView});
            ASSERT_NE(taken, nullptr);
            const auto views = taken->Access<std::string_view>();
            EXPECT_EQ(*views[0].value, "v31");
            EXPECT_EQ(*views[1].value, "v16");
            EXPECT_EQ(*views[2].value, "v21");
        } else {
            // Encrypted file [0..16) followed by plaintext file [32..48).
            EXPECT_EQ(CollectIntScanValues(int_col, 14, 4),
                      (std::vector<int32_t>{140, 150, 320, 330}));
            EXPECT_EQ(CollectStringScanValues(str_col, 15, 3),
                      (std::vector<std::string>{"v15", "v32", "v33"}));
            auto pinned = str_col.StringViews(nullptr, 0);
            ASSERT_EQ(pinned.get().first.size(), 16u);
            EXPECT_EQ(pinned.get().first[3], "v3");
        }
    }
}

TEST(VortexColumnTest, EncryptedReadErrorsAndTransientPropagation) {
    const auto dir = std::filesystem::temp_directory_path() /
                     ("milvus_vortex_cmek_err_" + std::to_string(::getpid()));
    std::filesystem::create_directories(dir);
    auto cleanup = folly::makeGuard([&] { std::filesystem::remove_all(dir); });

    const std::string key_16 = "fedcba9876543210";
    const std::string wrong_key = "0000000000000000";
    auto enc_props = MakeProperties();
    enc_props[PROPERTY_WRITER_ENC_ENABLE] = true;
    enc_props[PROPERTY_WRITER_ENC_KEY] = arrow::util::base64_encode(key_16);
    enc_props[PROPERTY_WRITER_ENC_META] =
        storage::EncodeKeyMetadata(2, 2, "edek");
    enc_props[PROPERTY_WRITER_ENC_ALGORITHM] = std::string("AES_GCM_V1");

    const auto read_props =
        std::make_shared<milvus_storage::api::Properties>(MakeProperties());
    const auto enc_file =
        WriteVortexFile((dir / "enc.vx").string(), MakeSchema(), enc_props, 0);
    const std::vector<std::string> field_names = {std::to_string(kIntFieldId)};

    // Missing key_retriever must fail.
    EXPECT_THROW(VortexColumnGroup({enc_file},
                                   read_props,
                                   field_names,
                                   1,
                                   CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                                   nullptr),
                 SegcoreError);

    // Wrong key must fail.
    {
        VortexColumnGroup::Options options;
        options.key_retriever = [&](const std::string&) { return wrong_key; };
        EXPECT_THROW(
            VortexColumnGroup({enc_file},
                              read_props,
                              field_names,
                              1,
                              CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                              nullptr,
                              options),
            SegcoreError);
    }

    // Non-transient KMS/plugin failure via KeyRetriever::GetKey must preserve
    // StorageError (2044) rather than collapsing to DataFormatBroken (2024).
    {
        VortexColumnGroup::Options options;
        options.key_retriever = [](const std::string& meta) -> std::string {
            return storage::KeyRetriever().GetKey(meta);
        };
        try {
            VortexColumnGroup({enc_file},
                              read_props,
                              field_names,
                              1,
                              CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                              nullptr,
                              options);
            FAIL() << "expected StorageError";
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), ErrorCode::StorageError);
        }
    }

    // Transient KMS failure on footer open must preserve StorageTransientError.
    {
        VortexColumnGroup::Options options;
        options.key_retriever = [](const std::string&) -> std::string {
            ThrowInfo(ErrorCode::StorageTransientError, "kms temporarily busy");
        };
        try {
            VortexColumnGroup({enc_file},
                              read_props,
                              field_names,
                              1,
                              CacheWarmupPolicy::CacheWarmupPolicy_Disable,
                              nullptr,
                              options);
            FAIL() << "expected StorageTransientError";
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), ErrorCode::StorageTransientError);
        }
    }

    // Transient KMS failure on data reader open must preserve
    // StorageTransientError.
    {
        int calls = 0;
        VortexColumnGroup::Options options;
        options.key_retriever = [&](const std::string&) -> std::string {
            if (++calls == 1) {
                return key_16;
            }
            ThrowInfo(ErrorCode::StorageTransientError, "kms read timeout");
        };
        auto group = std::make_shared<VortexColumnGroup>(
            std::vector<VortexColumn::FileInfo>{enc_file},
            read_props,
            field_names,
            1,
            CacheWarmupPolicy::CacheWarmupPolicy_Disable,
            nullptr,
            options);
        const FieldMeta int_meta(FieldName("int_field"),
                                 FieldId(kIntFieldId),
                                 DataType::INT32,
                                 false,
                                 std::nullopt);
        VortexColumn int_col(
            FieldId(kIntFieldId), int_meta, std::to_string(kIntFieldId), group);
        try {
            (void)CollectIntScanValues(int_col, 0, 4);
            FAIL() << "expected StorageTransientError";
        } catch (const SegcoreError& err) {
            EXPECT_EQ(err.get_error_code(), ErrorCode::StorageTransientError);
        }
    }
}

}  // namespace milvus
