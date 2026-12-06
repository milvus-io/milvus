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

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <fcntl.h>
#include <unistd.h>
#include <folly/ScopeGuard.h>
#include <folly/futures/Future.h>
#include <chrono>
#include <cmath>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <string_view>
#include <numeric>
#include <unordered_set>
#include "common/FastMem.h"

#include "arrow/array/builder_binary.h"
#include "arrow/array/builder_nested.h"
#include "arrow/array/builder_primitive.h"
#include "arrow/array/concatenate.h"
#include "arrow/buffer.h"
#include "arrow/buffer_builder.h"
#include <arrow/c/bridge.h>
#include "arrow/scalar.h"
#include "arrow/type_fwd.h"
#include "arrow/util/bitmap_ops.h"
#include "arrow/util/bit_util.h"
#include "common/type_c.h"
#include "fmt/format.h"
#include "index/Utils.h"
#include "log/Log.h"

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/Geometry.h"
#include "common/Schema.h"
#include "common/FieldDataInterface.h"
#include "pb/common.pb.h"
#include "storage/ArrowFileSystemChunkManager.h"
#include "storage/ChunkManager.h"
#include "storage/DiskFileManagerImpl.h"
#include "storage/InsertData.h"
#include "storage/LocalChunkManager.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/RecordBatchSize.h"
#include "storage/Types.h"
#include "storage/Util.h"
#include "storage/artifact/LocalFileUtils.h"
#include "common/Common.h"
#include "common/Types.h"
#include "common/VectorArray.h"
#include "storage/ThreadPools.h"
#include "storage/KeyRetriever.h"
#include "storage/PluginLoader.h"
#include "segcore/memory_planner.h"
#include "mmap/Types.h"
#include "storage/loon_ffi/ffi_reader_c.h"
#include "storage/loon_ffi/util.h"
#include "milvus-storage/common/arrow_util.h"
#include "parquet/arrow/reader.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/ffi_c.h"
#include "milvus-storage/format/parquet/file_reader.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/lob_column/lob_column_manager.h"
#include "milvus-storage/reader.h"
#include "milvus-storage/thread_pool.h"
#include "milvus-storage/segment/segment_reader.h"
#include "nlohmann/json.hpp"
#include "storage/StatusToErrorCode.h"

namespace milvus::storage {

void
WriteRawData(const std::string& path, const void* data, size_t bytes) {
    int fd = ::open(path.c_str(), O_WRONLY);
    auto close = folly::makeGuard([&] {
        if (fd >= 0) {
            ::close(fd);
        }
    });
    if (fd < 0 || ::lseek(fd, 2 * sizeof(uint32_t), SEEK_SET) < 0) {
        ThrowInfo(FileOpenFailed,
                  "failed to open vector build input {}: {}",
                  path,
                  strerror(errno));
    }
    WriteAll(fd, data, bytes, path, "vector build input");
    if (::fsync(fd) != 0) {
        ThrowInfo(FileWriteFailed,
                  "failed to fsync vector build input {}: {}",
                  path,
                  strerror(errno));
    }
    if (::close(std::exchange(fd, -1)) != 0) {
        ThrowInfo(FileWriteFailed,
                  "failed to close vector build input {}: {}",
                  path,
                  strerror(errno));
    }
}

namespace {

std::atomic<bool> external_vector_partial_null_as_row_null{false};
std::atomic<int64_t> external_sparse_conversion_memory_limit{256LL << 20};

}  // namespace

void
SetExternalVectorPartialNullAsRowNull(bool enabled) {
    external_vector_partial_null_as_row_null.store(enabled,
                                                   std::memory_order_relaxed);
}

bool
GetExternalVectorPartialNullAsRowNull() {
    return external_vector_partial_null_as_row_null.load(
        std::memory_order_relaxed);
}

bool
SetExternalSparseConversionMemoryLimit(int64_t bytes) {
    if (bytes <= 0) {
        return false;
    }
    external_sparse_conversion_memory_limit.store(bytes,
                                                  std::memory_order_relaxed);
    return true;
}

int64_t
GetExternalSparseConversionMemoryLimit() {
    return external_sparse_conversion_memory_limit.load(
        std::memory_order_relaxed);
}

constexpr const char* TEMP = "tmp";

std::map<std::string, ChunkManagerType> ChunkManagerType_Map = {
    {"local", ChunkManagerType::Local},
    {"minio", ChunkManagerType::Minio},
    {"remote", ChunkManagerType::Remote}};

static std::shared_ptr<arrow::Array>
NormalizeExternalArrowByType(const std::shared_ptr<arrow::Array>& array,
                             DataType data_type,
                             int64_t dim,
                             bool nullable,
                             DataType element_type,
                             const FieldMeta& field_meta,
                             bool preserve_array_element_validity = false,
                             std::string_view physical_column_name = {});

// in arrow, null_bitmap read from the least significant bit
std::vector<uint8_t>
genValidIter(const uint8_t* valid_data, int length) {
    std::vector<uint8_t> valid_data_;
    valid_data_.reserve(length);
    for (size_t i = 0; i < length; ++i) {
        auto bit = (valid_data[i >> 3] >> (i & 0x07)) & 1;
        valid_data_.push_back(bit);
    }
    return valid_data_;
}

void
ReadMediumType(BinlogReaderPtr reader) {
    AssertInfo(reader->Tell() == 0,
               "medium type must be parsed from stream header");
    int32_t magic_num;
    auto ret = reader->Read(sizeof(magic_num), &magic_num);
    if (!ret.ok()) {
        // ret is already a classified SegcoreError (e.g. DataFormatBroken for a
        // truncated binlog); preserve its code instead of collapsing to 2001.
        ThrowInfo(ret.get_error_code(), "read binlog failed: {}", ret.what());
    }
    if (!(magic_num == MAGIC_NUM)) {
        ThrowInfo(
            ErrorCode::DataFormatBroken, "invalid magic num: {}", magic_num);
    }
}

void
add_vector_payload(std::shared_ptr<arrow::ArrayBuilder> builder,
                   uint8_t* values,
                   const uint8_t* valid_data,
                   bool nullable,
                   int length,
                   int byte_width) {
    AssertInfo(builder != nullptr, "empty arrow builder");
    AssertInfo((nullable && valid_data) || !nullable,
               "valid_data is required for nullable vectors");
    arrow::Status ast;

    if (nullable) {
        auto binary_builder =
            std::dynamic_pointer_cast<arrow::BinaryBuilder>(builder);
        int valid_index = 0;
        for (int i = 0; i < length; ++i) {
            auto bit = (valid_data[i >> 3] >> (i & 0x07)) & 1;
            if (bit) {
                ast = binary_builder->Append(values + valid_index * byte_width,
                                             byte_width);
                valid_index++;
            } else {
                ast = binary_builder->AppendNull();
            }
            if (!ast.ok()) {
                ThrowInfo(milvus::storage::ArrowStatusToErrorCode(ast),
                          "append value to arrow builder failed: {}",
                          ast.ToString());
            }
        }
    } else {
        auto binary_builder =
            std::dynamic_pointer_cast<arrow::FixedSizeBinaryBuilder>(builder);
        ast = binary_builder->AppendValues(values, length);
        if (!ast.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(ast),
                      "append value to arrow builder failed: {}",
                      ast.ToString());
        }
    }
}

// append values for numeric data
template <typename DT, typename BT>
void
add_numeric_payload(std::shared_ptr<arrow::ArrayBuilder> builder,
                    DT* start,
                    const uint8_t* valid_data,
                    bool nullable,
                    int length) {
    AssertInfo(builder != nullptr, "empty arrow builder");
    auto numeric_builder = std::dynamic_pointer_cast<BT>(builder);
    arrow::Status ast;
    if (nullable) {
        // need iter to read valid_data when write
        auto iter = genValidIter(valid_data, length);
        ast =
            numeric_builder->AppendValues(start, start + length, iter.begin());
        if (!ast.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(ast),
                      "append value to arrow builder failed");
        }
    } else {
        ast = numeric_builder->AppendValues(start, start + length);
        if (!ast.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(ast),
                      "append value to arrow builder failed");
        }
    }
}

void
AddPayloadToArrowBuilder(std::shared_ptr<arrow::ArrayBuilder> builder,
                         const Payload& payload) {
    AssertInfo(builder != nullptr, "empty arrow builder");
    auto raw_data = const_cast<uint8_t*>(payload.raw_data);
    auto length = payload.rows;
    auto data_type = payload.data_type;
    auto nullable = payload.nullable;

    switch (data_type) {
        case DataType::BOOL: {
            auto bool_data = reinterpret_cast<bool*>(raw_data);
            add_numeric_payload<bool, arrow::BooleanBuilder>(
                builder, bool_data, payload.valid_data, nullable, length);
            break;
        }
        case DataType::INT8: {
            auto int8_data = reinterpret_cast<int8_t*>(raw_data);
            add_numeric_payload<int8_t, arrow::Int8Builder>(
                builder, int8_data, payload.valid_data, nullable, length);
            break;
        }
        case DataType::INT16: {
            auto int16_data = reinterpret_cast<int16_t*>(raw_data);
            add_numeric_payload<int16_t, arrow::Int16Builder>(
                builder, int16_data, payload.valid_data, nullable, length);
            break;
        }
        case DataType::INT32: {
            auto int32_data = reinterpret_cast<int32_t*>(raw_data);
            add_numeric_payload<int32_t, arrow::Int32Builder>(
                builder, int32_data, payload.valid_data, nullable, length);
            break;
        }
        case DataType::INT64: {
            auto int64_data = reinterpret_cast<int64_t*>(raw_data);
            add_numeric_payload<int64_t, arrow::Int64Builder>(
                builder, int64_data, payload.valid_data, nullable, length);
            break;
        }
        case DataType::FLOAT: {
            auto float_data = reinterpret_cast<float*>(raw_data);
            add_numeric_payload<float, arrow::FloatBuilder>(
                builder, float_data, payload.valid_data, nullable, length);
            break;
        }
        case DataType::DOUBLE: {
            auto double_data = reinterpret_cast<double_t*>(raw_data);
            add_numeric_payload<double, arrow::DoubleBuilder>(
                builder, double_data, payload.valid_data, nullable, length);
            break;
        }
        case DataType::TIMESTAMPTZ: {
            auto timestamptz_data = reinterpret_cast<int64_t*>(raw_data);
            add_numeric_payload<int64_t, arrow::Int64Builder>(
                builder,
                timestamptz_data,
                payload.valid_data,
                nullable,
                length);
            break;
        }

        case DataType::VECTOR_FLOAT: {
            AssertInfo(payload.dimension.has_value(),
                       "dimension is required for VECTOR_FLOAT");
            int byte_width = payload.dimension.value() * sizeof(float);
            add_vector_payload(builder,
                               const_cast<uint8_t*>(raw_data),
                               payload.valid_data,
                               nullable,
                               length,
                               byte_width);
            break;
        }
        case DataType::VECTOR_BINARY: {
            AssertInfo(payload.dimension.has_value(),
                       "dimension is required for VECTOR_BINARY");
            int byte_width = (payload.dimension.value() + 7) / 8;
            add_vector_payload(builder,
                               const_cast<uint8_t*>(raw_data),
                               payload.valid_data,
                               nullable,
                               length,
                               byte_width);
            break;
        }
        case DataType::VECTOR_FLOAT16: {
            AssertInfo(payload.dimension.has_value(),
                       "dimension is required for VECTOR_FLOAT16");
            int byte_width = payload.dimension.value() * 2;
            add_vector_payload(builder,
                               const_cast<uint8_t*>(raw_data),
                               payload.valid_data,
                               nullable,
                               length,
                               byte_width);
            break;
        }
        case DataType::VECTOR_BFLOAT16: {
            AssertInfo(payload.dimension.has_value(),
                       "dimension is required for VECTOR_BFLOAT16");
            int byte_width = payload.dimension.value() * 2;
            add_vector_payload(builder,
                               const_cast<uint8_t*>(raw_data),
                               payload.valid_data,
                               nullable,
                               length,
                               byte_width);
            break;
        }
        case DataType::VECTOR_INT8: {
            AssertInfo(payload.dimension.has_value(),
                       "dimension is required for VECTOR_INT8");
            int byte_width = payload.dimension.value() * sizeof(int8_t);
            add_vector_payload(builder,
                               const_cast<uint8_t*>(raw_data),
                               payload.valid_data,
                               nullable,
                               length,
                               byte_width);
            break;
        }
        case DataType::VECTOR_SPARSE_U32_F32: {
            ThrowInfo(DataTypeInvalid,
                      "Sparse Float Vector payload should be added by calling "
                      "add_one_binary_payload",
                      data_type);
        }
        case DataType::VECTOR_ARRAY: {
            auto list_builder =
                std::dynamic_pointer_cast<arrow::ListBuilder>(builder);
            AssertInfo(list_builder != nullptr,
                       "builder must be ListBuilder for VECTOR_ARRAY");

            auto vector_arrays = reinterpret_cast<VectorArray*>(raw_data);
            auto valid_data = payload.valid_data;
            AssertInfo((nullable && valid_data) || !nullable,
                       "valid_data is required for nullable VectorArray");

            if (length > 0) {
                auto* fixed_builder =
                    dynamic_cast<arrow::FixedSizeBinaryBuilder*>(
                        list_builder->value_builder());
                auto* binary_builder = dynamic_cast<arrow::BinaryBuilder*>(
                    list_builder->value_builder());
                AssertInfo(
                    fixed_builder != nullptr || binary_builder != nullptr,
                    "VectorArray value builder must be "
                    "FixedSizeBinaryBuilder or BinaryBuilder");

                DataType element_type = DataType::NONE;
                auto append_vector_array = [&](const VectorArray& array) {
                    if (element_type == DataType::NONE) {
                        element_type = array.get_element_type();
                        switch (element_type) {
                            case DataType::VECTOR_FLOAT:
                            case DataType::VECTOR_BINARY:
                            case DataType::VECTOR_FLOAT16:
                            case DataType::VECTOR_BFLOAT16:
                            case DataType::VECTOR_INT8:
                                break;
                            default:
                                ThrowInfo(
                                    DataTypeInvalid,
                                    "Unsupported element type in VectorArray: "
                                    "{}",
                                    element_type);
                        }
                    } else {
                        if (!(array.get_element_type() == element_type)) {
                            ThrowInfo(ErrorCode::DataFormatBroken,
                                      "Inconsistent element types in "
                                      "VectorArray");
                        }
                    }
                    auto status = list_builder->Append();
                    if (!status.ok()) {
                        ThrowInfo(
                            milvus::storage::ArrowStatusToErrorCode(status),
                            "Failed to append list: {}",
                            status.ToString());
                    }

                    AssertInfo(array.is_element_nullable() ==
                                   (binary_builder != nullptr),
                               "VectorArray element validity does not match "
                               "Arrow builder type");
                    if (binary_builder != nullptr) {
                        const auto width = vector_bytes_per_element(
                            array.get_element_type(), array.dim());
                        auto bits = array.element_validity_view();
                        size_t physical = 0;
                        for (int j = 0; j < array.length(); ++j) {
                            auto ast =
                                bits[j] ? binary_builder->Append(
                                              reinterpret_cast<const uint8_t*>(
                                                  array.data()) +
                                                  physical++ * width,
                                              width)
                                        : binary_builder->AppendNull();
                            if (!ast.ok()) {
                                ThrowInfo(storage::ArrowStatusToErrorCode(ast),
                                          "Failed to append vector element: {}",
                                          ast.ToString());
                            }
                        }
                    } else if (array.physical_length() > 0) {
                        auto ast = fixed_builder->AppendValues(
                            reinterpret_cast<const uint8_t*>(array.data()),
                            array.physical_length());
                        if (!ast.ok()) {
                            ThrowInfo(
                                milvus::storage::ArrowStatusToErrorCode(ast),
                                "Failed to batch append vectors: {}",
                                ast.ToString());
                        }
                    }
                };

                int valid_index = 0;
                for (int i = 0; i < length; ++i) {
                    if (nullable) {
                        auto bit = (valid_data[i >> 3] >> (i & 0x07)) & 1;
                        if (!bit) {
                            auto status = list_builder->AppendNull();
                            if (!status.ok()) {
                                ThrowInfo(
                                    milvus::storage::ArrowStatusToErrorCode(
                                        status),
                                    "Failed to append null list: {}",
                                    status.ToString());
                            }
                            continue;
                        }
                        append_vector_array(vector_arrays[valid_index++]);
                    } else {
                        append_vector_array(vector_arrays[i]);
                    }
                }
            }
            break;
        }
        default: {
            ThrowInfo(DataTypeInvalid, "unsupported data type {}", data_type);
        }
    }
}

void
AddOneStringToArrowBuilder(std::shared_ptr<arrow::ArrayBuilder> builder,
                           const char* str,
                           int str_size) {
    AssertInfo(builder != nullptr, "empty arrow builder");
    auto string_builder =
        std::dynamic_pointer_cast<arrow::StringBuilder>(builder);
    arrow::Status ast;
    if (str == nullptr || str_size < 0) {
        ast = string_builder->AppendNull();
    } else {
        ast = string_builder->Append(str, str_size);
    }
    if (!ast.ok()) {
        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(ast),
                  "append value to arrow builder failed: {}",
                  ast.ToString());
    }
}

void
AddOneBinaryToArrowBuilder(std::shared_ptr<arrow::ArrayBuilder> builder,
                           const uint8_t* data,
                           int length) {
    AssertInfo(builder != nullptr, "empty arrow builder");
    auto binary_builder =
        std::dynamic_pointer_cast<arrow::BinaryBuilder>(builder);
    arrow::Status ast;
    if (length == 0) {
        // A valid sparse row with zero entries can have a null data pointer.
        ast = binary_builder->AppendEmptyValue();
    } else if (data == nullptr || length < 0) {
        ast = binary_builder->AppendNull();
    } else {
        ast = binary_builder->Append(data, length);
    }
    if (!ast.ok()) {
        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(ast),
                  "append value to arrow builder failed: {}",
                  ast.ToString());
    }
}

std::shared_ptr<arrow::ArrayBuilder>
CreateArrowBuilder(DataType data_type) {
    switch (static_cast<DataType>(data_type)) {
        case DataType::BOOL: {
            return std::make_shared<arrow::BooleanBuilder>();
        }
        case DataType::INT8: {
            return std::make_shared<arrow::Int8Builder>();
        }
        case DataType::INT16: {
            return std::make_shared<arrow::Int16Builder>();
        }
        case DataType::INT32: {
            return std::make_shared<arrow::Int32Builder>();
        }
        case DataType::INT64: {
            return std::make_shared<arrow::Int64Builder>();
        }
        case DataType::FLOAT: {
            return std::make_shared<arrow::FloatBuilder>();
        }
        case DataType::DOUBLE: {
            return std::make_shared<arrow::DoubleBuilder>();
        }
        case DataType::TIMESTAMPTZ: {
            return std::make_shared<arrow::Int64Builder>();
        }
        case DataType::VARCHAR:
        case DataType::STRING:
        case DataType::TEXT: {
            return std::make_shared<arrow::StringBuilder>();
        }
        case DataType::ARRAY:
        case DataType::JSON:
        case DataType::GEOMETRY: {
            return std::make_shared<arrow::BinaryBuilder>();
        }
        // sparse float vector doesn't require a dim
        case DataType::VECTOR_SPARSE_U32_F32: {
            return std::make_shared<arrow::BinaryBuilder>();
        }
        default: {
            ThrowInfo(
                DataTypeInvalid, "unsupported numeric data type {}", data_type);
        }
    }
}

std::shared_ptr<arrow::ArrayBuilder>
CreateArrowBuilder(const FieldMeta& field_meta) {
    auto result = arrow::MakeBuilder(GetArrowDataType(field_meta));
    if (!result.ok()) {
        ThrowInfo(ArrowStatusToErrorCode(result),
                  "failed to create Arrow builder for field {}: {}",
                  field_meta.get_name().get(),
                  result.status().ToString());
    }
    return std::shared_ptr<arrow::ArrayBuilder>(std::move(*result));
}

std::shared_ptr<arrow::ArrayBuilder>
CreateArrowBuilder(DataType data_type,
                   DataType element_type,
                   int dim,
                   bool nullable) {
    switch (static_cast<DataType>(data_type)) {
        case DataType::VECTOR_FLOAT: {
            AssertInfo(dim > 0, "invalid dim value: {}", dim);
            if (nullable) {
                return std::make_shared<arrow::BinaryBuilder>();
            }
            return std::make_shared<arrow::FixedSizeBinaryBuilder>(
                arrow::fixed_size_binary(dim * sizeof(float)));
        }
        case DataType::VECTOR_BINARY: {
            AssertInfo(dim % 8 == 0 && dim > 0, "invalid dim value: {}", dim);
            if (nullable) {
                return std::make_shared<arrow::BinaryBuilder>();
            }
            return std::make_shared<arrow::FixedSizeBinaryBuilder>(
                arrow::fixed_size_binary(dim / 8));
        }
        case DataType::VECTOR_FLOAT16: {
            AssertInfo(dim > 0, "invalid dim value: {}", dim);
            if (nullable) {
                return std::make_shared<arrow::BinaryBuilder>();
            }
            return std::make_shared<arrow::FixedSizeBinaryBuilder>(
                arrow::fixed_size_binary(dim * sizeof(float16)));
        }
        case DataType::VECTOR_BFLOAT16: {
            AssertInfo(dim > 0, "invalid dim value");
            if (nullable) {
                return std::make_shared<arrow::BinaryBuilder>();
            }
            return std::make_shared<arrow::FixedSizeBinaryBuilder>(
                arrow::fixed_size_binary(dim * sizeof(bfloat16)));
        }
        case DataType::VECTOR_INT8: {
            AssertInfo(dim > 0, "invalid dim value");
            if (nullable) {
                return std::make_shared<arrow::BinaryBuilder>();
            }
            return std::make_shared<arrow::FixedSizeBinaryBuilder>(
                arrow::fixed_size_binary(dim * sizeof(int8)));
        }
        case DataType::VECTOR_SPARSE_U32_F32: {
            return std::make_shared<arrow::BinaryBuilder>();
        }
        case DataType::VECTOR_ARRAY: {
            AssertInfo(dim > 0, "invalid dim value");
            AssertInfo(element_type != DataType::NONE,
                       "element_type must be specified for VECTOR_ARRAY");

            std::shared_ptr<arrow::ArrayBuilder> value_builder;
            switch (element_type) {
                case DataType::VECTOR_FLOAT: {
                    int byte_width = dim * sizeof(float);
                    value_builder =
                        std::make_shared<arrow::FixedSizeBinaryBuilder>(
                            arrow::fixed_size_binary(byte_width));
                    break;
                }
                case DataType::VECTOR_BINARY: {
                    int byte_width = (dim + 7) / 8;
                    value_builder =
                        std::make_shared<arrow::FixedSizeBinaryBuilder>(
                            arrow::fixed_size_binary(byte_width));
                    break;
                }
                case DataType::VECTOR_FLOAT16: {
                    int byte_width = dim * 2;
                    value_builder =
                        std::make_shared<arrow::FixedSizeBinaryBuilder>(
                            arrow::fixed_size_binary(byte_width));
                    break;
                }
                case DataType::VECTOR_BFLOAT16: {
                    int byte_width = dim * 2;
                    value_builder =
                        std::make_shared<arrow::FixedSizeBinaryBuilder>(
                            arrow::fixed_size_binary(byte_width));
                    break;
                }
                case DataType::VECTOR_INT8: {
                    int byte_width = dim;
                    value_builder =
                        std::make_shared<arrow::FixedSizeBinaryBuilder>(
                            arrow::fixed_size_binary(byte_width));
                    break;
                }
                default: {
                    ThrowInfo(DataTypeInvalid,
                              "unsupported element type {} for VECTOR_ARRAY",
                              GetDataTypeName(element_type));
                }
            }

            return std::make_shared<arrow::ListBuilder>(
                arrow::default_memory_pool(), value_builder);
        }
        default: {
            ThrowInfo(
                DataTypeInvalid, "unsupported vector data type {}", data_type);
        }
    }
}

const std::string&
GetGeometryDefaultWkb(const DefaultValueType& value) {
    if (!value.has_bytes_data()) {
        ThrowInfo(
            ErrorCode::DataFormatBroken,
            "cannot backfill GEOMETRY field with an invalid stored default");
    }
    return value.bytes_data();
}

std::shared_ptr<arrow::Scalar>
CreateArrowScalarFromDefaultValue(const FieldMeta& field_meta) {
    const auto& default_var = field_meta.default_value();
    AssertInfo(default_var.has_value(),
               "cannot create Arrow Scalar from empty default value");
    const auto& default_value = default_var.value();
    switch (field_meta.get_data_type()) {
        case DataType::BOOL:
            return std::make_shared<arrow::BooleanScalar>(
                default_value.bool_data());
        case DataType::INT8:
            return std::make_shared<arrow::Int8Scalar>(
                default_value.int_data());
        case DataType::INT16:
            return std::make_shared<arrow::Int16Scalar>(
                default_value.int_data());
        case DataType::INT32:
            return std::make_shared<arrow::Int32Scalar>(
                default_value.int_data());
        case DataType::INT64:
            return std::make_shared<arrow::Int64Scalar>(
                default_value.long_data());
        case DataType::FLOAT:
            return std::make_shared<arrow::FloatScalar>(
                default_value.float_data());
        case DataType::DOUBLE:
            return std::make_shared<arrow::DoubleScalar>(
                default_value.double_data());
        case DataType::TIMESTAMPTZ:
            return std::make_shared<arrow::Int64Scalar>(
                default_value.timestamptz_data());
        case DataType::VARCHAR:
        case DataType::STRING:
        case DataType::TEXT:
            return std::make_shared<arrow::StringScalar>(
                default_value.string_data());
        case DataType::JSON:
            return std::make_shared<arrow::BinaryScalar>(
                default_value.bytes_data());
        case DataType::GEOMETRY:
            return std::make_shared<arrow::BinaryScalar>(
                GetGeometryDefaultWkb(default_value));
        default:
            ThrowInfo(DataTypeInvalid,
                      "unsupported default value data type {}",
                      field_meta.get_data_type());
    }
}

std::shared_ptr<arrow::Schema>
CreateArrowSchema(DataType data_type, bool nullable) {
    switch (static_cast<DataType>(data_type)) {
        case DataType::BOOL: {
            return arrow::schema(
                {arrow::field("val", arrow::boolean(), nullable)});
        }
        case DataType::INT8: {
            return arrow::schema(
                {arrow::field("val", arrow::int8(), nullable)});
        }
        case DataType::INT16: {
            return arrow::schema(
                {arrow::field("val", arrow::int16(), nullable)});
        }
        case DataType::INT32: {
            return arrow::schema(
                {arrow::field("val", arrow::int32(), nullable)});
        }
        case DataType::INT64: {
            return arrow::schema(
                {arrow::field("val", arrow::int64(), nullable)});
        }
        case DataType::FLOAT: {
            return arrow::schema(
                {arrow::field("val", arrow::float32(), nullable)});
        }
        case DataType::DOUBLE: {
            return arrow::schema(
                {arrow::field("val", arrow::float64(), nullable)});
        }
        case DataType::TIMESTAMPTZ: {
            return arrow::schema(
                {arrow::field("val", arrow::int64(), nullable)});
        }
        case DataType::VARCHAR:
        case DataType::STRING:
        case DataType::TEXT: {
            return arrow::schema(
                {arrow::field("val", arrow::utf8(), nullable)});
        }
        case DataType::ARRAY:
        case DataType::JSON:
        case DataType::GEOMETRY: {
            return arrow::schema(
                {arrow::field("val", arrow::binary(), nullable)});
        }
        // sparse float vector doesn't require a dim
        case DataType::VECTOR_SPARSE_U32_F32: {
            return arrow::schema(
                {arrow::field("val", arrow::binary(), nullable)});
        }
        default: {
            ThrowInfo(
                DataTypeInvalid, "unsupported numeric data type {}", data_type);
        }
    }
}

std::shared_ptr<arrow::Schema>
CreateArrowSchema(const FieldMeta& field_meta) {
    return arrow::schema({arrow::field(
        "val", GetArrowDataType(field_meta), field_meta.is_nullable())});
}

std::shared_ptr<arrow::Schema>
CreateArrowSchema(DataType data_type, int dim, bool nullable) {
    switch (static_cast<DataType>(data_type)) {
        case DataType::VECTOR_FLOAT: {
            AssertInfo(dim > 0, "invalid dim value: {}", dim);
            if (nullable) {
                auto metadata = std::shared_ptr<arrow::KeyValueMetadata>(
                    new arrow::KeyValueMetadata());
                metadata->Append(DIM_KEY, std::to_string(dim));
                return arrow::schema(
                    {arrow::field("val", arrow::binary(), nullable, metadata)});
            }
            return arrow::schema(
                {arrow::field("val",
                              arrow::fixed_size_binary(dim * sizeof(float)),
                              nullable)});
        }
        case DataType::VECTOR_BINARY: {
            AssertInfo(dim % 8 == 0 && dim > 0, "invalid dim value: {}", dim);
            if (nullable) {
                auto metadata = std::shared_ptr<arrow::KeyValueMetadata>(
                    new arrow::KeyValueMetadata());
                metadata->Append(DIM_KEY, std::to_string(dim));
                return arrow::schema(
                    {arrow::field("val", arrow::binary(), nullable, metadata)});
            }
            return arrow::schema({arrow::field(
                "val", arrow::fixed_size_binary(dim / 8), nullable)});
        }
        case DataType::VECTOR_FLOAT16: {
            AssertInfo(dim > 0, "invalid dim value: {}", dim);
            if (nullable) {
                auto metadata = std::shared_ptr<arrow::KeyValueMetadata>(
                    new arrow::KeyValueMetadata());
                metadata->Append(DIM_KEY, std::to_string(dim));
                return arrow::schema(
                    {arrow::field("val", arrow::binary(), nullable, metadata)});
            }
            return arrow::schema(
                {arrow::field("val",
                              arrow::fixed_size_binary(dim * sizeof(float16)),
                              nullable)});
        }
        case DataType::VECTOR_BFLOAT16: {
            AssertInfo(dim > 0, "invalid dim value");
            if (nullable) {
                auto metadata = std::shared_ptr<arrow::KeyValueMetadata>(
                    new arrow::KeyValueMetadata());
                metadata->Append(DIM_KEY, std::to_string(dim));
                return arrow::schema(
                    {arrow::field("val", arrow::binary(), nullable, metadata)});
            }
            return arrow::schema(
                {arrow::field("val",
                              arrow::fixed_size_binary(dim * sizeof(bfloat16)),
                              nullable)});
        }
        case DataType::VECTOR_SPARSE_U32_F32: {
            return arrow::schema(
                {arrow::field("val", arrow::binary(), nullable)});
        }
        case DataType::VECTOR_INT8: {
            AssertInfo(dim > 0, "invalid dim value");
            if (nullable) {
                auto metadata = std::shared_ptr<arrow::KeyValueMetadata>(
                    new arrow::KeyValueMetadata());
                metadata->Append(DIM_KEY, std::to_string(dim));
                return arrow::schema(
                    {arrow::field("val", arrow::binary(), nullable, metadata)});
            }
            return arrow::schema(
                {arrow::field("val",
                              arrow::fixed_size_binary(dim * sizeof(int8)),
                              nullable)});
        }
        case DataType::VECTOR_ARRAY: {
            // VectorArray should not use this overload - should call the one with element_type
            ThrowInfo(
                NotImplemented,
                "VectorArray requires element_type parameter. Use "
                "CreateArrowSchema(data_type, dim, element_type, nullable)");
        }
        default: {
            ThrowInfo(
                DataTypeInvalid, "unsupported vector data type {}", data_type);
        }
    }
}

std::shared_ptr<arrow::Schema>
CreateArrowSchema(DataType data_type,
                  int dim,
                  DataType element_type,
                  bool nullable) {
    AssertInfo(data_type == DataType::VECTOR_ARRAY,
               "This overload is only for VECTOR_ARRAY type");
    AssertInfo(dim > 0, "invalid dim value");

    auto value_type = GetArrowDataTypeForVectorArray(element_type, dim);
    auto metadata = arrow::KeyValueMetadata::Make(
        {ELEMENT_TYPE_KEY_FOR_ARROW, DIM_KEY},
        {std::to_string(static_cast<int>(element_type)), std::to_string(dim)});

    auto field =
        arrow::field("val", value_type, nullable)->WithMetadata(metadata);
    return arrow::schema({field});
}

int
GetDimensionFromFileMetaData(const parquet::ColumnDescriptor* schema,
                             DataType data_type) {
    switch (data_type) {
        case DataType::VECTOR_FLOAT: {
            return schema->type_length() / sizeof(float);
        }
        case DataType::VECTOR_BINARY: {
            return schema->type_length() * 8;
        }
        case DataType::VECTOR_FLOAT16: {
            return schema->type_length() / sizeof(float16);
        }
        case DataType::VECTOR_BFLOAT16: {
            return schema->type_length() / sizeof(bfloat16);
        }
        case DataType::VECTOR_SPARSE_U32_F32: {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("GetDimensionFromFileMetaData should not be "
                                  "called for sparse vector"));
        }
        case DataType::VECTOR_INT8: {
            return schema->type_length() / sizeof(int8);
        }
        default:
            ThrowInfo(DataTypeInvalid, "unsupported data type {}", data_type);
    }
}

std::string
GenIndexPathIdentifier(int64_t build_id,
                       int64_t index_version,
                       int64_t segment_id,
                       int64_t field_id) {
    return fmt::format(
        "{}_{}_{}_{}/", build_id, index_version, segment_id, field_id);
}

std::string
GenIndexPathPrefix(ChunkManagerPtr cm,
                   int64_t build_id,
                   int64_t index_version,
                   int64_t segment_id,
                   int64_t field_id,
                   bool is_temp) {
    return GenIndexPathPrefixByType(cm,
                                    build_id,
                                    index_version,
                                    segment_id,
                                    field_id,
                                    INDEX_ROOT_PATH,
                                    is_temp);
}

std::string
GenIndexPathPrefixByType(ChunkManagerPtr cm,
                         int64_t build_id,
                         int64_t index_version,
                         int64_t segment_id,
                         int64_t field_id,
                         const std::string& index_type,
                         bool is_temp) {
    boost::filesystem::path prefix = cm->GetRootPath();

    if (is_temp) {
        prefix = prefix / TEMP;
    }

    boost::filesystem::path path = std::string(index_type);
    boost::filesystem::path path1 =
        GenIndexPathIdentifier(build_id, index_version, segment_id, field_id);
    return NormalizePath(prefix / path / path1);
}

std::string
GenTextIndexPathPrefix(ChunkManagerPtr cm,
                       int64_t build_id,
                       int64_t index_version,
                       int64_t segment_id,
                       int64_t field_id,
                       bool is_temp) {
    return GenIndexPathPrefixByType(cm,
                                    build_id,
                                    index_version,
                                    segment_id,
                                    field_id,
                                    TEXT_LOG_ROOT_PATH,
                                    is_temp);
}

std::string
GenJsonStatsPathPrefix(ChunkManagerPtr cm,
                       int64_t build_id,
                       int64_t index_version,
                       int64_t segment_id,
                       int64_t field_id,
                       bool is_temp) {
    boost::filesystem::path prefix = cm->GetRootPath();

    if (is_temp) {
        prefix = prefix / TEMP;
    }

    boost::filesystem::path path = std::string(JSON_STATS_ROOT_PATH);
    boost::filesystem::path path1 =
        GenIndexPathIdentifier(build_id, index_version, segment_id, field_id);

    return NormalizePath(prefix / path / path1);
}

std::string
GenJsonStatsPathIdentifier(int64_t build_id,
                           int64_t index_version,
                           int64_t collection_id,
                           int64_t partition_id,
                           int64_t segment_id,
                           int64_t field_id) {
    boost::filesystem::path p =
        boost::filesystem::path(std::to_string(build_id)) /
        std::to_string(index_version) / std::to_string(collection_id) /
        std::to_string(partition_id) / std::to_string(segment_id) /
        std::to_string(field_id);
    return NormalizePath(p);
}

std::string
GenRemoteJsonStatsPathPrefix(ChunkManagerPtr cm,
                             int64_t build_id,
                             int64_t index_version,
                             int64_t collection_id,
                             int64_t partition_id,
                             int64_t segment_id,
                             int64_t field_id) {
    boost::filesystem::path p = cm->GetRootPath();
    p /= std::string(JSON_STATS_ROOT_PATH);
    p /= std::string(JSON_STATS_DATA_FORMAT_VERSION);
    p /= GenJsonStatsPathIdentifier(build_id,
                                    index_version,
                                    collection_id,
                                    partition_id,
                                    segment_id,
                                    field_id);
    return NormalizePath(p);
}

std::string
GenNgramIndexPrefix(ChunkManagerPtr cm,
                    int64_t build_id,
                    int64_t index_version,
                    int64_t segment_id,
                    int64_t field_id,
                    bool is_temp) {
    return GenIndexPathPrefixByType(cm,
                                    build_id,
                                    index_version,
                                    segment_id,
                                    field_id,
                                    NGRAM_LOG_ROOT_PATH,
                                    is_temp);
}

std::string
GenFieldRawDataPathPrefix(ChunkManagerPtr cm,
                          int64_t segment_id,
                          int64_t field_id) {
    boost::filesystem::path prefix = cm->GetRootPath();
    boost::filesystem::path path = std::string(RAWDATA_ROOT_PATH);
    boost::filesystem::path path1 = fmt::format("{}_{}/", segment_id, field_id);
    return NormalizePath(prefix / path / path1);
}

std::pair<std::string, size_t>
EncodeAndUploadIndexSlice(ChunkManager* chunk_manager,
                          uint8_t* buf,
                          int64_t batch_size,
                          IndexMeta index_meta,
                          FieldDataMeta field_meta,
                          std::string object_key,
                          std::shared_ptr<CPluginContext> plugin_context) {
    std::shared_ptr<IndexData> index_data = nullptr;
    if (index_meta.index_non_encoding) {
        index_data = std::make_shared<IndexData>(buf, batch_size);
        // index-build tasks assigned from new milvus-coord nodes to none-encoding
    } else {
        auto field_data =
            CreateFieldData(DataType::INT8, DataType::NONE, false);
        field_data->FillFieldData(buf, batch_size);
        auto payload_reader = std::make_shared<PayloadReader>(field_data);
        index_data = std::make_shared<IndexData>(payload_reader);
        // index-build tasks assigned from old milvus-coord nodes, fallback to int8 encoding
    }
    // index not use valid_data, so no need to set nullable==true
    index_data->set_index_meta(index_meta);
    index_data->SetFieldDataMeta(field_meta);
    auto serialized_index_data =
        index_data->serialize_to_remote_file(plugin_context);
    auto serialized_index_size = serialized_index_data.size();
    chunk_manager->Write(
        object_key, serialized_index_data.data(), serialized_index_size);
    return std::make_pair(std::move(object_key), serialized_index_size);
}

std::vector<folly::SemiFuture<std::unique_ptr<DataCodec>>>
GetObjectData(ChunkManager* remote_chunk_manager,
              const std::vector<std::string>& remote_files,
              milvus::ThreadPoolPriority priority,
              bool is_field_data,
              std::optional<proto::schema::TypeSchema> array_type) {
    auto& pool = ThreadPools::GetExecutor(priority);
    std::vector<folly::SemiFuture<std::unique_ptr<DataCodec>>> futures;
    futures.reserve(remote_files.size());

    auto DownloadAndDeserialize =
        [](ChunkManager* chunk_manager,
           bool is_field_data,
           std::optional<proto::schema::TypeSchema> array_type,
           const std::string file) {
            // TODO remove this Size() cost
            auto fileSize = chunk_manager->Size(file);
            auto buf = std::shared_ptr<uint8_t[]>(new uint8_t[fileSize]);
            chunk_manager->Read(file, buf.get(), fileSize);
            auto res = DeserializeFileData(
                buf, fileSize, is_field_data, std::move(array_type));
            return res;
        };

    for (auto& file : remote_files) {
        try {
            futures.emplace_back(folly::via(&pool,
                                            std::bind(DownloadAndDeserialize,
                                                      remote_chunk_manager,
                                                      is_field_data,
                                                      array_type,
                                                      file))
                                     .semi());
        } catch (...) {
            // Return the error with issued reads so callers can drain their owners.
            futures.emplace_back(
                folly::makeSemiFuture<std::unique_ptr<DataCodec>>(
                    folly::exception_wrapper(std::current_exception())));
            break;
        }
    }
    return futures;
}

std::map<std::string, int64_t>
PutIndexData(ChunkManager* remote_chunk_manager,
             const std::vector<const uint8_t*>& data_slices,
             const std::vector<int64_t>& slice_sizes,
             const std::vector<std::string>& slice_names,
             FieldDataMeta& field_meta,
             IndexMeta& index_meta,
             std::shared_ptr<CPluginContext> plugin_context) {
    auto& pool = ThreadPools::GetExecutor(milvus::ThreadPoolPriority::MIDDLE);
    std::vector<folly::SemiFuture<std::pair<std::string, size_t>>> futures;
    AssertInfo(data_slices.size() == slice_sizes.size(),
               "inconsistent data slices size {} with slice sizes {}",
               data_slices.size(),
               slice_sizes.size());
    AssertInfo(data_slices.size() == slice_names.size(),
               "inconsistent data slices size {} with slice names size {}",
               data_slices.size(),
               slice_names.size());

    for (int64_t i = 0; i < data_slices.size(); ++i) {
        futures.push_back(
            folly::via(&pool,
                       std::bind(EncodeAndUploadIndexSlice,
                                 remote_chunk_manager,
                                 const_cast<uint8_t*>(data_slices[i]),
                                 slice_sizes[i],
                                 index_meta,
                                 field_meta,
                                 slice_names[i],
                                 plugin_context))
                .semi());
    }

    std::map<std::string, int64_t> remote_paths_to_size;
    std::exception_ptr first_exception = nullptr;
    for (auto& future : futures) {
        try {
            auto res = std::move(future).get();
            remote_paths_to_size[res.first] = res.second;
        } catch (...) {
            if (!first_exception) {
                first_exception = std::current_exception();
            }
        }
    }
    ReleaseArrowUnused();
    if (first_exception) {
        std::rethrow_exception(first_exception);
    }

    return remote_paths_to_size;
}

size_t
GetNumRowsForLoadInfo(const LoadFieldDataInfo& load_info) {
    if (load_info.field_infos.empty()) {
        return 0;
    }

    auto& field = load_info.field_infos.begin()->second;
    return field.row_count;
}

void
ReleaseArrowUnused() {
    static std::mutex release_mutex;

    // While multiple threads are releasing memory,
    // we don't need everyone do releasing,
    // just let some of them do this also works well
    if (release_mutex.try_lock()) {
        arrow::default_memory_pool()->ReleaseUnused();
        release_mutex.unlock();
    }
}

ChunkManagerPtr
CreateChunkManager(
    const std::shared_ptr<const milvus_storage::api::Properties>& properties) {
    const auto storage_type =
        GetStorageProperty<std::string>(properties, PROPERTY_FS_STORAGE_TYPE);
    if (storage_type == "local") {
        return std::make_shared<LocalChunkManager>(
            GetStorageProperty<std::string>(properties, PROPERTY_FS_ROOT_PATH));
    }
    if (storage_type != "minio" && storage_type != "remote") {
        ThrowInfo(ConfigInvalid, "unsupported storage type {}", storage_type);
    }
    return ArrowFileSystemChunkManager::Make(properties);
}

arrow::Result<milvus_storage::ArrowFileSystemPtr>
GetArrowFileSystem(
    const std::shared_ptr<const milvus_storage::api::Properties>& properties) {
    return milvus_storage::FilesystemCache::getInstance().get(
        MakeInternalProperties(properties), "");
}

milvus_storage::ArrowFileSystemPtr
InitArrowFileSystem(
    const std::shared_ptr<const milvus_storage::api::Properties>& properties) {
    auto fs = GetArrowFileSystem(properties);
    if (!fs.ok()) {
        LOG_WARN("create arrow file system failed, error: {}",
                 fs.status().ToString());
        return nullptr;
    }
    return *fs;
}

FieldDataPtr
CreateFieldData(const DataType& type,
                const DataType& element_type,
                bool nullable,
                int64_t dim,
                int64_t total_num_rows,
                std::optional<proto::schema::TypeSchema> array_type) {
    switch (type) {
        case DataType::BOOL:
            return std::make_shared<FieldData<bool>>(
                type, nullable, total_num_rows);
        case DataType::INT8:
            return std::make_shared<FieldData<int8_t>>(
                type, nullable, total_num_rows);
        case DataType::INT16:
            return std::make_shared<FieldData<int16_t>>(
                type, nullable, total_num_rows);
        case DataType::INT32:
            return std::make_shared<FieldData<int32_t>>(
                type, nullable, total_num_rows);
        case DataType::INT64:
            return std::make_shared<FieldData<int64_t>>(
                type, nullable, total_num_rows);
        case DataType::FLOAT:
            return std::make_shared<FieldData<float>>(
                type, nullable, total_num_rows);
        case DataType::DOUBLE:
            return std::make_shared<FieldData<double>>(
                type, nullable, total_num_rows);
        case DataType::TIMESTAMPTZ:
            return std::make_shared<FieldData<int64_t>>(
                type, nullable, total_num_rows);
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            return std::make_shared<FieldData<std::string>>(
                type, nullable, total_num_rows);
        case DataType::JSON:
            return std::make_shared<FieldData<Json>>(
                type, nullable, total_num_rows);
        case DataType::GEOMETRY:
            return std::make_shared<FieldData<Geometry>>(
                type, nullable, total_num_rows);
        case DataType::ARRAY:
            if (array_type.has_value()) {
                return std::make_shared<FieldData<ArrayValue>>(
                    std::move(*array_type), nullable, total_num_rows);
            }
            return std::make_shared<FieldData<Array>>(
                type, nullable, total_num_rows);
        case DataType::VECTOR_FLOAT:
            return std::make_shared<FieldData<FloatVector>>(
                dim, type, nullable, total_num_rows);
        case DataType::VECTOR_BINARY:
            return std::make_shared<FieldData<BinaryVector>>(
                dim, type, nullable, total_num_rows);
        case DataType::VECTOR_FLOAT16:
            return std::make_shared<FieldData<Float16Vector>>(
                dim, type, nullable, total_num_rows);
        case DataType::VECTOR_BFLOAT16:
            return std::make_shared<FieldData<BFloat16Vector>>(
                dim, type, nullable, total_num_rows);
        case DataType::VECTOR_SPARSE_U32_F32:
            return std::make_shared<FieldData<SparseFloatVector>>(
                type, nullable, total_num_rows);
        case DataType::VECTOR_INT8:
            return std::make_shared<FieldData<Int8Vector>>(
                dim, type, nullable, total_num_rows);
        case DataType::VECTOR_ARRAY:
            return std::make_shared<FieldData<VectorArray>>(
                dim, element_type, nullable, total_num_rows);
        default:
            ThrowInfo(DataTypeInvalid,
                      "CreateFieldData not support data type " +
                          GetDataTypeName(type));
    }
}

template <typename Type, typename Getter>
std::optional<Type>
GetTypedDefaultValue(const std::optional<DefaultValueType>& default_value,
                     Getter getter) {
    if (!default_value.has_value()) {
        return std::nullopt;
    }
    return getter(*default_value);
}

FieldDataPtr
CreateFieldDataFromDefaultValue(
    const DataType& type,
    bool nullable,
    int64_t element_count,
    const std::optional<DefaultValueType>& default_value,
    std::optional<proto::schema::TypeSchema> array_type) {
    AssertInfo(nullable, "default value field data must be nullable");

    switch (type) {
        case DataType::BOOL:
            return std::make_shared<FieldData<bool>>(
                type,
                nullable,
                element_count,
                GetTypedDefaultValue<bool>(
                    default_value,
                    [](const auto& value) { return value.bool_data(); }));
        case DataType::INT8:
            return std::make_shared<FieldData<int8_t>>(
                type,
                nullable,
                element_count,
                GetTypedDefaultValue<int8_t>(
                    default_value,
                    [](const auto& value) { return value.int_data(); }));
        case DataType::INT16:
            return std::make_shared<FieldData<int16_t>>(
                type,
                nullable,
                element_count,
                GetTypedDefaultValue<int16_t>(
                    default_value,
                    [](const auto& value) { return value.int_data(); }));
        case DataType::INT32:
            return std::make_shared<FieldData<int32_t>>(
                type,
                nullable,
                element_count,
                GetTypedDefaultValue<int32_t>(
                    default_value,
                    [](const auto& value) { return value.int_data(); }));
        case DataType::INT64:
            return std::make_shared<FieldData<int64_t>>(
                type,
                nullable,
                element_count,
                GetTypedDefaultValue<int64_t>(
                    default_value,
                    [](const auto& value) { return value.long_data(); }));
        case DataType::FLOAT:
            return std::make_shared<FieldData<float>>(
                type,
                nullable,
                element_count,
                GetTypedDefaultValue<float>(
                    default_value,
                    [](const auto& value) { return value.float_data(); }));
        case DataType::DOUBLE:
            return std::make_shared<FieldData<double>>(
                type,
                nullable,
                element_count,
                GetTypedDefaultValue<double>(
                    default_value,
                    [](const auto& value) { return value.double_data(); }));
        case DataType::TIMESTAMPTZ:
            return std::make_shared<FieldData<int64_t>>(
                type,
                nullable,
                element_count,
                GetTypedDefaultValue<int64_t>(
                    default_value, [](const auto& value) {
                        return value.timestamptz_data();
                    }));
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            return std::make_shared<FieldData<std::string>>(
                type,
                nullable,
                element_count,
                GetTypedDefaultValue<std::string>(
                    default_value,
                    [](const auto& value) { return value.string_data(); }));
        case DataType::JSON:
            return std::make_shared<FieldData<Json>>(
                type, nullable, element_count, default_value);
        case DataType::GEOMETRY:
            return std::make_shared<FieldData<Geometry>>(
                type,
                nullable,
                element_count,
                GetTypedDefaultValue<std::string>(default_value,
                                                  GetGeometryDefaultWkb));
        case DataType::ARRAY:
            AssertInfo(!default_value.has_value(),
                       "ARRAY default values are not supported");
            if (array_type.has_value()) {
                return std::make_shared<FieldData<ArrayValue>>(
                    std::move(*array_type),
                    nullable,
                    element_count,
                    default_value);
            }
            return std::make_shared<FieldData<Array>>(
                type, nullable, element_count, std::optional<Array>{});
        default:
            ThrowInfo(DataTypeInvalid,
                      "CreateFieldDataFromDefaultValue not support data type " +
                          GetDataTypeName(type));
    }
}

int64_t
GetByteSizeOfFieldDatas(const std::vector<FieldDataPtr>& field_datas) {
    int64_t result = 0;
    for (auto& data : field_datas) {
        result += data->Size();
    }

    return result;
}

std::vector<FieldDataPtr>
CollectFieldDataChannel(FieldDataChannelPtr& channel) {
    std::vector<FieldDataPtr> result;
    FieldDataPtr field_data;
    while (channel->pop(field_data)) {
        result.push_back(field_data);
    }
    return result;
}

FieldDataPtr
MergeFieldData(std::vector<FieldDataPtr>& data_array) {
    if (data_array.size() == 0) {
        return nullptr;
    }

    if (data_array.size() == 1) {
        return data_array[0];
    }

    size_t total_length = 0;
    for (const auto& data : data_array) {
        total_length += data->Length();
    }

    auto element_type = DataType::NONE;
    std::optional<proto::schema::TypeSchema> array_type;
    auto vector_array_data =
        dynamic_cast<FieldData<VectorArray>*>(data_array[0].get());
    if (vector_array_data) {
        element_type = vector_array_data->get_element_type();
    }
    auto nested_array_data =
        dynamic_cast<FieldData<ArrayValue>*>(data_array[0].get());
    if (nested_array_data != nullptr) {
        array_type = nested_array_data->get_array_type_schema();
    }

    auto merged_data = storage::CreateFieldData(data_array[0]->get_data_type(),
                                                element_type,
                                                data_array[0]->IsNullable(),
                                                1,
                                                0,
                                                std::move(array_type));
    merged_data->Reserve(total_length);
    for (const auto& data : data_array) {
        if (merged_data->IsNullable()) {
            merged_data->FillFieldData(
                data->Data(), data->ValidData(), data->Length(), 0);
        } else {
            merged_data->FillFieldData(data->Data(), data->Length());
        }
    }
    return merged_data;
}

std::vector<FieldDataPtr>
FetchFieldData(ChunkManager* cm, const std::vector<std::string>& remote_files) {
    std::vector<FieldDataPtr> field_datas;
    std::vector<std::string> batch_files;
    auto FetchRawData = [&]() {
        auto fds = GetObjectData(cm, batch_files);
        ProcessFuturesInOrder(fds, [&](std::unique_ptr<DataCodec> codec) {
            field_datas.emplace_back(codec->GetFieldData());
        });
    };

    auto parallel_degree =
        uint64_t(DEFAULT_FIELD_MAX_MEMORY_LIMIT / FILE_SLICE_SIZE);

    for (auto& file : remote_files) {
        if (batch_files.size() >= parallel_degree) {
            FetchRawData();
            batch_files.clear();
        }
        batch_files.emplace_back(file);
    }
    if (batch_files.size() > 0) {
        FetchRawData();
    }
    return field_datas;
}

namespace {

int64_t
ParseBinlogSequence(const std::string& path) {
    const auto slash = path.find_last_of('/');
    const auto name = std::string_view(path).substr(
        slash == std::string::npos ? 0 : slash + 1);
    int64_t sequence = 0;
    const auto [end, error] =
        std::from_chars(name.data(), name.data() + name.size(), sequence);
    if (name.empty() || error != std::errc{} ||
        end != name.data() + name.size()) {
        ThrowInfo(DataFormatBroken,
                  "insert binlog path has a non-numeric filename: {}",
                  path);
    }
    return sequence;
}

}  // namespace

void
SortBinlogPaths(std::vector<std::string>& paths) {
    if (paths.size() == 1) {
        ParseBinlogSequence(paths.front());
        return;
    }
    std::vector<std::pair<int64_t, std::string>> sequenced;
    sequenced.reserve(paths.size());
    for (auto& path : paths) {
        sequenced.emplace_back(ParseBinlogSequence(path), std::move(path));
    }
    std::sort(sequenced.begin(),
              sequenced.end(),
              [](const auto& left, const auto& right) {
                  return left.first < right.first;
              });
    for (size_t i = 0; i < sequenced.size(); ++i) {
        paths[i] = std::move(sequenced[i].second);
    }
}

// Shared implementation of the storage-v2 read path. A positive `max_rows`
// keeps #50088's partial download: only the row groups covering
// [offset, offset + max_rows) are read, and the visit ends once that many rows
// have been handed to the visitor. `max_rows == 0` visits every row group.
VisitOutcome
detail::VisitFieldDataFromStorageV2Paged(
    const std::vector<std::vector<std::string>>& remote_files,
    int64_t field_id,
    DataType data_type,
    DataType element_type,
    int64_t dim,
    milvus_storage::ArrowFileSystemPtr fs,
    const FieldDataVisitor& visitor,
    size_t max_rows,
    size_t offset,
    size_t window_bytes,
    const std::optional<proto::schema::TypeSchema>& array_type) {
    if (!(remote_files.size() > 0)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "[StorageV2] remote files size is 0");
    }
    AssertInfo(static_cast<bool>(visitor),
               "[StorageV2] field-data visitor is empty");
    AssertInfo(window_bytes > 0,
               "[StorageV2] read window byte limit must be positive");
    const auto slice_size = FILE_SLICE_SIZE.load();
    AssertInfo(slice_size > 0, "[StorageV2] file slice size must be positive");
    const auto parallel_degree =
        std::max<uint64_t>(1, DEFAULT_FIELD_MAX_MEMORY_LIMIT / slice_size);

    // remote files might not followed the sequence of column group id,
    // so we need to put into map<column_group_id, remote_chunk_files>
    std::unordered_map<int64_t, std::vector<std::string>> column_group_files;
    for (auto& remote_chunk_files : remote_files) {
        if (!(remote_chunk_files.size() > 0)) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "[StorageV2] remote files size is 0");
        }
        auto files = remote_chunk_files;
        // This is the common boundary for BuildSession primary/optional
        // fields and the memory/disk cache readers used by stats builds.
        // Normalize once per group before metadata lookup or row delivery.
        SortBinlogPaths(files);
        const auto group_id = ExtractGroupIdFromPath(files.front());
        column_group_files[group_id] = std::move(files);
    }

    std::vector<std::string> remote_chunk_files;
    int64_t column_group_id = -1;
    size_t col_offset = -1;
    if (column_group_files.find(field_id) == column_group_files.end()) {
        for (auto& [group_id, files] : column_group_files) {
            if (group_id >= START_USER_FIELDID) {
                continue;
            }
            milvus_storage::FieldIDList field_id_list = storage::GetFieldIDList(
                FieldId(group_id), files[0], nullptr, fs);
            for (size_t i = 0; i < field_id_list.size(); ++i) {
                if (field_id_list.Get(i) == field_id) {
                    remote_chunk_files = files;
                    column_group_id = group_id;
                    col_offset = i;
                    break;
                }
            }
            if (column_group_id != -1) {
                break;
            }
        }
    } else {
        remote_chunk_files = column_group_files[field_id];
        column_group_id = field_id;
    }

    if (column_group_id == -1) {
        LOG_INFO(
            "[StorageV2] field {} not found in any column group, return "
            "empty result set",
            field_id);
        return VisitOutcome::FieldMissing;
    }
    if (!(remote_chunk_files.size() > 0)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "[StorageV2] remote files size is 0");
    }

    // find column offset
    if (col_offset == -1) {
        milvus_storage::FieldIDList field_id_list = storage::GetFieldIDList(
            FieldId(column_group_id), remote_chunk_files[0], nullptr, fs);

        for (size_t i = 0; i < field_id_list.size(); ++i) {
            if (field_id_list.Get(i) == field_id) {
                col_offset = i;
                break;
            }
        }
    }
    // field not found, must be newly added field, return empty resultset
    if (col_offset == -1) {
        LOG_INFO(
            "[StorageV2] field {} not found in column group {}, return empty "
            "result set",
            field_id,
            column_group_id);
        return VisitOutcome::FieldMissing;
    }

    AssertInfo(fs != nullptr,
               "[StorageV2] storage v2 arrow file system is not initialized");

    auto& pool = ThreadPools::GetExecutor(milvus::ThreadPoolPriority::MIDDLE);
    size_t total_num_rows = 0;

    for (const auto& column_group_file : remote_chunk_files) {
        // get all row groups for each file
        auto prepared_result = milvus_storage::PreparedParquetFile::Open(
            fs, column_group_file, GetReaderProperties());
        if (!prepared_result.ok()) {
            ThrowInfo(ArrowStatusToErrorCode(prepared_result.status()),
                      "[StorageV2] Failed to prepare file {}: {}",
                      column_group_file,
                      prepared_result.status().ToString());
        }
        auto prepared = std::move(prepared_result).ValueOrDie();
        auto result =
            prepared->MakeReader(nullptr,
                                 milvus_storage::DEFAULT_READ_BUFFER_SIZE,
                                 GetArrowReaderProperties());
        if (!result.ok()) {
            ThrowInfo(ArrowStatusToErrorCode(result.status()),
                      "[StorageV2] Failed to create file row group reader: " +
                          result.status().ToString());
        }
        auto reader = result.ValueOrDie();
        auto row_group_meta_data_vector =
            reader->file_metadata()->GetRowGroupMetadataVector();
        auto row_group_num = row_group_meta_data_vector.size();
        LOG_DEBUG("[StorageV2] row_group_num: {}", row_group_num);

        // Row groups this call has to read. Without a row budget that is
        // every group; with one it is the window covering
        // [offset, offset + max_rows) (#50088).
        std::vector<int64_t> selected_row_groups(row_group_num);
        if (max_rows == 0) {
            std::iota(
                selected_row_groups.begin(), selected_row_groups.end(), 0);
        } else {
            selected_row_groups.clear();
            // Find the starting row group by walking through cumulative row
            // counts. Row groups can have different sizes, so we cannot assume
            // uniform size based on the first row group.
            size_t cumulative_rows = 0;
            size_t start_row_group = 0;
            for (size_t i = 0; i < row_group_num; i++) {
                size_t rg_rows = row_group_meta_data_vector.Get(i).row_num();
                if (cumulative_rows + rg_rows > offset) {
                    start_row_group = i;
                    break;
                }
                cumulative_rows += rg_rows;
                start_row_group = i + 1;
            }
            if (start_row_group >= row_group_num) {
                LOG_DEBUG(
                    "[StorageV2] start_row_group {} is beyond group num {}",
                    start_row_group,
                    row_group_num);
                return VisitOutcome::Exhausted;
            }
            LOG_DEBUG("[StorageV2] starting in row group: {}", start_row_group);
            size_t total_rows = 0;
            for (size_t i = start_row_group; i < row_group_num; i++) {
                size_t num_rows = row_group_meta_data_vector.Get(i).row_num();
                total_rows += num_rows;
                selected_row_groups.push_back(static_cast<int64_t>(i));
                if (total_rows >= max_rows) {
                    LOG_DEBUG("[StorageV2] ending in row group: {}", i);
                    break;
                }
            }
        }

        // Preserve nullability while the bounded parallel loader reads the
        // selected row groups. LoadWithStrategy publishes blocks in row-group
        // order, regardless of the order in which its worker tasks finish.
        auto field_schema = reader->schema()->field(col_offset)->Copy();
        if (!array_type.has_value() && data_type == DataType::ARRAY &&
            field_schema->type()->id() == arrow::Type::LIST) {
            const auto outer =
                std::static_pointer_cast<arrow::ListType>(field_schema->type());
            bool nullable_element = outer->value_field()->nullable();
            if (outer->value_type()->id() == arrow::Type::LIST) {
                const auto inner = std::static_pointer_cast<arrow::ListType>(
                    outer->value_type());
                nullable_element |= inner->value_field()->nullable();
            }
            if (nullable_element) {
                ThrowInfo(ErrorCode::NotImplemented,
                          "scalar index build on element-nullable array "
                          "field {} is not supported yet",
                          field_id);
            }
        }
        auto status = reader->Close();
        if (!status.ok()) {
            ThrowInfo(ArrowStatusToErrorCode(status),
                      "[StorageV2] failed to close file reader when get arrow "
                      "schema from file: " +
                          column_group_file +
                          " with error: " + status.ToString());
        }

        for (size_t begin = 0; begin < selected_row_groups.size();) {
            size_t end = begin;
            size_t used_bytes = 0;
            while (end < selected_row_groups.size()) {
                const auto group_bytes =
                    row_group_meta_data_vector.Get(selected_row_groups[end])
                        .memory_size();
                if (end > begin && (group_bytes == 0 ||
                                    group_bytes > window_bytes - used_bytes)) {
                    break;
                }
                ++end;
                // A row group is indivisible. Unknown (zero) sizes are also
                // isolated, so they cannot make an entire file appear free.
                if (group_bytes == 0 || group_bytes >= window_bytes) {
                    break;
                }
                used_bytes += group_bytes;
            }
            std::vector<int64_t> row_groups(selected_row_groups.begin() + begin,
                                            selected_row_groups.begin() + end);
            auto channel =
                std::make_shared<ArrowReaderChannel>(parallel_degree);
            auto load_future =
                folly::via(
                    &pool,
                    [channel,
                     column_group_file,
                     fs,
                     prepared,
                     parallel_degree,
                     row_groups = std::move(row_groups)]() mutable {
                        auto strategy = std::make_unique<
                            segcore::ParallelDegreeSplitStrategy>(
                            parallel_degree);
                        std::vector<std::vector<int64_t>> row_group_lists;
                        row_group_lists.emplace_back(std::move(row_groups));
                        LoadWithStrategy(
                            std::vector<std::string>{column_group_file},
                            channel,
                            DEFAULT_FIELD_MAX_MEMORY_LIMIT,
                            std::move(strategy),
                            row_group_lists,
                            fs,
                            nullptr,
                            milvus::proto::common::LoadPriority::HIGH,
                            {prepared});
                    })
                    .semi();

            bool channel_exhausted = false;
            auto drain = [&] {
                // The producer can be blocked pushing into the bounded channel,
                // including its close marker. Consume it before joining (#46958).
                if (!channel_exhausted) {
                    std::shared_ptr<milvus::ArrowDataWrapper> pending;
                    while (channel->pop(pending)) {
                    }
                    channel_exhausted = true;
                }
                DrainFuture(load_future);
            };
            try {
                std::shared_ptr<milvus::ArrowDataWrapper> r;
                while (channel->pop(r)) {
                    size_t num_rows = 0;
                    std::vector<std::shared_ptr<arrow::ChunkedArray>>
                        chunked_arrays;
                    chunked_arrays.reserve(r->arrow_tables.size());
                    for (const auto& table_info : r->arrow_tables) {
                        num_rows += table_info.table->num_rows();
                        chunked_arrays.push_back(
                            table_info.table->column(col_offset));
                    }
                    auto field_data =
                        storage::CreateFieldData(data_type,
                                                 element_type,
                                                 field_schema->nullable(),
                                                 dim,
                                                 num_rows,
                                                 array_type);
                    for (const auto& chunked_array : chunked_arrays) {
                        field_data->FillFieldData(chunked_array);
                    }
                    if (visitor(std::move(field_data)) == VisitControl::Stop) {
                        drain();
                        return VisitOutcome::Stopped;
                    }
                    total_num_rows += num_rows;
                    if (max_rows > 0 && total_num_rows >= max_rows) {
                        LOG_DEBUG(
                            "[StorageV2] max_rows: {} reached, total rows: {}",
                            max_rows,
                            total_num_rows);
                        drain();
                        return VisitOutcome::Exhausted;
                    }
                }
                channel_exhausted = true;
                std::move(load_future).get();
            } catch (...) {
                drain();
                throw;
            }
            // No prefetch: the current producer and every reader it owns
            // have finished before the next window can be submitted.
            begin = end;
        }
    }
    return VisitOutcome::Exhausted;
}

VisitOutcome
VisitFieldDataFromStorageV2(
    const std::vector<std::vector<std::string>>& remote_files,
    int64_t field_id,
    DataType data_type,
    DataType element_type,
    int64_t dim,
    milvus_storage::ArrowFileSystemPtr fs,
    const FieldDataVisitor& visitor,
    const std::optional<proto::schema::TypeSchema>& array_type) {
    return detail::VisitFieldDataFromStorageV2Paged(
        remote_files,
        field_id,
        data_type,
        element_type,
        dim,
        std::move(fs),
        visitor,
        /*max_rows=*/0,
        /*offset=*/0,
        DEFAULT_FIELD_MAX_MEMORY_LIMIT,
        array_type);
}

std::vector<FieldDataPtr>
GetFieldDatasFromStorageV2(std::vector<std::vector<std::string>>& remote_files,
                           int64_t field_id,
                           DataType data_type,
                           DataType element_type,
                           int64_t dim,
                           milvus_storage::ArrowFileSystemPtr fs,
                           size_t max_rows /*=0*/,
                           size_t offset /*=0*/) {
    std::vector<FieldDataPtr> field_data_list;
    const auto outcome = detail::VisitFieldDataFromStorageV2Paged(
        remote_files,
        field_id,
        data_type,
        element_type,
        dim,
        std::move(fs),
        [&](FieldDataPtr field_data) {
            field_data_list.push_back(std::move(field_data));
            return VisitControl::Continue;
        },
        max_rows,
        offset);
    switch (outcome) {
        case VisitOutcome::Exhausted:
        case VisitOutcome::FieldMissing:
            break;
        case VisitOutcome::Stopped:
            ThrowInfo(UnexpectedError,
                      "always-continue storage-v2 visitor stopped early");
    }
    return field_data_list;
}

std::optional<size_t>
ReadFieldDataFromManifestInto(const std::string& manifest_path,
                              const FileManagerContext& context,
                              size_t expected_rows,
                              const std::function<uint8_t*()>& allocate) {
    const auto& schema = context.fieldDataMeta.field_schema;
    const auto type = static_cast<DataType>(schema.data_type());
    const auto mapping =
        context.storage_column_mappings.find(context.fieldDataMeta.field_id);
    if (schema.nullable() || !IsVectorDataType(type) ||
        type == DataType::VECTOR_ARRAY || IsSparseFloatVectorDataType(type) ||
        !schema.external_field().empty() ||
        (mapping != context.storage_column_mappings.end() &&
         mapping->second.is_external_column)) {
        return std::nullopt;
    }
    const auto& properties = context.loon_ffi_properties;
    AssertInfo(properties != nullptr, "manifest reader properties are missing");
    auto column = mapping != context.storage_column_mappings.end()
                      ? mapping->second.storage_column_name
                      : std::string{};
    if (column.empty()) {
        column = std::to_string(context.fieldDataMeta.field_id);
    }
    auto column_groups = std::make_shared<milvus_storage::api::ColumnGroups>(
        GetLoonManifest(manifest_path, properties)->columnGroups());
    if (ReadMilvusTableFieldIdMapping(*column_groups) != nullptr) {
        return std::nullopt;
    }
    for (size_t i = 0; i < column_groups->size(); ++i) {
        const auto& group = column_groups->at(i);
        if (std::find(group->columns.begin(), group->columns.end(), column) ==
            group->columns.end()) {
            continue;
        }
        if (group->format != LOON_FORMAT_PARQUET) {
            return std::nullopt;
        }
        uint64_t source_rows = 0;
        for (const auto& file : group->files) {
            source_rows += file.end_index - file.start_index;
        }
        if (source_rows != expected_rows) {
            return std::nullopt;
        }
        auto read = [&]() -> arrow::Result<size_t> {
            auto columns = std::make_shared<std::vector<std::string>>(
                std::vector<std::string>{column});
            auto reader_properties = MakeInternalProperties(properties);
            (*reader_properties)[PROPERTY_READER_ASYNC_TASK_SPLIT_STRATEGY] =
                std::string("bytes");
            auto reader = milvus_storage::api::Reader::create(
                column_groups, nullptr, columns, reader_properties);
            if (PluginLoader::GetInstance().getCipherPlugin()) {
                reader->set_keyretriever([](const std::string& key_metadata) {
                    return KeyRetriever().GetKey(key_metadata);
                });
            }
            const auto parallelism =
                milvus_storage::ThreadPoolHolder::GetParallelism();
            auto pool =
                milvus_storage::ThreadPoolHolder::GetThreadPool(parallelism);
            ARROW_ASSIGN_OR_RAISE(auto chunks,
                                  reader->get_chunk_reader_async(i, columns)
                                      .via(pool.get())
                                      .get());
            const auto row_bytes =
                vector_bytes_per_element(type, context.indexMeta.dim);
            const size_t total_chunks = chunks->total_number_of_chunks();
            auto* destination = allocate();

            // Stream in bounded chunk rounds so decoded Arrow batches for only
            // one window coexist with the target tensor (~1x peak RSS).
            constexpr size_t kReadRounds = 4;
            const size_t window_chunks = std::max<size_t>(
                1, (total_chunks + kReadRounds - 1) / kReadRounds);
            size_t rows = 0;
            for (size_t chunk_begin = 0; chunk_begin < total_chunks;
                 chunk_begin += window_chunks) {
                const size_t chunk_end =
                    std::min(total_chunks, chunk_begin + window_chunks);
                std::vector<int64_t> win_indices(chunk_end - chunk_begin);
                std::iota(win_indices.begin(),
                          win_indices.end(),
                          static_cast<int64_t>(chunk_begin));
                ARROW_ASSIGN_OR_RAISE(
                    auto batches,
                    chunks->get_chunks_async(win_indices, parallelism)
                        .via(pool.get())
                        .get());

                std::vector<size_t> offsets;
                offsets.reserve(batches.size());
                for (auto& batch : batches) {
                    if (batch->num_columns() != 1) {
                        return arrow::Status::Invalid(
                            "Vector input requires a single projected column");
                    }
                    if (rows > expected_rows ||
                        batch->num_rows() > expected_rows - rows) {
                        return arrow::Status::Invalid(
                            "Vector input does not match its destination");
                    }
                    offsets.push_back(rows * row_bytes);
                    rows += batch->num_rows();
                }

                std::vector<folly::Future<arrow::Status>> copies;
                const auto copy_tasks = std::min(batches.size(), parallelism);
                copies.reserve(copy_tasks);
                auto wait_for_copies = folly::makeGuard([&] {
                    for (auto& copy : copies) {
                        if (copy.valid()) {
                            copy.wait();
                        }
                    }
                });
                for (size_t task = 0; task < copy_tasks; ++task) {
                    const auto first = task * batches.size() / copy_tasks;
                    const auto last = (task + 1) * batches.size() / copy_tasks;
                    copies.push_back(folly::via(
                        pool.get(), [&, first, last]() -> arrow::Status {
                            for (size_t index = first; index < last; ++index) {
                                const auto& batch = batches[index];
                                if (batch->num_rows() == 0) {
                                    batches[index].reset();
                                    continue;
                                }
                                auto values = batch->column(0);
                                if (values->type_id() !=
                                        arrow::Type::FIXED_SIZE_BINARY ||
                                    values->null_count() != 0) {
                                    return arrow::Status::Invalid(
                                        "Vector input requires non-null "
                                        "fixed-size binary values");
                                }
                                auto binary = std::static_pointer_cast<
                                    arrow::FixedSizeBinaryArray>(values);
                                if (binary->byte_width() != row_bytes) {
                                    return arrow::Status::Invalid(
                                        "Vector input does not match its "
                                        "destination");
                                }
                                std::memcpy(destination + offsets[index],
                                            binary->raw_values(),
                                            batch->num_rows() * row_bytes);
                                batches[index].reset();
                            }
                            return arrow::Status::OK();
                        }));
                }
                for (auto& copy : copies) {
                    ARROW_RETURN_NOT_OK(std::move(copy).get());
                }
            }
            if (rows != expected_rows) {
                return arrow::Status::Invalid(
                    "Vector input returned an unexpected row count");
            }
            return rows;
        }();
        if (!read.ok()) {
            ThrowInfo(ArrowStatusToErrorCode(read.status()),
                      "failed to read manifest input: {}",
                      read.status().ToString());
        }
        return read.ValueOrDie();
    }
    return std::nullopt;
}

struct ResolvedManifestColumn {
    std::string column_name;
    bool is_external = false;
    bool is_ordinary_external_struct_child = false;
};

static ResolvedManifestColumn
ResolveNonMilvusTableManifestColumn(
    const proto::schema::FieldSchema& field_schema,
    int64_t field_id,
    const std::optional<StorageColumnMapping>& storage_column_mapping) {
    ResolvedManifestColumn resolved;
    const auto& ext_field = field_schema.external_field();
    const auto physical = ResolvePhysicalColumnMapping(false, field_schema);
    if (storage_column_mapping.has_value() &&
        !storage_column_mapping->storage_column_name.empty()) {
        resolved.column_name = storage_column_mapping->storage_column_name;
        resolved.is_external = storage_column_mapping->is_external_column;
    } else if (!ext_field.empty()) {
        resolved.column_name = physical.storage_column_name;
        resolved.is_external = true;
    } else {
        resolved.column_name = std::to_string(field_id);
        if (storage_column_mapping.has_value()) {
            resolved.is_external = storage_column_mapping->is_external_column;
        }
    }
    resolved.is_ordinary_external_struct_child =
        !ext_field.empty() &&
        resolved.column_name == physical.storage_column_name &&
        resolved.column_name != ext_field;
    return resolved;
}

// Shared implementation of the manifest read paths. `max_rows == 0` streams
// the whole column through the record batch reader; a positive `max_rows`
// takes the chunk-reader page starting at `offset` (#50088). The public
// entry points below fix the paging arguments for their own contract.
static VisitOutcome
VisitFieldDataFromManifestPaged(
    const std::string& manifest_path,
    const std::shared_ptr<const milvus_storage::api::Properties>&
        loon_ffi_properties,
    const FieldDataMeta& field_meta,
    std::optional<DataType> data_type,
    int64_t dim,
    std::optional<DataType> element_type,
    std::optional<StorageColumnMapping> storage_column_mapping,
    const FieldDataVisitor& visitor,
    int64_t max_inflight_bytes,
    size_t max_rows,
    size_t offset,
    const std::optional<proto::schema::TypeSchema>& array_type) {
    AssertInfo(max_inflight_bytes > 0,
               "max_inflight_bytes must be positive, got {}",
               max_inflight_bytes);
    AssertInfo(static_cast<bool>(visitor),
               "manifest field-data visitor is empty");
    auto loon_manifest = GetLoonManifest(manifest_path, loon_ffi_properties);
    auto column_groups = std::make_shared<milvus_storage::api::ColumnGroups>(
        loon_manifest->columnGroups());
    const auto field_id_mapping = ReadMilvusTableFieldIdMapping(*column_groups);

    // Determine the column name to use. New index-build callers pass the
    // storage column mapping through FileManagerContext. The fallback keeps
    // direct test callers and older internal paths on the existing behavior.
    size_t column_group_index;
    const auto& ext_field = field_meta.field_schema.external_field();
    const auto resolved = ResolveNonMilvusTableManifestColumn(
        field_meta.field_schema, field_meta.field_id, storage_column_mapping);
    std::string column_name = resolved.column_name;
    bool is_external = resolved.is_external;

    const auto missing_field = [&]() {
        // External mappings become readable only after explicit refresh.
        // FieldMissing allows index builders to synthesize NULL/default rows;
        // report a retriable error instead so they retry the refreshed manifest.
        if (is_external) {
            ThrowInfo(FieldNotLoaded,
                      "mapped external field {} ({}) is not available in the "
                      "current segment manifest; run RefreshExternalCollection "
                      "before accessing this field",
                      field_meta.field_id,
                      ext_field);
        }
        return VisitOutcome::FieldMissing;
    };

    if (field_id_mapping != nullptr) {
        is_external = true;
        const auto mapped =
            field_id_mapping->physical_columns.find(field_meta.field_id);
        if (mapped == field_id_mapping->physical_columns.end()) {
            return missing_field();
        }
        column_name = mapped->second;
    }

    // TODO remove manual check after loon support read null for non-exists field
    auto column_exists = [&](const std::string& name) {
        for (size_t i = 0; i < column_groups->size(); i++) {
            for (const auto& column : column_groups->at(i)->columns) {
                if (column == name) {
                    column_group_index = i;
                    return true;
                }
            }
        }
        return false;
    };
    bool field_exists = column_exists(column_name);
    if (!field_exists) {
        return missing_field();
    }

    std::vector<std::string> needed_columns = {column_name};

    bool nullable = field_meta.field_schema.nullable();
    std::shared_ptr<const FieldMeta> normalize_field_meta;
    if (is_external) {
        auto schema = field_meta.field_schema;
        if (schema.fieldid() == 0) {
            schema.set_fieldid(field_meta.field_id);
        }
        normalize_field_meta =
            std::make_shared<const FieldMeta>(FieldMeta::ParseFrom(schema));
        if (!field_id_mapping && resolved.is_ordinary_external_struct_child &&
            !IsOrdinaryExternalStructChildBound(
                *normalize_field_meta,
                true,
                ReadExternalStructBindings(*loon_manifest).get())) {
            return missing_field();
        }
    }

    // External tables: schemaless reader - let the reader derive types from
    // file metadata, then normalize Arrow types to Milvus internal format.
    // Internal tables: explicit schema reader - the reader returns data in
    // the exact Milvus-native Arrow types, no normalization needed.
    std::shared_ptr<arrow::Schema> reader_schema = nullptr;
    if (!is_external) {
        std::shared_ptr<arrow::Schema> arrow_schema;
        if ((data_type.value() == DataType::ARRAY ||
             data_type.value() == DataType::VECTOR_ARRAY) &&
            (field_meta.field_schema.element_nullable() ||
             field_meta.field_schema.has_type_schema())) {
            auto schema = field_meta.field_schema;
            if (schema.fieldid() == 0) {
                schema.set_fieldid(field_meta.field_id);
            }
            arrow_schema = CreateArrowSchema(FieldMeta::ParseFrom(schema));
        } else if (IsVectorDataType(data_type.value())) {
            if (data_type.value() == DataType::VECTOR_ARRAY) {
                arrow_schema = CreateArrowSchema(data_type.value(),
                                                 static_cast<int>(dim),
                                                 element_type.value(),
                                                 nullable);
            } else if (IsSparseFloatVectorDataType(data_type.value())) {
                arrow_schema = CreateArrowSchema(data_type.value(), nullable);
            } else {
                arrow_schema = CreateArrowSchema(
                    data_type.value(), static_cast<int>(dim), nullable);
            }
        } else if (data_type.value() == DataType::ARRAY) {
            arrow_schema = CreateArrowSchema(data_type.value(), nullable);
        } else {
            arrow_schema = CreateArrowSchema(data_type.value(), nullable);
        }
        reader_schema = std::make_shared<arrow::Schema>(
            arrow::Schema({arrow_schema->field(0)->WithName(column_name)}));
    }

    auto needed_cols_ptr =
        std::make_shared<std::vector<std::string>>(needed_columns);
    auto scan_properties = MakeInternalProperties(loon_ffi_properties);
    auto reader =
        milvus_storage::api::Reader::create(column_groups,
                                            reader_schema,
                                            needed_cols_ptr,
                                            std::move(scan_properties));

    if (!(reader != nullptr)) {
        ThrowInfo(ErrorCode::FileReadFailed, "Failed to create reader");
    }
    if (PluginLoader::GetInstance().getCipherPlugin()) {
        reader->set_keyretriever([](const std::string& key_metadata) {
            return KeyRetriever().GetKey(key_metadata);
        });
    }
    std::shared_ptr<arrow::RecordBatch> batch;

    // Decode batches on a background thread pool while this thread keeps
    // draining the record batch reader. ReadNext must stay single-threaded
    // (the reader is not thread-safe), but everything after it — external
    // normalization plus FieldData materialization — is pure per-batch work
    // and is the dominant cost. Offloading it keeps the reader thread free
    // to trigger the next prefetch round, so network fetch and decode
    // overlap instead of strictly alternating. Results are delivered to
    // `consumer` on this thread in batch order; the bounded in-flight
    // window provides backpressure so decoded-but-undelivered batches
    // cannot pile up without limit.
    //
    // The window is bounded by bytes, not by batch count: a count-based cap
    // scales with the pool size and the per-batch size, so on a large pool
    // with 64MB batches it would admit gigabytes of decoded data per build
    // (and several builds may run concurrently). The byte budget below bounds
    // the window regardless of batch size and thread count; at least two
    // batches are always admitted so decode can still overlap with fetch when
    // a single batch exceeds the budget.
    //
    // What is charged is each batch's *input* arrow bytes
    // (EstimateRecordBatchBytes on the source slice), not the decoded
    // FieldData that actually accumulates in `pending`. For internal native
    // types the two are close, but on the external path
    // NormalizeExternalArrowByType can inflate the decoded footprint by a
    // type-dependent factor, so peak retained bytes can exceed
    // max_inflight_bytes by roughly that factor. Charging post-decode would
    // need the decode to finish before admission, which is exactly the
    // serialization this pipeline exists to avoid; the accounting is
    // symmetric (deliver_front discharges what emplace_back charged), so this
    // is a looser bound, not a leak.
    //
    // The budget is a parameter because what it buys depends on the caller.
    // For a streaming consumer (DiskFileManagerImpl spilling to local disk)
    // the window *replaces* full-column retention, so a large one is a net
    // reduction. For an accumulating caller — GetFieldDatasFromManifest, and
    // through it every storage-v3 index build that goes via
    // MemFileManagerImpl — the whole column is retained regardless, so the
    // window only adds the source arrow batches that in-flight futures keep
    // alive: pure extra peak RSS, on top of a column the Go-side build memory
    // estimate already sized without it. Those callers pass
    // kAccumulatingInflightBytes.
    //
    // The decode tasks go to the LOW pool, not MIDDLE. Every production
    // caller of this function is an index build (DiskFileManagerImpl /
    // MemFileManagerImpl), i.e. background batch work. Keep decode off the
    // MIDDLE pool used by batch field and index loading. LOW's default
    // CPU_NUM-sized capacity is sufficient for this CPU-bound decode.
    // Invariant this relies on: the calling thread blocks on decode futures,
    // so this function must not be called from a LOW-pool thread. Index
    // build tasks enter segcore from Go, so no caller does today.
    auto& pool = ThreadPools::GetExecutor(ThreadPoolPriority::LOW);
    const size_t max_inflight_batches =
        std::max<size_t>(2, pool.numThreads() * 2);
    std::deque<std::pair<folly::SemiFuture<FieldDataPtr>, int64_t>> pending;
    int64_t pending_bytes = 0;

    // No decode task may outlive this scope, on any exit path: ReadNext
    // failing, a decode task rethrowing out of future::get(), or `consumer`
    // throwing (for index build it writes to local disk). Only the first of
    // those used to drain, which is safe today solely because the decode
    // lambda below captures everything by value; a scope guard makes the
    // guarantee structural instead of something every future edit has to
    // re-derive. A future already consumed by a throwing get() is invalid
    // and is skipped.
    struct PendingDrainGuard {
        std::deque<std::pair<folly::SemiFuture<FieldDataPtr>, int64_t>>&
            pending;

        ~PendingDrainGuard() {
            for (auto& entry : pending) {
                if (entry.first.valid()) {
                    entry.first.wait();
                }
            }
        }
    } pending_drain_guard{pending};

    // Phase accounting for the streaming loop, reported once at the end.
    // fetch = ReadNext (network/prefetch wait), decode_wait = blocking on
    // the decode future, consume = the consumer callback (for index build:
    // the local disk write). The three phases run on this thread and are
    // mutually exclusive, so comparing their totals against the wall time
    // shows where the pipeline actually spends its time — in particular
    // whether a blocking consumer is starving ReadNext (fetch_max grows)
    // or the writes themselves are slow (consume dominates).
    int64_t fetch_ns = 0, fetch_max_ns = 0;
    int64_t decode_wait_ns = 0;
    int64_t consume_ns = 0, consume_max_ns = 0;
    int64_t total_batch_bytes = 0;
    size_t batch_count = 0;
    auto wall_start = std::chrono::steady_clock::now();
    auto now_ns = []() {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::steady_clock::now().time_since_epoch())
            .count();
    };

    auto deliver_front = [&]() {
        auto t0 = now_ns();
        auto field_data = std::move(pending.front().first).get();
        auto t1 = now_ns();
        pending_bytes -= pending.front().second;
        pending.pop_front();
        const auto control = visitor(std::move(field_data));
        auto t2 = now_ns();
        decode_wait_ns += t1 - t0;
        consume_ns += t2 - t1;
        consume_max_ns = std::max(consume_max_ns, t2 - t1);
        return control;
    };

    auto drain_after_stop = [&]() {
        std::exception_ptr first_failure;
        while (!pending.empty()) {
            try {
                std::move(pending.front().first).get();
            } catch (...) {
                if (!first_failure) {
                    first_failure = std::current_exception();
                }
            }
            pending_bytes -= pending.front().second;
            pending.pop_front();
        }
        if (first_failure) {
            std::rethrow_exception(first_failure);
        }
    };

    auto data_type_v = data_type.value();
    auto element_type_v = element_type.value();
    bool stopped = false;
    if (max_rows == 0) {  // read all with record batches
        auto reader_result = reader->get_record_batch_reader("");
        if (!reader_result.ok()) {
            auto error = milvus_storage::ToSegcoreError(reader_result.status());
            ThrowInfo(error.get_error_code(),
                      "Failed to get record batch reader: {}",
                      error.what());
        }
        auto record_batch_reader = reader_result.ValueOrDie();
        while (!stopped) {
            auto fetch_start = now_ns();
            auto status = record_batch_reader->ReadNext(&batch);
            auto fetch_elapsed = now_ns() - fetch_start;
            fetch_ns += fetch_elapsed;
            fetch_max_ns = std::max(fetch_max_ns, fetch_elapsed);
            if (!status.ok()) {
                // pending_drain_guard waits for the outstanding decode tasks
                // while this throw unwinds.
                auto error = milvus_storage::ToSegcoreError(status);
                ThrowInfo(error.get_error_code(),
                          "Failed to read record batch: {}",
                          error.what());
            }
            if (batch == nullptr) {
                break;
            }

            auto num_rows = batch->num_rows();
            if (num_rows == 0) {
                continue;
            }

            // Charge this slice's arrow input bytes against the byte budget
            // (see the note on the budget above for why input, not decoded,
            // bytes). A record batch may share a large row-group backing
            // buffer with adjacent slices, so count only the ranges this
            // slice references.
            auto batch_bytes = EstimateRecordBatchBytes(*batch);

            auto decode_future =
                folly::via(
                    &pool,
                    [batch,
                     column_name,
                     is_external,
                     data_type_v,
                     element_type_v,
                     dim,
                     nullable,
                     normalize_field_meta,
                     array_type,
                     num_rows]() -> FieldDataPtr {
                        auto raw_column = batch->GetColumnByName(column_name);
                        if (is_external) {
                            raw_column = NormalizeExternalArrowByType(
                                raw_column,
                                data_type_v,
                                dim,
                                nullable,
                                element_type_v,
                                *normalize_field_meta,
                                false,
                                column_name);
                        }
                        auto chunked_array =
                            std::make_shared<arrow::ChunkedArray>(raw_column);
                        auto field_data = CreateFieldData(data_type_v,
                                                          element_type_v,
                                                          nullable,
                                                          dim,
                                                          num_rows,
                                                          array_type);
                        field_data->FillFieldData(chunked_array);
                        return field_data;
                    })
                    .semi();
            pending.emplace_back(std::move(decode_future), batch_bytes);
            pending_bytes += batch_bytes;
            total_batch_bytes += batch_bytes;
            ++batch_count;

            // Backpressure: block on the oldest batch once the window is full
            // by bytes or by count. Always keep at least one in flight so a
            // single oversized batch cannot deadlock the loop.
            while (pending.size() > 1 &&
                   (pending_bytes > max_inflight_bytes ||
                    pending.size() >= max_inflight_batches)) {
                if (deliver_front() == VisitControl::Stop) {
                    stopped = true;
                    break;
                }
            }
            if (stopped) {
                break;
            }
            // Opportunistically deliver whatever is already done, keeping
            // consumer-side work (e.g. disk writes) interleaved with fetching.
            while (!pending.empty() && pending.front().first.isReady()) {
                if (deliver_front() == VisitControl::Stop) {
                    stopped = true;
                    break;
                }
            }
        }
    } else {  // read specific rows with chunk_reader
        auto reader_result = reader->get_chunk_reader(column_group_index);
        if (!reader_result.ok()) {
            auto error = milvus_storage::ToSegcoreError(reader_result.status());
            ThrowInfo(error.get_error_code(),
                      "Failed to get chunk reader: {}",
                      error.what());
        }
        auto chunk_reader = std::move(reader_result).ValueOrDie();
        auto chunk_rows_result = chunk_reader->get_chunk_rows();
        if (!chunk_rows_result.ok()) {
            auto error =
                milvus_storage::ToSegcoreError(chunk_rows_result.status());
            ThrowInfo(error.get_error_code(),
                      "Failed to get chunk rows: {}",
                      error.what());
        }
        auto chunk_rows = chunk_rows_result.ValueOrDie();
        int64_t segment_total_rows =
            std::accumulate(chunk_rows.begin(), chunk_rows.end(), int64_t{0});
        LOG_DEBUG(
            "[StorageV3] segment number of rows is: {} first chunk rows "
            "is {}",
            segment_total_rows,
            chunk_rows.empty() ? 0 : chunk_rows[0]);

        // Determine the row range [offset, offset + effective_rows).
        int64_t signed_offset = static_cast<int64_t>(offset);
        if (signed_offset >= segment_total_rows) {
            LOG_DEBUG("[StorageV3] offset: {} is beyond total_rows: {}",
                      offset,
                      segment_total_rows);
            return VisitOutcome::Exhausted;
        }
        int64_t effective_rows = std::min(static_cast<int64_t>(max_rows),
                                          segment_total_rows - signed_offset);

        std::vector<int64_t> row_indices;
        row_indices.reserve(effective_rows);
        for (int64_t i = signed_offset; i < signed_offset + effective_rows;
             i++) {
            row_indices.push_back(i);
        }
        AssertInfo(!row_indices.empty(),
                   "row_indices unexpectedly empty after range check");

        auto chunk_indices_result =
            chunk_reader->get_chunk_indices(row_indices);
        if (!chunk_indices_result.ok()) {
            auto error =
                milvus_storage::ToSegcoreError(chunk_indices_result.status());
            ThrowInfo(error.get_error_code(),
                      "Failed to get chunk indices at offset {}: {}",
                      offset,
                      error.what());
        }
        auto chunk_indices = chunk_indices_result.ValueOrDie();
        auto parallel_degree = static_cast<uint64_t>(
            DEFAULT_FIELD_MAX_MEMORY_LIMIT / FILE_SLICE_SIZE);
        LOG_DEBUG(
            "[StorageV3] Fetching {} chunks, first chunk is: {} "
            "parallel_degree is: {}",
            chunk_indices.size(),
            chunk_indices[0],
            parallel_degree);

        int64_t first_chunk_global_start = 0;
        for (int64_t ci = 0; ci < static_cast<int64_t>(chunk_indices[0]);
             ci++) {
            first_chunk_global_start += chunk_rows[ci];
        }
        int64_t skip_in_first = signed_offset - first_chunk_global_start;
        AssertInfo(skip_in_first >= 0,
                   "skip_in_first must be non-negative, got: " +
                       std::to_string(skip_in_first));

        // Partition chunk_indices into bounded inflight windows so max_rows > 0
        // honors max_inflight_bytes instead of buffering all chunks at once.
        std::vector<uint64_t> chunk_estimated_sizes;
        if (max_inflight_bytes > 0) {
            auto sz_res = chunk_reader->get_chunk_estimated_size();
            if (sz_res.ok()) {
                chunk_estimated_sizes = std::move(sz_res).ValueOrDie();
            }
        }
        int64_t consumed_rows = 0;
        size_t chunk_cursor = 0;
        bool is_very_first_batch = true;
        while (chunk_cursor < chunk_indices.size() && !stopped &&
               consumed_rows < effective_rows) {
            std::vector<int64_t> win_chunks;
            size_t win_bytes = 0;
            while (chunk_cursor < chunk_indices.size()) {
                int64_t cid = chunk_indices[chunk_cursor];
                size_t est_bytes = 0;
                if (cid >= 0 &&
                    static_cast<size_t>(cid) < chunk_estimated_sizes.size()) {
                    est_bytes = chunk_estimated_sizes[static_cast<size_t>(cid)];
                }
                if (!win_chunks.empty() && max_inflight_bytes > 0 &&
                    win_bytes + est_bytes > max_inflight_bytes) {
                    break;
                }
                win_chunks.push_back(cid);
                win_bytes += est_bytes;
                ++chunk_cursor;
                if (max_inflight_bytes > 0 && win_bytes >= max_inflight_bytes) {
                    break;
                }
            }

            auto chunks_result =
                chunk_reader->get_chunks(win_chunks, parallel_degree);
            if (!chunks_result.ok()) {
                auto error =
                    milvus_storage::ToSegcoreError(chunks_result.status());
                ThrowInfo(error.get_error_code(),
                          "Failed to read chunks: {}",
                          error.what());
            }
            auto batches = chunks_result.ValueOrDie();
            for (size_t i = 0; i < batches.size(); i++) {
                batch = batches[i];
                int64_t num_rows = batch->num_rows();
                if (num_rows == 0) {
                    continue;
                }

                int64_t slice_offset = 0;
                int64_t slice_length = num_rows;
                if (is_very_first_batch && skip_in_first > 0) {
                    slice_offset = skip_in_first;
                    slice_length -= skip_in_first;
                }
                is_very_first_batch = false;
                int64_t remaining = effective_rows - consumed_rows;
                if (slice_length > remaining) {
                    slice_length = remaining;
                }

                if (slice_offset != 0 || slice_length != num_rows) {
                    batch = batch->Slice(slice_offset, slice_length);
                    num_rows = batch->num_rows();
                }

                auto raw_column = batch->GetColumnByName(column_name);
                if (is_external) {
                    raw_column =
                        NormalizeExternalArrowByType(raw_column,
                                                     data_type_v,
                                                     dim,
                                                     nullable,
                                                     element_type_v,
                                                     *normalize_field_meta,
                                                     false,
                                                     column_name);
                }
                auto chunked_array =
                    std::make_shared<arrow::ChunkedArray>(raw_column);
                auto field_data = CreateFieldData(data_type_v,
                                                  element_type_v,
                                                  nullable,
                                                  dim,
                                                  num_rows,
                                                  array_type);
                field_data->FillFieldData(chunked_array);
                if (visitor(std::move(field_data)) == VisitControl::Stop) {
                    stopped = true;
                    break;
                }
                consumed_rows += num_rows;
                ++batch_count;
                if (consumed_rows >= effective_rows) {
                    LOG_DEBUG(
                        "[StorageV3] max_rows: {} reached, consumed rows: {}",
                        max_rows,
                        consumed_rows);
                    break;
                }
            }
        }
    }

    if (stopped) {
        // These decodes were submitted before the stop decision. They receive
        // no callback, but get() still preserves the first real failure rather
        // than turning it into cancellation or hiding it behind normal Stop.
        drain_after_stop();
    } else {
        while (!pending.empty()) {
            if (deliver_front() == VisitControl::Stop) {
                stopped = true;
                drain_after_stop();
                break;
            }
        }
    }

    if (batch_count > 0) {
        auto wall_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                           std::chrono::steady_clock::now() - wall_start)
                           .count();
        LOG_INFO(
            "[ManifestReadStats] column={} batches={} MB={} wall_ms={} "
            "fetch_ms={} fetch_max_ms={} decode_wait_ms={} consume_ms={} "
            "consume_max_ms={}",
            column_name,
            batch_count,
            total_batch_bytes >> 20,
            wall_ms,
            fetch_ns / 1'000'000,
            fetch_max_ns / 1'000'000,
            decode_wait_ns / 1'000'000,
            consume_ns / 1'000'000,
            consume_max_ns / 1'000'000);
    }
    return stopped ? VisitOutcome::Stopped : VisitOutcome::Exhausted;
}

VisitOutcome
VisitFieldDataFromManifest(
    const std::string& manifest_path,
    const std::shared_ptr<const milvus_storage::api::Properties>&
        loon_ffi_properties,
    const FieldDataMeta& field_meta,
    std::optional<DataType> data_type,
    int64_t dim,
    std::optional<DataType> element_type,
    std::optional<StorageColumnMapping> storage_column_mapping,
    const FieldDataVisitor& visitor,
    int64_t max_inflight_bytes,
    const std::optional<proto::schema::TypeSchema>& array_type) {
    return VisitFieldDataFromManifestPaged(manifest_path,
                                           loon_ffi_properties,
                                           field_meta,
                                           data_type,
                                           dim,
                                           element_type,
                                           std::move(storage_column_mapping),
                                           visitor,
                                           max_inflight_bytes,
                                           /*max_rows=*/0,
                                           /*offset=*/0,
                                           array_type);
}

void
IterateFieldDataFromManifest(
    const std::string& manifest_path,
    const std::shared_ptr<const milvus_storage::api::Properties>&
        loon_ffi_properties,
    const FieldDataMeta& field_meta,
    std::optional<DataType> data_type,
    int64_t dim,
    std::optional<DataType> element_type,
    std::optional<StorageColumnMapping> storage_column_mapping,
    const std::function<void(FieldDataPtr)>& consumer,
    int64_t max_inflight_bytes,
    size_t max_rows,
    size_t offset) {
    const auto outcome = VisitFieldDataFromManifestPaged(
        manifest_path,
        loon_ffi_properties,
        field_meta,
        data_type,
        dim,
        element_type,
        std::move(storage_column_mapping),
        [&](FieldDataPtr field_data) {
            consumer(std::move(field_data));
            return VisitControl::Continue;
        },
        max_inflight_bytes,
        max_rows,
        offset,
        std::nullopt);
    switch (outcome) {
        case VisitOutcome::Exhausted:
        case VisitOutcome::FieldMissing:
            break;
        case VisitOutcome::Stopped:
            ThrowInfo(UnexpectedError,
                      "always-continue manifest visitor stopped early");
    }
}

std::vector<FieldDataPtr>
GetFieldDatasFromManifest(
    const std::string& manifest_path,
    const std::shared_ptr<const milvus_storage::api::Properties>&
        loon_ffi_properties,
    const FieldDataMeta& field_meta,
    std::optional<DataType> data_type,
    int64_t dim,
    std::optional<DataType> element_type,
    size_t max_rows,
    size_t offset,
    std::optional<StorageColumnMapping> storage_column_mapping) {
    std::vector<FieldDataPtr> field_datas;
    IterateFieldDataFromManifest(
        manifest_path,
        loon_ffi_properties,
        field_meta,
        data_type,
        dim,
        element_type,
        std::move(storage_column_mapping),
        [&](FieldDataPtr field_data) {
            field_datas.push_back(std::move(field_data));
        },
        // Every decoded batch is retained below, so a large in-flight window
        // would only pin extra source arrow batches on top of the full
        // column. Keep it small; overlap still happens, the peak does not
        // grow by half a gigabyte per concurrent build.
        kAccumulatingInflightBytes,
        max_rows,
        offset);
    return field_datas;
}

static bool
ManifestContainsColumn(
    const std::shared_ptr<milvus_storage::api::Manifest>& manifest,
    const std::string& column_name) {
    const auto& column_groups = manifest->columnGroups();
    for (size_t i = 0; i < column_groups.size(); i++) {
        for (const auto& column : column_groups.at(i)->columns) {
            if (column == column_name) {
                return true;
            }
        }
    }
    return false;
}

static std::string
GetSegmentBasePathFromManifestPath(const std::string& manifest_path,
                                   int64_t field_id) {
    try {
        auto j = nlohmann::json::parse(manifest_path);
        return j.at("base_path").get<std::string>();
    } catch (const std::exception& e) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Failed to parse manifest path for TEXT field {}: {}",
                  field_id,
                  e.what());
    }
    return {};
}

static std::string
BuildTextLobBasePath(const std::string& segment_base_path, int64_t field_id) {
    // segment_base_path format: {root}/{collectionID}/{partitionID}/{segmentID}
    // lob_base_path format: {root}/{collectionID}/{partitionID}/lobs/{field_id}
    std::filesystem::path segment_fs_path(segment_base_path);
    auto partition_path = segment_fs_path.parent_path();
    return (partition_path / "lobs" / std::to_string(field_id)).string();
}

static std::shared_ptr<arrow::Schema>
BuildTextFieldReaderSchema(const FieldDataMeta& field_meta,
                           const std::string& column_name) {
    auto metadata =
        arrow::key_value_metadata({milvus_storage::ARROW_FIELD_ID_KEY},
                                  {std::to_string(field_meta.field_id)});
    auto field = arrow::field(column_name,
                              arrow::utf8(),
                              field_meta.field_schema.nullable(),
                              metadata);
    return arrow::schema({field});
}

static milvus_storage::segment::SegmentReaderConfig
BuildTextSegmentReaderConfig(
    const std::shared_ptr<const milvus_storage::api::Properties>& properties,
    int64_t field_id,
    const std::string& lob_base_path) {
    milvus_storage::segment::SegmentReaderConfig config;
    config.properties = properties;

    milvus_storage::lob_column::LobColumnConfig lob_config;
    lob_config.data_type = milvus_storage::lob_column::LobDataType::kText;
    lob_config.field_id = field_id;
    lob_config.lob_base_path = lob_base_path;
    lob_config.properties = config.properties;
    config.lob_columns[field_id] = std::move(lob_config);
    return config;
}

static std::unique_ptr<milvus_storage::segment::SegmentReader>
OpenTextFieldSegmentReader(
    const std::string& manifest_path,
    const std::shared_ptr<const milvus_storage::api::Properties>&
        loon_ffi_properties,
    const std::shared_ptr<milvus_storage::api::Manifest>& loon_manifest,
    const FieldDataMeta& field_meta,
    const std::string& column_name) {
    auto segment_base_path =
        GetSegmentBasePathFromManifestPath(manifest_path, field_meta.field_id);
    auto lob_base_path =
        BuildTextLobBasePath(segment_base_path, field_meta.field_id);

    auto fs_result = milvus_storage::FilesystemCache::getInstance().get(
        loon_ffi_properties, segment_base_path);
    if (!fs_result.ok()) {
        auto error = milvus_storage::ToSegcoreError(fs_result.status());
        ThrowInfo(error.get_error_code(),
                  "Failed to get filesystem for TEXT field {}: {}",
                  field_meta.field_id,
                  error.what());
    }
    auto fs = std::move(fs_result.ValueOrDie());

    auto schema = BuildTextFieldReaderSchema(field_meta, column_name);
    auto config = BuildTextSegmentReaderConfig(
        loon_ffi_properties, field_meta.field_id, lob_base_path);

    auto reader_result = milvus_storage::segment::SegmentReader::Open(
        fs, loon_manifest, schema, {column_name}, config);
    if (!reader_result.ok()) {
        auto error = milvus_storage::ToSegcoreError(reader_result.status());
        ThrowInfo(error.get_error_code(),
                  "Failed to open SegmentReader for TEXT field {}: {}",
                  field_meta.field_id,
                  error.what());
    }
    return std::move(reader_result.ValueOrDie());
}

VisitOutcome
VisitTextFieldDataFromManifest(
    const std::string& manifest_path,
    const std::shared_ptr<const milvus_storage::api::Properties>&
        loon_ffi_properties,
    const FieldDataMeta& field_meta,
    const FieldDataVisitor& visitor) {
    AssertInfo(loon_ffi_properties != nullptr,
               "loon ffi properties is null when read text field data from "
               "manifest");
    AssertInfo(static_cast<bool>(visitor),
               "manifest TEXT field-data visitor is empty");

    auto loon_manifest = GetLoonManifest(manifest_path, loon_ffi_properties);

    std::string column_name = std::to_string(field_meta.field_id);

    if (!ManifestContainsColumn(loon_manifest, column_name)) {
        return VisitOutcome::FieldMissing;
    }

    auto reader = OpenTextFieldSegmentReader(manifest_path,
                                             loon_ffi_properties,
                                             loon_manifest,
                                             field_meta,
                                             column_name);

    bool stopped = false;
    while (!stopped) {
        std::shared_ptr<arrow::RecordBatch> batch;
        auto status = reader->ReadNext(&batch);
        if (!status.ok()) {
            auto error = milvus_storage::ToSegcoreError(status);
            ThrowInfo(error.get_error_code(),
                      "Failed to read TEXT field {} from manifest: {}",
                      field_meta.field_id,
                      error.what());
        }
        if (batch == nullptr) {
            break;
        }

        auto num_rows = batch->num_rows();
        if (num_rows == 0) {
            continue;
        }

        auto raw_column = batch->GetColumnByName(column_name);
        if (!(raw_column != nullptr)) {
            ThrowInfo(
                ErrorCode::DataFormatBroken,
                "TEXT field {} column {} not found in SegmentReader batch",
                field_meta.field_id,
                column_name);
        }
        auto chunked_array = std::make_shared<arrow::ChunkedArray>(raw_column);
        auto field_data = CreateFieldData(DataType::TEXT,
                                          DataType::NONE,
                                          field_meta.field_schema.nullable(),
                                          1,
                                          num_rows);
        field_data->FillFieldData(chunked_array);
        stopped = visitor(std::move(field_data)) == VisitControl::Stop;
    }

    auto status = reader->Close();
    if (!status.ok()) {
        auto error = milvus_storage::ToSegcoreError(status);
        ThrowInfo(error.get_error_code(),
                  "Failed to close SegmentReader for TEXT field {}: {}",
                  field_meta.field_id,
                  error.what());
    }

    return stopped ? VisitOutcome::Stopped : VisitOutcome::Exhausted;
}

std::vector<FieldDataPtr>
GetTextFieldDatasFromManifest(
    const std::string& manifest_path,
    const std::shared_ptr<const milvus_storage::api::Properties>&
        loon_ffi_properties,
    const FieldDataMeta& field_meta) {
    std::vector<FieldDataPtr> field_datas;
    const auto outcome = VisitTextFieldDataFromManifest(
        manifest_path,
        loon_ffi_properties,
        field_meta,
        [&](FieldDataPtr field_data) {
            field_datas.push_back(std::move(field_data));
            return VisitControl::Continue;
        });
    switch (outcome) {
        case VisitOutcome::Exhausted:
            break;
        case VisitOutcome::FieldMissing:
            LOG_INFO("TEXT field {} not found in manifest",
                     field_meta.field_id);
            break;
        case VisitOutcome::Stopped:
            ThrowInfo(UnexpectedError,
                      "always-continue manifest TEXT visitor stopped early");
    }
    return field_datas;
}

int64_t
CountMissingStructTextElements(const FieldMeta& meta,
                               const FieldDataPtr& sibling) {
    AssertInfo(
        meta.is_struct_varchar() && meta.is_element_nullable(),
        "missing text elements require an element-nullable struct child");
    AssertInfo(sibling != nullptr, "missing struct text sibling batch is null");
    const int64_t rows = sibling->Length();
    if (rows == 0) {
        return 0;
    }
    const auto sibling_type = sibling->get_data_type();
    const bool native_array =
        sibling_type == DataType::ARRAY &&
        dynamic_cast<const FieldData<ArrayValue>*>(sibling.get()) != nullptr;
    const ArrayValue* array_values =
        native_array ? static_cast<const ArrayValue*>(sibling->Data())
                     : nullptr;
    const Array* legacy_arrays =
        (sibling_type == DataType::ARRAY && !native_array)
            ? static_cast<const Array*>(sibling->Data())
            : nullptr;
    const FieldData<VectorArray>* vector_array = nullptr;
    const VectorArray* vec_arrays = nullptr;
    int64_t valid_rows = 0;
    if (sibling_type == DataType::ARRAY) {
    } else if (sibling_type == DataType::VECTOR_ARRAY) {
        vector_array =
            dynamic_cast<const FieldData<VectorArray>*>(sibling.get());
        AssertInfo(vector_array != nullptr,
                   "struct text shape source has incompatible vector array "
                   "field data");
        valid_rows = vector_array->get_valid_rows();
        vec_arrays = static_cast<const VectorArray*>(sibling->Data());
    } else {
        ThrowInfo(DataFormatBroken,
                  "struct text shape source has incompatible type {}",
                  sibling_type);
    }

    const uint8_t* valid_data =
        sibling->IsNullable() ? sibling->ValidData() : nullptr;
    AssertInfo(!sibling->IsNullable() || valid_data != nullptr,
               "nullable struct text sibling batch has no validity bitmap");

    int64_t elements = 0;
    for (int64_t row = 0, physical_row = 0; row < rows; ++row) {
        if (valid_data != nullptr &&
            ((valid_data[row >> 3] >> (row & 0x07)) & 1) == 0) {
            if (!meta.is_nullable()) {
                ThrowInfo(DataFormatBroken,
                          "non-nullable struct text field {} has null sibling "
                          "row {}",
                          meta.get_id().get(),
                          row);
            }
            continue;
        }
        if (sibling_type == DataType::ARRAY) {
            elements += native_array ? array_values[row].size()
                                     : legacy_arrays[row].length();
        } else {
            // FieldDataVectorArrayImpl compacts valid rows in data_ without
            // overriding RawValue, so read via physical valid-row index.
            AssertInfo(physical_row < valid_rows,
                       "vector array sibling valid row count mismatch");
            elements += vec_arrays[physical_row++].length();
        }
    }
    return elements;
}

std::optional<proto::schema::FieldSchema>
SelectPresentManifestField(
    const std::string& manifest_path,
    const std::shared_ptr<const milvus_storage::api::Properties>&
        loon_ffi_properties,
    const std::vector<proto::schema::FieldSchema>& candidates,
    const std::unordered_map<int64_t, StorageColumnMapping>&
        storage_column_mappings) {
    AssertInfo(loon_ffi_properties != nullptr,
               "manifest reader properties are missing");
    auto loon_manifest = GetLoonManifest(manifest_path, loon_ffi_properties);
    const auto& column_groups = loon_manifest->columnGroups();
    std::unordered_set<std::string> present_columns;
    for (size_t i = 0; i < column_groups.size(); ++i) {
        const auto& group = column_groups[i];
        present_columns.insert(group->columns.begin(), group->columns.end());
    }
    if (present_columns.empty()) {
        ThrowInfo(
            DataFormatBroken,
            "struct text-index source manifest contains no physical fields");
    }
    const auto field_id_mapping = ReadMilvusTableFieldIdMapping(column_groups);
    const auto bindings = ReadExternalStructBindings(*loon_manifest);
    for (const auto& candidate : candidates) {
        std::string column_name;
        if (field_id_mapping != nullptr) {
            const auto mapped =
                field_id_mapping->physical_columns.find(candidate.fieldid());
            if (mapped == field_id_mapping->physical_columns.end()) {
                continue;
            }
            column_name = mapped->second;
        } else {
            const auto it = storage_column_mappings.find(candidate.fieldid());
            const auto mapping =
                it != storage_column_mappings.end()
                    ? std::optional<StorageColumnMapping>(it->second)
                    : std::nullopt;
            const auto resolved = ResolveNonMilvusTableManifestColumn(
                candidate, candidate.fieldid(), mapping);
            column_name = resolved.column_name;
            if (resolved.is_ordinary_external_struct_child &&
                !IsOrdinaryExternalStructChildBound(
                    FieldMeta::ParseFrom(candidate), true, bindings.get())) {
                continue;
            }
        }
        if (present_columns.count(column_name) > 0) {
            return candidate;
        }
    }
    return std::nullopt;
}

std::vector<FieldDataPtr>
CacheRawDataAndFillMissing(const MemFileManagerImplPtr& file_manager,
                           const Config& config) {
    // download field data
    auto field_datas = file_manager->CacheRawDataToMemory(config);

    int64_t lack_binlog_rows =
        index::GetValueFromConfig<int64_t>(config, INDEX_NUM_ROWS_KEY)
            .value_or(0);
    for (auto& field_data : field_datas) {
        lack_binlog_rows -= field_data->get_num_rows();
    }

    if (lack_binlog_rows > 0) {
        LOG_INFO("create index lack binlog detected, lack row num: {}",
                 lack_binlog_rows);
        auto field_schema = file_manager->GetFieldDataMeta().field_schema;
        auto default_value = [&]() -> std::optional<DefaultValueType> {
            if (!field_schema.has_default_value()) {
                return std::nullopt;
            }
            return field_schema.default_value();
        }();
        auto field_data = storage::CreateFieldDataFromDefaultValue(
            static_cast<DataType>(field_schema.data_type()),
            true,
            lack_binlog_rows,
            default_value);
        field_datas.insert(field_datas.begin(), field_data);
    }

    return field_datas;
}

int64_t
ExtractGroupIdFromPath(const std::string& path) {
    // find second last of / to get group_id
    size_t last_slash = path.find_last_of("/");
    size_t second_last_slash = path.find_last_of("/", last_slash - 1);
    return std::stol(
        path.substr(second_last_slash + 1, last_slash - second_last_slash - 1));
}

// if it is multi-field column group, read field id list from file metadata
// if it is single-field column group, return the column group id
milvus_storage::FieldIDList
GetFieldIDList(FieldId column_group_id,
               const std::string& filepath,
               const std::shared_ptr<arrow::Schema>& arrow_schema,
               milvus_storage::ArrowFileSystemPtr fs) {
    milvus_storage::FieldIDList field_id_list;
    if (column_group_id >= FieldId(START_USER_FIELDID)) {
        field_id_list.Add(column_group_id.get());
        return field_id_list;
    }
    auto result = milvus_storage::FileRowGroupReader::Make(
        fs,
        filepath,
        arrow_schema,
        milvus_storage::DEFAULT_READ_BUFFER_SIZE,
        GetReaderProperties(),
        GetArrowReaderProperties());
    if (!result.ok()) {
        ThrowInfo(ArrowStatusToErrorCode(result.status()),
                  "[StorageV2] Failed to create file row group reader: " +
                      result.status().ToString());
    }
    auto file_reader = result.ValueOrDie();
    field_id_list =
        file_reader->file_metadata()->GetGroupFieldIDList().GetFieldIDList(
            column_group_id.get());
    auto status = file_reader->Close();
    if (!status.ok()) {
        ThrowInfo(ArrowStatusToErrorCode(status),
                  "failed to close file reader when get field id list from {}: "
                  "{}",
                  filepath,
                  status.ToString());
    }
    return field_id_list;
}

std::vector<int64_t>
GetPackedFileColumnFieldIDs(const milvus_storage::ArrowFileSystemPtr& fs,
                            const std::string& filepath) {
    return GetPackedFileColumnFieldIDs(fs, filepath, GetReaderProperties());
}

std::vector<int64_t>
GetPackedFileColumnFieldIDs(
    const milvus_storage::ArrowFileSystemPtr& fs,
    const std::string& filepath,
    const parquet::ReaderProperties& reader_properties) {
    // Opening the reader reads the footer only; no column data is fetched.
    auto reader_result = milvus_storage::MakeArrowFileReader(
        *fs, filepath, reader_properties, GetArrowReaderProperties());
    if (!reader_result.ok()) {
        // Keep the classification the filesystem attached (a transient
        // storage failure stays retriable, a missing object stays permanent).
        ThrowInfo(ArrowStatusToErrorCode(reader_result.status()),
                  "failed to read footer of packed file {}: {}",
                  filepath,
                  reader_result.status().ToString());
    }
    std::shared_ptr<arrow::Schema> file_schema;
    auto status = reader_result.ValueOrDie()->GetSchema(&file_schema);
    if (!status.ok()) {
        ThrowInfo(ArrowStatusToErrorCode(status),
                  "failed to read schema of packed file {}: {}",
                  filepath,
                  status.ToString());
    }
    std::vector<int64_t> field_ids;
    field_ids.reserve(file_schema->num_fields());
    for (const auto& field : file_schema->fields()) {
        auto metadata = field->metadata();
        std::string value;
        if (metadata != nullptr) {
            auto result = metadata->Get(milvus_storage::ARROW_FIELD_ID_KEY);
            if (result.ok()) {
                value = result.ValueUnsafe();
            }
        }
        char* end = nullptr;
        errno = 0;
        auto field_id = std::strtoll(value.c_str(), &end, 10);
        if (value.empty() || *end != '\0' || errno == ERANGE) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "column {} of packed file {} has no valid {} metadata",
                      field->name(),
                      filepath,
                      milvus_storage::ARROW_FIELD_ID_KEY);
        }
        field_ids.push_back(field_id);
    }
    return field_ids;
}

std::string
FieldErrorSuffix(const FieldMeta& field_meta) {
    return fmt::format(" for field '{}' (external_field '{}')",
                       field_meta.get_name().get(),
                       field_meta.get_external_field());
}

void
ValidateFixedSizeBinaryVectorWidth(const std::shared_ptr<arrow::Array>& array,
                                   DataType data_type,
                                   int dim,
                                   const FieldMeta& field_meta) {
    auto fsb_array =
        std::static_pointer_cast<arrow::FixedSizeBinaryArray>(array);
    int byte_width = GetDataTypeSize(data_type, dim);
    if (!(fsb_array->byte_width() == byte_width)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vector byte width mismatch{}, expected {} bytes for "
                  "dim {}, actual {} bytes",
                  FieldErrorSuffix(field_meta),
                  byte_width,
                  dim,
                  fsb_array->byte_width());
    }
}

void
ValidateBinaryVectorWidth(const std::shared_ptr<arrow::Array>& array,
                          DataType data_type,
                          int dim,
                          const FieldMeta& field_meta) {
    auto binary_array = std::static_pointer_cast<arrow::BinaryArray>(array);
    int byte_width = GetDataTypeSize(data_type, dim);
    for (int64_t i = 0; i < binary_array->length(); ++i) {
        if (binary_array->IsNull(i)) {
            continue;
        }
        auto actual_width = binary_array->value_length(i);
        if (!(actual_width == byte_width)) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "vector byte width mismatch{}, expected {} bytes for "
                      "dim {}, actual {} bytes at row {}",
                      FieldErrorSuffix(field_meta),
                      byte_width,
                      dim,
                      actual_width,
                      i);
        }
    }
}

void
ValidateNoNullValuesInRange(const std::shared_ptr<arrow::Array>& values,
                            int64_t begin,
                            int64_t end,
                            const char* context) {
    if (values->null_count() == 0) {
        return;
    }
    for (int64_t i = begin; i < end; ++i) {
        if (!(values->IsValid(i))) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "{} contains null element at child offset {}",
                      context,
                      i);
        }
    }
}

void
ValidateArrowValidityBitmap(const arrow::ArrayData& data,
                            std::string_view context) {
    if (data.offset < 0 || data.length < 0 ||
        data.offset > std::numeric_limits<int64_t>::max() - data.length) {
        ThrowInfo(ErrorCode::DataFormatBroken, "{}: invalid range", context);
    }
    if (data.null_count != arrow::kUnknownNullCount &&
        (data.null_count < 0 || data.null_count > data.length)) {
        ThrowInfo(
            ErrorCode::DataFormatBroken, "{}: invalid null count", context);
    }
    const auto tid = data.type != nullptr ? data.type->id() : arrow::Type::NA;
    if (tid == arrow::Type::NA || tid == arrow::Type::SPARSE_UNION ||
        tid == arrow::Type::DENSE_UNION ||
        tid == arrow::Type::RUN_END_ENCODED) {
        return;
    }
    if (data.buffers.empty()) {
        ThrowInfo(ErrorCode::DataFormatBroken, "{}: missing buffers", context);
    }
    const auto& bitmap = data.buffers[0];
    if (bitmap == nullptr) {
        if (data.null_count > 0) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "{}: null array has no validity bitmap",
                      context);
        }
        return;
    }
    if (bitmap->size() < 0) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "{}: invalid validity buffer size",
                  context);
    }
    if (data.length == 0) {
        return;
    }
    const auto bits =
        static_cast<uint64_t>(data.offset) + static_cast<uint64_t>(data.length);
    const auto bytes = bits / 8 + (bits % 8 != 0);
    if (bitmap->data() == nullptr ||
        bytes > static_cast<uint64_t>(bitmap->size())) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "{}: validity buffer is shorter than the declared range",
                  context);
    }
}

void
ValidateFixedSizeListLayout(const arrow::FixedSizeListArray& fsl,
                            std::string_view context) {
    ValidateArrowValidityBitmap(*fsl.data(), context);
    auto inner = fsl.values();
    if (inner == nullptr) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "{}: fixed_size_list has no child values",
                  context);
    }
    auto fsl_type =
        std::static_pointer_cast<arrow::FixedSizeListType>(fsl.type());
    const int64_t list_size = fsl_type->list_size();
    if (list_size < 0 || inner->length() < 0 ||
        (fsl.length() > 0 && list_size > 0 &&
         (fsl.offset() + fsl.length()) > inner->length() / list_size)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "{}: invalid fixed_size_list range",
                  context);
    }
}

int64_t
CountValidValuesInRange(const std::shared_ptr<arrow::Array>& values,
                        int64_t begin,
                        int64_t end) {
    auto length = end - begin;
    if (values->null_count() == 0) {
        return length;
    }
    auto bitmap = values->null_bitmap_data();
    if (bitmap == nullptr) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vector child array reports nulls without a validity bitmap");
    }
    return arrow::internal::CountSetBits(
        bitmap, values->offset() + begin, length);
}

bool
IsByteVectorListInput(DataType data_type) {
    return data_type == DataType::VECTOR_BINARY ||
           data_type == DataType::VECTOR_BFLOAT16;
}

// External function output vectors can round-trip through schemaless Arrow
// paths that erase the semantic element type and surface the column as a raw
// list<uint8> (the physical Milvus vector bytes). In that case the uint8 bytes
// already match our on-disk storage layout, so we accept them as raw bytes
// instead of demanding the semantic element type (e.g. FLOAT for FloatVector).
//
// Restrictions:
//   - Only dense vector columns qualify (IsVectorDataType).
//   - Sparse float vectors are excluded: they are not fixed-width and do not
//     use the raw fixed-size-binary layout.
//   - VECTOR_ARRAY is excluded: its inner vectors are normalized recursively by
//     the per-element semantic type, not as a flat byte list at this level.
bool
CanTreatVectorListAsRawBytes(
    DataType data_type, const std::shared_ptr<arrow::DataType>& actual_type) {
    return actual_type->id() == arrow::Type::UINT8 &&
           IsVectorDataType(data_type) &&
           !IsSparseFloatVectorDataType(data_type) &&
           !IsVectorArrayDataType(data_type);
}

arrow::Type::type
ExpectedVectorListElementArrowType(DataType data_type,
                                   const FieldMeta& field_meta) {
    // This only validates vector columns encoded as List/FixedSizeList input.
    // FixedSizeBinary and nullable Binary inputs bypass this helper and are
    // validated by their byte-width checks instead.
    switch (data_type) {
        case DataType::VECTOR_FLOAT:
            return arrow::Type::FLOAT;
        case DataType::VECTOR_INT8:
            return arrow::Type::INT8;
        case DataType::VECTOR_FLOAT16:
            return arrow::Type::HALF_FLOAT;
        case DataType::VECTOR_BINARY:
        case DataType::VECTOR_BFLOAT16:
            return arrow::Type::UINT8;
        default:
            ThrowInfo(ErrorCode::Unsupported,
                      "unsupported vector list input{} for {}",
                      FieldErrorSuffix(field_meta),
                      data_type);
    }
}

const char*
ArrowTypeName(arrow::Type::type type) {
    switch (type) {
        case arrow::Type::FLOAT:
            return "float";
        case arrow::Type::INT8:
            return "int8";
        case arrow::Type::HALF_FLOAT:
            return "halffloat";
        case arrow::Type::UINT8:
            return "uint8";
        default:
            return "unsupported";
    }
}

int
ExpectedVectorListLength(DataType data_type,
                         int dim,
                         const std::shared_ptr<arrow::DataType>& actual_type) {
    // Float-like vector lists are element-counted by dim. Byte vector lists are
    // raw-byte encoded, so their list length must match the physical byte width.
    // The same byte-width rule applies when a semantic vector column arrives as
    // a raw uint8 byte list (CanTreatVectorListAsRawBytes), hence actual_type is
    // needed here to disambiguate float-element lists from raw-byte lists.
    if (IsByteVectorListInput(data_type) ||
        CanTreatVectorListAsRawBytes(data_type, actual_type)) {
        return GetDataTypeSize(data_type, dim);
    }
    return dim;
}

void
ValidateVectorListElementType(
    const std::shared_ptr<arrow::DataType>& actual_type,
    DataType data_type,
    const FieldMeta& field_meta) {
    auto expected_type =
        ExpectedVectorListElementArrowType(data_type, field_meta);
    // Accept either the semantic element type (e.g. FLOAT for FloatVector) or a
    // raw uint8 byte list carrying the physical vector bytes. The list-length
    // check downstream still enforces the correct byte width, so mismatched
    // non-uint8 element types remain rejected below.
    if (actual_type->id() == expected_type ||
        CanTreatVectorListAsRawBytes(data_type, actual_type)) {
        return;
    }
    ThrowInfo(ErrorCode::DataFormatBroken,
              "vector element type mismatch{}, expected {} or raw uint8 "
              "bytes, actual {}",
              FieldErrorSuffix(field_meta),
              ArrowTypeName(expected_type),
              actual_type->ToString());
}

arrow::ArrayVector
NormalizeVectorArraysToFixedSizeBinary(const arrow::ArrayVector& arrays,
                                       DataType data_type,
                                       int dim,
                                       const FieldMeta& field_meta) {
    int byte_width = GetDataTypeSize(data_type, dim);
    auto fsb_type = arrow::fixed_size_binary(byte_width);

    arrow::ArrayVector result;
    result.reserve(arrays.size());

    for (const auto& array : arrays) {
        auto type_id = array->type_id();
        if (type_id == arrow::Type::FIXED_SIZE_BINARY) {
            ValidateFixedSizeBinaryVectorWidth(
                array, data_type, dim, field_meta);
            result.push_back(array);
            continue;
        }

        ValidateArrowValidityBitmap(
            *array->data(),
            fmt::format("vector array{}", FieldErrorSuffix(field_meta)));
        int64_t num_rows = array->length();
        auto buffer_result = arrow::AllocateBuffer(num_rows * byte_width);
        if (!buffer_result.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(buffer_result),
                      "Failed to allocate buffer for vector normalization");
        }
        auto buffer = std::move(*buffer_result);
        auto dst = buffer->mutable_data();
        // Zero-fill for null rows (nullable vectors from external Parquet)
        if (array->null_count() > 0) {
            memset(dst, 0, num_rows * byte_width);
        }

        // Allocate a replacement parent bitmap only if child nulls need to be
        // promoted to row-level nulls. The common all-valid path keeps the
        // existing zero-allocation behavior.
        std::shared_ptr<arrow::Buffer> promoted_null_bitmap;
        int64_t promoted_null_count = 0;
        auto mark_row_null = [&](int64_t row) {
            if (promoted_null_bitmap == nullptr) {
                auto bitmap_result = arrow::AllocateEmptyBitmap(num_rows);
                AssertInfo(bitmap_result.ok(),
                           "Failed to allocate vector null bitmap");
                promoted_null_bitmap = std::move(*bitmap_result);
                auto promoted_bits = promoted_null_bitmap->mutable_data();
                if (array->null_count() == 0) {
                    arrow::bit_util::SetBitsTo(
                        promoted_bits, 0, num_rows, true);
                } else {
                    arrow::internal::CopyBitmap(array->null_bitmap_data(),
                                                array->offset(),
                                                num_rows,
                                                promoted_bits,
                                                0);
                }
            }
            arrow::bit_util::ClearBit(promoted_null_bitmap->mutable_data(),
                                      row);
            ++promoted_null_count;
            // Null rows have no logical vector value. Keep their physical
            // fixed-width slot deterministic and safe until the nullable
            // Binary conversion drops it.
            memset(dst + row * byte_width, 0, byte_width);
        };

        const bool coerce_partial_null =
            GetExternalVectorPartialNullAsRowNull();
        const bool can_promote_child_nulls =
            field_meta.is_nullable() &&
            IsVectorDataType(field_meta.get_data_type()) &&
            !IsVectorArrayDataType(field_meta.get_data_type());
        auto should_copy_row = [&](const std::shared_ptr<arrow::Array>& values,
                                   int64_t begin,
                                   int64_t end,
                                   int64_t row) {
            const auto length = end - begin;
            const auto valid_count =
                CountValidValuesInRange(values, begin, end);
            if (valid_count == length) {
                return true;
            }

            const auto null_count = length - valid_count;
            const bool all_null = valid_count == 0;
            if (can_promote_child_nulls && (all_null || coerce_partial_null)) {
                mark_row_null(row);
                return false;
            }

            ThrowInfo(ErrorCode::DataFormatBroken,
                      "vector list contains {} null element(s){} in child "
                      "range [{}, {}) at row {}; field nullable={}, "
                      "partial-null policy={}",
                      null_count,
                      FieldErrorSuffix(field_meta),
                      begin,
                      end,
                      row,
                      field_meta.is_nullable(),
                      coerce_partial_null ? "null" : "error");
        };

        auto get_values_raw = [&](const std::shared_ptr<arrow::Array>& values,
                                  int elem_byte_size) -> const uint8_t* {
            ValidateArrowValidityBitmap(
                *values->data(),
                fmt::format("vector list child array{}",
                            FieldErrorSuffix(field_meta)));
            if (values->length() == 0) {
                return nullptr;
            }
            const auto& buffers = values->data()->buffers;
            if (buffers.size() <= 1 || buffers[1] == nullptr ||
                buffers[1]->data() == nullptr) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "vector list child array{} has null data buffer",
                          FieldErrorSuffix(field_meta));
            }
            const auto buf_size = buffers[1]->size();
            const auto max_elems = buf_size / elem_byte_size;
            if (buf_size < 0 || values->offset() > max_elems ||
                values->length() > max_elems - values->offset()) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "vector list child array{} range (offset={}, "
                          "length={}) exceeds data buffer size {}",
                          FieldErrorSuffix(field_meta),
                          values->offset(),
                          values->length(),
                          buf_size);
            }
            return buffers[1]->data() +
                   values->offset() * static_cast<int64_t>(elem_byte_size);
        };
        auto process_vector_row =
            [&](const std::shared_ptr<arrow::Array>& values,
                const uint8_t* raw,
                int elem_byte_size,
                int64_t child_offset,
                int64_t count,
                int64_t row) {
                if (child_offset < 0 || count < 0 ||
                    child_offset > values->length() ||
                    count > values->length() - child_offset) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "vector list child range [{}, +{}) out of "
                              "bounds{} at row {}",
                              child_offset,
                              count,
                              FieldErrorSuffix(field_meta),
                              row);
                }
                if (!should_copy_row(
                        values, child_offset, child_offset + count, row)) {
                    return;
                }
                if (raw == nullptr) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "vector list child array{} has null data buffer",
                              FieldErrorSuffix(field_meta));
                }
                milvus::fastmem::FastMemcpy(dst + row * byte_width,
                                            raw + child_offset * elem_byte_size,
                                            byte_width);
            };

        if (type_id == arrow::Type::LIST) {
            auto list_array = std::static_pointer_cast<arrow::ListArray>(array);
            auto values = list_array->values();
            if (values == nullptr) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "vector list{} has no child values",
                          FieldErrorSuffix(field_meta));
            }
            if (num_rows > 0) {
                const auto& buffers = list_array->data()->buffers;
                const auto first = static_cast<uint64_t>(list_array->offset());
                const auto needed = static_cast<uint64_t>(num_rows) + 1;
                if (buffers.size() <= 1 || buffers[1] == nullptr ||
                    buffers[1]->data() == nullptr || buffers[1]->size() < 0 ||
                    first > static_cast<uint64_t>(buffers[1]->size()) /
                                sizeof(int32_t) ||
                    needed > static_cast<uint64_t>(buffers[1]->size()) /
                                     sizeof(int32_t) -
                                 first) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "vector list{} offsets buffer is shorter than "
                              "the declared range",
                              FieldErrorSuffix(field_meta));
                }
            }
            ValidateVectorListElementType(
                values->type(), data_type, field_meta);
            // Computed per array: the expected length depends on the actual
            // element type (dim elements for float lists, byte-width for raw
            // uint8 byte lists), so it cannot be hoisted out of the loop.
            int expected_list_length =
                ExpectedVectorListLength(data_type, dim, values->type());
            int elem_bit_width = values->type()->bit_width();
            if (!(elem_bit_width > 0 && elem_bit_width % 8 == 0)) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "vector list element{} must be fixed-width "
                          "byte-aligned type, got bit_width={}",
                          FieldErrorSuffix(field_meta),
                          elem_bit_width);
            }
            int elem_byte_size = elem_bit_width / 8;
            const uint8_t* raw = get_values_raw(values, elem_byte_size);
            for (int64_t i = 0; i < num_rows; i++) {
                if (array->IsValid(i)) {
                    const int64_t offset = list_array->value_offset(i);
                    const int64_t end = list_array->value_offset(i + 1);
                    const int64_t actual_length = end - offset;
                    if (!(actual_length == expected_list_length)) {
                        ThrowInfo(ErrorCode::DataFormatBroken,
                                  "vector list length mismatch{}, expected {}, "
                                  "actual {} at row {}",
                                  FieldErrorSuffix(field_meta),
                                  expected_list_length,
                                  actual_length,
                                  i);
                    }
                    process_vector_row(
                        values, raw, elem_byte_size, offset, actual_length, i);
                }
            }
        } else if (type_id == arrow::Type::FIXED_SIZE_LIST) {
            auto fsl_array =
                std::static_pointer_cast<arrow::FixedSizeListArray>(array);
            ValidateFixedSizeListLayout(
                *fsl_array,
                fmt::format("vector fixed_size_list{}",
                            FieldErrorSuffix(field_meta)));
            auto values = fsl_array->values();
            ValidateVectorListElementType(
                values->type(), data_type, field_meta);
            // Computed per array: the expected length depends on the actual
            // element type (dim elements for float lists, byte-width for raw
            // uint8 byte lists), so it cannot be hoisted out of the loop.
            int expected_list_length =
                ExpectedVectorListLength(data_type, dim, values->type());
            int elem_bit_width = values->type()->bit_width();
            if (!(elem_bit_width > 0 && elem_bit_width % 8 == 0)) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "vector list element{} must be fixed-width "
                          "byte-aligned type, got bit_width={}",
                          FieldErrorSuffix(field_meta),
                          elem_bit_width);
            }
            int elem_byte_size = elem_bit_width / 8;
            if (!(fsl_array->value_length() == expected_list_length)) {
                ThrowInfo(
                    ErrorCode::DataFormatBroken,
                    "vector list length mismatch{}, expected {}, actual {}",
                    FieldErrorSuffix(field_meta),
                    expected_list_length,
                    fsl_array->value_length());
            }
            const uint8_t* raw = get_values_raw(values, elem_byte_size);
            for (int64_t i = 0; i < num_rows; i++) {
                if (array->IsValid(i)) {
                    const int64_t offset = fsl_array->value_offset(i);
                    process_vector_row(values,
                                       raw,
                                       elem_byte_size,
                                       offset,
                                       expected_list_length,
                                       i);
                }
            }
        } else {
            ThrowInfo(ErrorCode::Unsupported,
                      "unsupported arrow type for vector normalization{}: {}",
                      FieldErrorSuffix(field_meta),
                      array->type()->ToString());
        }

        // Preserve source nulls in an offset-zero bitmap. Reusing the source
        // buffer directly is incorrect for sliced arrays because the new FSB
        // array itself has offset zero.
        std::shared_ptr<arrow::Buffer> null_bitmap;
        if (promoted_null_bitmap != nullptr) {
            null_bitmap = std::move(promoted_null_bitmap);
        } else if (array->null_count() > 0) {
            auto bitmap_result = arrow::AllocateEmptyBitmap(num_rows);
            AssertInfo(bitmap_result.ok(),
                       "Failed to allocate vector null bitmap");
            null_bitmap = std::move(*bitmap_result);
            arrow::internal::CopyBitmap(array->null_bitmap_data(),
                                        array->offset(),
                                        num_rows,
                                        null_bitmap->mutable_data(),
                                        0);
        }
        auto fsb_data =
            arrow::ArrayData::Make(fsb_type,
                                   num_rows,
                                   {null_bitmap, std::move(buffer)},
                                   array->null_count() + promoted_null_count);
        result.push_back(
            std::make_shared<arrow::FixedSizeBinaryArray>(fsb_data));
    }
    return result;
}

// ============================================================
// Arrow type normalization helpers for external table loading
// ============================================================

// Forward decl: defined alongside CanonicalizeArrowVariants below.
static std::shared_ptr<arrow::Buffer>
RebuildNullBitmap(const std::shared_ptr<arrow::Array>& array);

arrow::ArrayVector
ConvertFixedSizeBinaryToBinary(const arrow::ArrayVector& arrays) {
    arrow::ArrayVector result;
    result.reserve(arrays.size());
    for (const auto& arr : arrays) {
        if (arr->type_id() == arrow::Type::BINARY) {
            result.push_back(arr);
            continue;
        }
        auto fsb = std::static_pointer_cast<arrow::FixedSizeBinaryArray>(arr);
        int byte_width = fsb->byte_width();
        int64_t n = fsb->length();

        // Build offsets: null rows occupy no data space
        auto offsets_result = arrow::AllocateBuffer((n + 1) * sizeof(int32_t));
        if (!offsets_result.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(offsets_result),
                      "Failed to allocate offsets buffer");
        }
        auto offsets_buf = std::move(*offsets_result);
        auto* offsets = reinterpret_cast<int32_t*>(offsets_buf->mutable_data());
        int32_t offset = 0;
        offsets[0] = 0;
        for (int64_t i = 0; i < n; i++) {
            offset += fsb->IsValid(i) ? byte_width : 0;
            offsets[i + 1] = offset;
        }

        // Build data: copy only valid rows
        auto data_result = arrow::AllocateBuffer(offset);
        if (!data_result.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(data_result),
                      "Failed to allocate data buffer");
        }
        auto data_buf = std::move(*data_result);
        auto* dst = data_buf->mutable_data();
        for (int64_t i = 0; i < n; i++) {
            if (fsb->IsValid(i)) {
                milvus::fastmem::FastMemcpy(dst, fsb->Value(i), byte_width);
                dst += byte_width;
            }
        }

        // The new buffers start at zero, even when the input is sliced.
        auto bin_data = arrow::ArrayData::Make(arrow::binary(),
                                               n,
                                               {RebuildNullBitmap(fsb),
                                                std::move(offsets_buf),
                                                std::move(data_buf)},
                                               fsb->null_count(),
                                               /*offset=*/0);
        result.push_back(std::make_shared<arrow::BinaryArray>(bin_data));
    }
    return result;
}

arrow::ArrayVector
ConvertStringArrayToBinary(const arrow::ArrayVector& arrays) {
    arrow::ArrayVector result;
    result.reserve(arrays.size());
    for (const auto& arr : arrays) {
        if (arr->type_id() != arrow::Type::STRING) {
            result.push_back(arr);
            continue;
        }
        // Zero-copy: StringArray and BinaryArray share identical layout
        auto d = arr->data();
        auto bin = arrow::ArrayData::Make(
            arrow::binary(), d->length, d->buffers, d->null_count, d->offset);
        result.push_back(std::make_shared<arrow::BinaryArray>(bin));
    }
    return result;
}

// Rebuild null bitmap as a fresh buffer at offset=0.
// Required when constructing a new arrow::Array that does not share the
// input's logical offset - direct reuse of `array->null_bitmap()` is
// incorrect for sliced inputs (offset != 0) because callers will read the
// bitmap starting at bit 0 instead of bit `array->offset()`.
static std::shared_ptr<arrow::Buffer>
RebuildNullBitmap(const std::shared_ptr<arrow::Array>& array) {
    if (array->null_count() == 0) {
        return nullptr;
    }
    arrow::TypedBufferBuilder<bool> bb;
    auto status = bb.Reserve(array->length());
    if (!status.ok()) {
        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                  "RebuildNullBitmap: reserve failed: " + status.ToString());
    }
    for (int64_t i = 0; i < array->length(); ++i) {
        bb.UnsafeAppend(!array->IsNull(i));
    }
    std::shared_ptr<arrow::Buffer> buf;
    status = bb.Finish(&buf);
    if (!status.ok()) {
        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                  "RebuildNullBitmap: finish failed: " + status.ToString());
    }
    return buf;
}

// Single-source-of-truth view-variant elimination. Callers that ingest
// vortex (or any schemaless reader that may emit *_VIEW / LARGE_* layouts)
// route arrays through this helper before any type-id dispatch. Pure
// type/layout normalization - no semantic conversion (no WKT->WKB,
// no Timestamp->Int64, etc).
//
//   STRING_VIEW / LARGE_STRING -> STRING
//   BINARY_VIEW / LARGE_BINARY -> BINARY
//   LARGE_LIST  / LIST_VIEW    -> LIST  (recurses into inner values)
//   LIST                       -> LIST  (recurses into inner values)
//   FIXED_SIZE_LIST            -> FIXED_SIZE_LIST (recurses into inner values)
//   anything else              -> unchanged
std::shared_ptr<arrow::Array>
CanonicalizeArrowVariants(const std::shared_ptr<arrow::Array>& array,
                          bool discard_null_list_payload) {
    const auto tid = array->type_id();

    // Variable-length string variants -> STRING
    if (tid == arrow::Type::STRING_VIEW || tid == arrow::Type::LARGE_STRING) {
        arrow::StringBuilder builder;
        auto status = builder.Reserve(array->length());
        if (!status.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                      "CanonicalizeArrowVariants: string reserve failed");
        }
        if (tid == arrow::Type::STRING_VIEW) {
            auto src = std::static_pointer_cast<arrow::StringViewArray>(array);
            for (int64_t i = 0; i < src->length(); ++i) {
                if (src->IsNull(i)) {
                    if (auto _st = builder.AppendNull(); !_st.ok()) {
                        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(_st),
                                  "appendnull");
                    }
                } else {
                    auto v = src->GetView(i);
                    if (!(builder.Append(v.data(), v.size()).ok())) {
                        ThrowInfo(ErrorCode::MemAllocateFailed, "append str");
                    }
                }
            }
        } else {
            auto src = std::static_pointer_cast<arrow::LargeStringArray>(array);
            for (int64_t i = 0; i < src->length(); ++i) {
                if (src->IsNull(i)) {
                    if (auto _st = builder.AppendNull(); !_st.ok()) {
                        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(_st),
                                  "appendnull");
                    }
                } else {
                    auto v = src->GetView(i);
                    if (!(builder.Append(v.data(), v.size()).ok())) {
                        ThrowInfo(ErrorCode::MemAllocateFailed, "append str");
                    }
                }
            }
        }
        std::shared_ptr<arrow::Array> out;
        if (auto _st = builder.Finish(&out); !_st.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(_st),
                      "string finish");
        }
        return out;
    }

    // Variable-length binary variants -> BINARY
    if (tid == arrow::Type::BINARY_VIEW || tid == arrow::Type::LARGE_BINARY) {
        arrow::BinaryBuilder builder;
        auto status = builder.Reserve(array->length());
        if (!status.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                      "CanonicalizeArrowVariants: binary reserve failed");
        }
        if (tid == arrow::Type::BINARY_VIEW) {
            auto src = std::static_pointer_cast<arrow::BinaryViewArray>(array);
            for (int64_t i = 0; i < src->length(); ++i) {
                if (src->IsNull(i)) {
                    if (auto _st = builder.AppendNull(); !_st.ok()) {
                        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(_st),
                                  "appendnull");
                    }
                } else {
                    auto v = src->GetView(i);
                    if (!(builder
                              .Append(
                                  reinterpret_cast<const uint8_t*>(v.data()),
                                  v.size())
                              .ok())) {
                        ThrowInfo(ErrorCode::MemAllocateFailed, "append bin");
                    }
                }
            }
        } else {
            auto src = std::static_pointer_cast<arrow::LargeBinaryArray>(array);
            for (int64_t i = 0; i < src->length(); ++i) {
                if (src->IsNull(i)) {
                    if (auto _st = builder.AppendNull(); !_st.ok()) {
                        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(_st),
                                  "appendnull");
                    }
                } else {
                    auto v = src->GetView(i);
                    if (!(builder
                              .Append(
                                  reinterpret_cast<const uint8_t*>(v.data()),
                                  v.size())
                              .ok())) {
                        ThrowInfo(ErrorCode::MemAllocateFailed, "append bin");
                    }
                }
            }
        }
        std::shared_ptr<arrow::Array> out;
        if (auto _st = builder.Finish(&out); !_st.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(_st),
                      "binary finish");
        }
        return out;
    }

    // List variants -> LIST (recursively canonicalize values)
    if (tid == arrow::Type::LARGE_LIST || tid == arrow::Type::LIST_VIEW ||
        tid == arrow::Type::LIST) {
        const auto& data = array->data();
        ValidateArrowValidityBitmap(*data, "CanonicalizeArrowVariants: list");
        auto require_buffer_range = [&](size_t index,
                                        uint64_t count,
                                        size_t width) {
            if (count == 0) {
                return;
            }
            const auto first = static_cast<uint64_t>(array->offset());
            if (data->buffers.size() <= index ||
                data->buffers[index] == nullptr ||
                data->buffers[index]->data() == nullptr ||
                data->buffers[index]->size() < 0 ||
                first > static_cast<uint64_t>(data->buffers[index]->size()) /
                            width ||
                count > static_cast<uint64_t>(data->buffers[index]->size()) /
                                width -
                            first) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "CanonicalizeArrowVariants: list buffer {} is "
                          "shorter than the declared range",
                          index);
            }
        };
        if (array->length() > 0) {
            require_buffer_range(1,
                                 static_cast<uint64_t>(array->length()) +
                                     (tid == arrow::Type::LIST_VIEW ? 0 : 1),
                                 tid == arrow::Type::LARGE_LIST
                                     ? sizeof(int64_t)
                                     : sizeof(int32_t));
            if (tid == arrow::Type::LIST_VIEW) {
                require_buffer_range(
                    2, static_cast<uint64_t>(array->length()), sizeof(int32_t));
            }
        }
        const bool has_canonical_offsets =
            array->length() > 0 ||
            (data->buffers.size() > 1 && data->buffers[1] != nullptr &&
             data->buffers[1]->data() != nullptr &&
             data->buffers[1]->size() >=
                 static_cast<int64_t>(sizeof(int32_t)) &&
             static_cast<uint64_t>(array->offset()) <
                 static_cast<uint64_t>(data->buffers[1]->size()) /
                     sizeof(int32_t));
        std::shared_ptr<arrow::Array> values;
        std::vector<std::pair<int64_t, int64_t>> ranges;
        ranges.reserve(array->length());
        auto append_range = [&](int64_t i, int64_t start, int64_t length) {
            if (values == nullptr || values->length() < 0 || start < 0 ||
                length < 0 || start > values->length() ||
                length > values->length() - start) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "CanonicalizeArrowVariants: list row {} exceeds "
                          "child values",
                          i);
            }
            if (!discard_null_list_payload && array->IsNull(i) && length != 0) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "CanonicalizeArrowVariants: null list row {} has "
                          "a non-empty child range",
                          i);
            }
            ranges.emplace_back(start, start + length);
        };
        if (tid == arrow::Type::LIST) {
            auto la = std::static_pointer_cast<arrow::ListArray>(array);
            values = la->values();
            for (int64_t i = 0; i < la->length(); ++i) {
                int64_t s = la->value_offset(i);
                int64_t e = la->value_offset(i + 1);
                if (s < 0 || e < s) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "CanonicalizeArrowVariants: invalid list "
                              "offsets at row {}",
                              i);
                }
                append_range(i, s, e - s);
            }
        } else if (tid == arrow::Type::LARGE_LIST) {
            auto la = std::static_pointer_cast<arrow::LargeListArray>(array);
            values = la->values();
            for (int64_t i = 0; i < la->length(); ++i) {
                int64_t s = la->value_offset(i);
                int64_t e = la->value_offset(i + 1);
                if (s < 0 || e < s) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "CanonicalizeArrowVariants: invalid list "
                              "offsets at row {}",
                              i);
                }
                append_range(i, s, e - s);
            }
        } else {
            auto lv = std::static_pointer_cast<arrow::ListViewArray>(array);
            values = lv->values();
            for (int64_t i = 0; i < lv->length(); ++i) {
                int64_t s = lv->value_offset(i);
                append_range(i, s, lv->value_length(i));
            }
        }

        if (values == nullptr) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "CanonicalizeArrowVariants: list has no child values");
        }

        auto is_nested_list_type = [](arrow::Type::type type_id) {
            return type_id == arrow::Type::LIST ||
                   type_id == arrow::Type::LARGE_LIST ||
                   type_id == arrow::Type::LIST_VIEW ||
                   type_id == arrow::Type::FIXED_SIZE_LIST;
        };

        // External Arrow null lists may own hidden child ranges. Remove them
        // before recursion: invisible nested values must not affect validation.
        bool compacted = false;
        int64_t value_base = 0;
        bool cropped_values = false;
        std::shared_ptr<arrow::Array> target_values = values;
        if (discard_null_list_payload) {
            int64_t next = 0;
            arrow::ArrayVector visible;
            for (int64_t i = 0; i < array->length(); ++i) {
                auto [start, end] = ranges[i];
                const int64_t length = array->IsNull(i) ? 0 : end - start;
                compacted |= start != next || end != next + length;
                if (length > 0) {
                    visible.push_back(values->Slice(start, length));
                }
                ranges[i] = {next, next + length};
                next += length;
            }
            compacted |= next != values->length();
            if (compacted) {
                if (visible.empty()) {
                    values = values->Slice(0, 0);
                } else {
                    auto result = arrow::Concatenate(visible);
                    if (!result.ok()) {
                        ThrowInfo(ArrowStatusToErrorCode(result.status()),
                                  "compact external list: {}",
                                  result.status().ToString());
                    }
                    values = result.ValueOrDie();
                }
            }
            target_values = values;
        } else if (array->length() > 0) {
            bool has_nonempty_row = false;
            int64_t min_start = 0;
            int64_t max_end = 0;
            for (int64_t i = 0; i < array->length(); ++i) {
                auto [start, end] = ranges[i];
                if (end > start) {
                    if (!has_nonempty_row) {
                        min_start = start;
                        max_end = end;
                        has_nonempty_row = true;
                    } else {
                        min_start = std::min(min_start, start);
                        max_end = std::max(max_end, end);
                    }
                }
            }
            if (min_start != 0 || max_end != values->length()) {
                ValidateArrowValidityBitmap(
                    *values->data(), "CanonicalizeArrowVariants: list child");
                target_values = values->Slice(min_start, max_end - min_start);
                value_base = min_start;
                cropped_values = true;
            }
        }
        auto canonical_values =
            CanonicalizeArrowVariants(target_values, discard_null_list_payload);

        // Fast path: already canonical LIST with canonical offsets and inner
        // unchanged -> return as-is. Rebuild when a nested list/FSL child was
        // cropped so off-slice rows are excluded from the returned array.
        const bool must_rebuild_for_crop =
            cropped_values && is_nested_list_type(values->type_id());
        if (tid == arrow::Type::LIST && !compacted && !must_rebuild_for_crop &&
            has_canonical_offsets &&
            canonical_values.get() == target_values.get()) {
            return array;
        }

        // Rebuild offsets + slice canonical values per row
        arrow::Int32Builder offset_builder;
        if (auto _st = offset_builder.Reserve(array->length() + 1); !_st.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(_st),
                      "offset reserve");
        }
        std::vector<std::shared_ptr<arrow::Array>> slices;
        int32_t cur = 0;
        if (auto _st = offset_builder.Append(0); !_st.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(_st),
                      "offset append");
        }
        for (int64_t i = 0; i < array->length(); ++i) {
            if (!array->IsNull(i)) {
                auto [s, e] = ranges[i];
                int64_t len = e - s;
                if (len > INT32_MAX - cur) {
                    ThrowInfo(
                        ErrorCode::DataFormatBroken,
                        "CanonicalizeArrowVariants: int32 offset overflow");
                }
                if (len > 0) {
                    slices.push_back(
                        canonical_values->Slice(s - value_base, len));
                    cur += static_cast<int32_t>(len);
                }
            }
            if (auto _st = offset_builder.Append(cur); !_st.ok()) {
                ThrowInfo(milvus::storage::ArrowStatusToErrorCode(_st),
                          "offset append");
            }
        }
        std::shared_ptr<arrow::Array> offsets_arr;
        if (auto _st = offset_builder.Finish(&offsets_arr); !_st.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(_st),
                      "offset finish");
        }

        std::shared_ptr<arrow::Array> concat_values;
        if (slices.empty()) {
            if (array->length() == 0 && !compacted) {
                concat_values = canonical_values;
            } else {
                auto empty =
                    arrow::MakeArrayOfNull(canonical_values->type(), 0);
                if (!empty.ok()) {
                    ThrowInfo(milvus::storage::ArrowStatusToErrorCode(empty),
                              "empty values");
                }
                concat_values = *empty;
            }
        } else {
            auto concat = arrow::Concatenate(slices);
            if (!concat.ok()) {
                ThrowInfo(milvus::storage::ArrowStatusToErrorCode(concat),
                          "concat: " + concat.status().ToString());
            }
            concat_values = *concat;
        }

        auto offsets_buf =
            std::static_pointer_cast<arrow::Int32Array>(offsets_arr)->values();
        return std::make_shared<arrow::ListArray>(
            arrow::list(
                array->type()->field(0)->WithType(canonical_values->type())),
            array->length(),
            offsets_buf,
            concat_values,
            RebuildNullBitmap(array),
            array->null_count(),
            0);
    }

    // FIXED_SIZE_LIST: recurse into visible values only (layout already
    // canonical)
    if (tid == arrow::Type::FIXED_SIZE_LIST) {
        auto fsl = std::static_pointer_cast<arrow::FixedSizeListArray>(array);
        ValidateFixedSizeListLayout(*fsl, "CanonicalizeArrowVariants");
        auto inner = fsl->values();
        ValidateArrowValidityBitmap(
            *inner->data(), "CanonicalizeArrowVariants: fixed_size_list child");
        auto fsl_type =
            std::static_pointer_cast<arrow::FixedSizeListType>(fsl->type());
        const int64_t list_size = fsl_type->list_size();
        const int64_t child_offset =
            fsl->length() == 0 ? 0 : fsl->offset() * list_size;
        const int64_t child_length = fsl->length() * list_size;
        const bool cropped_inner =
            child_offset != 0 || inner->length() != child_length;
        auto target_inner =
            cropped_inner ? inner->Slice(child_offset, child_length) : inner;
        auto canonical_inner =
            CanonicalizeArrowVariants(target_inner, discard_null_list_payload);
        const auto inner_tid = inner->type_id();
        const bool nested_inner = inner_tid == arrow::Type::LIST ||
                                  inner_tid == arrow::Type::LARGE_LIST ||
                                  inner_tid == arrow::Type::LIST_VIEW ||
                                  inner_tid == arrow::Type::FIXED_SIZE_LIST;
        if (canonical_inner.get() == target_inner.get() &&
            !(cropped_inner && nested_inner)) {
            return array;
        }
        return std::make_shared<arrow::FixedSizeListArray>(
            arrow::fixed_size_list(
                fsl_type->value_field()->WithType(canonical_inner->type()),
                fsl_type->list_size()),
            fsl->length(),
            canonical_inner,
            RebuildNullBitmap(fsl),
            fsl->null_count(),
            0);
    }

    return array;
}

arrow::ArrayVector
ConvertWKTStringArrayToWKBBinary(const arrow::ArrayVector& arrays) {
    arrow::ArrayVector result;
    result.reserve(arrays.size());

    // Scoped GEOS context: InitGEOSContext throws a retriable
    // MemAllocateFailed on OOM (GEOS_init_r never returns nullptr -- see the
    // helper's comment), and the RAII guard releases the context on every
    // exit -- the throwing Geometry(ctx, wkt) constructor on malformed WKT
    // and the arrow-status AssertInfo calls below would otherwise skip a
    // trailing GEOS_finish_r and leak one context per failure.
    ScopedGeosResources geos("WKT to WKB conversion");
    GEOSContextHandle_t ctx = geos.ctx;

    for (const auto& arr : arrays) {
        const auto tid = arr->type_id();
        if (tid != arrow::Type::STRING && tid != arrow::Type::LARGE_STRING &&
            tid != arrow::Type::STRING_VIEW) {
            result.push_back(arr);
            continue;
        }
        auto get_string = [&](int64_t i) -> std::string {
            if (tid == arrow::Type::STRING) {
                return std::static_pointer_cast<arrow::StringArray>(arr)
                    ->GetString(i);
            }
            if (tid == arrow::Type::LARGE_STRING) {
                return std::static_pointer_cast<arrow::LargeStringArray>(arr)
                    ->GetString(i);
            }
            auto sv =
                std::static_pointer_cast<arrow::StringViewArray>(arr)->GetView(
                    i);
            return std::string(sv.data(), sv.size());
        };
        arrow::BinaryBuilder builder;
        auto status = builder.Reserve(arr->length());
        if (!status.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                      "BinaryBuilder reserve failed: " + status.ToString());
        }
        for (int64_t i = 0; i < arr->length(); ++i) {
            if (arr->IsNull(i)) {
                status = builder.AppendNull();
                if (!status.ok()) {
                    ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                              "AppendNull failed");
                }
                continue;
            }
            auto wkt = get_string(i);
            Geometry geom(ctx, wkt.c_str());
            auto wkb = geom.to_wkb_string();
            status = builder.Append(wkb);
            if (!status.ok()) {
                ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                          "Append WKB failed");
            }
        }
        std::shared_ptr<arrow::Array> wkb_array;
        status = builder.Finish(&wkb_array);
        if (!status.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                      "BinaryBuilder finish failed");
        }
        result.push_back(wkb_array);
    }

    return result;
}

arrow::ArrayVector
ConvertTimestampToInt64(const arrow::ArrayVector& arrays) {
    arrow::ArrayVector result;
    result.reserve(arrays.size());
    for (const auto& arr : arrays) {
        if (arr->type_id() != arrow::Type::TIMESTAMP) {
            result.push_back(arr);
            continue;
        }
        auto ts_arr = std::static_pointer_cast<arrow::TimestampArray>(arr);
        auto ts_type =
            std::static_pointer_cast<arrow::TimestampType>(arr->type());
        auto unit = ts_type->unit();
        arrow::Int64Builder builder;
        auto status = builder.Reserve(ts_arr->length());
        if (!status.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                      "Int64Builder reserve failed");
        }
        for (int64_t i = 0; i < ts_arr->length(); i++) {
            if (ts_arr->IsNull(i)) {
                status = builder.AppendNull();
            } else {
                status = builder.Append(
                    ConvertToMicroseconds(ts_arr->Value(i), unit));
            }
            if (!status.ok()) {
                ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                          "Int64Builder append failed");
            }
        }
        std::shared_ptr<arrow::Array> int_array;
        status = builder.Finish(&int_array);
        if (!status.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                      "Int64Builder finish failed");
        }
        result.push_back(std::move(int_array));
    }
    return result;
}

std::optional<DataType>
ArrowListElementTypeToMilvus(
    const std::shared_ptr<arrow::DataType>& arrow_type) {
    switch (arrow_type->id()) {
        case arrow::Type::BOOL:
            return DataType::BOOL;
        case arrow::Type::INT8:
            return DataType::INT8;
        case arrow::Type::INT16:
            return DataType::INT16;
        case arrow::Type::INT32:
            return DataType::INT32;
        case arrow::Type::INT64:
            return DataType::INT64;
        case arrow::Type::FLOAT:
            return DataType::FLOAT;
        case arrow::Type::DOUBLE:
            return DataType::DOUBLE;
        case arrow::Type::STRING:
        case arrow::Type::LARGE_STRING:
        case arrow::Type::STRING_VIEW:
            return DataType::STRING;
        default:
            return std::nullopt;
    }
}

bool
IsCompatibleArrayElementType(DataType actual_type, DataType expected_type) {
    if (actual_type == expected_type) {
        return true;
    }
    return actual_type == DataType::STRING && IsStringDataType(expected_type);
}

DataType
ArrowListElementTypeToMilvus(const std::shared_ptr<arrow::Array>& values,
                             const FieldMeta& field_meta) {
    auto data_type = ArrowListElementTypeToMilvus(values->type());
    if (!data_type.has_value()) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "unsupported array element arrow type{}: {}",
                  FieldErrorSuffix(field_meta),
                  values->type()->ToString());
    }
    return data_type.value();
}

bool
IsCompatibleArrayElementArrowType(
    const std::shared_ptr<arrow::DataType>& actual_type,
    DataType expected_type) {
    const auto actual_data_type = ArrowListElementTypeToMilvus(actual_type);
    return actual_data_type.has_value() &&
           IsCompatibleArrayElementType(actual_data_type.value(),
                                        expected_type);
}

DataType
TypeSchemaArrayElementType(const proto::schema::TypeSchema& type) {
    AssertInfo(type.has_array_element(),
               "nested ARRAY type schema is missing an array element");
    const auto& element = type.array_element();
    if (element.has_array_element()) {
        return DataType::ARRAY;
    }
    AssertInfo(element.has_leaf_type(),
               "nested ARRAY type schema is missing a leaf type");
    return DataType(element.leaf_type());
}

proto::schema::ScalarField
ArrowNestedListToScalarFieldProto(
    const std::shared_ptr<arrow::ListArray>& list_array,
    int64_t row_index,
    const proto::schema::TypeSchema& type,
    const FieldMeta& field_meta) {
    const auto expected_element_type = TypeSchemaArrayElementType(type);
    const auto values = list_array->values();
    if (expected_element_type != DataType::ARRAY) {
        const auto actual_element_type =
            ArrowListElementTypeToMilvus(values, field_meta);
        if (!IsCompatibleArrayElementType(actual_element_type,
                                          expected_element_type)) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "array element type mismatch{}, expected {}, actual {}",
                      FieldErrorSuffix(field_meta),
                      expected_element_type,
                      actual_element_type);
        }
        const auto start = list_array->value_offset(row_index);
        const auto end = list_array->value_offset(row_index + 1);
        // TODO(local-format): Preserve nullable scalar leaves when completing
        // native Vortex nested ARRAY normalization; keep Raw behavior unchanged.
        return ArrowListToScalarFieldProto(list_array, row_index, false);
    }

    if (values->type_id() != arrow::Type::LIST) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "nested array element type mismatch{}, expected Arrow "
                  "list, actual {}",
                  FieldErrorSuffix(field_meta),
                  values->type()->ToString());
    }
    const auto nested = std::static_pointer_cast<arrow::ListArray>(values);
    const auto& child_type = type.array_element();

    proto::schema::ScalarField result;
    auto* data = result.mutable_array_data();
    data->set_element_type(static_cast<proto::schema::DataType>(
        TypeSchemaArrayElementType(child_type)));
    const auto start = list_array->value_offset(row_index);
    const auto end = list_array->value_offset(row_index + 1);
    data->mutable_data()->Reserve(static_cast<int>(end - start));
    for (auto index = start; index < end; ++index) {
        auto* child = data->add_data();
        if (nested->IsNull(index)) {
            if (!child_type.nullable()) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "non-nullable nested array{} contains null row {}",
                          FieldErrorSuffix(field_meta),
                          index);
            }
            continue;
        }
        *child = ArrowNestedListToScalarFieldProto(
            nested, index, child_type, field_meta);
    }
    return result;
}

arrow::ArrayVector
ConvertListToProtobufBinary(const arrow::ArrayVector& arrays,
                            DataType element_type,
                            const FieldMeta& field_meta,
                            bool preserve_element_validity) {
    arrow::ArrayVector result;
    result.reserve(arrays.size());
    for (const auto& arr : arrays) {
        if (arr->type_id() != arrow::Type::LIST) {
            result.push_back(arr);
            continue;
        }
        auto list_arr = std::static_pointer_cast<arrow::ListArray>(arr);
        const auto nested = field_meta.is_nested_array();
        if (nested) {
            if (!(element_type == DataType::ARRAY)) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "nested ARRAY{} must have ARRAY element type, got {}",
                          FieldErrorSuffix(field_meta),
                          element_type);
            }
        } else {
            const auto actual_element_type =
                ArrowListElementTypeToMilvus(list_arr->values(), field_meta);
            if (!(IsCompatibleArrayElementType(actual_element_type,
                                               element_type))) {
                ThrowInfo(
                    ErrorCode::DataFormatBroken,
                    "array element type mismatch{}, expected {}, actual {}",
                    FieldErrorSuffix(field_meta),
                    element_type,
                    actual_element_type);
            }
        }
        arrow::BinaryBuilder builder;
        auto status = builder.Reserve(list_arr->length());
        if (!status.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                      "BinaryBuilder reserve failed");
        }
        for (int64_t i = 0; i < list_arr->length(); i++) {
            if (list_arr->IsNull(i)) {
                status = builder.AppendNull();
            } else {
                proto::schema::ScalarField proto;
                if (nested) {
                    proto = ArrowNestedListToScalarFieldProto(
                        list_arr,
                        i,
                        field_meta.get_array_type_schema(),
                        field_meta);
                } else {
                    proto = ArrowListToScalarFieldProto(
                        list_arr,
                        i,
                        preserve_element_validity &&
                            field_meta.is_element_nullable());
                }
                std::string serialized;
                proto.SerializeToString(&serialized);
                status = builder.Append(serialized);
            }
            if (!status.ok()) {
                ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                          "BinaryBuilder append failed");
            }
        }
        std::shared_ptr<arrow::Array> bin_array;
        status = builder.Finish(&bin_array);
        if (!status.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                      "BinaryBuilder finish failed");
        }
        result.push_back(std::move(bin_array));
    }
    return result;
}

arrow::ArrayVector
NormalizeVectorArrays(const arrow::ArrayVector& arrays,
                      DataType data_type,
                      int64_t dim,
                      bool nullable,
                      const FieldMeta& field_meta) {
    if (arrays.empty()) {
        return arrays;
    }

    arrow::ArrayVector result;
    result.reserve(arrays.size());
    for (const auto& array : arrays) {
        auto type_id = array->type_id();
        if (type_id == arrow::Type::BINARY && nullable) {
            ValidateBinaryVectorWidth(
                array, data_type, static_cast<int>(dim), field_meta);
            result.push_back(array);
            continue;
        }

        arrow::ArrayVector fsb;
        if (type_id == arrow::Type::FIXED_SIZE_BINARY) {
            ValidateFixedSizeBinaryVectorWidth(
                array, data_type, static_cast<int>(dim), field_meta);
            fsb.push_back(array);
        } else {
            fsb = NormalizeVectorArraysToFixedSizeBinary(
                {array}, data_type, static_cast<int>(dim), field_meta);
        }

        if (nullable) {
            auto binary = ConvertFixedSizeBinaryToBinary(fsb);
            result.push_back(binary[0]);
        } else {
            result.push_back(fsb[0]);
        }
    }
    return result;
}

arrow::ArrayVector
NormalizeVectorArrayInner(const arrow::ArrayVector& arrays,
                          DataType element_type,
                          int64_t dim,
                          const FieldMeta& field_meta) {
    arrow::ArrayVector result;
    result.reserve(arrays.size());
    for (const auto& arr : arrays) {
        if (arr->type_id() != arrow::Type::LIST) {
            result.push_back(arr);
            continue;
        }
        auto list_arr = std::static_pointer_cast<arrow::ListArray>(arr);
        ValidateArrowValidityBitmap(
            *list_arr->data(),
            fmt::format("VECTOR_ARRAY list{}", FieldErrorSuffix(field_meta)));
        auto values = list_arr->values();
        if (values == nullptr) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "VECTOR_ARRAY list{} has no child values",
                      FieldErrorSuffix(field_meta));
        }
        if (!(field_meta.is_nullable() || list_arr->null_count() == 0)) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "VECTOR_ARRAY does not support null rows");
        }
        if (values->type_id() == arrow::Type::FIXED_SIZE_BINARY) {
            ValidateFixedSizeBinaryVectorWidth(
                values, element_type, static_cast<int>(dim), field_meta);
            result.push_back(arr);
            continue;
        }
        const int64_t n = list_arr->length();
        int64_t start = 0;
        int64_t end = 0;
        if (n > 0) {
            start = list_arr->value_offset(0);
            end = list_arr->value_offset(n);
            if (start < 0 || end < start || end > values->length()) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "VECTOR_ARRAY list offsets out of bounds{}",
                          FieldErrorSuffix(field_meta));
            }
        }
        const bool cropped = (start != 0 || end != values->length());
        if (cropped) {
            ValidateArrowValidityBitmap(
                *values->data(),
                fmt::format("VECTOR_ARRAY list child{}",
                            FieldErrorSuffix(field_meta)));
        }
        auto target_values =
            cropped ? values->Slice(start, end - start) : values;
        auto normalized = NormalizeVectorArraysToFixedSizeBinary(
            {target_values}, element_type, static_cast<int>(dim), field_meta);
        const bool can_reuse_offsets =
            !cropped &&
            (n > 0 || (list_arr->value_offsets() != nullptr &&
                       list_arr->value_offsets()->data() != nullptr &&
                       list_arr->value_offsets()->size() >=
                           static_cast<int64_t>(sizeof(int32_t))));
        if (can_reuse_offsets) {
            auto rebuilt_data = arrow::ArrayData::Make(
                arrow::list(normalized[0]->type()),
                n,
                {list_arr->null_bitmap(), list_arr->value_offsets()},
                {normalized[0]->data()},
                list_arr->null_count(),
                list_arr->offset());
            result.push_back(arrow::MakeArray(rebuilt_data));
            continue;
        }
        auto offsets_result = arrow::AllocateBuffer((n + 1) * sizeof(int32_t));
        if (!offsets_result.ok()) {
            ThrowInfo(milvus::storage::ArrowStatusToErrorCode(offsets_result),
                      "Failed to allocate vector array offsets buffer");
        }
        auto offsets_buf = std::move(*offsets_result);
        auto* out_offsets =
            reinterpret_cast<int32_t*>(offsets_buf->mutable_data());
        if (n == 0) {
            out_offsets[0] = 0;
        } else {
            for (int64_t i = 0; i <= n; ++i) {
                const int64_t rel = list_arr->value_offset(i) - start;
                if (rel < 0 || rel > end - start) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "VECTOR_ARRAY list offsets out of bounds{}",
                              FieldErrorSuffix(field_meta));
                }
                out_offsets[i] = static_cast<int32_t>(rel);
            }
        }
        auto rebuilt_data = arrow::ArrayData::Make(
            arrow::list(normalized[0]->type()),
            n,
            {RebuildNullBitmap(list_arr), std::move(offsets_buf)},
            {normalized[0]->data()},
            list_arr->null_count(),
            /*offset=*/0);
        result.push_back(arrow::MakeArray(rebuilt_data));
    }
    return result;
}

// --- Tier 2: Per-consumer entry points ---

// FieldMeta overload: extracts parameters and delegates.
std::shared_ptr<arrow::Array>
NormalizeExternalArrow(const std::shared_ptr<arrow::Array>& array,
                       const FieldMeta& field_meta,
                       bool preserve_array_element_validity,
                       std::string_view physical_column_name) {
    auto dt = field_meta.get_data_type();
    int64_t dim = (IsVectorDataType(dt) && !IsSparseFloatVectorDataType(dt))
                      ? field_meta.get_dim()
                      : 0;
    auto element_type = IsVectorArrayDataType(dt) || IsArrayDataType(dt)
                            ? field_meta.get_element_type()
                            : DataType::NONE;
    return NormalizeExternalArrowByType(array,
                                        dt,
                                        dim,
                                        field_meta.is_nullable(),
                                        element_type,
                                        field_meta,
                                        preserve_array_element_validity,
                                        physical_column_name);
}

// Load path: batch wrapper.
arrow::ArrayVector
NormalizeArrowForChunkWriter(const arrow::ArrayVector& arrays,
                             const FieldMeta& field_meta,
                             std::string_view physical_column_name) {
    if (arrays.empty()) {
        return arrays;
    }
    arrow::ArrayVector result;
    result.reserve(arrays.size());
    for (const auto& arr : arrays) {
        result.push_back(NormalizeExternalArrow(
            arr, field_meta, false, physical_column_name));
    }
    return result;
}

std::shared_ptr<arrow::DataType>
ExpectedScalarArrowType(DataType data_type) {
    switch (data_type) {
        case DataType::BOOL:
            return arrow::boolean();
        case DataType::INT8:
            return arrow::int8();
        case DataType::INT16:
            return arrow::int16();
        case DataType::INT32:
            return arrow::int32();
        case DataType::INT64:
            return arrow::int64();
        case DataType::FLOAT:
            return arrow::float32();
        case DataType::DOUBLE:
            return arrow::float64();
        default:
            return nullptr;
    }
}

void
ValidateScalarArrowType(DataType data_type,
                        const std::shared_ptr<arrow::Array>& array,
                        const FieldMeta& field_meta) {
    auto expected_type = ExpectedScalarArrowType(data_type);
    if (expected_type == nullptr) {
        return;
    }
    if (!(array->type()->Equals(*expected_type))) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "field type mismatch{}, expected Arrow {}, actual Arrow {}",
                  FieldErrorSuffix(field_meta),
                  expected_type->ToString(),
                  array->type()->ToString());
    }
}

void
AssertExternalArrowType(const std::shared_ptr<arrow::Array>& array,
                        const std::string& expected,
                        const FieldMeta& field_meta) {
    ThrowInfo(ErrorCode::Unsupported,
              "field type mismatch{}, expected Arrow {}, actual Arrow {}",
              FieldErrorSuffix(field_meta),
              expected,
              array->type()->ToString());
}

// External sparse columns use ordinary Arrow containers. Normalize them once
// at the shared boundary used by index build, load, take and size sampling.
static std::shared_ptr<arrow::Array>
NormalizeExternalSparseVector(const std::shared_ptr<arrow::Array>& array,
                              const FieldMeta& field_meta) {
    auto invalid = [&](int64_t row, const std::string& reason) {
        ThrowInfo(DataFormatBroken,
                  "invalid external sparse vector{}, batch row {}: {}",
                  FieldErrorSuffix(field_meta),
                  row,
                  reason);
    };
    auto check_status = [&](const arrow::Status& status) {
        if (!status.ok()) {
            ThrowInfo(
                status.IsOutOfMemory() ? MemAllocateFailed : UnexpectedError,
                "building external sparse vector{}: {}",
                FieldErrorSuffix(field_meta),
                status.ToString());
        }
    };
    using SparseRow = knowhere::sparse::SparseRow<SparseValueType>;
    using Entry = std::pair<uint32_t, SparseValueType>;
    const auto element_size = static_cast<int64_t>(SparseRow::element_size());
    const auto type_id = array->type_id();
    const bool binary = type_id == arrow::Type::BINARY ||
                        type_id == arrow::Type::BINARY_VIEW ||
                        type_id == arrow::Type::LARGE_BINARY;
    if (binary && field_meta.get_external_field().empty()) {
        // Preserve the trusted internal/generated path, including variants.
        return CanonicalizeArrowVariants(array);
    }
    auto binary_view = [&](int64_t row) -> std::string_view {
        switch (type_id) {
            case arrow::Type::BINARY_VIEW:
                return std::static_pointer_cast<arrow::BinaryViewArray>(array)
                    ->GetView(row);
            case arrow::Type::LARGE_BINARY:
                return std::static_pointer_cast<arrow::LargeBinaryArray>(array)
                    ->GetView(row);
            default:
                return std::static_pointer_cast<arrow::BinaryArray>(array)
                    ->GetView(row);
        }
    };
    std::shared_ptr<arrow::Array> indices, values;
    std::shared_ptr<arrow::Array> index_lists, value_lists;
    std::shared_ptr<arrow::MapArray> map;
    auto list_values = [&](const std::shared_ptr<arrow::Array>& list) {
        if (list->type_id() == arrow::Type::LIST) {
            return std::static_pointer_cast<arrow::ListArray>(list)->values();
        }
        if (list->type_id() == arrow::Type::LARGE_LIST) {
            return std::static_pointer_cast<arrow::LargeListArray>(list)
                ->values();
        }
        invalid(-1, "indices and values must be list or large_list arrays");
        return std::shared_ptr<arrow::Array>{};
    };
    if (array->type_id() == arrow::Type::MAP) {
        map = std::static_pointer_cast<arrow::MapArray>(array);
        indices = map->keys();
        values = map->items();
    } else if (array->type_id() == arrow::Type::STRUCT) {
        auto st = std::static_pointer_cast<arrow::StructArray>(array);
        index_lists = st->GetFieldByName("indices");
        value_lists = st->GetFieldByName("values");
        if (st->num_fields() != 2 || !index_lists || !value_lists) {
            invalid(-1, "struct must contain exactly 'indices' and 'values'");
        }
        indices = list_values(index_lists);
        values = list_values(value_lists);
    } else if (!binary) {
        AssertExternalArrowType(
            array, "binary, map or struct<indices, values>", field_meta);
    }
    const auto index_type = indices ? indices->type_id() : arrow::Type::NA;
    if (!binary && index_type != arrow::Type::INT32 &&
        index_type != arrow::Type::UINT32 && index_type != arrow::Type::INT64 &&
        index_type != arrow::Type::UINT64) {
        invalid(-1, "indices must be int32, uint32, int64 or uint64");
    }
    const auto value_type = values ? values->type_id() : arrow::Type::NA;
    if (!binary && value_type != arrow::Type::FLOAT &&
        value_type != arrow::Type::DOUBLE) {
        invalid(-1, "values must be float32 or float64");
    }
    auto list_range = [](const std::shared_ptr<arrow::Array>& list,
                         int64_t row) -> std::pair<int64_t, int64_t> {
        if (list->type_id() == arrow::Type::LIST) {
            auto a = std::static_pointer_cast<arrow::ListArray>(list);
            return {a->value_offset(row), a->value_length(row)};
        }
        auto a = std::static_pointer_cast<arrow::LargeListArray>(list);
        return {a->value_offset(row), a->value_length(row)};
    };

    struct RowRange {
        int64_t count = 0;
        int64_t index_start = 0;
        int64_t value_start = 0;
        const uint8_t* bytes = nullptr;
    };
    auto row_range = [&](int64_t row) -> RowRange {
        if (binary) {
            auto bytes = binary_view(row);
            if (bytes.size() % element_size != 0) {
                invalid(row, "Invalid size for sparse row data");
            }
            return {static_cast<int64_t>(bytes.size() / element_size),
                    0,
                    0,
                    reinterpret_cast<const uint8_t*>(bytes.data())};
        }
        if (map) {
            return {map->value_length(row),
                    map->value_offset(row),
                    map->value_offset(row)};
        }
        const bool indices_null = index_lists->IsNull(row);
        const bool values_null = value_lists->IsNull(row);
        if (indices_null && values_null) {
            return {};  // A present struct with two null lists is empty.
        }
        if (indices_null || values_null) {
            invalid(row, "indices or values is null in a valid row");
        }
        auto [start, size] = list_range(index_lists, row);
        auto [other_start, other_size] = list_range(value_lists, row);
        if (size != other_size) {
            invalid(row, "indices and values have different lengths");
        }
        return {size, start, other_start};
    };
    auto read_entry =
        [&](int64_t row, const RowRange& range, int64_t j) -> Entry {
        if (binary) {
            uint32_t index;
            SparseValueType value;
            const auto* bytes = range.bytes + j * element_size;
            std::memcpy(&index, bytes, sizeof(index));
            std::memcpy(&value, bytes + sizeof(index), sizeof(value));
            return {index, value};
        }
        const auto i = range.index_start + j;
        const auto v = range.value_start + j;
        if (indices->IsNull(i) || values->IsNull(v)) {
            invalid(row, "null index or weight");
        }
        uint64_t index = 0;
        switch (index_type) {
            case arrow::Type::INT32:
                index =
                    std::static_pointer_cast<arrow::Int32Array>(indices)->Value(
                        i);
                break;
            case arrow::Type::UINT32:
                index = std::static_pointer_cast<arrow::UInt32Array>(indices)
                            ->Value(i);
                break;
            case arrow::Type::INT64:
                index =
                    std::static_pointer_cast<arrow::Int64Array>(indices)->Value(
                        i);
                break;
            case arrow::Type::UINT64:
                index = std::static_pointer_cast<arrow::UInt64Array>(indices)
                            ->Value(i);
                break;
            default:
                break;  // Types were checked before processing any rows.
        }
        // Negative signed values become large uint64 values and fail here.
        if (index >= std::numeric_limits<uint32_t>::max()) {
            invalid(row, "index must be in [0, 2^32-1)");
        }
        double value =
            value_type == arrow::Type::FLOAT
                ? std::static_pointer_cast<arrow::FloatArray>(values)->Value(v)
                : std::static_pointer_cast<arrow::DoubleArray>(values)->Value(
                      v);
        if (!std::isfinite(value) || value < 0 ||
            value > std::numeric_limits<float>::max()) {
            invalid(row, "weight must be finite, non-negative and fit float32");
        }
        return {static_cast<uint32_t>(index),
                static_cast<SparseValueType>(value)};
    };
    auto row_is_sorted = [&](int64_t row, const RowRange& range) {
        bool sorted = true;
        if (binary) {
            if (const auto* error = ValidateSparseRow(
                    range.bytes, range.count * element_size, true, &sorted)) {
                invalid(row, error);
            }
        } else {
            uint32_t previous = 0;
            for (int64_t j = 0; j < range.count; ++j) {
                auto [index, value] = read_entry(row, range, j);
                if (j > 0 && index <= previous) {
                    sorted = false;
                }
                previous = index;
            }
        }
        return sorted;
    };

    // Preflight without per-row allocations: validate values, size the output
    // and find the largest sort buffer. Recheck ordering when encoding a mixed
    // batch instead of retaining an unbounded array of row descriptors.
    int64_t output_bytes = 0;
    int64_t max_count = 0;
    int64_t max_unsorted_count = 0;
    bool all_sorted = true;
    for (int64_t row = 0; row < array->length(); ++row) {
        if (array->IsNull(row)) {
            if (!field_meta.is_nullable()) {
                invalid(row, "null in a non-nullable field");
            }
            continue;
        }
        auto range = row_range(row);
        if (range.count >
            (arrow::BinaryBuilder::memory_limit() - output_bytes) /
                element_size) {
            ThrowInfo(InsufficientResource,
                      "external sparse vector batch exceeds binary capacity{}",
                      FieldErrorSuffix(field_meta));
        }
        output_bytes += range.count * element_size;
        max_count = std::max(max_count, range.count);
        if (!row_is_sorted(row, range)) {
            all_sorted = false;
            max_unsorted_count = std::max(max_unsorted_count, range.count);
        }
    }
    if (type_id == arrow::Type::BINARY && all_sorted) {
        return array;
    }

    const auto block_count =
        std::min<int64_t>(binary ? max_unsorted_count : max_count, 1024);
    auto padded_bytes = [](uint64_t bytes) {
        constexpr uint64_t alignment = arrow::kDefaultBufferAlignment;
        return SaturatingAdd(bytes, alignment - 1) / alignment * alignment;
    };
    const auto rows =
        std::max<uint64_t>(array->length(), arrow::kMinBuilderCapacity);
    const auto offset_bytes = padded_bytes(SaturatingMultiply(
        SaturatingAdd(rows, uint64_t{1}), uint64_t{sizeof(int32_t)}));
    // Charge both offset buffers conservatively: Finish may shrink the reserved
    // buffer. Account for Arrow padding, validity bits, sort scratch and encoding
    // scratch. Source buffers and allocator bookkeeping are not owned here.
    uint64_t required_bytes = padded_bytes(output_bytes);
    required_bytes = SaturatingAdd(
        required_bytes, SaturatingMultiply(offset_bytes, uint64_t{2}));
    required_bytes =
        SaturatingAdd(required_bytes, padded_bytes((rows + 7) / 8));
    required_bytes = SaturatingAdd(
        required_bytes, uint64_t(max_unsorted_count) * sizeof(Entry));
    required_bytes =
        SaturatingAdd(required_bytes, uint64_t(block_count) * element_size);
    const auto budget = GetExternalSparseConversionMemoryLimit();
    if (required_bytes > static_cast<uint64_t>(budget)) {
        // This conversion size is unsupported under the configured limit.
        // Unsupported terminates index tasks; ConfigInvalid would retry them.
        // Actual allocation failures remain transient MemAllocateFailed errors.
        ThrowInfo(Unsupported,
                  "external sparse vector conversion{} requires {} bytes, "
                  "budget {} bytes "
                  "(common.storage.externalSparseVector.conversionMemoryLimit)",
                  FieldErrorSuffix(field_meta),
                  required_bytes,
                  budget);
    }

    // Reserve each buffer once, after validation and admission. In particular,
    // no whole-row scratch is allocated for ordered Map/Struct inputs.
    std::vector<Entry> entries;
    entries.reserve(max_unsorted_count);
    SparseRow block(block_count);
    arrow::BinaryBuilder builder;
    check_status(builder.Reserve(array->length()));
    check_status(builder.ReserveData(output_bytes));
    auto append_row = [&](int64_t count, auto&& entry_at) {
        check_status(builder.AppendEmptyValue());
        for (int64_t offset = 0; offset < count; offset += block_count) {
            const auto length = std::min(block_count, count - offset);
            for (int64_t j = 0; j < length; ++j) {
                auto [index, value] = entry_at(offset + j);
                block.set_at(j, index, value);
            }
            check_status(builder.ExtendCurrent(
                static_cast<const uint8_t*>(block.data()),
                static_cast<int32_t>(length * element_size)));
        }
    };
    for (int64_t row = 0; row < array->length(); ++row) {
        if (array->IsNull(row)) {
            check_status(builder.AppendNull());
            continue;
        }
        auto range = row_range(row);
        if (all_sorted || row_is_sorted(row, range)) {
            if (binary) {
                check_status(builder.Append(binary_view(row)));
            } else {
                append_row(range.count, [&](int64_t j) {
                    return read_entry(row, range, j);
                });
            }
            continue;
        }
        entries.clear();
        for (int64_t j = 0; j < range.count; ++j) {
            entries.push_back(read_entry(row, range, j));
        }
        std::sort(
            entries.begin(), entries.end(), [](const auto& a, const auto& b) {
                return a.first < b.first;
            });
        for (size_t j = 1; j < entries.size(); ++j) {
            if (entries[j - 1].first == entries[j].first) {
                invalid(row, "duplicate index");
            }
        }
        append_row(range.count, [&](int64_t j) { return entries[j]; });
    }
    std::shared_ptr<arrow::Array> result;
    check_status(builder.Finish(&result));
    return result;
}

// Validate untrusted native-list projections without materializing a second
// copy just for refresh sampling. Chunk builders still validate their buffers.
static void
ValidateProjectedArray(const std::shared_ptr<arrow::Array>& array,
                       const proto::schema::TypeSchema& type,
                       const FieldMeta& field_meta) {
    if (!type.nullable() && array->null_count() != 0) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "non-nullable Struct child contains null values{}",
                  FieldErrorSuffix(field_meta));
    }
    if (type.has_array_element()) {
        auto list = std::dynamic_pointer_cast<arrow::ListArray>(array);
        if (!list) {
            AssertExternalArrowType(array, "list", field_meta);
        }
        ValidateProjectedArray(
            list->values(), type.array_element(), field_meta);
    } else {
        auto expected = GetArrowDataType(DataType(type.leaf_type()));
        if (!array->type()->Equals(expected)) {
            AssertExternalArrowType(array, expected->ToString(), field_meta);
        }
    }
}

// Ordinary Struct parents project to the existing per-child List layout.
// Numeric snapshot columns already contain flat leaves. Physical identity lets
// us reject malformed ordinary parents without rejecting those snapshot leaves.
static std::shared_ptr<arrow::Array>
ProjectExternalStructColumn(const std::shared_ptr<arrow::Array>& input,
                            const FieldMeta& field_meta,
                            std::string_view physical_column_name) {
    auto logical_parent = GetStructNameForArrayField(field_meta);
    if (!field_meta.is_external_field() || !logical_parent.has_value()) {
        return input;
    }
    auto external_path =
        ParseStructSubFieldPath(field_meta.get_external_field());
    const std::string parent_name = external_path.has_value()
                                        ? external_path->first
                                        : logical_parent.value();
    const std::string child_name =
        external_path.has_value() ? external_path->second
                                  : field_meta.get_name().get().substr(
                                        logical_parent->size() + 1,
                                        field_meta.get_name().get().size() -
                                            logical_parent->size() - 2);
    if (!input) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "missing Struct column {}",
                  parent_name);
    }
    const auto tid = input->type_id();
    const auto& children = input->data()->child_data;
    const bool list_of_struct =
        (tid == arrow::Type::LIST || tid == arrow::Type::LARGE_LIST ||
         tid == arrow::Type::LIST_VIEW ||
         tid == arrow::Type::FIXED_SIZE_LIST) &&
        children.size() == 1 && children.front() &&
        children.front()->type->id() == arrow::Type::STRUCT;
    if (physical_column_name != parent_name && tid != arrow::Type::STRUCT &&
        !list_of_struct) {
        return input;
    }
    ValidateArrowValidityBitmap(*input->data(), "projecting external Struct");
    if (tid == arrow::Type::FIXED_SIZE_LIST) {
        auto fsl = std::static_pointer_cast<arrow::FixedSizeListArray>(input);
        ValidateFixedSizeListLayout(*fsl, "projecting external Struct");
    }
    auto valid = input->ValidateFull();
    if (!valid.ok()) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "invalid Struct source{}: {}",
                  FieldErrorSuffix(field_meta),
                  valid.ToString());
    }
    std::shared_ptr<arrow::StructArray> objects;
    std::vector<std::pair<int64_t, int64_t>> ranges;
    auto collect = [&](const auto& list) {
        objects = std::dynamic_pointer_cast<arrow::StructArray>(list->values());
        if (objects) {
            ranges.reserve(list->length());
            for (int64_t row = 0; row < list->length(); ++row) {
                ranges.emplace_back(
                    list->value_offset(row),
                    list->IsNull(row) ? 0 : list->value_length(row));
            }
        }
    };
    switch (input->type_id()) {
        case arrow::Type::STRUCT:
            objects = std::static_pointer_cast<arrow::StructArray>(input);
            ranges.reserve(input->length());
            for (int64_t row = 0; row < input->length(); ++row) {
                ranges.emplace_back(row, input->IsNull(row) ? 0 : 1);
            }
            break;
        case arrow::Type::LIST:
            collect(std::static_pointer_cast<arrow::ListArray>(input));
            break;
        case arrow::Type::LARGE_LIST:
            collect(std::static_pointer_cast<arrow::LargeListArray>(input));
            break;
        case arrow::Type::LIST_VIEW:
            collect(std::static_pointer_cast<arrow::ListViewArray>(input));
            break;
        case arrow::Type::FIXED_SIZE_LIST:
            collect(std::static_pointer_cast<arrow::FixedSizeListArray>(input));
            break;
        default:
            break;
    }
    if (!objects) {
        if (physical_column_name == parent_name) {
            AssertExternalArrowType(
                input, "struct or list<struct>", field_meta);
        }
        return input;
    }
    auto child = objects->GetFieldByName(child_name);
    if (!child) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "Struct {} child '{}' not found",
                  parent_name,
                  child_name);
    }
    auto check = [](const arrow::Status& status) {
        if (!status.ok()) {
            ThrowInfo(ArrowStatusToErrorCode(status),
                      "projecting external Struct: {}",
                      status.ToString());
        }
    };
    arrow::Int32Builder offsets;
    check(offsets.Reserve(input->length() + 1));
    check(offsets.Append(0));
    int64_t count = 0;
    // Coalesce contiguous ranges so ordinary non-null batches are zero-copy.
    std::vector<std::pair<int64_t, int64_t>> selected;
    for (int64_t row = 0; row < input->length(); ++row) {
        const auto [start, length] = ranges[row];
        if (input->IsNull(row) && !field_meta.is_nullable()) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "non-nullable Struct {} contains null row {}",
                      parent_name,
                      row);
        }
        if (length > 0) {
            ValidateNoNullValuesInRange(
                objects, start, start + length, "Struct array");
            if (length > std::numeric_limits<int32_t>::max() - count) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Struct projection exceeds int32 offsets{}",
                          FieldErrorSuffix(field_meta));
            }
            if (!selected.empty() &&
                selected.back().first + selected.back().second == start) {
                selected.back().second += length;
            } else {
                selected.emplace_back(start, length);
            }
            count += length;
        }
        check(offsets.Append(static_cast<int32_t>(count)));
    }
    arrow::ArrayVector slices;
    slices.reserve(selected.size());
    for (const auto& [start, length] : selected) {
        slices.push_back(child->Slice(start, length));
    }
    std::shared_ptr<arrow::Array> values;
    if (slices.empty()) {
        values = child->Slice(0, 0);
    } else if (slices.size() == 1) {
        values = slices.front();
    } else {
        auto result = arrow::Concatenate(slices);
        check(result.status());
        values = result.ValueOrDie();
    }
    values = CanonicalizeArrowVariants(values, true);
    if (field_meta.get_data_type() == DataType::VECTOR_ARRAY) {
        values = NormalizeVectorArrays({values},
                                       field_meta.get_element_type(),
                                       field_meta.get_dim(),
                                       field_meta.is_element_nullable(),
                                       field_meta)
                     .front();
    } else if (!field_meta.is_element_nullable()) {
        ValidateNoNullValuesInRange(
            values, 0, values->length(), "Struct child");
    }
    std::shared_ptr<arrow::Array> offsets_array;
    check(offsets.Finish(&offsets_array));
    auto result = arrow::ListArray::FromArrays(*offsets_array,
                                               *values,
                                               arrow::default_memory_pool(),
                                               RebuildNullBitmap(input),
                                               input->null_count());
    check(result.status());
    auto projected = result.ValueOrDie();
    if (field_meta.get_data_type() == DataType::ARRAY &&
        field_meta.is_native_list_array()) {
        ValidateProjectedArray(
            projected, field_meta.get_array_type_schema(), field_meta);
    }
    return projected;
}

static std::shared_ptr<arrow::Array>
NormalizeExternalArrowByType(const std::shared_ptr<arrow::Array>& array_in,
                             DataType data_type,
                             int64_t dim,
                             bool nullable,
                             DataType element_type,
                             const FieldMeta& field_meta,
                             bool preserve_array_element_validity,
                             std::string_view physical_column_name) {
    // Sparse conversion must inspect the original buffers before allocating:
    // canonicalizing BinaryView/LargeBinary here would bypass its budget.
    if (IsSparseFloatVectorDataType(data_type)) {
        return NormalizeExternalSparseVector(array_in, field_meta);
    }

    // Single view-variant elimination pass: STRING_VIEW/LARGE_STRING -> STRING,
    // BINARY_VIEW/LARGE_BINARY -> BINARY, LARGE_LIST/LIST_VIEW -> LIST
    // (recursive into list inner). Downstream branches only need to dispatch
    // on canonical type_ids.
    auto projected =
        ProjectExternalStructColumn(array_in, field_meta, physical_column_name);
    auto array = CanonicalizeArrowVariants(projected);
    auto type_id = array->type_id();

    if (data_type == DataType::TIMESTAMPTZ) {
        if (type_id == arrow::Type::TIMESTAMP) {
            auto result = ConvertTimestampToInt64({array});
            return result[0];
        }
        if (type_id == arrow::Type::INT64) {
            return array;
        }
        AssertExternalArrowType(array, "timestamp or int64", field_meta);
    }

    ValidateScalarArrowType(data_type, array, field_meta);

    if (field_meta.is_native_list_array()) {
        if (type_id != arrow::Type::LIST) {
            AssertExternalArrowType(array, "list", field_meta);
        }
        return array;
    }

    // Dense vectors
    if (IsVectorDataType(data_type) &&
        !IsSparseFloatVectorDataType(data_type) &&
        !IsVectorArrayDataType(data_type)) {
        if (type_id == arrow::Type::FIXED_SIZE_BINARY && !nullable) {
            ValidateFixedSizeBinaryVectorWidth(
                array, data_type, static_cast<int>(dim), field_meta);
            return array;
        }
        if (type_id == arrow::Type::BINARY && nullable) {
            ValidateBinaryVectorWidth(
                array, data_type, static_cast<int>(dim), field_meta);
            return array;
        }
        auto result = NormalizeVectorArrays(
            {array}, data_type, dim, nullable, field_meta);
        return result[0];
    }
    // VectorArray inner: List<List<scalar>> -> List<FixedSizeBinary>
    if (IsVectorArrayDataType(data_type)) {
        AssertInfo(element_type != DataType::NONE,
                   "element_type must be specified for VECTOR_ARRAY");
        if (type_id == arrow::Type::LIST) {
            if (field_meta.is_element_nullable()) {
                auto list = std::dynamic_pointer_cast<arrow::ListArray>(array);
                if (std::dynamic_pointer_cast<arrow::BinaryArray>(
                        list->values()) == nullptr) {
                    AssertExternalArrowType(array, "list<binary>", field_meta);
                }
                return array;
            }
            auto result = NormalizeVectorArrayInner(
                {array}, element_type, dim, field_meta);
            return result[0];
        }
        AssertExternalArrowType(array, "list", field_meta);
    }
    // Geometry STRING input -> WKT, convert to WKB.
    // (View/large-string variants already canonicalized to STRING above.)
    if (data_type == DataType::GEOMETRY && type_id == arrow::Type::STRING) {
        auto result = ConvertWKTStringArrayToWKBBinary({array});
        return result[0];
    }
    // Geometry BINARY input -> already WKB, no-op (issue #49353).
    if (data_type == DataType::GEOMETRY && type_id == arrow::Type::BINARY) {
        return array;
    }
    if (data_type == DataType::GEOMETRY) {
        AssertExternalArrowType(array, "string or binary", field_meta);
    }
    // JSON/VARCHAR/STRING/TEXT: String -> Binary (canonical internal repr).
    // (View/large variants already canonicalized to STRING above; issue #49352.)
    if ((IsStringDataType(data_type) || data_type == DataType::JSON) &&
        type_id == arrow::Type::STRING) {
        auto result = ConvertStringArrayToBinary({array});
        return result[0];
    }
    // JSON/VARCHAR/STRING/TEXT: BINARY input is already canonical.
    if ((IsStringDataType(data_type) || data_type == DataType::JSON) &&
        type_id == arrow::Type::BINARY) {
        return array;
    }
    if (IsStringDataType(data_type) || data_type == DataType::JSON) {
        AssertExternalArrowType(array, "string or binary", field_meta);
    }
    // Array: List -> Protobuf Binary
    if (data_type == DataType::ARRAY && type_id == arrow::Type::LIST) {
        auto result = ConvertListToProtobufBinary(
            {array}, element_type, field_meta, preserve_array_element_validity);
        return result[0];
    }
    if (data_type == DataType::ARRAY && type_id == arrow::Type::BINARY) {
        return array;
    }
    if (data_type == DataType::ARRAY) {
        AssertExternalArrowType(array, "list or binary", field_meta);
    }
    return array;
}

// ============================================================

proto::schema::ScalarField
ArrowListToScalarFieldProto(const std::shared_ptr<arrow::ListArray>& list_array,
                            int64_t row_index,
                            bool element_nullable) {
    proto::schema::ScalarField sf;
    int64_t start = list_array->value_offset(row_index);
    int64_t end = list_array->value_offset(row_index + 1);
    auto values = list_array->values();
    if (!element_nullable) {
        ValidateNoNullValuesInRange(values, start, end, "array list");
    }

    switch (values->type_id()) {
        case arrow::Type::BOOL: {
            auto typed = std::static_pointer_cast<arrow::BooleanArray>(values);
            auto* d = sf.mutable_bool_data();
            for (int64_t j = start; j < end; j++) d->add_data(typed->Value(j));
            break;
        }
        case arrow::Type::INT8: {
            auto typed = std::static_pointer_cast<arrow::Int8Array>(values);
            auto* d = sf.mutable_int_data();
            for (int64_t j = start; j < end; j++)
                d->add_data(static_cast<int32_t>(typed->Value(j)));
            break;
        }
        case arrow::Type::INT16: {
            auto typed = std::static_pointer_cast<arrow::Int16Array>(values);
            auto* d = sf.mutable_int_data();
            for (int64_t j = start; j < end; j++)
                d->add_data(static_cast<int32_t>(typed->Value(j)));
            break;
        }
        case arrow::Type::INT32: {
            auto typed = std::static_pointer_cast<arrow::Int32Array>(values);
            auto* d = sf.mutable_int_data();
            for (int64_t j = start; j < end; j++) d->add_data(typed->Value(j));
            break;
        }
        case arrow::Type::INT64: {
            auto typed = std::static_pointer_cast<arrow::Int64Array>(values);
            auto* d = sf.mutable_long_data();
            for (int64_t j = start; j < end; j++) d->add_data(typed->Value(j));
            break;
        }
        case arrow::Type::FLOAT: {
            auto typed = std::static_pointer_cast<arrow::FloatArray>(values);
            auto* d = sf.mutable_float_data();
            for (int64_t j = start; j < end; j++) d->add_data(typed->Value(j));
            break;
        }
        case arrow::Type::DOUBLE: {
            auto typed = std::static_pointer_cast<arrow::DoubleArray>(values);
            auto* d = sf.mutable_double_data();
            for (int64_t j = start; j < end; j++) d->add_data(typed->Value(j));
            break;
        }
        case arrow::Type::STRING: {
            auto typed = std::static_pointer_cast<arrow::StringArray>(values);
            auto* d = sf.mutable_string_data();
            for (int64_t j = start; j < end; j++)
                d->add_data(typed->GetString(j));
            break;
        }
        case arrow::Type::LARGE_STRING: {
            auto typed =
                std::static_pointer_cast<arrow::LargeStringArray>(values);
            auto* d = sf.mutable_string_data();
            for (int64_t j = start; j < end; j++)
                d->add_data(typed->GetString(j));
            break;
        }
        case arrow::Type::STRING_VIEW: {
            auto typed =
                std::static_pointer_cast<arrow::StringViewArray>(values);
            auto* d = sf.mutable_string_data();
            for (int64_t j = start; j < end; j++) {
                auto sv = typed->GetView(j);
                d->add_data(std::string(sv.data(), sv.size()));
            }
            break;
        }
        default:
            ThrowInfo(
                ErrorCode::Unsupported,
                "Unsupported element type for ArrowListToScalarFieldProto: {}",
                values->type()->ToString());
    }
    if (element_nullable) {
        sf.mutable_valid_data()->Reserve(static_cast<int>(end - start));
        for (int64_t j = start; j < end; ++j) {
            sf.add_valid_data(values->IsValid(j));
        }
    }
    return sf;
}

}  // namespace milvus::storage
