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

#pragma once

#include <memory>
#include <string>

#include "arrow/type.h"
#include "common/EasyAssert.h"
#include "common/Types_fwd.h"
#include "fmt/core.h"

namespace milvus {

inline std::shared_ptr<arrow::DataType>
GetArrowDataType(DataType data_type, int dim = 1) {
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
        case DataType::TIMESTAMPTZ:
            return arrow::int64();
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            return arrow::utf8();
        // TODO(local-format): Milvus currently writes each scalar ARRAY row as
        // serialized ScalarFieldProto in Arrow Binary. Unify the writer and
        // Vortex local-format reader on native Arrow/Vortex List after the
        // ARRAY representation stabilizes; the reader accepts both meanwhile.
        case DataType::ARRAY:
        case DataType::JSON:
            return arrow::binary();
        case DataType::GEOMETRY:
            return arrow::binary();
        case DataType::VECTOR_FLOAT:
            return arrow::fixed_size_binary(dim * 4);
        case DataType::VECTOR_BINARY: {
            return arrow::fixed_size_binary((dim + 7) / 8);
        }
        case DataType::VECTOR_FLOAT16:
        case DataType::VECTOR_BFLOAT16:
            return arrow::fixed_size_binary(dim * 2);
        case DataType::VECTOR_SPARSE_U32_F32:
            return arrow::binary();
        case DataType::VECTOR_INT8:
            return arrow::fixed_size_binary(dim);
        default: {
            ThrowInfo(DataTypeInvalid,
                      "failed to get data type, invalid type {}",
                      data_type);
        }
    }
}

inline std::shared_ptr<arrow::DataType>
GetArrowDataTypeForVectorArray(DataType elem_type, int dim) {
    if (dim <= 0) {
        ThrowInfo(DataTypeInvalid, "dim must be provided for VectorArray");
    }
    // VectorArray stores vectors as FixedSizeBinaryArray
    // We must have dim to create the correct fixed_size_binary type
    switch (elem_type) {
        case DataType::VECTOR_FLOAT:
            return arrow::list(arrow::fixed_size_binary(dim * sizeof(float)));
        case DataType::VECTOR_BINARY:
            return arrow::list(arrow::fixed_size_binary((dim + 7) / 8));
        case DataType::VECTOR_FLOAT16:
            return arrow::list(arrow::fixed_size_binary(dim * 2));
        case DataType::VECTOR_BFLOAT16:
            return arrow::list(arrow::fixed_size_binary(dim * 2));
        case DataType::VECTOR_INT8:
            return arrow::list(arrow::fixed_size_binary(dim));
        default: {
            ThrowInfo(
                DataTypeInvalid,
                "failed to get arrow type for vector array, invalid type {}",
                elem_type);
        }
    }
}

}  // namespace milvus

template <>
struct fmt::formatter<arrow::Type::type> : fmt::formatter<std::string> {
    auto
    format(arrow::Type::type type, fmt::format_context& ctx) const {
        std::string name;
        switch (type) {
            case arrow::Type::NA:
                name = "Null";
                break;
            case arrow::Type::BOOL:
                name = "Bool";
                break;
            case arrow::Type::UINT8:
                name = "UInt8";
                break;
            case arrow::Type::INT8:
                name = "Int8";
                break;
            case arrow::Type::UINT16:
                name = "UInt16";
                break;
            case arrow::Type::INT16:
                name = "Int16";
                break;
            case arrow::Type::UINT32:
                name = "UInt32";
                break;
            case arrow::Type::INT32:
                name = "Int32";
                break;
            case arrow::Type::UINT64:
                name = "UInt64";
                break;
            case arrow::Type::INT64:
                name = "Int64";
                break;
            case arrow::Type::HALF_FLOAT:
                name = "HalfFloat";
                break;
            case arrow::Type::FLOAT:
                name = "Float";
                break;
            case arrow::Type::DOUBLE:
                name = "Double";
                break;
            case arrow::Type::STRING:
                name = "String";
                break;
            case arrow::Type::BINARY:
                name = "Binary";
                break;
            case arrow::Type::FIXED_SIZE_BINARY:
                name = "FixedSizeBinary";
                break;
            case arrow::Type::DATE32:
                name = "Date32";
                break;
            case arrow::Type::DATE64:
                name = "Date64";
                break;
            case arrow::Type::TIMESTAMP:
                name = "Timestamp";
                break;
            case arrow::Type::TIME32:
                name = "Time32";
                break;
            case arrow::Type::TIME64:
                name = "Time64";
                break;
            case arrow::Type::INTERVAL_MONTHS:
                name = "IntervalMonths";
                break;
            case arrow::Type::INTERVAL_DAY_TIME:
                name = "IntervalDayTime";
                break;
            case arrow::Type::DECIMAL128:
                name = "Decimal128";
                break;
            case arrow::Type::DECIMAL256:
                name = "Decimal256";
                break;
            case arrow::Type::LIST:
                name = "List";
                break;
            case arrow::Type::STRUCT:
                name = "Struct";
                break;
            case arrow::Type::SPARSE_UNION:
                name = "SparseUnion";
                break;
            case arrow::Type::DENSE_UNION:
                name = "DenseUnion";
                break;
            case arrow::Type::DICTIONARY:
                name = "Dictionary";
                break;
            case arrow::Type::MAP:
                name = "Map";
                break;
            case arrow::Type::EXTENSION:
                name = "Extension";
                break;
            case arrow::Type::FIXED_SIZE_LIST:
                name = "FixedSizeList";
                break;
            case arrow::Type::DURATION:
                name = "Duration";
                break;
            case arrow::Type::LARGE_STRING:
                name = "LargeString";
                break;
            case arrow::Type::LARGE_BINARY:
                name = "LargeBinary";
                break;
            case arrow::Type::LARGE_LIST:
                name = "LargeList";
                break;
            case arrow::Type::INTERVAL_MONTH_DAY_NANO:
                name = "IntervalMonthDayNano";
                break;
            case arrow::Type::RUN_END_ENCODED:
                name = "RunEndEncoded";
                break;
            case arrow::Type::STRING_VIEW:
                name = "StringView";
                break;
            case arrow::Type::BINARY_VIEW:
                name = "BinaryView";
                break;
            case arrow::Type::LIST_VIEW:
                name = "ListView";
                break;
            case arrow::Type::LARGE_LIST_VIEW:
                name = "LargeListView";
                break;
            default:
                name = "Unknown";
        }
        return fmt::formatter<std::string>::format(name, ctx);
    }
};
