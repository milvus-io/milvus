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

#include <string>

#include "common/EasyAssert.h"
#include "common/Types_fwd.h"
#include "fmt/core.h"
#include "pb/schema.pb.h"

namespace milvus {

// Convert internal DataType to proto schema DataType
inline proto::schema::DataType
ToProtoDataType(DataType data_type) {
    switch (data_type) {
        case DataType::NONE:
            return proto::schema::DataType::None;
        case DataType::BOOL:
            return proto::schema::DataType::Bool;
        case DataType::INT8:
            return proto::schema::DataType::Int8;
        case DataType::INT16:
            return proto::schema::DataType::Int16;
        case DataType::INT32:
            return proto::schema::DataType::Int32;
        case DataType::INT64:
            return proto::schema::DataType::Int64;

        case DataType::FLOAT:
            return proto::schema::DataType::Float;
        case DataType::DOUBLE:
            return proto::schema::DataType::Double;

        case DataType::STRING:
            return proto::schema::DataType::String;
        case DataType::VARCHAR:
            return proto::schema::DataType::VarChar;
        case DataType::ARRAY:
            return proto::schema::DataType::Array;
        case DataType::JSON:
            return proto::schema::DataType::JSON;
        case DataType::TEXT:
            return proto::schema::DataType::Text;
        case DataType::TIMESTAMPTZ:
            return proto::schema::DataType::Timestamptz;

        case DataType::VECTOR_BINARY:
            return proto::schema::DataType::BinaryVector;
        case DataType::VECTOR_FLOAT:
            return proto::schema::DataType::FloatVector;
        case DataType::VECTOR_FLOAT16:
            return proto::schema::DataType::Float16Vector;
        case DataType::VECTOR_BFLOAT16:
            return proto::schema::DataType::BFloat16Vector;
        case DataType::VECTOR_SPARSE_U32_F32:
            return proto::schema::DataType::SparseFloatVector;
        case DataType::VECTOR_INT8:
            return proto::schema::DataType::Int8Vector;
        case DataType::VECTOR_ARRAY:
            return proto::schema::DataType::ArrayOfVector;
        case DataType::GEOMETRY:
            return proto::schema::DataType::Geometry;

        // Internal-only or unsupported mappings
        case DataType::ROW:
        default:
            ThrowInfo(DataTypeInvalid,
                      "failed to convert to proto data type, invalid type {}",
                      data_type);
    }
}

inline bool
IsPrimitiveType(proto::schema::DataType type) {
    switch (type) {
        case proto::schema::DataType::Bool:
        case proto::schema::DataType::Int8:
        case proto::schema::DataType::Int16:
        case proto::schema::DataType::Int32:
        case proto::schema::DataType::Int64:
        case proto::schema::DataType::Float:
        case proto::schema::DataType::Double:
        case proto::schema::DataType::String:
        case proto::schema::DataType::VarChar:
        case proto::schema::DataType::Timestamptz:
            return true;
        default:
            return false;
    }
}

inline bool
IsArrayType(proto::schema::DataType type) {
    return type == proto::schema::DataType::Array;
}

}  // namespace milvus

template <>
struct fmt::formatter<milvus::proto::schema::DataType>
    : formatter<std::string> {
    auto
    format(milvus::proto::schema::DataType dt, format_context& ctx) const {
        std::string name;
        switch (dt) {
            case milvus::proto::schema::DataType::None:
                name = "None";
                break;
            case milvus::proto::schema::DataType::Bool:
                name = "Bool";
                break;
            case milvus::proto::schema::DataType::Int8:
                name = "Int8";
                break;
            case milvus::proto::schema::DataType::Int16:
                name = "Int16";
                break;
            case milvus::proto::schema::DataType::Int32:
                name = "Int32";
                break;
            case milvus::proto::schema::DataType::Int64:
                name = "Int64";
                break;
            case milvus::proto::schema::DataType::Float:
                name = "Float";
                break;
            case milvus::proto::schema::DataType::Double:
                name = "Double";
                break;
            case milvus::proto::schema::DataType::String:
                name = "String";
                break;
            case milvus::proto::schema::DataType::VarChar:
                name = "VarChar";
                break;
            case milvus::proto::schema::DataType::Array:
                name = "Array";
                break;
            case milvus::proto::schema::DataType::JSON:
                name = "JSON";
                break;
            case milvus::proto::schema::DataType::Geometry:
                name = "Geometry";
                break;
            case milvus::proto::schema::DataType::Timestamptz:
                name = "Timestamptz";
                break;
            case milvus::proto::schema::DataType::Text:
                name = "Text";
                break;
            case milvus::proto::schema::DataType::BinaryVector:
                name = "BinaryVector";
                break;
            case milvus::proto::schema::DataType::FloatVector:
                name = "FloatVector";
                break;
            case milvus::proto::schema::DataType::Float16Vector:
                name = "Float16Vector";
                break;
            case milvus::proto::schema::DataType::BFloat16Vector:
                name = "BFloat16Vector";
                break;
            case milvus::proto::schema::DataType::Int8Vector:
                name = "Int8Vector";
                break;
            default:
                name = "Unknown";
        }
        return formatter<std::string>::format(name, ctx);
    }
};
