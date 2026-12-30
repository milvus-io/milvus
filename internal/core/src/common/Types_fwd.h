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

#include <stdint.h>
#include <cstddef>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include "NamedType/named_type_impl.hpp"
#include "NamedType/underlying_functionalities.hpp"
#include "common/EasyAssert.h"
#include "fmt/core.h"
#include "nlohmann/json_fwd.hpp"
#include "type_c.h"

namespace knowhere {
struct fp16;
struct bf16;
struct sparse_u32_f32;
struct Binary;
using BinaryPtr = std::shared_ptr<Binary>;
class BinarySet;
class DataSet;
using DataSetPtr = std::shared_ptr<DataSet>;
}  // namespace knowhere

namespace milvus {

class Geometry;
class Json;

namespace proto::segcore {
class InsertRecord;
}

namespace proto::schema {
enum DataType : int;
class ScalarField;
class FieldData;
class VectorField;
class IDs;
class ValueField;
}  // namespace proto::schema

namespace proto::plan {
enum OpType : int;
enum ArithOpType : int;
enum JSONContainsExpr_JSONOp : int;
enum NullExpr_NullOp : int;
enum GISFunctionFilterExpr_GISOp : int;
class Array;
}  // namespace proto::plan

using idx_t = int64_t;
using offset_t = int32_t;
using date_t = int32_t;
using distance_t = float;

using float16 = knowhere::fp16;
using bfloat16 = knowhere::bf16;
using bin1 = uint8_t;
using int8 = int8_t;
using sparse_u32_f32 = knowhere::sparse_u32_f32;

// See also: https://github.com/milvus-io/milvus-proto/blob/master/proto/schema.proto
using vector_size_t = int32_t;

enum class DataType {
    NONE = 0,
    BOOL = 1,
    INT8 = 2,
    INT16 = 3,
    INT32 = 4,
    INT64 = 5,

    FLOAT = 10,
    DOUBLE = 11,

    STRING = 20,
    VARCHAR = 21,
    ARRAY = 22,
    JSON = 23,
    GEOMETRY = 24,
    TEXT = 25,
    TIMESTAMPTZ = 26,  // Timestamp with timezone, stored as int64

    // Some special Data type, start from after 50
    // just for internal use now, may sync proto in future
    ROW = 50,

    VECTOR_BINARY = 100,
    VECTOR_FLOAT = 101,
    VECTOR_FLOAT16 = 102,
    VECTOR_BFLOAT16 = 103,
    VECTOR_SPARSE_U32_F32 = 104,
    VECTOR_INT8 = 105,
    VECTOR_ARRAY = 106,
};

using Timestamp = uint64_t;  // TODO: use TiKV-like timestamp
constexpr auto MAX_TIMESTAMP = std::numeric_limits<Timestamp>::max();
constexpr auto MAX_ROW_COUNT = std::numeric_limits<idx_t>::max();

using OpType = proto::plan::OpType;
using ArithOpType = proto::plan::ArithOpType;
using ScalarFieldProto = proto::schema::ScalarField;
using DataArray = proto::schema::FieldData;
using VectorFieldProto = proto::schema::VectorField;
using IdArray = proto::schema::IDs;
using InsertRecordProto = proto::segcore::InsertRecord;
using PkType = std::variant<std::monostate, int64_t, std::string>;
using DefaultValueType = proto::schema::ValueField;

using ContainsType = proto::plan::JSONContainsExpr_JSONOp;
using NullExprType = proto::plan::NullExpr_NullOp;
using GISFunctionType = proto::plan::GISFunctionFilterExpr_GISOp;

struct QueryIteratorCursor {
    PkType last_pk;
    int64_t last_element_offset = -1;
};

inline size_t
GetDataTypeSize(DataType data_type, int dim = 1) {
    switch (data_type) {
        case DataType::BOOL:
            return sizeof(bool);
        case DataType::INT8:
            return sizeof(int8_t);
        case DataType::INT16:
            return sizeof(int16_t);
        case DataType::INT32:
            return sizeof(int32_t);
        case DataType::INT64:
            return sizeof(int64_t);
        case DataType::FLOAT:
            return sizeof(float);
        case DataType::DOUBLE:
            return sizeof(double);
        case DataType::TIMESTAMPTZ:
            return sizeof(int64_t);
        case DataType::VECTOR_FLOAT:
            return sizeof(float) * dim;
        case DataType::VECTOR_BINARY: {
            AssertInfo(dim % 8 == 0, "dim={}", dim);
            return dim / 8;
        }
        case DataType::VECTOR_FLOAT16:
            return sizeof(uint16_t) * dim;
        case DataType::VECTOR_BFLOAT16:
            return sizeof(uint16_t) * dim;
        case DataType::VECTOR_INT8:
            return sizeof(int8) * dim;
        // Not supporting variable length types(such as VECTOR_SPARSE_U32_F32 and
        // VARCHAR) here intentionally. We can't easily estimate the size of
        // them. Caller of this method must handle this case themselves and must
        // not pass variable length types to this method.
        default: {
            ThrowInfo(DataTypeInvalid,
                      "failed to get data type size, invalid type {}",
                      data_type);
        }
    }
}

template <typename T>
inline size_t
GetVecRowSize(int64_t dim) {
    if constexpr (std::is_same_v<T, bin1>) {
        return (dim / 8) * sizeof(bin1);
    } else {
        return dim * sizeof(T);
    }
}

// TODO: use magic_enum when available
inline std::string
GetDataTypeName(DataType data_type) {
    switch (data_type) {
        case DataType::NONE:
            return "none";
        case DataType::BOOL:
            return "bool";
        case DataType::INT8:
            return "int8_t";
        case DataType::INT16:
            return "int16_t";
        case DataType::INT32:
            return "int32_t";
        case DataType::INT64:
            return "int64_t";
        case DataType::FLOAT:
            return "float";
        case DataType::DOUBLE:
            return "double";
        case DataType::TIMESTAMPTZ:
            return "timestamptz";
        case DataType::STRING:
            return "string";
        case DataType::VARCHAR:
            return "varChar";
        case DataType::ARRAY:
            return "array";
        case DataType::JSON:
            return "json";
        case DataType::TEXT:
            return "text";
        case DataType::GEOMETRY:
            return "geometry";
        case DataType::VECTOR_FLOAT:
            return "vector_float";
        case DataType::VECTOR_BINARY:
            return "vector_binary";
        case DataType::VECTOR_FLOAT16:
            return "vector_float16";
        case DataType::VECTOR_BFLOAT16:
            return "vector_bfloat16";
        case DataType::VECTOR_SPARSE_U32_F32:
            return "VECTOR_SPARSE_U32_F32";
        case DataType::VECTOR_INT8:
            return "vector_int8";
        case DataType::VECTOR_ARRAY:
            return "vector_array";
        default:
            ThrowInfo(DataTypeInvalid, "Unsupported DataType({})", data_type);
    }
}

inline bool
IsPrimaryKeyDataType(DataType data_type) {
    return data_type == DataType::INT64 || data_type == DataType::VARCHAR;
}

inline bool
IsIntegerDataType(DataType data_type) {
    switch (data_type) {
        case DataType::BOOL:
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
        case DataType::INT64:
            return true;
        default:
            return false;
    }
}

inline bool
IsFloatDataType(DataType data_type) {
    switch (data_type) {
        case DataType::FLOAT:
        case DataType::DOUBLE:
            return true;
        default:
            return false;
    }
}

inline bool
IsNumericDataType(DataType data_type) {
    return IsIntegerDataType(data_type) || IsFloatDataType(data_type);
}

inline bool
IsStringDataType(DataType data_type) {
    switch (data_type) {
        case DataType::VARCHAR:
        case DataType::STRING:
        case DataType::TEXT:
            return true;
        default:
            return false;
    }
}

inline bool
IsJsonDataType(DataType data_type) {
    return data_type == DataType::JSON;
}

inline bool
IsGeometryDataType(DataType data_type) {
    return data_type == DataType::GEOMETRY;
}

inline bool
IsArrayDataType(DataType data_type) {
    return data_type == DataType::ARRAY || data_type == DataType::VECTOR_ARRAY;
}

inline bool
IsBinaryDataType(DataType data_type) {
    return IsJsonDataType(data_type) || IsArrayDataType(data_type) ||
           IsGeometryDataType(data_type);
}

inline bool
IsGeometryType(DataType data_type) {
    return data_type == DataType::GEOMETRY;
}

inline bool
IsBinaryVectorDataType(DataType data_type) {
    return data_type == DataType::VECTOR_BINARY;
}

inline bool
IsDenseFloatVectorDataType(DataType data_type) {
    switch (data_type) {
        case DataType::VECTOR_FLOAT:
        case DataType::VECTOR_FLOAT16:
        case DataType::VECTOR_BFLOAT16:
            return true;
        default:
            return false;
    }
}

inline bool
IsSparseFloatVectorDataType(DataType data_type) {
    return data_type == DataType::VECTOR_SPARSE_U32_F32;
}

inline bool
IsIntVectorDataType(DataType data_type) {
    return data_type == DataType::VECTOR_INT8;
}

inline bool
IsFloatVectorDataType(DataType data_type) {
    return IsDenseFloatVectorDataType(data_type) ||
           IsSparseFloatVectorDataType(data_type);
}

inline bool
IsVectorArrayDataType(DataType data_type) {
    return data_type == DataType::VECTOR_ARRAY;
}

inline bool
IsVectorDataType(DataType data_type) {
    return IsBinaryVectorDataType(data_type) ||
           IsFloatVectorDataType(data_type) || IsIntVectorDataType(data_type) ||
           IsVectorArrayDataType(data_type);
}

inline bool
IsOrdinaryVectorDataType(DataType data_type) {
    return IsVectorDataType(data_type) && !IsVectorArrayDataType(data_type);
}

inline bool
IsVariableDataType(DataType data_type) {
    return IsStringDataType(data_type) || IsBinaryDataType(data_type) ||
           IsSparseFloatVectorDataType(data_type);
}

// NOTE: dependent type
// used at meta-template programming
template <class...>
constexpr std::false_type always_false{};

namespace impl {
// hide identifier name to make auto-completion happy
struct FieldIdTag;
struct FieldNameTag;
struct SegOffsetTag;
};  // namespace impl

using FieldId = fluent::
    NamedType<int64_t, impl::FieldIdTag, fluent::Comparable, fluent::Hashable>;
// fluent::Comparable's operator==(Comparable<T> const&, T const&) becomes
// ambiguous for FieldId == FieldId under C++20's rewritten-candidate rules on
// gcc-16/clang-19+. std::find/count over std::vector<FieldId> instantiate
// std::equal_to<void>, whose operator() compares FieldId == FieldId from
// inside namespace std; overload resolution there can only see candidates
// found by ADL. FieldId's associated namespaces are {fluent, milvus::impl}
// (the `using FieldId` alias declaration site in milvus does NOT participate
// in ADL), so this exact-match operator== must live in milvus::impl to be
// visible. Both parameters bind FieldId exactly, which is strictly better
// than fluent's candidates (one side needs a derived-to-base conversion),
// making FieldId == FieldId and std::equal_to<void>-based algorithms
// unambiguous on gcc-16 and clang-19+.
namespace impl {
inline bool
operator==(const FieldId& lhs, const FieldId& rhs) {
    return lhs.get() == rhs.get();
}
}  // namespace impl
using FieldName = fluent::NamedType<std::string,
                                    impl::FieldNameTag,
                                    fluent::Comparable,
                                    fluent::Hashable>;
// FieldName is built from the same fluent::Comparable machinery and shares
// FieldId's associated namespaces {fluent, milvus::impl}, so give it the
// same exact-match operator== to keep std::equal_to<FieldName> and
// std::equal_to<void>-based algorithms (std::find/std::count over
// std::vector<FieldName>) unambiguous on gcc-16/clang-19+.
namespace impl {
inline bool
operator==(const FieldName& lhs, const FieldName& rhs) {
    return lhs.get() == rhs.get();
}
}  // namespace impl

// field id -> (field name, field type, element type, binlog paths)
using OptFieldT = std::unordered_map<int64_t,
                                     std::tuple<std::string,
                                                milvus::DataType,
                                                milvus::DataType,
                                                std::vector<std::string>>>;

using SegmentInsertFiles = std::vector<std::vector<std::string>>;

// using FieldOffset = fluent::NamedType<int64_t, impl::FieldOffsetTag, fluent::Comparable, fluent::Hashable>;
using SegOffset =
    fluent::NamedType<int64_t, impl::SegOffsetTag, fluent::Arithmetic>;

using Config = nlohmann::json;

using BinaryPtr = knowhere::BinaryPtr;
using BinarySet = knowhere::BinarySet;
using Dataset = knowhere::DataSet;
using DatasetPtr = knowhere::DataSetPtr;
using MetricType = std::string;
using IndexVersion = int32_t;
// TODO :: type define milvus index type(vector index type and scalar index type)
using IndexType = std::string;

// Calculate bytes per vector element for different vector types
// Used by VectorArray and storage utilities
inline size_t
vector_bytes_per_element(const DataType data_type, int64_t dim) {
    switch (data_type) {
        case DataType::VECTOR_BINARY:
            // Binary vector stores bits, so dim represents bit count
            // Need (dim + 7) / 8 bytes to store dim bits
            return (dim + 7) / 8;
        case DataType::VECTOR_FLOAT:
            return dim * sizeof(float);
        case DataType::VECTOR_FLOAT16:
            return dim * sizeof(uint16_t);
        case DataType::VECTOR_BFLOAT16:
            return dim * sizeof(uint16_t);
        case DataType::VECTOR_INT8:
            return dim * sizeof(int8);
        default:
            ThrowInfo(UnexpectedError, "invalid data type: {}", data_type);
    }
}

bool
IsFixedSizeType(DataType type);

}  // namespace milvus

template <>
struct fmt::formatter<milvus::DataType> : formatter<string_view> {
    auto
    format(milvus::DataType c, format_context& ctx) const {
        string_view name = "unknown";
        switch (c) {
            case milvus::DataType::NONE:
                name = "NONE";
                break;
            case milvus::DataType::BOOL:
                name = "BOOL";
                break;
            case milvus::DataType::INT8:
                name = "INT8";
                break;
            case milvus::DataType::INT16:
                name = "INT16";
                break;
            case milvus::DataType::INT32:
                name = "INT32";
                break;
            case milvus::DataType::INT64:
                name = "INT64";
                break;
            case milvus::DataType::FLOAT:
                name = "FLOAT";
                break;
            case milvus::DataType::DOUBLE:
                name = "DOUBLE";
                break;
            case milvus::DataType::TIMESTAMPTZ:
                name = "TIMESTAMPTZ";
                break;
            case milvus::DataType::STRING:
                name = "STRING";
                break;
            case milvus::DataType::VARCHAR:
                name = "VARCHAR";
                break;
            case milvus::DataType::TEXT:
                name = "TEXT";
                break;
            case milvus::DataType::ARRAY:
                name = "ARRAY";
                break;
            case milvus::DataType::JSON:
                name = "JSON";
                break;
            case milvus::DataType::GEOMETRY:
                name = "GEOMETRY";
                break;
            case milvus::DataType::ROW:
                name = "ROW";
                break;
            case milvus::DataType::VECTOR_BINARY:
                name = "VECTOR_BINARY";
                break;
            case milvus::DataType::VECTOR_FLOAT:
                name = "VECTOR_FLOAT";
                break;
            case milvus::DataType::VECTOR_FLOAT16:
                name = "VECTOR_FLOAT16";
                break;
            case milvus::DataType::VECTOR_BFLOAT16:
                name = "VECTOR_BFLOAT16";
                break;
            case milvus::DataType::VECTOR_SPARSE_U32_F32:
                name = "VECTOR_SPARSE_U32_F32";
                break;
            case milvus::DataType::VECTOR_INT8:
                name = "VECTOR_INT8";
                break;
            case milvus::DataType::VECTOR_ARRAY:
                name = "VECTOR_ARRAY";
                break;
        }
        return formatter<string_view>::format(name, ctx);
    }
};

template <>
struct fmt::formatter<SegmentType> : fmt::formatter<std::string> {
    auto
    format(SegmentType type, fmt::format_context& ctx) const {
        std::string name;
        switch (type) {
            case Invalid:
                name = "Invalid";
                break;
            case Growing:
                name = "Growing";
                break;
            case Sealed:
                name = "Sealed";
                break;
            case Indexing:
                name = "Indexing";
                break;
            default:
                name = "Unknown";
        }
        return fmt::formatter<std::string>::format(name, ctx);
    }
};

template <>
struct fmt::formatter<milvus::ErrorCode> : fmt::formatter<std::string> {
    auto
    format(milvus::ErrorCode code, fmt::format_context& ctx) const {
        std::string name;
        switch (code) {
            case milvus::Success:
                name = "Success";
                break;
            case milvus::UnexpectedError:
                name = "UnexpectedError";
                break;
            case milvus::NotImplemented:
                name = "NotImplemented";
                break;
            case milvus::Unsupported:
                name = "Unsupported";
                break;
            case milvus::IndexBuildError:
                name = "IndexBuildError";
                break;
            case milvus::IndexAlreadyBuild:
                name = "IndexAlreadyBuild";
                break;
            case milvus::ConfigInvalid:
                name = "ConfigInvalid";
                break;
            case milvus::DataTypeInvalid:
                name = "DataTypeInvalid";
                break;
            case milvus::PathInvalid:
                name = "PathInvalid";
                break;
            case milvus::PathAlreadyExist:
                name = "PathAlreadyExist";
                break;
            case milvus::PathNotExist:
                name = "PathNotExist";
                break;
            case milvus::FileOpenFailed:
                name = "FileOpenFailed";
                break;
            case milvus::FileCreateFailed:
                name = "FileCreateFailed";
                break;
            case milvus::FileReadFailed:
                name = "FileReadFailed";
                break;
            case milvus::FileWriteFailed:
                name = "FileWriteFailed";
                break;
            case milvus::BucketInvalid:
                name = "BucketInvalid";
                break;
            case milvus::ObjectNotExist:
                name = "ObjectNotExist";
                break;
            case milvus::S3Error:
                name = "S3Error";
                break;
            case milvus::RetrieveError:
                name = "RetrieveError";
                break;
            case milvus::FieldIDInvalid:
                name = "FieldIDInvalid";
                break;
            case milvus::FieldAlreadyExist:
                name = "FieldAlreadyExist";
                break;
            case milvus::OpTypeInvalid:
                name = "OpTypeInvalid";
                break;
            case milvus::DataIsEmpty:
                name = "DataIsEmpty";
                break;
            case milvus::DataFormatBroken:
                name = "DataFormatBroken";
                break;
            case milvus::JsonKeyInvalid:
                name = "JsonKeyInvalid";
                break;
            case milvus::MetricTypeInvalid:
                name = "MetricTypeInvalid";
                break;
            case milvus::FieldNotLoaded:
                name = "FieldNotLoaded";
                break;
            case milvus::ExprInvalid:
                name = "ExprInvalid";
                break;
            case milvus::UnistdError:
                name = "UnistdError";
                break;
            case milvus::MetricTypeNotMatch:
                name = "MetricTypeNotMatch";
                break;
            case milvus::DimNotMatch:
                name = "DimNotMatch";
                break;
            case milvus::ClusterSkip:
                name = "ClusterSkip";
                break;
            case milvus::MemAllocateFailed:
                name = "MemAllocateFailed";
                break;
            case milvus::MemAllocateSizeNotMatch:
                name = "MemAllocateSizeNotMatch";
                break;
            case milvus::MmapError:
                name = "MmapError";
                break;
            case milvus::FollyOtherException:
                name = "FollyOtherException";
                break;
            case milvus::FollyCancel:
                name = "FollyCancel";
                break;
            case milvus::OutOfRange:
                name = "OutOfRange";
                break;
            case milvus::GcpNativeError:
                name = "GcpNativeError";
                break;
            case milvus::TextIndexNotFound:
                name = "TextIndexNotFound";
                break;
            case milvus::InvalidParameter:
                name = "InvalidParameter";
                break;
            case milvus::KnowhereError:
                name = "KnowhereError";
                break;
            default:
                name = "UnknownError";
                break;
        }
        return fmt::formatter<std::string>::format(name, ctx);
    }
};

using column_index_t = uint32_t;
class RowType final {
 public:
    RowType(std::vector<std::string>&& names,
            std::vector<milvus::DataType>&& types,
            std::vector<milvus::DataType>&& element_types = {})
        : names_(std::move(names)),
          columns_types_(std::move(types)),
          columns_element_types_(std::move(element_types)) {
        AssertInfo(names_.size() == columns_types_.size(),
                   "Name count:{} and column count:{} must be the same",
                   names_.size(),
                   columns_types_.size());

        if (columns_element_types_.empty()) {
            columns_element_types_.resize(columns_types_.size(),
                                          milvus::DataType::NONE);
        }
        AssertInfo(columns_element_types_.size() == columns_types_.size(),
                   "Element type count:{} and column count:{} must be the same",
                   columns_element_types_.size(),
                   columns_types_.size());
        for (size_t i = 0; i < columns_types_.size(); ++i) {
            if (columns_types_[i] == milvus::DataType::ARRAY) {
                AssertInfo(columns_element_types_[i] != milvus::DataType::NONE,
                           "ARRAY column {} must specify an element type",
                           names_[i]);
            }
        }
    };

    static const std::shared_ptr<const RowType> None;

    column_index_t
    GetChildIndex(const std::string& name) const {
        std::optional<column_index_t> idx;
        for (auto i = 0; i < names_.size(); i++) {
            if (names_[i] == name) {
                idx = i;
                break;
            }
        }
        AssertInfo(idx.has_value(),
                   "Cannot find target column in the rowType list");
        return idx.value();
    }

    milvus::DataType
    column_type(uint32_t idx) const {
        AssertInfo(idx >= 0 && idx < names_.size(),
                   "try to get column type from row type with wrong index:{}",
                   idx);
        return columns_types_.at(idx);
    }

    milvus::DataType
    column_element_type(uint32_t idx) const {
        return columns_element_types_.at(idx);
    }

    size_t
    column_count() const {
        return names_.size();
    }

 private:
    const std::vector<std::string> names_;
    const std::vector<milvus::DataType> columns_types_;
    std::vector<milvus::DataType> columns_element_types_;
};

using RowTypePtr = std::shared_ptr<const RowType>;

#define MILVUS_DYNAMIC_TYPE_DISPATCH(TEMPLATE_FUNC, DATETYPE, ...) \
    MILVUS_DYNAMIC_TYPE_DISPATCH_IMPL(TEMPLATE_FUNC, , DATETYPE, __VA_ARGS__)

#define MILVUS_DYNAMIC_TYPE_DISPATCH_IMPL(PREFIX, SUFFIX, DATATYPE, ...)      \
    [&]() {                                                                   \
        switch (DATATYPE) {                                                   \
            case milvus::DataType::BOOL:                                      \
                return PREFIX<milvus::DataType::BOOL> SUFFIX(__VA_ARGS__);    \
            case milvus::DataType::INT8:                                      \
                return PREFIX<milvus::DataType::INT8> SUFFIX(__VA_ARGS__);    \
            case milvus::DataType::INT16:                                     \
                return PREFIX<milvus::DataType::INT16> SUFFIX(__VA_ARGS__);   \
            case milvus::DataType::INT32:                                     \
                return PREFIX<milvus::DataType::INT32> SUFFIX(__VA_ARGS__);   \
            case milvus::DataType::INT64:                                     \
                return PREFIX<milvus::DataType::INT64> SUFFIX(__VA_ARGS__);   \
            case milvus::DataType::TIMESTAMPTZ:                               \
                return PREFIX<milvus::DataType::TIMESTAMPTZ> SUFFIX(          \
                    __VA_ARGS__);                                             \
            case milvus::DataType::FLOAT:                                     \
                return PREFIX<milvus::DataType::FLOAT> SUFFIX(__VA_ARGS__);   \
            case milvus::DataType::DOUBLE:                                    \
                return PREFIX<milvus::DataType::DOUBLE> SUFFIX(__VA_ARGS__);  \
            case milvus::DataType::VARCHAR:                                   \
                return PREFIX<milvus::DataType::VARCHAR> SUFFIX(__VA_ARGS__); \
            case milvus::DataType::STRING:                                    \
                return PREFIX<milvus::DataType::STRING> SUFFIX(__VA_ARGS__);  \
            case milvus::DataType::JSON:                                      \
                return PREFIX<milvus::DataType::JSON> SUFFIX(__VA_ARGS__);    \
            case milvus::DataType::ARRAY:                                     \
                return PREFIX<milvus::DataType::ARRAY> SUFFIX(__VA_ARGS__);   \
            case milvus::DataType::ROW:                                       \
                return PREFIX<milvus::DataType::ROW> SUFFIX(__VA_ARGS__);     \
            default:                                                          \
                ThrowInfo(milvus::DataTypeInvalid,                            \
                          "UnsupportedDataType for "                          \
                          "MILVUS_DYNAMIC_TYPE_DISPATCH_IMPL");               \
        }                                                                     \
    }()
