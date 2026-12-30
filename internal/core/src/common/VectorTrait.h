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

#include <cstdint>
#include <string>
#include <type_traits>

#include "common/Types_fwd.h"
#include "common/type_c.h"

namespace milvus {

namespace proto::common {
enum PlaceholderType : int;
}  // namespace proto::common

namespace proto::plan {
enum VectorType : int;
}  // namespace proto::plan

#define GET_ELEM_TYPE_FOR_VECTOR_TRAIT                                        \
    using elem_type = std::conditional_t<                                     \
        std::is_same_v<TraitType, milvus::EmbListFloatVector>,                \
        milvus::EmbListFloatVector::embedded_type,                            \
        std::conditional_t<                                                   \
            std::is_same_v<TraitType, milvus::EmbListBinaryVector>,           \
            milvus::EmbListBinaryVector::embedded_type,                       \
            std::conditional_t<                                               \
                std::is_same_v<TraitType, milvus::EmbListFloat16Vector>,      \
                milvus::EmbListFloat16Vector::embedded_type,                  \
                std::conditional_t<                                           \
                    std::is_same_v<TraitType, milvus::EmbListBFloat16Vector>, \
                    milvus::EmbListBFloat16Vector::embedded_type,             \
                    std::conditional_t<                                       \
                        std::is_same_v<TraitType, milvus::EmbListInt8Vector>, \
                        milvus::EmbListInt8Vector::embedded_type,             \
                        std::conditional_t<                                   \
                            std::is_same_v<TraitType, milvus::FloatVector>,   \
                            milvus::FloatVector::embedded_type,               \
                            std::conditional_t<                               \
                                std::is_same_v<TraitType,                     \
                                               milvus::Float16Vector>,        \
                                milvus::Float16Vector::embedded_type,         \
                                std::conditional_t<                           \
                                    std::is_same_v<TraitType,                 \
                                                   milvus::BFloat16Vector>,   \
                                    milvus::BFloat16Vector::embedded_type,    \
                                    std::conditional_t<                       \
                                        std::is_same_v<TraitType,             \
                                                       milvus::Int8Vector>,   \
                                        milvus::Int8Vector::embedded_type,    \
                                        milvus::BinaryVector::                \
                                            embedded_type>>>>>>>>>;

#define GET_SCHEMA_DATA_TYPE_FOR_VECTOR_TRAIT               \
    auto schema_data_type =                                 \
        std::is_same_v<TraitType, milvus::FloatVector>      \
            ? milvus::FloatVector::schema_data_type         \
        : std::is_same_v<TraitType, milvus::Float16Vector>  \
            ? milvus::Float16Vector::schema_data_type       \
        : std::is_same_v<TraitType, milvus::BFloat16Vector> \
            ? milvus::BFloat16Vector::schema_data_type      \
        : std::is_same_v<TraitType, milvus::Int8Vector>     \
            ? milvus::Int8Vector::schema_data_type          \
            : milvus::BinaryVector::schema_data_type;

class VectorTrait {
 public:
    static constexpr bool
    is_embedding_list() {
        return false;
    }
};

class FloatVector : public VectorTrait {
 public:
    using embedded_type = float;
    static constexpr int32_t dim_factor = 1;
    static constexpr auto data_type = DataType::VECTOR_FLOAT;
    static constexpr auto c_data_type = CDataType::FloatVector;
    static constexpr auto schema_data_type =
        static_cast<proto::schema::DataType>(101);
    static constexpr auto vector_type = static_cast<proto::plan::VectorType>(1);
    static constexpr auto placeholder_type =
        static_cast<proto::common::PlaceholderType>(101);
};

class BinaryVector : public VectorTrait {
 public:
    using embedded_type = uint8_t;
    static constexpr int32_t dim_factor = 8;
    static constexpr auto data_type = DataType::VECTOR_BINARY;
    static constexpr auto c_data_type = CDataType::BinaryVector;
    static constexpr auto schema_data_type =
        static_cast<proto::schema::DataType>(100);
    static constexpr auto vector_type = static_cast<proto::plan::VectorType>(0);
    static constexpr auto placeholder_type =
        static_cast<proto::common::PlaceholderType>(100);
};

class Float16Vector : public VectorTrait {
 public:
    using embedded_type = float16;
    static constexpr int32_t dim_factor = 1;
    static constexpr auto data_type = DataType::VECTOR_FLOAT16;
    static constexpr auto c_data_type = CDataType::Float16Vector;
    static constexpr auto schema_data_type =
        static_cast<proto::schema::DataType>(102);
    static constexpr auto vector_type = static_cast<proto::plan::VectorType>(2);
    static constexpr auto placeholder_type =
        static_cast<proto::common::PlaceholderType>(102);
};

class BFloat16Vector : public VectorTrait {
 public:
    using embedded_type = bfloat16;
    static constexpr int32_t dim_factor = 1;
    static constexpr auto data_type = DataType::VECTOR_BFLOAT16;
    static constexpr auto c_data_type = CDataType::BFloat16Vector;
    static constexpr auto schema_data_type =
        static_cast<proto::schema::DataType>(103);
    static constexpr auto vector_type = static_cast<proto::plan::VectorType>(3);
    static constexpr auto placeholder_type =
        static_cast<proto::common::PlaceholderType>(103);
};

class SparseFloatVector : public VectorTrait {
 public:
    using embedded_type = float;
    static constexpr int32_t dim_factor = 1;
    static constexpr auto data_type = DataType::VECTOR_SPARSE_U32_F32;
    static constexpr auto c_data_type = CDataType::SparseFloatVector;
    static constexpr auto schema_data_type =
        static_cast<proto::schema::DataType>(104);
    static constexpr auto vector_type = static_cast<proto::plan::VectorType>(4);
    static constexpr auto placeholder_type =
        static_cast<proto::common::PlaceholderType>(104);
};

class Int8Vector : public VectorTrait {
 public:
    using embedded_type = int8;
    static constexpr int32_t dim_factor = 1;
    static constexpr auto data_type = DataType::VECTOR_INT8;
    static constexpr auto c_data_type = CDataType::Int8Vector;
    static constexpr auto schema_data_type =
        static_cast<proto::schema::DataType>(105);
    static constexpr auto vector_type = static_cast<proto::plan::VectorType>(5);
    static constexpr auto placeholder_type =
        static_cast<proto::common::PlaceholderType>(105);
};

class EmbListFloatVector : public VectorTrait {
 public:
    using embedded_type = float;
    static constexpr int32_t dim_factor = 1;
    static constexpr auto data_type = DataType::VECTOR_ARRAY;
    static constexpr auto c_data_type = CDataType::VectorArray;
    static constexpr auto schema_data_type =
        static_cast<proto::schema::DataType>(106);
    static constexpr auto vector_type = static_cast<proto::plan::VectorType>(6);
    static constexpr auto placeholder_type =
        static_cast<proto::common::PlaceholderType>(301);

    static constexpr bool
    is_embedding_list() {
        return true;
    }
};

class EmbListBinaryVector : public VectorTrait {
 public:
    using embedded_type = uint8_t;
    static constexpr int32_t dim_factor = 8;
    static constexpr auto data_type = DataType::VECTOR_ARRAY;
    static constexpr auto c_data_type = CDataType::VectorArray;
    static constexpr auto schema_data_type =
        static_cast<proto::schema::DataType>(106);
    static constexpr auto vector_type =
        static_cast<proto::plan::VectorType>(10);
    static constexpr auto placeholder_type =
        static_cast<proto::common::PlaceholderType>(300);

    static constexpr bool
    is_embedding_list() {
        return true;
    }
};

class EmbListFloat16Vector : public VectorTrait {
 public:
    using embedded_type = float16;
    static constexpr int32_t dim_factor = 1;
    static constexpr auto data_type = DataType::VECTOR_ARRAY;
    static constexpr auto c_data_type = CDataType::VectorArray;
    static constexpr auto schema_data_type =
        static_cast<proto::schema::DataType>(106);
    static constexpr auto vector_type = static_cast<proto::plan::VectorType>(7);
    static constexpr auto placeholder_type =
        static_cast<proto::common::PlaceholderType>(302);

    static constexpr bool
    is_embedding_list() {
        return true;
    }
};

class EmbListBFloat16Vector : public VectorTrait {
 public:
    using embedded_type = bfloat16;
    static constexpr int32_t dim_factor = 1;
    static constexpr auto data_type = DataType::VECTOR_ARRAY;
    static constexpr auto c_data_type = CDataType::VectorArray;
    static constexpr auto schema_data_type =
        static_cast<proto::schema::DataType>(106);
    static constexpr auto vector_type = static_cast<proto::plan::VectorType>(8);
    static constexpr auto placeholder_type =
        static_cast<proto::common::PlaceholderType>(303);

    static constexpr bool
    is_embedding_list() {
        return true;
    }
};

class EmbListInt8Vector : public VectorTrait {
 public:
    using embedded_type = int8;
    static constexpr int32_t dim_factor = 1;
    static constexpr auto data_type = DataType::VECTOR_ARRAY;
    static constexpr auto c_data_type = CDataType::VectorArray;
    static constexpr auto schema_data_type =
        static_cast<proto::schema::DataType>(106);
    static constexpr auto vector_type = static_cast<proto::plan::VectorType>(9);
    static constexpr auto placeholder_type =
        static_cast<proto::common::PlaceholderType>(305);

    static constexpr bool
    is_embedding_list() {
        return true;
    }
};

struct FundamentalTag {};
struct StringTag {};

template <class T>
struct TagDispatchTrait {
    using Tag = FundamentalTag;
};

template <>
struct TagDispatchTrait<std::string> {
    using Tag = StringTag;
};

template <>
struct TagDispatchTrait<std::string_view> {
    using Tag = StringTag;
};

}  // namespace milvus
