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

#include "common/FieldMeta.h"

#include <boost/lexical_cast.hpp>
#include <ctype.h>
#include <algorithm>
#include <atomic>
#include <istream>
#include <optional>

#include "Consts.h"
#include "NamedType/named_type_impl.hpp"
#include "boost/cstdint.hpp"
#include "common/Common.h"
#include "common/SystemProperty.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "fmt/core.h"
#include "pb/common.pb.h"

namespace milvus {
namespace {

struct TypeSchemaTypes {
    DataType data_type;
    DataType element_type;
};

bool
IsSupportedArrayLeafType(DataType leaf_type) {
    switch (leaf_type) {
        case DataType::BOOL:
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
        case DataType::INT64:
        case DataType::FLOAT:
        case DataType::DOUBLE:
        case DataType::VARCHAR:
            return true;
        default:
            return false;
    }
}

TypeSchemaTypes
ValidateTypeSchemaNode(const proto::schema::TypeSchema& type_schema,
                       const std::string& field_name,
                       int depth) {
    if (type_schema.has_array_element()) {
        AssertInfo(depth < 2,
                   "type_schema exceeds two ARRAY levels for field {}",
                   field_name);
        const auto child = ValidateTypeSchemaNode(
            type_schema.array_element(), field_name, depth + 1);
        return {DataType::ARRAY, child.data_type};
    }

    AssertInfo(type_schema.has_leaf_type(),
               "type_schema kind is not set for field {}",
               field_name);
    AssertInfo(proto::schema::DataType_IsValid(type_schema.leaf_type()),
               "type_schema leaf_type {} is not valid for field {}",
               static_cast<int>(type_schema.leaf_type()),
               field_name);
    const auto leaf_type = DataType(type_schema.leaf_type());
    AssertInfo(leaf_type != DataType::NONE,
               "type_schema leaf_type NONE is not valid for field {}",
               field_name);
    AssertInfo(leaf_type != DataType::ARRAY,
               "type_schema leaf_type ARRAY must use array_element for field "
               "{}",
               field_name);
    AssertInfo(depth == 2,
               "type_schema must have exactly two ARRAY levels for field {}",
               field_name);
    AssertInfo(IsSupportedArrayLeafType(leaf_type),
               "type_schema leaf_type {} is not supported for ARRAY field {}",
               leaf_type,
               field_name);
    return {leaf_type, DataType::NONE};
}

}  // namespace

void
FieldMeta::ValidateNestedTypeSchema(
    const proto::schema::TypeSchema& type_schema,
    const std::string& field_name) {
    const auto schema_types =
        ValidateTypeSchemaNode(type_schema, field_name, 0);
    AssertInfo(schema_types.data_type == DataType::ARRAY &&
                   schema_types.element_type == DataType::ARRAY,
               "type_schema is only supported for nested ARRAY field {}",
               field_name);
}

void
FieldMeta::ValidateArrayLeafType(DataType leaf_type,
                                 const std::string& field_name) {
    AssertInfo(IsSupportedArrayLeafType(leaf_type),
               "element_nullable ARRAY leaf type {} is not supported for "
               "field {}",
               leaf_type,
               field_name);
}

std::shared_ptr<arrow::DataType>
GetArrowDataType(const FieldMeta& field_meta) {
    if (field_meta.get_data_type() == DataType::VECTOR_ARRAY) {
        if (field_meta.is_element_nullable()) {
            return arrow::list(arrow::field("item", arrow::binary(), true));
        }
        return GetArrowDataTypeForVectorArray(field_meta.get_element_type(),
                                              field_meta.get_dim());
    }
    if (field_meta.get_data_type() == DataType::ARRAY &&
        field_meta.is_native_list_array()) {
        const auto& root = field_meta.get_array_type_schema();
        const auto& element = root.array_element();
        if (element.has_array_element()) {
            const auto& leaf = element.array_element();
            return arrow::list(
                arrow::field("item",
                             arrow::list(arrow::field(
                                 "item",
                                 GetArrowDataType(DataType(leaf.leaf_type())),
                                 leaf.nullable())),
                             element.nullable()));
        }
        return arrow::list(
            arrow::field("item",
                         GetArrowDataType(DataType(element.leaf_type())),
                         element.nullable()));
    }
    const auto data_type = field_meta.get_data_type();
    const int dim =
        IsVectorDataType(data_type) && !IsSparseFloatVectorDataType(data_type)
            ? field_meta.get_dim()
            : 1;
    return GetArrowDataType(data_type, dim);
}

TokenizerParams
ParseTokenizerParams(const TypeParams& params) {
    auto iter = params.find("analyzer_params");
    if (iter == params.end()) {
        return "{}";
    }
    return iter->second;
}

bool
FieldMeta::enable_match() const {
    if (!IsStringDataType(data_->type_)) {
        return false;
    }
    if (!data_->string_info_.has_value()) {
        return false;
    }
    return data_->string_info_->enable_match;
}

bool
FieldMeta::enable_analyzer() const {
    if (!IsStringDataType(data_->type_)) {
        return false;
    }
    if (!data_->string_info_.has_value()) {
        return false;
    }
    return data_->string_info_->enable_analyzer;
}

TokenizerParams
FieldMeta::get_analyzer_params() const {
    if (!enable_analyzer()) {
        ThrowInfo(
            Unsupported,
            fmt::format("unsupported text index when not enable analyzer"));
    }
    auto params = data_->string_info_->params;
    return ParseTokenizerParams(params);
}

milvus::proto::schema::FieldSchema
FieldMeta::ToProto() const {
    milvus::proto::schema::FieldSchema proto;
    proto.set_fieldid(data_->id_.get());
    proto.set_name(data_->name_.get());
    proto.set_data_type(ToProtoDataType(data_->type_));
    proto.set_nullable(data_->nullable_);
    proto.set_element_nullable(data_->element_nullable_);

    if (has_default_value()) {
        *proto.mutable_default_value() = *data_->default_value_;
    }

    if (data_->element_type_ != DataType::NONE) {
        proto.set_element_type(ToProtoDataType(data_->element_type_));
    }
    if (is_nested_array() && data_->type_schema_.has_value()) {
        *proto.mutable_type_schema() = *data_->type_schema_;
    }

    auto add_type_param = [&proto](const std::string& key,
                                   const std::string& value) {
        auto* param = proto.add_type_params();
        param->set_key(key);
        param->set_value(value);
    };
    auto add_index_param = [&proto](const std::string& key,
                                    const std::string& value) {
        auto* param = proto.add_index_params();
        param->set_key(key);
        param->set_value(value);
    };

    if (data_->type_ == DataType::VECTOR_ARRAY) {
        add_type_param("dim", std::to_string(get_dim()));
        if (auto metric = get_metric_type(); metric.has_value()) {
            add_index_param("metric_type", metric.value());
        }
    } else if (IsVectorDataType(data_->type_)) {
        if (!IsSparseFloatVectorDataType(data_->type_)) {
            add_type_param("dim", std::to_string(get_dim()));
        }
        if (auto metric = get_metric_type(); metric.has_value()) {
            add_index_param("metric_type", metric.value());
        }
    } else if (IsStringDataType(data_->type_)) {
        std::map<std::string, std::string> params;
        if (data_->string_info_.has_value()) {
            params = data_->string_info_->params;
        }
        params.erase(LOCAL_FORMAT_KEY);
        params.erase(ENABLE_GROWING_INDEX);
        params[MAX_LENGTH] = std::to_string(get_max_len());
        params["enable_match"] = enable_match() ? "true" : "false";
        params["enable_analyzer"] = enable_analyzer() ? "true" : "false";
        for (const auto& [key, value] : params) {
            add_type_param(key, value);
        }
    } else if (IsArrayDataType(data_->type_)) {
        for (const auto& [key, value] : data_->array_type_params_) {
            if (key != LOCAL_FORMAT_KEY && key != ENABLE_GROWING_INDEX) {
                add_type_param(key, value);
            }
        }
    }

    if (data_->enable_growing_index_.has_value()) {
        add_type_param(ENABLE_GROWING_INDEX,
                       enable_growing_index() ? "true" : "false");
    }

    if (data_->local_format_ != LOCAL_FORMAT_RAW) {
        add_type_param(LOCAL_FORMAT_KEY, data_->local_format_);
    }

    return proto;
}

FieldMeta
FieldMeta::ParseFrom(const milvus::proto::schema::FieldSchema& schema_proto) {
    auto field = ParseFromImpl(schema_proto);
    // Preserve a generic field property without changing unrelated constructors.
    const auto& params = schema_proto.type_params();
    const auto it =
        std::find_if(params.rbegin(), params.rend(), [](const auto& kv) {
            return kv.key() == ENABLE_GROWING_INDEX;
        });
    if (it == params.rend())
        return field;
    const auto& value = it->value();
    const bool enabled = value == "true" || value == "TRUE" ||
                         value == "True" || value == "t" || value == "T" ||
                         value == "1";
    AssertInfo(enabled || value == "false" || value == "FALSE" ||
                   value == "False" || value == "f" || value == "F" ||
                   value == "0",
               "invalid enable_growing_index boolean for field {}",
               schema_proto.name());
    AssertInfo(
        !enabled || (field.get_data_type() == DataType::VARCHAR &&
                     !schema_proto.is_primary_key() && !field.enable_match()),
        "enable_growing_index requires non-PK VARCHAR without enable_match");
    auto data = *field.data_;
    data.enable_growing_index_ = enabled;
    return FieldMeta(std::move(data));
}

FieldMeta
FieldMeta::ParseFromImpl(
    const milvus::proto::schema::FieldSchema& schema_proto) {
    auto field_id = FieldId(schema_proto.fieldid());
    auto name = FieldName(schema_proto.name());
    auto nullable = schema_proto.nullable();
    if (field_id.get() < START_USER_FIELDID) {
        // system field id
        auto is_system =
            SystemProperty::Instance().SystemFieldVerify(name, field_id);
        AssertInfo(is_system,
                   "invalid system type: name({}), id({})",
                   name.get(),
                   field_id.get());
    }

    auto data_type = DataType(schema_proto.data_type());
    auto element_type = DataType(schema_proto.element_type());
    auto external_field_mapping = schema_proto.external_field();
    AssertInfo(!schema_proto.element_nullable() || IsArrayDataType(data_type),
               "element_nullable is only valid for ARRAY or VECTOR_ARRAY");

    const bool has_array_type_pair =
        data_type == DataType::ARRAY && element_type == DataType::ARRAY;
    AssertInfo(schema_proto.has_type_schema() == has_array_type_pair,
               "type_schema, data_type ARRAY, and element_type ARRAY must be "
               "specified together for nested ARRAY field {}",
               name.get());

    if (schema_proto.has_type_schema()) {
        ValidateNestedTypeSchema(schema_proto.type_schema(), name.get());
    }

    if (data_type == DataType::VECTOR_ARRAY) {
        AssertInfo(element_type != DataType::NONE,
                   "element_type must be specified for VECTOR_ARRAY");
    }

    auto default_value = [&]() -> std::optional<DefaultValueType> {
        if (!schema_proto.has_default_value()) {
            return std::nullopt;
        }
        return schema_proto.default_value();
    }();

    auto type_map = RepeatedKeyValToMap(schema_proto.type_params());
    auto local_format = [&]() -> std::string {
        if (auto it = type_map.find(LOCAL_FORMAT_KEY); it != type_map.end()) {
            return it->second;
        }
        return LOCAL_FORMAT_RAW;
    };

    if (data_type == DataType::VECTOR_ARRAY) {
        // todo(SpadeA): revisit the code when index build for vector array is ready
        int64_t dim = 0;
        AssertInfo(type_map.count("dim"), "dim not found");
        dim = boost::lexical_cast<int64_t>(type_map.at("dim"));

        return FieldMeta{name,
                         field_id,
                         data_type,
                         element_type,
                         dim,
                         std::nullopt,
                         nullable,
                         schema_proto.element_nullable(),
                         external_field_mapping,
                         local_format()};
    }

    if (IsVectorDataType(data_type)) {
        AssertInfo(!default_value.has_value(),
                   "vector fields do not support default values");
        auto index_map = RepeatedKeyValToMap(schema_proto.index_params());

        int64_t dim = 0;
        if (!IsSparseFloatVectorDataType(data_type)) {
            AssertInfo(type_map.count("dim"), "dim not found");
            dim = boost::lexical_cast<int64_t>(type_map.at("dim"));
        }

        if (!index_map.count("metric_type")) {
            return FieldMeta{name,
                             field_id,
                             data_type,
                             dim,
                             std::nullopt,
                             nullable,
                             default_value,
                             external_field_mapping,
                             local_format()};
        }
        auto metric_type = index_map.at("metric_type");
        return FieldMeta{name,
                         field_id,
                         data_type,
                         dim,
                         metric_type,
                         nullable,
                         default_value,
                         external_field_mapping,
                         local_format()};
    }

    if (IsStringDataType(data_type)) {
        int64_t max_len = 0;
        if (type_map.count(MAX_LENGTH)) {
            max_len = boost::lexical_cast<int64_t>(type_map.at(MAX_LENGTH));
        } else {
            AssertInfo(data_type == DataType::TEXT,
                       "max_length not found for non-Text string field");
        }

        auto get_bool_value = [&](const std::string& key) -> bool {
            if (!type_map.count(key)) {
                return false;
            }
            auto param_str = type_map.at(key);
            std::transform(param_str.begin(),
                           param_str.end(),
                           param_str.begin(),
                           ::tolower);
            std::istringstream ss(param_str);
            bool b;
            ss >> std::boolalpha >> b;
            return b;
        };

        bool enable_analyzer = get_bool_value("enable_analyzer");
        bool enable_match = get_bool_value("enable_match");
        auto string_params = type_map;
        string_params.erase(LOCAL_FORMAT_KEY);

        return FieldMeta{name,
                         field_id,
                         data_type,
                         max_len,
                         nullable,
                         enable_match,
                         enable_analyzer,
                         string_params,
                         default_value,
                         external_field_mapping,
                         local_format()};
    }

    if (data_type == DataType::ARRAY) {
        std::optional<proto::schema::TypeSchema> type_schema;
        if (schema_proto.has_type_schema()) {
            type_schema = schema_proto.type_schema();
        }
        return FieldMeta{name,
                         field_id,
                         data_type,
                         element_type,
                         nullable,
                         schema_proto.element_nullable(),
                         default_value,
                         external_field_mapping,
                         local_format(),
                         std::move(type_schema),
                         std::move(type_map)};
    }

    return FieldMeta{name,
                     field_id,
                     data_type,
                     nullable,
                     default_value,
                     external_field_mapping,
                     local_format()};
}

}  // namespace milvus
