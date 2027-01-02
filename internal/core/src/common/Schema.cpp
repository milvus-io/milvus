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
#include <charconv>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <system_error>
#include <tuple>

#include "Schema.h"
#include "arrow/type.h"
#include "arrow/util/key_value_metadata.h"
#include "common/Consts.h"
#include "common/FieldMeta.h"
#include "common/SystemProperty.h"
#include "common/VirtualPK.h"
#include "common/Utils.h"
#include "milvus-storage/common/constants.h"
#include "nlohmann/json.hpp"
#include "pb/common.pb.h"
#include "protobuf_utils.h"
#include "common/TypesArrow.h"

namespace milvus {

using std::string;

std::optional<FieldId>
ParseFieldIdColumnName(const std::string& column_name) {
    if (column_name.empty()) {
        return std::nullopt;
    }
    if (column_name.size() > 1 && column_name[0] == '0') {
        return std::nullopt;
    }
    for (const auto c : column_name) {
        if (c < '0' || c > '9') {
            return std::nullopt;
        }
    }

    int64_t field_id = 0;
    const auto* begin = column_name.data();
    const auto* end = begin + column_name.size();
    auto [ptr, err] = std::from_chars(begin, end, field_id);
    if (err != std::errc() || ptr != end) {
        return std::nullopt;
    }
    return FieldId(field_id);
}

bool
IsMilvusTableExternalSpec(const std::string& external_spec) {
    if (external_spec.empty()) {
        return false;
    }
    try {
        auto spec = nlohmann::json::parse(external_spec);
        return spec.value("format", "parquet") == "milvus-table";
    } catch (const std::exception&) {
        return false;
    }
}

namespace {

bool
IsMilvusTableExternalDataField(FieldId field_id,
                               const std::string& field_name,
                               bool is_function_output) {
    return !SystemProperty::Instance().IsSystem(field_id) &&
           !is_function_output && field_name != VIRTUAL_PK_FIELD_NAME;
}

}  // namespace

PhysicalColumnMapping
ResolvePhysicalColumnMapping(
    bool is_milvus_table,
    const milvus::proto::schema::FieldSchema& field_schema) {
    PhysicalColumnMapping mapping;
    mapping.schema_column_name = field_schema.name();
    mapping.storage_column_name = std::to_string(field_schema.fieldid());
    if (is_milvus_table &&
        IsMilvusTableExternalDataField(FieldId(field_schema.fieldid()),
                                       field_schema.name(),
                                       field_schema.is_function_output())) {
        mapping.is_external_column = true;
    } else if (!field_schema.external_field().empty()) {
        mapping.storage_column_name = field_schema.external_field();
        if (field_schema.data_type() == proto::schema::DataType::Array ||
            field_schema.data_type() ==
                proto::schema::DataType::ArrayOfVector) {
            auto logical = ParseStructSubFieldPath(field_schema.name());
            auto external =
                ParseStructSubFieldPath(field_schema.external_field());
            if (logical.has_value() && external.has_value() &&
                logical->second == external->second) {
                mapping.storage_column_name = std::move(external->first);
            }
        }
        mapping.is_external_column = true;
    }
    return mapping;
}

void
Schema::set_external_spec(const std::string& spec) {
    external_spec_ = spec;
    is_milvus_table_external_ = IsMilvusTableExternalSpec(spec);
}

Schema::Schema(const Schema& other)
    : debug_id(other.debug_id),
      field_ids_(other.field_ids_),
      fields_(other.fields_),
      name_ids_(other.name_ids_),
      id_names_(other.id_names_),
      primary_field_id_opt_(other.primary_field_id_opt_),
      dynamic_field_id_opt_(other.dynamic_field_id_opt_),
      ttl_field_id_opt_(other.ttl_field_id_opt_),
      load_fields_(other.load_fields_),
      bm25_function_output_fields_(other.bm25_function_output_fields_),
      schema_version_(other.schema_version_),
      has_mmap_setting_(other.has_mmap_setting_),
      mmap_enabled_(other.mmap_enabled_),
      mmap_fields_(other.mmap_fields_),
      struct_array_field_cache_(other.struct_array_field_cache_),
      struct_field_ids_(other.struct_field_ids_),
      struct_field_children_(other.struct_field_children_),
      struct_external_fields_(other.struct_external_fields_),
      external_struct_parents_(other.external_struct_parents_),
      warmup_vector_index_(other.warmup_vector_index_),
      warmup_scalar_index_(other.warmup_scalar_index_),
      warmup_scalar_field_(other.warmup_scalar_field_),
      warmup_vector_field_(other.warmup_vector_field_),
      warmup_fields_(other.warmup_fields_),
      evictable_vector_index_(other.evictable_vector_index_),
      evictable_scalar_index_(other.evictable_scalar_index_),
      evictable_scalar_field_(other.evictable_scalar_field_),
      evictable_vector_field_(other.evictable_vector_field_),
      evictable_fields_(other.evictable_fields_),
      external_source_(other.external_source_),
      external_spec_(other.external_spec_),
      function_output_field_ids_(other.function_output_field_ids_),
      is_milvus_table_external_(other.is_milvus_table_external_),
      has_encryption_zone_(other.has_encryption_zone_) {
}

Schema&
Schema::operator=(const Schema& other) {
    if (this == &other) {
        return *this;
    }

    Schema copied(other);
    std::swap(debug_id, copied.debug_id);
    std::swap(field_ids_, copied.field_ids_);
    std::swap(fields_, copied.fields_);
    std::swap(name_ids_, copied.name_ids_);
    std::swap(id_names_, copied.id_names_);
    std::swap(primary_field_id_opt_, copied.primary_field_id_opt_);
    std::swap(dynamic_field_id_opt_, copied.dynamic_field_id_opt_);
    std::swap(ttl_field_id_opt_, copied.ttl_field_id_opt_);
    std::swap(load_fields_, copied.load_fields_);
    std::swap(bm25_function_output_fields_,
              copied.bm25_function_output_fields_);
    std::swap(schema_version_, copied.schema_version_);
    std::swap(has_mmap_setting_, copied.has_mmap_setting_);
    std::swap(mmap_enabled_, copied.mmap_enabled_);
    std::swap(mmap_fields_, copied.mmap_fields_);
    std::swap(struct_array_field_cache_, copied.struct_array_field_cache_);
    std::swap(struct_field_ids_, copied.struct_field_ids_);
    std::swap(struct_field_children_, copied.struct_field_children_);
    std::swap(struct_external_fields_, copied.struct_external_fields_);
    std::swap(external_struct_parents_, copied.external_struct_parents_);
    std::swap(warmup_vector_index_, copied.warmup_vector_index_);
    std::swap(warmup_scalar_index_, copied.warmup_scalar_index_);
    std::swap(warmup_scalar_field_, copied.warmup_scalar_field_);
    std::swap(warmup_vector_field_, copied.warmup_vector_field_);
    std::swap(warmup_fields_, copied.warmup_fields_);
    std::swap(evictable_vector_index_, copied.evictable_vector_index_);
    std::swap(evictable_scalar_index_, copied.evictable_scalar_index_);
    std::swap(evictable_scalar_field_, copied.evictable_scalar_field_);
    std::swap(evictable_vector_field_, copied.evictable_vector_field_);
    std::swap(evictable_fields_, copied.evictable_fields_);
    std::swap(external_source_, copied.external_source_);
    std::swap(external_spec_, copied.external_spec_);
    std::swap(function_output_field_ids_, copied.function_output_field_ids_);
    std::swap(is_milvus_table_external_, copied.is_milvus_table_external_);
    std::swap(has_encryption_zone_, copied.has_encryption_zone_);
    std::atomic_store(&loon_arrow_lob_schema_cache_, ArrowSchemaPtr{});
    return *this;
}

std::shared_ptr<Schema>
Schema::ParseFrom(const milvus::proto::schema::CollectionSchema& schema_proto) {
    auto schema = std::make_shared<Schema>();
    // schema->set_auto_id(schema_proto.autoid());

    // NOTE: only two system

    auto process_field = [&schema, &schema_proto](const auto& child) {
        auto field_id = FieldId(child.fieldid());

        auto f = FieldMeta::ParseFrom(child);
        schema->AddField(std::move(f));

        if (child.is_function_output()) {
            schema->add_function_output_field_id(field_id);
        }

        if (child.is_primary_key()) {
            AssertInfo(!schema->get_primary_field_id().has_value(),
                       "repetitive primary key");
            schema->set_primary_field_id(field_id);
        }

        if (child.is_dynamic()) {
            Assert(schema_proto.enable_dynamic_field());
            AssertInfo(!schema->get_dynamic_field_id().has_value(),
                       "repetitive dynamic field");
            schema->set_dynamic_field_id(field_id);
        }

        auto [has_setting, enabled] =
            GetBoolFromRepeatedKVs(child.type_params(), MMAP_ENABLED_KEY);
        if (has_setting) {
            schema->mmap_fields_[field_id] = enabled;
        }

        auto [has_evictable_setting, evictable_enabled] =
            GetBoolFromRepeatedKVs(child.type_params(), EVICTABLE_KEY);
        if (has_evictable_setting) {
            schema->evictable_fields_[field_id] = evictable_enabled;
        }

        // Parse warmup policy for the field (key: "warmup")
        auto warmup_policy =
            GetStringFromRepeatedKVs(child.type_params(), WARMUP_KEY);
        if (warmup_policy.has_value()) {
            schema->warmup_fields_[field_id] = std::move(warmup_policy).value();
        }
    };

    for (const milvus::proto::schema::FieldSchema& child :
         schema_proto.fields()) {
        process_field(child);
    }

    for (const milvus::proto::schema::StructArrayFieldSchema& child :
         schema_proto.struct_array_fields()) {
        schema->struct_field_ids_[child.name()] = FieldId(child.fieldid());
        const std::string ext_parent = child.external_field().empty()
                                           ? child.name()
                                           : child.external_field();
        schema->struct_external_fields_[child.name()] = ext_parent;
        schema->external_struct_parents_[ext_parent] = child.name();
        for (const auto& sub_field : child.fields()) {
            auto field = sub_field;
            field.set_nullable(field.nullable() || child.nullable());
            process_field(field);
            schema->struct_field_children_[child.name()].emplace_back(
                field.fieldid());
        }
    }

    for (const auto& function : schema_proto.functions()) {
        if (function.type() != milvus::proto::schema::BM25) {
            continue;
        }
        for (const auto output_field_id : function.output_field_ids()) {
            auto field_id = FieldId(output_field_id);
            if (schema->is_function_output(field_id)) {
                schema->bm25_function_output_fields_.emplace(field_id);
            }
        }
        for (const auto& output_field_name : function.output_field_names()) {
            auto it = schema->name_ids_.find(FieldName(output_field_name));
            if (it != schema->name_ids_.end() &&
                schema->is_function_output(it->second)) {
                schema->bm25_function_output_fields_.emplace(it->second);
            }
        }
    }

    std::tie(schema->has_mmap_setting_, schema->mmap_enabled_) =
        GetBoolFromRepeatedKVs(schema_proto.properties(), MMAP_ENABLED_KEY);

    std::optional<std::string> ttl_field_name;
    for (const auto& property : schema_proto.properties()) {
        if (property.key() == COLLECTION_TTL_FIELD_KEY) {
            ttl_field_name = property.value();
            break;
        }
    }
    if (ttl_field_name.has_value()) {
        bool found = false;
        for (const milvus::proto::schema::FieldSchema& child :
             schema_proto.fields()) {
            if (child.name() == ttl_field_name.value()) {
                schema->set_ttl_field_id(FieldId(child.fieldid()));
                found = true;
                break;
            }
        }
        AssertInfo(found, "ttl field name not found in schema fields");
    }
    // Match QueryNode's GetEzByCollProperties. The zone is inherited from
    // the database, independently of whether this process has a cipher plugin.
    schema->has_encryption_zone_ =
        GetStringFromRepeatedKVs(schema_proto.properties(), "cipher.ezID")
            .has_value();

    // Parse collection-level warmup policies
    schema->warmup_vector_index_ = GetStringFromRepeatedKVs(
        schema_proto.properties(), WARMUP_VECTOR_INDEX_KEY);
    schema->warmup_scalar_index_ = GetStringFromRepeatedKVs(
        schema_proto.properties(), WARMUP_SCALAR_INDEX_KEY);
    schema->warmup_scalar_field_ = GetStringFromRepeatedKVs(
        schema_proto.properties(), WARMUP_SCALAR_FIELD_KEY);
    schema->warmup_vector_field_ = GetStringFromRepeatedKVs(
        schema_proto.properties(), WARMUP_VECTOR_FIELD_KEY);

    auto [has_evictable_vector_index, evictable_vector_index] =
        GetBoolFromRepeatedKVs(schema_proto.properties(),
                               EVICTABLE_VECTOR_INDEX_KEY);
    if (has_evictable_vector_index) {
        schema->evictable_vector_index_ = evictable_vector_index;
    }
    auto [has_evictable_scalar_index, evictable_scalar_index] =
        GetBoolFromRepeatedKVs(schema_proto.properties(),
                               EVICTABLE_SCALAR_INDEX_KEY);
    if (has_evictable_scalar_index) {
        schema->evictable_scalar_index_ = evictable_scalar_index;
    }
    auto [has_evictable_scalar_field, evictable_scalar_field] =
        GetBoolFromRepeatedKVs(schema_proto.properties(),
                               EVICTABLE_SCALAR_FIELD_KEY);
    if (has_evictable_scalar_field) {
        schema->evictable_scalar_field_ = evictable_scalar_field;
    }
    auto [has_evictable_vector_field, evictable_vector_field] =
        GetBoolFromRepeatedKVs(schema_proto.properties(),
                               EVICTABLE_VECTOR_FIELD_KEY);
    if (has_evictable_vector_field) {
        schema->evictable_vector_field_ = evictable_vector_field;
    }

    AssertInfo(schema->get_primary_field_id().has_value(),
               "primary key should be specified");

    // Parse external collection properties
    if (!schema_proto.external_source().empty()) {
        schema->set_external_source(schema_proto.external_source());
        schema->set_external_spec(schema_proto.external_spec());
    }

    return schema;
}

ArrowSchemaPtr
BuildFieldArrowSchema(const std::unordered_map<FieldId, FieldMeta>& fields,
                      const std::vector<FieldId>& field_ids,
                      bool use_field_ids,
                      bool text_lob_as_binary) {
    arrow::FieldVector arrow_fields;
    arrow_fields.reserve(field_ids.size());
    for (auto id : field_ids) {
        const auto& meta = fields.at(id);
        const auto type = meta.get_data_type();
        bool nullable_vector = use_field_ids && meta.is_nullable() &&
                               IsVectorDataType(type) &&
                               !IsSparseFloatVectorDataType(type) &&
                               type != DataType::VECTOR_ARRAY;
        std::shared_ptr<arrow::DataType> arrow_type;
        if (nullable_vector ||
            (use_field_ids && text_lob_as_binary && type == DataType::TEXT)) {
            arrow_type = arrow::binary();
        } else {
            arrow_type = GetArrowDataType(meta);
        }
        std::shared_ptr<arrow::KeyValueMetadata> metadata;
        if (!use_field_ids) {
            metadata =
                arrow::key_value_metadata({milvus_storage::ARROW_FIELD_ID_KEY},
                                          {std::to_string(id.get())});
        } else if (nullable_vector) {
            metadata = arrow::key_value_metadata(
                {"dim"}, {std::to_string(meta.get_dim())});
        }
        arrow_fields.push_back(std::make_shared<arrow::Field>(
            use_field_ids ? std::to_string(id.get()) : meta.get_name().get(),
            arrow_type,
            meta.is_nullable(),
            metadata));
    }
    return arrow::schema(arrow_fields);
}

const ArrowSchemaPtr
Schema::ConvertToArrowSchema() const {
    return BuildFieldArrowSchema(fields_, field_ids_, false);
}

const ArrowSchemaPtr
Schema::ConvertToLoonArrowSchema(bool text_lob_as_binary) const {
    if (text_lob_as_binary) {
        auto cached = std::atomic_load(&loon_arrow_lob_schema_cache_);
        if (cached) {
            return cached;
        }
    }
    auto result =
        BuildFieldArrowSchema(fields_, field_ids_, true, text_lob_as_binary);
    if (text_lob_as_binary) {
        std::atomic_store(&loon_arrow_lob_schema_cache_, result);
    }
    return result;
}

proto::schema::CollectionSchema
Schema::ToProto() const {
    proto::schema::CollectionSchema schema_proto;
    schema_proto.set_enable_dynamic_field(dynamic_field_id_opt_.has_value());

    for (const auto& field_id : field_ids_) {
        const auto& meta = fields_.at(field_id);
        auto* field_proto = schema_proto.add_fields();
        *field_proto = meta.ToProto();

        if (primary_field_id_opt_.has_value() &&
            field_id == primary_field_id_opt_.value()) {
            field_proto->set_is_primary_key(true);
        }
        if (dynamic_field_id_opt_.has_value() &&
            field_id == dynamic_field_id_opt_.value()) {
            field_proto->set_is_dynamic(true);
        }
    }

    return schema_proto;
}

std::unique_ptr<std::vector<FieldMeta>>
Schema::AbsentFields(Schema& old_schema) const {
    std::vector<FieldMeta> result;
    result.reserve(fields_.size());
    for (const auto& [field_id, field_meta] : fields_) {
        auto it = old_schema.fields_.find(field_id);
        if (it == old_schema.fields_.end()) {
            result.emplace_back(field_meta);
        }
    }

    return std::make_unique<std::vector<FieldMeta>>(std::move(result));
}

std::shared_ptr<std::vector<std::string>>
Schema::GetExternalColumnNames() const {
    auto columns = std::make_shared<std::vector<std::string>>();
    for (const auto& field_id : field_ids_) {
        auto it = fields_.find(field_id);
        if (it == fields_.end())
            continue;
        if (IsExternalManifestStoredField(field_id)) {
            auto column = GetPhysicalColumnName(field_id);
            if (std::find(columns->begin(), columns->end(), column) ==
                columns->end()) {
                columns->push_back(std::move(column));
            }
        }
    }
    return columns;
}

// Mirror pkg/util/typeutil.StorageColumnResolver. Keep Go and C++ behavior
// aligned when changing external physical-column rules.
bool
Schema::IsExternalDataField(FieldId field_id) const {
    auto it = fields_.find(field_id);
    if (it == fields_.end() || !is_external_collection()) {
        return false;
    }
    const auto& meta = it->second;
    if (!is_milvus_table_external_collection()) {
        return meta.is_external_field();
    }
    return IsMilvusTableExternalDataField(
        field_id, meta.get_name().get(), is_function_output(field_id));
}

bool
Schema::IsExternalManifestStoredField(FieldId field_id) const {
    if (!is_external_collection()) {
        return false;
    }
    if (field_id == TimestampFieldID && RequiresSourceInsertTimestamps()) {
        return true;
    }
    return IsExternalDataField(field_id) || is_function_output(field_id);
}

bool
Schema::RequiresSourceInsertTimestamps() const {
    return is_milvus_table_external_collection() &&
           primary_field_id_opt_.has_value() &&
           IsExternalDataField(primary_field_id_opt_.value());
}

std::string
Schema::GetPhysicalColumnName(FieldId field_id) const {
    const auto& meta = (*this)[field_id];
    if (is_milvus_table_external_collection() &&
        IsExternalDataField(field_id)) {
        return std::to_string(field_id.get());
    }
    if (meta.is_external_field()) {
        if (meta.get_data_type() == DataType::ARRAY ||
            meta.get_data_type() == DataType::VECTOR_ARRAY) {
            auto logical = ParseStructSubFieldPath(meta.get_name().get());
            auto external = ParseStructSubFieldPath(meta.get_external_field());
            if (logical.has_value() && external.has_value() &&
                logical->second == external->second) {
                const auto children =
                    struct_field_children_.find(logical->first);
                const auto ext_it =
                    struct_external_fields_.find(logical->first);
                if (children != struct_field_children_.end() &&
                    ext_it != struct_external_fields_.end() &&
                    ext_it->second == external->first &&
                    std::find(children->second.begin(),
                              children->second.end(),
                              field_id) != children->second.end()) {
                    return ext_it->second;
                }
            }
        }
        return meta.get_external_field();
    }
    return std::to_string(field_id.get());
}

FieldId
Schema::ResolveColumnFieldId(const std::string& column_name) const {
    return ResolveColumnFieldIds(column_name).front();
}

std::vector<FieldId>
Schema::ResolveColumnFieldIds(const std::string& column_name) const {
    if (is_external_collection()) {
        if (is_milvus_table_external_collection()) {
            if (auto field_id = ParseFieldIdColumnName(column_name);
                field_id.has_value() && fields_.count(field_id.value())) {
                return {field_id.value()};
            }
        }
        std::vector<FieldId> field_ids;
        for (const auto fid : field_ids_) {
            const auto& meta = fields_.at(fid);
            if (meta.is_external_field() &&
                GetPhysicalColumnName(fid) == column_name) {
                field_ids.emplace_back(fid);
            }
        }
        if (!field_ids.empty()) {
            return field_ids;
        }
        if (auto field_id = ParseFieldIdColumnName(column_name);
            field_id.has_value()) {
            return {field_id.value()};
        }
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "external column '{}' not found in schema",
                  column_name);
    }
    if (auto field_id = ParseFieldIdColumnName(column_name);
        field_id.has_value()) {
        return {field_id.value()};
    }
    ThrowInfo(ErrorCode::DataFormatBroken,
              "column '{}' is not a valid field id",
              column_name);
}

OrdinaryStructProjections
Schema::GetOrdinaryStructProjections(
    const std::vector<FieldId>& selected_fields) const {
    OrdinaryStructProjections result;
    if (!is_external_collection() || is_milvus_table_external_collection() ||
        selected_fields.empty()) {
        return result;
    }
    const std::unordered_set<FieldId> selected(selected_fields.begin(),
                                               selected_fields.end());
    std::unordered_set<FieldId> registered_ids;
    for (const auto& [name, children] : struct_field_children_) {
        const auto parent_id = struct_field_ids_.at(name);
        const auto ext_parent_it = struct_external_fields_.find(name);
        const std::string& ext_parent =
            ext_parent_it != struct_external_fields_.end()
                ? ext_parent_it->second
                : name;
        AssertInfo(
            !has_field(parent_id) && registered_ids.insert(parent_id).second,
            "invalid or duplicate Struct parent field id {}",
            parent_id.get());
        OrdinaryStructProjection projection{parent_id, {}};
        for (const auto id : children) {
            AssertInfo(registered_ids.insert(id).second,
                       "duplicate Struct child field id {}",
                       id.get());
            if (!selected.count(id)) {
                continue;
            }
            const auto& meta = (*this)[id];
            auto logical = ParseStructSubFieldPath(meta.get_name().get());
            auto external = ParseStructSubFieldPath(meta.get_external_field());
            AssertInfo(
                (meta.get_data_type() == DataType::ARRAY ||
                 meta.get_data_type() == DataType::VECTOR_ARRAY) &&
                    logical.has_value() && logical->first == name &&
                    external.has_value() && external->first == ext_parent &&
                    external->second == logical->second,
                "invalid ordinary external Struct child {} for parent {} "
                "(external_field={})",
                id.get(),
                name,
                ext_parent);
            projection.child_field_ids.push_back(id);
        }
        if (!projection.child_field_ids.empty()) {
            AssertInfo(result.emplace(ext_parent, std::move(projection)).second,
                       "duplicate ordinary external Struct physical column {}",
                       ext_parent);
        }
    }
    return result;
}

std::pair<bool, bool>
Schema::MmapEnabled(const FieldId& field_id) const {
    auto it = mmap_fields_.find(field_id);
    // fallback to  collection-level config
    if (it == mmap_fields_.end()) {
        return {has_mmap_setting_, mmap_enabled_};
    }
    return {true, it->second};
}

const FieldMeta&
Schema::GetFirstArrayFieldInStruct(const std::string& struct_name) const {
    auto cache_it = struct_array_field_cache_.find(struct_name);
    if (cache_it != struct_array_field_cache_.end()) {
        return fields_.at(cache_it->second);
    }

    ThrowInfo(ErrorCode::UnexpectedError,
              "No array field found in struct: {}",
              struct_name);
}

std::pair<bool, std::string>
Schema::WarmupPolicy(const FieldId& field_id,
                     bool is_vector,
                     bool is_index) const {
    // First check field-level warmup policy
    auto it = warmup_fields_.find(field_id);
    if (it != warmup_fields_.end()) {
        return {true, it->second};
    }

    return CollectionWarmupPolicy(is_vector, is_index);
}

std::pair<bool, std::string>
Schema::CollectionWarmupPolicy(bool is_vector, bool is_index) const {
    if (is_vector) {
        if (is_index) {
            return {warmup_vector_index_.has_value(),
                    warmup_vector_index_.value_or("")};
        }
        return {warmup_vector_field_.has_value(),
                warmup_vector_field_.value_or("")};
    }
    if (is_index) {
        return {warmup_scalar_index_.has_value(),
                warmup_scalar_index_.value_or("")};
    }
    return {warmup_scalar_field_.has_value(),
            warmup_scalar_field_.value_or("")};
}

std::pair<bool, bool>
Schema::EvictableEnabled(const FieldId& field_id,
                         bool is_vector,
                         bool is_index) const {
    if (!is_index) {
        auto it = evictable_fields_.find(field_id);
        if (it != evictable_fields_.end()) {
            return {true, it->second};
        }
    }

    if (is_vector) {
        if (is_index) {
            return {evictable_vector_index_.has_value(),
                    evictable_vector_index_.value_or(false)};
        }
        return {evictable_vector_field_.has_value(),
                evictable_vector_field_.value_or(false)};
    }
    if (is_index) {
        return {evictable_scalar_index_.has_value(),
                evictable_scalar_index_.value_or(false)};
    }
    return {evictable_scalar_field_.has_value(),
            evictable_scalar_field_.value_or(false)};
}

}  // namespace milvus
