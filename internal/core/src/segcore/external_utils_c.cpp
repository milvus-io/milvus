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

#include "segcore/external_utils_c.h"
#include "common/FastMem.h"

#include <algorithm>
#include <cstring>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "arrow/array.h"
#include "arrow/array/util.h"
#include "arrow/table.h"
#include "common/Consts.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "common/VirtualPK.h"
#include "fmt/format.h"
#include "log/Log.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/format/format_reader.h"
#include "storage/KeyRetriever.h"
#include "storage/PluginLoader.h"
#include "storage/StatusToErrorCode.h"
#include "milvus-storage/ffi_internal/bridge.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/reader.h"
#include "nlohmann/json.hpp"
#include "pb/schema.pb.h"
#include "storage/Util.h"
#include "storage/loon_ffi/util.h"

namespace {

void
ThrowIfFFIError(LoonFFIResult result, const std::string& context) {
    if (loon_ffi_is_success(&result) != 0) {
        loon_ffi_free_result(&result);
        return;
    }

    auto extend_status_code =
        milvus_storage::ExtendStatusCodeFromInt(result.err_code);
    auto error_code =
        extend_status_code.has_value()
            ? milvus_storage::ToSegcoreErrorCode(extend_status_code.value())
            : (loon_ffi_is_retryable_errcode(result.err_code) != 0
                   ? milvus::StorageTransientError
                   : milvus::StorageError);
    const char* msg = loon_ffi_get_errmsg(&result);
    std::string detail = msg != nullptr ? msg : "unknown error";
    loon_ffi_free_result(&result);
    ThrowInfo(error_code, "{}: {}", context, detail);
}

struct TransactionGuard {
    LoonTransactionHandle handle = 0;

    ~TransactionGuard() {
        if (handle != 0) {
            loon_transaction_destroy(handle);
        }
    }

    TransactionGuard() = default;
    TransactionGuard(const TransactionGuard&) = delete;
    TransactionGuard&
    operator=(const TransactionGuard&) = delete;
};

struct ManifestGuard {
    LoonManifest* manifest = nullptr;

    ~ManifestGuard() {
        if (manifest != nullptr) {
            loon_manifest_destroy(manifest);
        }
    }

    ManifestGuard() = default;
    ManifestGuard(const ManifestGuard&) = delete;
    ManifestGuard&
    operator=(const ManifestGuard&) = delete;
};

std::shared_ptr<milvus_storage::api::ColumnGroups>
ReadManifestColumnGroupsWithFFI(const char* manifest_path,
                                const LoonProperties* properties) {
    auto j = nlohmann::json::parse(manifest_path);
    auto base_path = j.at("base_path").get<std::string>();
    auto version = j.at("ver").get<int64_t>();

    TransactionGuard transaction;
    ThrowIfFFIError(loon_transaction_begin(base_path.c_str(),
                                           properties,
                                           version,
                                           LOON_TRANSACTION_RESOLVE_FAIL,
                                           1,
                                           &transaction.handle),
                    "open external segment manifest transaction");

    ManifestGuard manifest;
    ThrowIfFFIError(
        loon_transaction_get_manifest(transaction.handle, &manifest.manifest),
        "get external segment manifest");
    if (manifest.manifest == nullptr) {
        throw std::runtime_error("external segment manifest is nil");
    }

    auto cgs = std::make_shared<milvus_storage::api::ColumnGroups>();
    auto status = milvus_storage::column_groups_import(
        &manifest.manifest->column_groups, cgs.get());
    if (!status.ok()) {
        auto error = milvus_storage::ToSegcoreError(status);
        ThrowInfo(error.get_error_code(),
                  "import external segment column groups: {}",
                  error.what());
    }
    return cgs;
}

std::shared_ptr<milvus_storage::api::Properties>
MakeStorageProperties(const LoonProperties* c_properties) {
    auto properties = std::make_shared<milvus_storage::api::Properties>();
    for (size_t i = 0; i < c_properties->count; i++) {
        const auto& prop = c_properties->properties[i];
        if (prop.key != nullptr && prop.value != nullptr) {
            milvus_storage::api::SetValue(
                *properties, prop.key, prop.value, true);
        }
    }
    return properties;
}

}  // namespace

static CStatus
MakeCStatusError(const char* msg) {
    CStatus s;
    s.error_code = milvus::UnexpectedError;
    s.error_msg = strdup(msg);
    return s;
}

CStatus
SampleExternalSegmentFieldSizes(const char* manifest_path,
                                int sample_rows,
                                int64_t collection_id,
                                const LoonProperties* c_properties,
                                CProto collection_schema,
                                CFieldMemSizeList* out) {
    try {
        if (manifest_path == nullptr || manifest_path[0] == '\0') {
            return MakeCStatusError("manifest_path is empty");
        }
        if (c_properties == nullptr) {
            return MakeCStatusError("properties is null");
        }

        auto properties = MakeStorageProperties(c_properties);

        auto cgs = ReadManifestColumnGroupsWithFFI(manifest_path, c_properties);
        auto mapping = ReadMilvusTableFieldIdMapping(*cgs);

        int64_t total_rows = 0;
        for (const auto& cg : *cgs) {
            int64_t rows = 0;
            for (const auto& file : cg->files) {
                if (file.start_index < 0 || file.end_index < file.start_index) {
                    ThrowInfo(milvus::DataFormatBroken,
                              "Invalid row range for external file {}",
                              file.path);
                }
                const auto length = file.end_index - file.start_index;
                if (length > 0) {
                    if (length > std::numeric_limits<int64_t>::max() - rows) {
                        ThrowInfo(
                            milvus::DataFormatBroken,
                            "External column group row count overflows at {}",
                            file.path);
                    }
                    rows += length;
                }
            }
            total_rows = std::max(total_rows, rows);
        }
        if (total_rows == 0 || sample_rows <= 0) {
            return MakeCStatusError("no rows available for sampling");
        }
        auto reader = milvus_storage::api::Reader::create(
            cgs, nullptr, nullptr, *properties);

        struct SampleField {
            milvus::FieldMeta field_meta;
            std::string column_name;
            std::string sample_name;
        };
        std::vector<SampleField> external_fields;
        if (collection_schema.proto_blob != nullptr &&
            collection_schema.proto_size > 0) {
            milvus::proto::schema::CollectionSchema schema;
            auto ok = schema.ParseFromArray(collection_schema.proto_blob,
                                            collection_schema.proto_size);
            if (!ok) {
                return MakeCStatusError("failed to parse collection schema");
            }
            bool is_milvus_table =
                milvus::IsMilvusTableExternalSpec(schema.external_spec());
            external_fields.reserve(schema.fields_size());
            bool uses_external_primary_key = false;
            auto append_sample_field = [&](const auto& field_schema) {
                bool is_milvus_table_data_field =
                    is_milvus_table &&
                    field_schema.fieldid() >= START_USER_FIELDID &&
                    field_schema.name() != milvus::VIRTUAL_PK_FIELD_NAME &&
                    !field_schema.is_function_output();
                if (is_milvus_table_data_field &&
                    field_schema.is_primary_key()) {
                    uses_external_primary_key = true;
                }
                if (field_schema.external_field().empty() &&
                    !is_milvus_table_data_field) {
                    return;
                }
                auto field_meta = milvus::FieldMeta::ParseFrom(field_schema);
                auto physical_mapping = milvus::ResolvePhysicalColumnMapping(
                    is_milvus_table, field_schema);
                auto sample_name = is_milvus_table_data_field
                                       ? std::to_string(field_schema.fieldid())
                                       : field_meta.get_external_field();
                auto column_name = physical_mapping.storage_column_name;
                if (is_milvus_table_data_field && mapping) {
                    auto it =
                        mapping->physical_columns.find(field_schema.fieldid());
                    if (it == mapping->physical_columns.end()) {
                        ThrowInfo(milvus::FieldNotLoaded,
                                  "external field {} has no manifest binding",
                                  field_schema.fieldid());
                    }
                    column_name = it->second;
                }
                external_fields.push_back({std::move(field_meta),
                                           std::move(column_name),
                                           std::move(sample_name)});
            };
            for (const auto& field_schema : schema.fields()) {
                append_sample_field(field_schema);
            }
            for (const auto& parent : schema.struct_array_fields()) {
                for (const auto& child : parent.fields()) {
                    auto field_schema = child;
                    field_schema.set_nullable(child.nullable() ||
                                              parent.nullable());
                    append_sample_field(field_schema);
                }
            }
            if (is_milvus_table && uses_external_primary_key) {
                auto ts_size_key = std::to_string(TimestampFieldID.get());
                auto ts_column_name = ts_size_key;
                if (mapping) {
                    auto it =
                        mapping->physical_columns.find(TimestampFieldID.get());
                    if (it == mapping->physical_columns.end()) {
                        ThrowInfo(milvus::FieldNotLoaded,
                                  "external field {} has no manifest binding",
                                  TimestampFieldID.get());
                    }
                    ts_column_name = it->second;
                }
                external_fields.push_back(
                    {milvus::FieldMeta(milvus::FieldName("Timestamp"),
                                       TimestampFieldID,
                                       milvus::DataType::INT64,
                                       false,
                                       std::nullopt),
                     std::move(ts_column_name),
                     std::move(ts_size_key)});
            }
        }

        std::function<int64_t(const std::shared_ptr<arrow::ArrayData>&)>
            calcArrayDataSize =
                [&](const std::shared_ptr<arrow::ArrayData>& data) -> int64_t {
            int64_t total = 0;
            for (const auto& buf : data->buffers) {
                if (buf) {
                    total += buf->size();
                }
            }
            for (const auto& child : data->child_data) {
                total += calcArrayDataSize(child);
            }
            return total;
        };

        auto fill_size = [](CFieldMemSize& out_size,
                            const std::string& name,
                            int64_t avg_mem_bytes) {
            char* name_copy = static_cast<char*>(malloc(name.size() + 1));
            milvus::fastmem::FastMemcpy(
                name_copy, name.c_str(), name.size() + 1);
            out_size.field_name = name_copy;
            out_size.avg_mem_bytes = avg_mem_bytes;
        };

        const int64_t actual = std::min<int64_t>(sample_rows, total_rows);
        std::vector<int64_t> indices(actual);
        std::iota(indices.begin(), indices.end(), int64_t{0});
        auto result = reader->take(indices, 1);
        if (!result.ok()) {
            auto error = milvus_storage::ToSegcoreError(result.status());
            return milvus::FailureCStatus(&error);
        }
        const auto& table = *result;
        const int64_t num_rows = table->num_rows();
        if (num_rows == 0) {
            return MakeCStatusError("sample returned 0 rows");
        }

        std::map<std::string, int64_t> sampled_sizes;
        if (!external_fields.empty()) {
            for (const auto& sample_field : external_fields) {
                const auto& field_meta = sample_field.field_meta;
                const auto& column_name = sample_field.column_name;
                auto chunked = table->GetColumnByName(column_name);
                if (chunked == nullptr) {
                    ThrowInfo(milvus::DataFormatBroken,
                              "Column '{}' not found in schema",
                              column_name);
                }

                int64_t col_bytes = 0;
                for (int c = 0; c < chunked->num_chunks(); c++) {
                    auto chunk = milvus::storage::NormalizeExternalArrow(
                        chunked->chunk(c), field_meta, column_name);
                    col_bytes += calcArrayDataSize(chunk->data());
                }
                sampled_sizes[sample_field.sample_name] += col_bytes;
            }
        } else {
            int num_cols = table->num_columns();
            for (int i = 0; i < num_cols; i++) {
                int64_t col_bytes = 0;
                auto chunked = table->column(i);
                for (int c = 0; c < chunked->num_chunks(); c++) {
                    auto chunk = milvus::storage::CanonicalizeArrowVariants(
                        chunked->chunk(c));
                    col_bytes += calcArrayDataSize(chunk->data());
                }

                sampled_sizes[table->field(i)->name()] += col_bytes;
            }
        }

        out->sizes = static_cast<CFieldMemSize*>(
            malloc(sizeof(CFieldMemSize) * sampled_sizes.size()));
        out->count = static_cast<int>(sampled_sizes.size());
        size_t i = 0;
        for (const auto& [name, bytes] : sampled_sizes) {
            fill_size(out->sizes[i++], name, bytes / num_rows);
        }

        LOG_INFO(
            "SampleExternalSegmentFieldSizes: sampled {} rows, {} "
            "columns from manifest {}",
            num_rows,
            sampled_sizes.size(),
            manifest_path);

        CStatus ok;
        ok.error_code = milvus::Success;
        ok.error_msg = nullptr;
        return ok;
    } catch (const std::exception& e) {
        return milvus::FailureCStatus(&e);
    }
}

CStatus
ValidateExternalStructColumnGroups(const LoonColumnGroups* c_column_groups,
                                   const LoonProperties* c_properties,
                                   CProto collection_schema) {
    try {
        if (c_column_groups == nullptr) {
            return MakeCStatusError("column_groups is null");
        }
        if (c_properties == nullptr) {
            return MakeCStatusError("properties is null");
        }
        if (collection_schema.proto_blob == nullptr ||
            collection_schema.proto_size <= 0) {
            return MakeCStatusError("collection_schema is empty");
        }

        milvus::proto::schema::CollectionSchema schema;
        if (!schema.ParseFromArray(collection_schema.proto_blob,
                                   collection_schema.proto_size)) {
            return MakeCStatusError("failed to parse collection schema");
        }
        if (milvus::IsMilvusTableExternalSpec(schema.external_spec()) ||
            schema.struct_array_fields().empty()) {
            return milvus::SuccessCStatus();
        }

        struct StructParentGroup {
            std::string column_name;
            std::vector<milvus::FieldMeta> children;
        };
        std::vector<StructParentGroup> parent_groups;
        std::vector<std::string> needed_columns;
        std::unordered_map<std::string, size_t> group_index_by_column;
        for (const auto& parent : schema.struct_array_fields()) {
            for (const auto& child : parent.fields()) {
                if (child.external_field().empty()) {
                    continue;
                }
                auto field_schema = child;
                field_schema.set_nullable(child.nullable() ||
                                          parent.nullable());
                auto physical =
                    milvus::ResolvePhysicalColumnMapping(false, field_schema);
                auto [it, inserted] = group_index_by_column.emplace(
                    physical.storage_column_name, parent_groups.size());
                if (inserted) {
                    needed_columns.push_back(physical.storage_column_name);
                    parent_groups.push_back({physical.storage_column_name, {}});
                }
                parent_groups[it->second].children.push_back(
                    milvus::FieldMeta::ParseFrom(field_schema));
            }
        }
        if (parent_groups.empty()) {
            return milvus::SuccessCStatus();
        }

        auto cgs = std::make_shared<milvus_storage::api::ColumnGroups>();
        auto import_status =
            milvus_storage::column_groups_import(c_column_groups, cgs.get());
        if (!import_status.ok()) {
            auto error = milvus_storage::ToSegcoreError(import_status);
            return milvus::FailureCStatus(&error);
        }

        auto properties = MakeStorageProperties(c_properties);
        std::function<std::string(const std::string&)> key_retriever;
        if (milvus::storage::PluginLoader::GetInstance().getCipherPlugin()) {
            key_retriever = [](const std::string& key_metadata) {
                return milvus::storage::KeyRetriever().GetKey(key_metadata);
            };
        }

        for (const auto& cg : *cgs) {
            if (cg == nullptr) {
                continue;
            }
            for (const auto& file : cg->files) {
                if (file.start_index >= 0 && file.end_index >= 0) {
                    if (file.end_index < file.start_index) {
                        ThrowInfo(milvus::DataFormatBroken,
                                  "Invalid row range for external file {}",
                                  file.path);
                    }
                    if (file.end_index == file.start_index) {
                        continue;
                    }
                }
                auto reader_result =
                    milvus_storage::FormatReader::create(nullptr,
                                                         cg->format,
                                                         file,
                                                         *properties,
                                                         needed_columns,
                                                         key_retriever);
                if (!reader_result.ok()) {
                    auto error =
                        milvus_storage::ToSegcoreError(reader_result.status());
                    return milvus::FailureCStatus(&error);
                }
                auto file_schema = (*reader_result)->get_schema();
                if (file_schema == nullptr) {
                    ThrowInfo(milvus::DataFormatBroken,
                              "External file '{}' has null schema",
                              file.path);
                }
                for (const auto& group : parent_groups) {
                    auto field = file_schema->GetFieldByName(group.column_name);
                    if (field == nullptr) {
                        ThrowInfo(milvus::DataFormatBroken,
                                  "Column '{}' not found in schema",
                                  group.column_name);
                    }
                    auto empty_result = arrow::MakeEmptyArray(field->type());
                    if (!empty_result.ok()) {
                        ThrowInfo(milvus::storage::ArrowStatusToErrorCode(
                                      empty_result),
                                  "create empty Struct sample for '{}': {}",
                                  group.column_name,
                                  empty_result.status().ToString());
                    }
                    for (const auto& child_meta : group.children) {
                        (void)milvus::storage::NormalizeExternalArrow(
                            *empty_result,
                            child_meta,
                            false,
                            group.column_name);
                    }
                }
            }
        }
        return milvus::SuccessCStatus();
    } catch (const std::exception& e) {
        return milvus::FailureCStatus(&e);
    } catch (...) {
        return MakeCStatusError("unknown exception");
    }
}

void
FreeCFieldMemSizeList(CFieldMemSizeList* list) {
    if (list != nullptr && list->sizes != nullptr) {
        for (int i = 0; i < list->count; i++) {
            free(const_cast<char*>(list->sizes[i].field_name));
        }
        free(list->sizes);
        list->sizes = nullptr;
        list->count = 0;
    }
}
