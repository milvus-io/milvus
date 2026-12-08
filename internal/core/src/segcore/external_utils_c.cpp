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
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "arrow/array.h"
#include "arrow/table.h"
#include "common/Consts.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "common/VirtualPK.h"
#include "fmt/format.h"
#include "log/Log.h"
#include "milvus-storage/column_groups.h"
#include "milvus-storage/common/extend_status.h"
#include "storage/loon_ffi/loon_error_code.h"
#include "milvus-storage/ffi_internal/bridge.h"
#include "milvus-storage/properties.h"
#include "milvus-storage/reader.h"
#include "pb/schema.pb.h"
#include "storage/Util.h"
#include "storage/loon_ffi/util.h"
#include "common/EasyAssert.h"

namespace {

void
ThrowIfFFIError(LoonFFIResult result, const std::string& context) {
    if (loon_ffi_is_success(&result) != 0) {
        loon_ffi_free_result(&result);
        return;
    }

    // Single classification entry for LOON FFI codes (low band, extend
    // band, and the producer's retryability probe) -- keep in sync with
    // milvus_table_c.cpp by construction, not by parallel edits.
    auto error_code = milvus::storage::LoonErrCodeToErrorCode(result.err_code);
    const char* msg = loon_ffi_get_errmsg(&result);
    std::string detail = msg != nullptr ? msg : "unknown error";
    loon_ffi_free_result(&result);
    ThrowInfo(error_code, "{}: {}", context, detail);
}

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
    auto parsed = ParseLoonManifestPath(manifest_path);
    if (!parsed.has_value()) {
        ThrowInfo(milvus::ErrorCode::DataFormatBroken,
                  "Invalid manifest path: {}",
                  manifest_path);
    }

    ManifestGuard manifest;
    ThrowIfFFIError(ReadLoonManifest(*parsed, properties, &manifest.manifest),
                    "read external segment manifest");
    if (manifest.manifest == nullptr) {
        ThrowInfo(milvus::ErrorCode::UnexpectedError,
                  "{}",
                  std::string("external segment manifest is nil"));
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

        // 1. Convert C properties to C++ Properties
        //    Properties are fully constructed by the Go caller (base config +
        //    extfs overrides), matching the pattern used by explore/manifest.
        auto properties = std::make_shared<milvus_storage::api::Properties>();
        for (size_t i = 0; i < c_properties->count; i++) {
            const auto& prop = c_properties->properties[i];
            if (prop.key != nullptr && prop.value != nullptr) {
                milvus_storage::api::SetValue(
                    *properties, prop.key, prop.value, true);
            }
        }

        // 2. Read manifest → ColumnGroups
        auto cgs = ReadManifestColumnGroupsWithFFI(manifest_path, c_properties);
        auto mapping = ReadMilvusTableFieldIdMapping(*cgs);

        // Take uses global row offsets across file-local half-open ranges.
        // Collect file boundaries from every column group, including slices
        // whose first row in the underlying file has a nonzero offset.
        std::set<int64_t> boundaries;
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
                    boundaries.insert(rows);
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
        boundaries.insert(total_rows);
        auto reader = milvus_storage::api::Reader::create(
            cgs, nullptr, nullptr, properties);

        struct SampleField {
            milvus::FieldMeta field_meta;
            std::string column_name;
            std::string sample_name;
        };
        std::vector<SampleField> external_fields;
        bool validate_all_files = false;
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
            // Ordinary Struct children share a physical parent column, but
            // each projection contributes its own decoded memory footprint.
            for (const auto& parent : schema.struct_array_fields()) {
                for (const auto& child : parent.fields()) {
                    if (!is_milvus_table && !child.external_field().empty()) {
                        validate_all_files = true;
                    }
                    auto field_schema = child;
                    field_schema.set_nullable(child.nullable() ||
                                              parent.nullable());
                    append_sample_field(field_schema);
                }
            }
            if (is_milvus_table && uses_external_primary_key) {
                // Real-PK milvus-table loading also keeps source insert
                // timestamps so source deltas can honor delete/reinsert order.
                // Account for that eager column in the fake binlog memory size.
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

        // 6. Calculate per-column Arrow buffer size (recursive for nested types)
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

        int64_t num_rows = 0;
        std::map<std::string, int64_t> sampled_sizes;
        auto accumulate = [&](const std::shared_ptr<arrow::Table>& table) {
            num_rows += table->num_rows();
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
                            chunked->chunk(c), field_meta, false, column_name);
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
        };

        const int64_t prefix = std::min<int64_t>(sample_rows, total_rows);
        std::vector<int64_t> indices(prefix);
        std::iota(indices.begin(), indices.end(), int64_t{0});
        if (validate_all_files) {
            indices.insert(indices.end(),
                           boundaries.lower_bound(prefix),
                           std::prev(boundaries.end()));
        }
        // Bound single-take materialization when a segment packs many files so
        // wide vectors or Struct arrays do not spike peak memory with file count.
        const size_t batch_size =
            static_cast<size_t>(std::max<int64_t>(sample_rows, 64));
        for (size_t offset = 0; offset < indices.size(); offset += batch_size) {
            const auto batch_begin =
                indices.begin() + static_cast<std::ptrdiff_t>(offset);
            const auto batch_end =
                indices.begin() + static_cast<std::ptrdiff_t>(std::min(
                                      offset + batch_size, indices.size()));
            auto result =
                reader->take(std::vector<int64_t>(batch_begin, batch_end), 1);
            if (result.ok()) {
                accumulate(*result);
            } else if (validate_all_files && boundaries.size() > 2 &&
                       (result.status().IsInvalid() ||
                        result.status().IsTypeError())) {
                // Arrow cannot concatenate different physical Struct schemas.
                // Project each file in this batch separately to distinguish an
                // unrelated extra child from an absent or incompatible requested
                // child.
                auto first = batch_begin;
                auto end = boundaries.upper_bound(*first);
                while (first != batch_end && end != boundaries.end()) {
                    auto last = std::lower_bound(first, batch_end, *end);
                    if (first != last) {
                        auto part =
                            reader->take(std::vector<int64_t>(first, last), 1);
                        if (!part.ok()) {
                            auto error =
                                milvus_storage::ToSegcoreError(part.status());
                            return milvus::FailureCStatus(&error);
                        }
                        accumulate(*part);
                    }
                    first = last;
                    if (first != batch_end) {
                        end = boundaries.upper_bound(*first);
                    }
                }
            } else {
                auto error = milvus_storage::ToSegcoreError(result.status());
                return milvus::FailureCStatus(&error);
            }
        }
        if (num_rows == 0) {
            return MakeCStatusError("sample returned 0 rows");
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
