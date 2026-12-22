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

#include "segcore/load_resource/ResourceEstimate.h"

#include <cstdint>
#include <optional>
#include <string_view>
#include <unordered_set>
#include <vector>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "segcore/load_resource/LoadResourceFormulas.h"

namespace milvus::segcore {
namespace {

using load_resource::EstimateIndexResourcesFromLoadInfo;
using load_resource::ExpandBytes;
using load_resource::FieldsById;
using load_resource::IsStringOrJSON;
using load_resource::IsVector;
using load_resource::Nonnegative;

SegmentResourceUsage
EstimateResidency(const proto::cgo::SegmentLoadResources& input,
                  const proto::cgo::BatchLoadResourceRequest& request,
                  double string_json_memory_factor) {
    const bool prefer_field_data =
        request.prefer_field_data_when_index_has_raw_data();
    const bool mmap_vector = request.mmap_vector_field();
    const bool mmap_scalar = request.mmap_scalar_field();
    const double factor =
        input.external_collection() ? 2.0 : string_json_memory_factor;
    AssertInfo(input.has_schema(), "resource estimate schema is missing");
    const auto fields = FieldsById(input.schema());
    const auto collection_mmap =
        GetBoolFromRepeatedKVs(input.schema().properties(), "mmap.enabled");
    std::unordered_set<int64_t> skip_fields;
    std::unordered_set<int64_t> bm25_outputs;
    if (!prefer_field_data) {
        skip_fields.reserve(input.indexes_size());
        std::unordered_set<std::string_view> bm25_output_names;
        for (const auto& function : input.schema().functions()) {
            if (function.type() == proto::schema::BM25) {
                bm25_outputs.insert(function.output_field_ids().begin(),
                                    function.output_field_ids().end());
                bm25_output_names.insert(function.output_field_names().begin(),
                                         function.output_field_names().end());
            }
        }
        for (const auto& [id, field] : fields) {
            if (field->is_function_output() &&
                bm25_output_names.contains(field->name())) {
                bm25_outputs.insert(id);
            }
        }
    }
    SegmentResourceUsage usage;

    for (const auto& info : input.indexes()) {
        // The request includes only artifacts; manifest-backed indexes may omit paths.
        const auto field_id = info.field().fieldid();
        const auto field = fields.find(field_id);
        if (field == fields.end()) {
            continue;
        }
        const auto resource = EstimateIndexResourcesFromLoadInfo(info);
        usage.final_memory_bytes =
            SaturatingAdd(usage.final_memory_bytes, resource.final_memory_cost);
        usage.final_disk_bytes =
            SaturatingAdd(usage.final_disk_bytes, resource.final_disk_cost);
        if (prefer_field_data) {
            continue;
        }
        const bool vector = IsVector(info.field());
        if ((resource.has_raw_data && (vector || !input.has_manifest())) ||
            (vector && field->second->is_function_output() &&
             bm25_outputs.contains(field_id))) {
            skip_fields.insert(field_id);
        }
    }

    struct FieldInspection {
        bool any_field_mmap = false;
        bool needs_data = false;
        bool has_mmap_setting = false;
        bool mmap_enabled = false;
        bool has_vector = false;
        bool has_timestamp = false;
        bool has_string_or_json = false;
    };
    std::optional<FieldInspection> unknown_inspection;
    for (const auto& group : input.fields()) {
        uint64_t bytes = 0;
        uint64_t rows = 0;
        for (const auto& log : group.binlogs()) {
            const auto memory = Nonnegative(log.memory_size());
            const auto size =
                memory != 0 ? memory : Nonnegative(log.log_size());
            const auto file_rows = Nonnegative(log.entries_num());
            bytes = SaturatingAdd(bytes, size);
            rows = SaturatingAdd(rows, file_rows);
        }
        const bool unknown_group_fields = input.storage_version() == 2 &&
                                          group.child_fields().empty() &&
                                          group.fieldid() < START_USER_FIELDID;
        FieldInspection inspection;
        auto inspect = [&](int64_t field_id) {
            const auto it = fields.find(field_id);
            if (it == fields.end()) {
                return;
            }
            const auto& field = *it->second;
            inspection.needs_data =
                inspection.needs_data || !skip_fields.contains(field_id);
            auto field_mmap =
                GetBoolFromRepeatedKVs(field.type_params(), "mmap.enabled");
            if (!field_mmap.first) {
                field_mmap = collection_mmap;
            }
            inspection.any_field_mmap =
                inspection.any_field_mmap ||
                (field_mmap.first
                     ? field_mmap.second
                     : (IsVector(field) ? mmap_vector : mmap_scalar));
            inspection.has_mmap_setting =
                inspection.has_mmap_setting || field_mmap.first;
            inspection.mmap_enabled =
                inspection.mmap_enabled || field_mmap.second;
            inspection.has_vector = inspection.has_vector || IsVector(field);
            inspection.has_timestamp =
                inspection.has_timestamp || field_id == TimestampFieldID.get();
            const auto type = static_cast<DataType>(field.data_type());
            inspection.has_string_or_json =
                inspection.has_string_or_json || IsStringOrJSON(type);
        };
        if (unknown_group_fields) {
            // Legacy V2 groups without membership may contain any field,
            // including timestamps and fields backed by both heap and mmap.
            if (unknown_inspection) {
                inspection = *unknown_inspection;
            } else {
                for (const auto& [field_id, field] : fields) {
                    inspect(field_id);
                }
                inspection.needs_data = true;
                inspection.has_timestamp = true;
                unknown_inspection = inspection;
            }
        } else if (group.child_fields().empty()) {
            inspect(group.fieldid());
        } else {
            for (const auto field_id : group.child_fields()) {
                inspect(field_id);
            }
        }
        if (!inspection.needs_data) {
            continue;
        }
        if (inspection.has_timestamp) {
            usage.timestamp_memory_bytes = SaturatingAdd(
                usage.timestamp_memory_bytes, SaturatingMultiply(rows, 8u));
        }
        // Match the loader: one explicit true maps the whole column group.
        // With no explicit setting, any vector selects the vector default.
        const bool mmap =
            unknown_group_fields
                ? inspection.any_field_mmap
                : (inspection.has_mmap_setting
                       ? inspection.mmap_enabled
                       : (inspection.has_vector ? mmap_vector : mmap_scalar));
        if (mmap) {
            usage.mmap_field_count = SaturatingAdd(usage.mmap_field_count, 1u);
            usage.final_disk_bytes =
                SaturatingAdd(usage.final_disk_bytes, bytes);
        }
        if (!mmap || unknown_group_fields) {
            const auto resident = inspection.has_string_or_json && factor > 1
                                      ? ExpandBytes(bytes, factor)
                                      : bytes;
            usage.final_memory_bytes =
                SaturatingAdd(usage.final_memory_bytes, resident);
        }
    }
    return usage;
}

}  // namespace

std::vector<SegmentResourceUsage>
EstimateSegmentResources(const proto::cgo::BatchLoadResourceRequest& request,
                         double string_json_memory_factor) {
    std::vector<SegmentResourceUsage> result;
    result.reserve(request.segments_size());
    for (const auto& input : request.segments()) {
        result.push_back(
            EstimateResidency(input, request, string_json_memory_factor));
    }
    return result;
}

}  // namespace milvus::segcore
