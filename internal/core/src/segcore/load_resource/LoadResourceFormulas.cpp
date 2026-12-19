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

#include "segcore/load_resource/LoadResourceFormulas.h"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <limits>
#include <map>
#include <optional>
#include <string>
#include <string_view>

#include <milvus-storage/lob_column/lob_reference.h>

#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "index/LoadResource.h"
#include "index/Meta.h"
#include "pb/cgo_msg.pb.h"
#include "storage/AsyncLoadExecutor.h"
#include "storage/FileWriter.h"
#include "storage/LoadAdmissionController.h"
#include "storage/LoadConfig.h"
#include "storage/LocalFileIOPool.h"
#include "storage/ThreadPools.h"

namespace milvus::segcore::load_resource {

using Field = proto::schema::FieldSchema;

uint64_t
Nonnegative(int64_t value) {
    AssertInfo(value >= 0, "negative field resource metadata: {}", value);
    return static_cast<uint64_t>(value);
}

int64_t
TextDocumentCount(const FieldMeta& field, int64_t rows) {
    return TextDocumentCount(field, rows, rows);
}

int64_t
TextDocumentCount(const FieldMeta& field,
                  int64_t rows,
                  int64_t missing_capacity_docs) {
    if (!field.uses_element_text_domain()) {
        return rows;
    }
    const auto schema = field.ToProto();
    const auto param =
        GetStringFromRepeatedKVs(schema.type_params(), "max_capacity");
    if (!param || param->empty()) {
        return missing_capacity_docs;
    }
    std::string_view value = *param;
    if (value.starts_with('+')) {
        value.remove_prefix(1);
    }
    int64_t capacity = 0;
    const auto* end = value.data() + value.size();
    const auto [ptr, ec] = std::from_chars(value.data(), end, capacity);
    if (ec != std::errc{} || ptr != end || capacity <= 0) {
        return missing_capacity_docs;
    }
    return rows > std::numeric_limits<int64_t>::max() / capacity
               ? std::numeric_limits<int64_t>::max()
               : rows * capacity;
}

uint64_t
ExpandBytes(uint64_t bytes, double expansion) {
    if (!std::isfinite(expansion) || expansion <= 0 || expansion == 1) {
        return bytes;
    }
    const auto scaled = std::ceil(static_cast<long double>(bytes) * expansion);
    return scaled >= std::numeric_limits<uint64_t>::max()
               ? std::numeric_limits<uint64_t>::max()
               : static_cast<uint64_t>(scaled);
}

// Preserve the JSON expansion policy using metadata captured with the plan.
uint64_t
ArtifactBytes(int64_t memory, int64_t encoded, double expansion, bool mmap) {
    const auto disk = Nonnegative(encoded);
    const auto bytes =
        ExpandBytes(memory ? Nonnegative(memory) : disk, expansion);
    return mmap ? std::max(bytes, disk) : bytes;
}

uint64_t
FallbackFieldWidth(const FieldMeta& field) {
    // TODO: Binlog writers and compaction must persist decoded bytes per field.
    // Schema widths cannot tell us actual array lengths or sparse vector NNZ.
    // Legacy estimates can understate the actual payload.
    const auto type = field.get_data_type();
    if (IsSparseFloatVectorDataType(type)) {
        return sizeof(std::string_view);
    }
    const auto width = field.get_sizeof();
    // Inline TEXT can vary. Use the stored reference width when size is unknown.
    return type == DataType::TEXT && !width
               ? milvus_storage::lob_column::LOB_REFERENCE_SIZE
               : width;
}

bool
IsVector(const Field& field) {
    return IsVectorDataType(static_cast<DataType>(field.data_type()));
}

bool
HasOffsets(const Field& field) {
    const auto type = static_cast<DataType>(field.data_type());
    return type == DataType::STRING || type == DataType::VARCHAR ||
           type == DataType::JSON || type == DataType::TEXT ||
           type == DataType::GEOMETRY;
}

uint64_t
VectorArrayElementWidth(const Field& field) {
    uint64_t width = 1;
    const auto dim = GetStringFromRepeatedKVs(field.type_params(), "dim");
    if (dim) {
        uint64_t value = 0;
        const auto parsed =
            std::from_chars(dim->data(), dim->data() + dim->size(), value);
        if (parsed.ec == std::errc{} &&
            parsed.ptr == dim->data() + dim->size() && value > 0) {
            switch (static_cast<DataType>(field.element_type())) {
                case DataType::VECTOR_BINARY:
                    width = SaturatingAdd(value, 7u) / 8;
                    break;
                case DataType::VECTOR_FLOAT:
                    width = SaturatingMultiply(value, 4u);
                    break;
                case DataType::VECTOR_FLOAT16:
                case DataType::VECTOR_BFLOAT16:
                    width = SaturatingMultiply(value, 2u);
                    break;
                case DataType::VECTOR_INT8:
                    width = value;
                    break;
                default:
                    break;
            }
        }
    }
    return width;
}

uint64_t
VectorArrayPointerBytes(uint64_t bytes, uint64_t width) {
    const auto numerator =
        static_cast<unsigned __int128>(bytes) * (2 * sizeof(const uint8_t*));
    const auto rounded = numerator / width + (numerator % width != 0);
    return static_cast<uint64_t>(std::min<unsigned __int128>(
        rounded, std::numeric_limits<uint64_t>::max()));
}

bool
IsStringOrJSON(DataType type) {
    return type == DataType::STRING || type == DataType::VARCHAR ||
           type == DataType::JSON;
}

std::unordered_map<int64_t, const Field*>
FieldsById(const proto::schema::CollectionSchema& schema) {
    std::unordered_map<int64_t, const Field*> fields;
    size_t count = schema.fields_size();
    for (const auto& group : schema.struct_array_fields()) {
        count += group.fields_size();
    }
    fields.reserve(count);
    auto add = [&](const Field& field) {
        AssertInfo(fields.emplace(field.fieldid(), &field).second,
                   "duplicate field id in resource estimate: {}",
                   field.fieldid());
    };
    for (const auto& field : schema.fields()) {
        add(field);
    }
    for (const auto& group : schema.struct_array_fields()) {
        for (const auto& field : group.fields()) {
            add(field);
        }
    }
    return fields;
}

LoadResourceRequest
EstimateIndexResourcesFromLoadInfo(const proto::cgo::LoadIndexInfo& info) {
    const auto field_type = static_cast<DataType>(info.field().data_type());
    const auto element_type =
        static_cast<DataType>(info.field().element_type());
    const auto field = FieldMeta::ParseFrom(info.field());
    const auto dim =
        IsVectorDataType(field_type) && !IsSparseFloatVectorDataType(field_type)
            ? field.get_dim()
            : 1;
    std::map<std::string, std::string> params;
    for (const auto& [key, value] : info.index_params()) {
        params.emplace(key, value);
    }
    if (info.current_scalar_index_version() > 0) {
        params[index::SCALAR_INDEX_ENGINE_VERSION] =
            std::to_string(info.current_scalar_index_version());
    }
    if (params.find(index::INDEX_TYPE) == params.end()) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "Can't find index type in index_params");
    }
    std::optional<bool> encrypted;
    if (info.encryption_state() == proto::index::INDEX_ENCRYPTION_PLAIN) {
        encrypted = false;
    } else if (info.encryption_state() ==
               proto::index::INDEX_ENCRYPTION_ENCRYPTED) {
        encrypted = true;
    }
    return index::IndexLoadResource(field_type,
                                    element_type,
                                    info.index_engine_version(),
                                    Nonnegative(info.index_file_size()),
                                    params,
                                    info.enable_mmap(),
                                    info.num_rows(),
                                    dim,
                                    encrypted);
}

uint64_t
ReadWorkers(bool async_load, uint64_t sync_workers, uint64_t slots) {
    const auto workers =
        async_load ? std::numeric_limits<uint64_t>::max() : sync_workers;
    return slots == 0 ? workers : std::min(workers, slots);
}

RuntimeLimits
GetRuntimeLimits(int64_t storage_version) {
    auto& admission = storage::LoadAdmissionController::GetInstance();
    const bool async_load = storage::LoadAsyncReadEnabled();
    const auto slots = admission.CapacitySlots();
    // V2 still finalizes on synchronous load workers.
    const bool uses_sync_workers = !async_load || storage_version == 2;
    const auto sync_workers =
        uses_sync_workers ? static_cast<uint64_t>(std::max<int64_t>(
                                1, ThreadPools::GetLoadExecutorWorkers()))
                          : 0;
    const auto workers = ReadWorkers(async_load, sync_workers, slots);
    const auto async_workers =
        async_load
            ? static_cast<uint64_t>(storage::GetAsyncLoadThreadPoolSize())
            : 0;
    const auto local_workers =
        async_load ? storage::LocalFileIOPool::GetInstance().GetWorkerCount()
                   : 0;
    return {workers,
            storage::FileWriter::GetBufferSize(),
            async_load,
            sync_workers,
            local_workers != 0 ? local_workers : async_workers,
            SaturatingAdd(sync_workers,
                          SaturatingAdd(async_workers, local_workers))};
}

}  // namespace milvus::segcore::load_resource
