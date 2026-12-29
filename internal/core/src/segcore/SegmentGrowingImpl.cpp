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

#include <algorithm>
#include <cstring>
#include <memory>
#include <new>
#include <mutex>
#include <numeric>
#include <optional>
#include <queue>
#include <string>
#include <thread>
#include <boost/iterator/counting_iterator.hpp>
#include <folly/ScopeGuard.h>
#include <type_traits>
#include <unordered_map>
#include <variant>
#include <vector>

#include "cachinglayer/CacheSlot.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldData.h"
#include "common/Schema.h"
#include "common/Json.h"
#include "common/Types.h"
#include "common/Common.h"
#include "fmt/format.h"
#include "log/Log.h"
#include "nlohmann/json.hpp"
#include "query/PlanNode.h"
#include "query/SearchOnSealed.h"
#include "segcore/Utils.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/memory_planner.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/loon_ffi/property_singleton.h"
#include "storage/loon_ffi/util.h"
#include "storage/Util.h"
#include "storage/ThreadPools.h"
#include "common/TypeTraits.h"
#include "knowhere/comp/index_param.h"

#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/common/constants.h"

namespace milvus::segcore {

using namespace milvus::cachinglayer;

namespace {

int32_t
GetVectorArrayLength(const proto::schema::VectorField& vec_field,
                     DataType element_type,
                     int64_t dim) {
    switch (element_type) {
        case DataType::VECTOR_FLOAT:
            return vec_field.float_vector().data_size() / dim;
        case DataType::VECTOR_FLOAT16:
            return vec_field.float16_vector().size() / (dim * 2);
        case DataType::VECTOR_BFLOAT16:
            return vec_field.bfloat16_vector().size() / (dim * 2);
        case DataType::VECTOR_BINARY:
            return vec_field.binary_vector().size() / (dim / 8);
        case DataType::VECTOR_INT8:
            return vec_field.int8_vector().size() / dim;
        default:
            ThrowInfo(ErrorCode::UnexpectedError,
                      "Unexpected VECTOR_ARRAY element type: {}",
                      element_type);
    }
    return 0;
}

int64_t
GetLoadedFieldRows(
    const std::vector<std::unordered_map<FieldId, std::vector<FieldDataPtr>>>&
        column_group_results,
    FieldId field_id) {
    int64_t rows = 0;
    bool found = false;
    for (const auto& column_group_result : column_group_results) {
        auto it = column_group_result.find(field_id);
        if (it == column_group_result.end()) {
            continue;
        }
        found = true;
        for (const auto& field_data : it->second) {
            rows += field_data->get_num_rows();
        }
    }
    return found ? rows : -1;
}

void
AssertLoadedFieldRows(
    const std::vector<std::unordered_map<FieldId, std::vector<FieldDataPtr>>>&
        column_group_results,
    FieldId field_id,
    int64_t expected_rows,
    const char* field_name) {
    if (expected_rows == 0) {
        return;
    }
    auto rows = GetLoadedFieldRows(column_group_results, field_id);
    AssertInfo(rows == expected_rows,
               "growing segment StorageV3 manifest loads {} rows for {} "
               "field {}, but SegmentLoadInfo expects {} rows",
               rows,
               field_name,
               field_id.get(),
               expected_rows);
}

void
AssertAllLoadedFieldRows(
    const std::vector<std::unordered_map<FieldId, std::vector<FieldDataPtr>>>&
        column_group_results,
    int64_t expected_rows) {
    if (expected_rows == 0) {
        return;
    }

    std::unordered_map<FieldId, int64_t> loaded_rows;
    for (const auto& column_group_result : column_group_results) {
        for (const auto& [field_id, field_data] : column_group_result) {
            auto& rows = loaded_rows[field_id];
            for (const auto& data : field_data) {
                rows += data->get_num_rows();
            }
        }
    }

    for (const auto& [field_id, rows] : loaded_rows) {
        AssertInfo(rows == expected_rows,
                   "growing segment StorageV3 manifest loads {} rows for "
                   "field {}, but SegmentLoadInfo expects {} rows",
                   rows,
                   field_id.get(),
                   expected_rows);
    }
}

void
ExtractArrayLengthsFromFieldData(const std::vector<FieldDataPtr>& field_data,
                                 const FieldMeta& field_meta,
                                 int32_t* array_lengths) {
    auto data_type = field_meta.get_data_type();
    int64_t offset = 0;
    for (const auto& data : field_data) {
        auto num_rows = data->get_num_rows();
        if (data_type == DataType::VECTOR_ARRAY) {
            auto* raw_data = static_cast<const VectorArray*>(data->Data());
            int64_t physical_row = 0;
            for (int64_t i = 0; i < num_rows; ++i) {
                if (data->IsNullable() && !data->is_valid(i)) {
                    array_lengths[offset + i] = 0;
                    continue;
                }
                auto source_index = data->IsNullable() ? physical_row++ : i;
                array_lengths[offset + i] = raw_data[source_index].length();
            }
        } else {
            auto* raw_data = static_cast<const ArrayView*>(data->Data());
            for (int64_t i = 0; i < num_rows; ++i) {
                array_lengths[offset + i] =
                    data->is_valid(i) ? raw_data[i].length() : 0;
            }
        }
        offset += num_rows;
    }
}

void
ExtractArrayLengths(const proto::schema::FieldData& field_data,
                    const FieldMeta& field_meta,
                    int64_t num_rows,
                    int32_t* array_lengths) {
    auto data_type = field_meta.get_data_type();
    if (data_type == DataType::VECTOR_ARRAY) {
        const auto& vector_array = field_data.vectors().vector_array();
        int64_t dim = field_meta.get_dim();
        auto element_type = field_meta.get_element_type();
        bool compact_nullable = false;
        if (field_meta.is_nullable()) {
            int64_t valid_count = 0;
            if (field_data.valid_data_size() == num_rows) {
                for (int64_t i = 0; i < num_rows; ++i) {
                    if (field_data.valid_data(i)) {
                        ++valid_count;
                    }
                }
            }
            auto dense_aligned = vector_array.data_size() == num_rows;
            compact_nullable = field_data.valid_data_size() == num_rows &&
                               vector_array.data_size() == valid_count;
            AssertInfo(
                dense_aligned || compact_nullable,
                "nullable VECTOR_ARRAY supports only dense-aligned data "
                "(data_size == num_rows) or compact data "
                "(valid_data_size == num_rows and data_size == valid_count), "
                "got data_size {}, valid_data_size {}, num_rows {}, "
                "valid_count {}",
                vector_array.data_size(),
                field_data.valid_data_size(),
                num_rows,
                valid_count);
            compact_nullable = compact_nullable && !dense_aligned;
        } else {
            AssertInfo(vector_array.data_size() == num_rows,
                       "non-nullable VECTOR_ARRAY data_size {} must match "
                       "num_rows {}",
                       vector_array.data_size(),
                       num_rows);
        }
        int64_t physical_row = 0;
        auto has_valid_data = field_data.valid_data_size() == num_rows;

        for (int i = 0; i < num_rows; ++i) {
            if (field_meta.is_nullable() && has_valid_data &&
                !field_data.valid_data(i)) {
                array_lengths[i] = 0;
                continue;
            }

            auto source_index = compact_nullable ? physical_row++ : i;
            AssertInfo(source_index < vector_array.data_size(),
                       "VECTOR_ARRAY row {} is missing from field data",
                       source_index);
            array_lengths[i] = GetVectorArrayLength(
                vector_array.data(source_index), element_type, dim);
        }
    } else {
        const auto& array_data = field_data.scalars().array_data();
        auto element_type = field_meta.get_element_type();

        for (int i = 0; i < num_rows; ++i) {
            int32_t array_len = 0;

            switch (element_type) {
                case DataType::BOOL:
                    array_len = array_data.data(i).bool_data().data_size();
                    break;
                case DataType::INT8:
                case DataType::INT16:
                case DataType::INT32:
                    array_len = array_data.data(i).int_data().data_size();
                    break;
                case DataType::INT64:
                    array_len = array_data.data(i).long_data().data_size();
                    break;
                case DataType::FLOAT:
                    array_len = array_data.data(i).float_data().data_size();
                    break;
                case DataType::DOUBLE:
                    array_len = array_data.data(i).double_data().data_size();
                    break;
                case DataType::STRING:
                case DataType::VARCHAR:
                    array_len = array_data.data(i).string_data().data_size();
                    break;
                default:
                    ThrowInfo(ErrorCode::UnexpectedError,
                              "Unexpected array type: {}",
                              element_type);
            }

            array_lengths[i] = array_len;
        }
    }

    if (field_meta.is_nullable() && field_data.valid_data_size() > 0) {
        const auto& valid_data = field_data.valid_data();
        for (int i = 0; i < num_rows; ++i) {
            if (!valid_data[i]) {
                array_lengths[i] = 0;
            }
        }
    }
}

void
ValidateGeometryInsertDataShape(const proto::schema::FieldData& field_data,
                                const FieldMeta& field_meta,
                                int64_t num_rows) {
    AssertInfo(
        field_data.has_scalars() && field_data.scalars().has_geometry_data(),
        "geometry field {} is missing geometry payload",
        field_meta.get_id().get());

    const auto data_size = field_data.scalars().geometry_data().data_size();
    AssertInfo(data_size == num_rows,
               "geometry field {} payload size {} must match num_rows {}",
               field_meta.get_id().get(),
               data_size,
               num_rows);

    if (field_meta.is_nullable()) {
        // Validity is one entry per logical row, resolved the same way the
        // ingest path reads it (FieldData.valid_data on 2.6).
        const auto valid_size = field_data.valid_data_size();
        AssertInfo(valid_size == num_rows,
                   "nullable geometry field {} valid_data size {} must match "
                   "num_rows {}",
                   field_meta.get_id().get(),
                   valid_size,
                   num_rows);
    }
}

}  // namespace

int64_t
SegmentGrowingImpl::PreInsert(int64_t size) {
    auto reserved_begin = insert_record_.reserved.fetch_add(size);
    return reserved_begin;
}

void
SegmentGrowingImpl::mask_with_delete(BitsetTypeView& bitset,
                                     int64_t ins_barrier,
                                     Timestamp timestamp) const {
    deleted_record_.Query(bitset, ins_barrier, timestamp);
}

void
SegmentGrowingImpl::try_remove_chunks(FieldId fieldId) {
    //remove the chunk data to reduce memory consumption
    auto& field_meta = schema_->operator[](fieldId);
    auto data_type = field_meta.get_data_type();
    if (IsVectorDataType(data_type)) {
        if (indexing_record_.HasRawData(fieldId)) {
            auto vec_data_base = insert_record_.get_data_base(fieldId);
            if (vec_data_base && vec_data_base->num_chunk() > 0 &&
                chunk_mutex_.try_lock()) {
                vec_data_base->clear();
                chunk_mutex_.unlock();
            }
        }
    }
}

void
SegmentGrowingImpl::InitializeArrayOffsets() {
    std::unordered_map<std::string, std::vector<FieldId>> struct_fields;
    for (const auto& [field_id, field_meta] : schema_->get_fields()) {
        const auto& field_name = field_meta.get_name().get();

        auto bracket_pos = field_name.find('[');
        if (bracket_pos != std::string::npos && bracket_pos > 0) {
            std::string struct_name = field_name.substr(0, bracket_pos);
            struct_fields[struct_name].push_back(field_id);
        }
    }

    for (const auto& [struct_name, field_ids] : struct_fields) {
        auto array_offsets = std::make_shared<ArrayOffsetsGrowing>();
        FieldId representative_field = field_ids[0];
        for (auto field_id : field_ids) {
            array_offsets_map_[field_id] = array_offsets;
        }
        struct_representative_fields_.insert(representative_field);
        LOG_INFO(
            "Created ArrayOffsetsGrowing for struct '{}' with {} fields, "
            "representative field_id={}",
            struct_name,
            field_ids.size(),
            representative_field.get());
    }
}

ResourceUsage
SegmentGrowingImpl::EstimateSegmentResourceUsage() const {
    int64_t num_rows = get_row_count();
    if (num_rows == 0) {
        return ResourceUsage{0, 0};
    }

    bool growing_mmap_enabled = storage::MmapManager::GetInstance()
                                    .GetMmapConfig()
                                    .GetEnableGrowingMmap();

    int64_t memory_bytes = 0;
    int64_t disk_bytes = 0;

    // 1. Timestamps: always in memory for now
    memory_bytes += num_rows * sizeof(Timestamp);

    // 2. pk2offset_ map: always in memory
    // Use actual allocated memory from the tracking allocator
    memory_bytes += insert_record_.pk2offset_->memory_size();

    // 3. Field data and interim index
    // For vector fields with interim index:
    //   - IVF_FLAT_CC: index stores raw data, so count index_size = raw_size * memExpansionRate (memory)
    //   - SCANN_DVR: index doesn't store raw data, so count raw_size (memory or mmap)
    // For other fields: count raw_size based on mmap setting
    bool interim_index_enabled =
        segcore_config_.get_enable_interim_segment_index();
    bool is_ivf_flat_cc =
        segcore_config_.get_dense_vector_intermin_index_type() ==
        knowhere::IndexEnum::INDEX_FAISS_IVFFLAT_CC;

    for (const auto& [field_id, field_meta] : schema_->get_fields()) {
        if (field_id.get() < START_USER_FIELDID) {
            continue;
        }

        int64_t field_bytes = 0;
        auto data_type = field_meta.get_data_type();

        if (field_meta.is_vector()) {
            // Calculate raw vector size
            // Note: get_dim() cannot be called on sparse vectors, so handle that case separately
            if (data_type == DataType::VECTOR_SPARSE_U32_F32) {
                field_bytes =
                    num_rows *
                    SegmentInternalInterface::get_field_avg_size(field_id);
            } else {
                int64_t dim = field_meta.get_dim();
                switch (data_type) {
                    case DataType::VECTOR_FLOAT:
                        field_bytes = num_rows * dim * sizeof(float);
                        break;
                    case DataType::VECTOR_FLOAT16:
                        field_bytes = num_rows * dim * sizeof(float16);
                        break;
                    case DataType::VECTOR_BFLOAT16:
                        field_bytes = num_rows * dim * sizeof(bfloat16);
                        break;
                    case DataType::VECTOR_BINARY:
                        field_bytes = num_rows * (dim / 8);
                        break;
                    case DataType::VECTOR_INT8:
                        field_bytes = num_rows * dim * sizeof(int8_t);
                        break;
                    default:
                        break;
                }
            }

            // Check if this field has interim index
            bool has_interim_index =
                interim_index_enabled && indexing_record_.is_in(field_id);

            if (has_interim_index) {
                if (data_type == DataType::VECTOR_SPARSE_U32_F32) {
                    // sparse vector interim index does not support file mmap
                    // index memory + raw data memory ~ 2x raw data memory
                    memory_bytes += field_bytes * 2;
                } else {
                    // Dense vector interim index estimation based on index type
                    if (is_ivf_flat_cc) {
                        // IVF_FLAT_CC: index stores raw data
                        // Index memory = raw_size * memExpansionRate
                        memory_bytes += static_cast<int64_t>(
                            field_bytes *
                            segcore_config_
                                .get_interim_index_mem_expansion_rate());
                    } else {
                        // SCANN_DVR or no interim index
                        if (growing_mmap_enabled) {
                            disk_bytes += field_bytes;
                        } else {
                            memory_bytes += field_bytes;
                        }
                    }
                }
            } else {
                if (growing_mmap_enabled) {
                    disk_bytes += field_bytes;
                } else {
                    memory_bytes += field_bytes;
                }
            }
        } else {
            // Scalar fields
            switch (data_type) {
                case DataType::BOOL:
                    field_bytes = num_rows * sizeof(bool);
                    break;
                case DataType::INT8:
                    field_bytes = num_rows * sizeof(int8_t);
                    break;
                case DataType::INT16:
                    field_bytes = num_rows * sizeof(int16_t);
                    break;
                case DataType::INT32:
                    field_bytes = num_rows * sizeof(int32_t);
                    break;
                case DataType::INT64:
                case DataType::TIMESTAMPTZ:
                    field_bytes = num_rows * sizeof(int64_t);
                    break;
                case DataType::FLOAT:
                    field_bytes = num_rows * sizeof(float);
                    break;
                case DataType::DOUBLE:
                    field_bytes = num_rows * sizeof(double);
                    break;
                case DataType::VARCHAR:
                case DataType::TEXT:
                case DataType::GEOMETRY: {
                    auto avg_size =
                        SegmentInternalInterface::get_field_avg_size(field_id);
                    field_bytes = num_rows * avg_size;
                    break;
                }
                case DataType::JSON: {
                    auto avg_size =
                        SegmentInternalInterface::get_field_avg_size(field_id);
                    field_bytes = num_rows * avg_size;
                    break;
                }
                case DataType::ARRAY: {
                    auto avg_size =
                        SegmentInternalInterface::get_field_avg_size(field_id);
                    field_bytes = num_rows * avg_size;
                    break;
                }
                default:
                    break;
            }

            // Scalar fields: memory or disk based on mmap setting
            if (growing_mmap_enabled) {
                disk_bytes += field_bytes;
            } else {
                memory_bytes += field_bytes;
            }
        }
    }

    // 4. Text index (Tantivy)
    {
        std::shared_lock lock(mutex_);
        for (const auto& [field_id, index_variant] : text_indexes_) {
            if (auto* ptr = std::get_if<std::unique_ptr<index::TextMatchIndex>>(
                    &index_variant)) {
                memory_bytes += (*ptr)->ByteSize();
            }
        }
    }

    // 5. Deleted records overhead
    memory_bytes += deleted_record_.mem_size();

    // Apply safety margin
    constexpr double kResourceSafetyMargin = 1.2;
    memory_bytes = static_cast<int64_t>(memory_bytes * kResourceSafetyMargin);
    disk_bytes = static_cast<int64_t>(disk_bytes * kResourceSafetyMargin);

    return ResourceUsage{memory_bytes, disk_bytes};
}

void
SegmentGrowingImpl::UpdateResourceTracking() {
    auto new_resource = EstimateSegmentResourceUsage();

    // Lock to ensure refund-then-charge is atomic
    std::lock_guard<std::mutex> lock(resource_tracking_mutex_);

    auto old_resource = tracked_resource_;

    if (old_resource.AnyGTZero()) {
        Manager::GetInstance().RefundLoadedResource(
            old_resource, fmt::format("growing_segment_{}_refund", id_));
    }

    if (new_resource.AnyGTZero()) {
        Manager::GetInstance().ChargeLoadedResource(
            new_resource, fmt::format("growing_segment_{}_charge", id_));
    }

    tracked_resource_ = new_resource;
}

void
SegmentGrowingImpl::Insert(int64_t reserved_offset,
                           int64_t num_rows,
                           const int64_t* row_ids,
                           const Timestamp* timestamps_raw,
                           InsertRecordProto* insert_record_proto) {
    AssertInfo(insert_record_proto->num_rows() == num_rows,
               "Entities_raw count not equal to insert size");
    // protect schema being changed during insert
    // schema change cannot happends during insertion,
    // otherwise, there might be some data not following new schema
    std::shared_lock lck(sch_mutex_);

    // step 1: check insert data if valid
    std::unordered_map<FieldId, int64_t> field_id_to_offset;
    int64_t field_offset = 0;

    for (const auto& field : insert_record_proto->fields_data()) {
        auto field_id = FieldId(field.field_id());
        AssertInfo(!field_id_to_offset.count(field_id), "duplicate field data");
        field_id_to_offset.emplace(field_id, field_offset++);
        AssertInfo(insert_record_.is_data_exist(field_id),
                   "unexpected new field in growing segment {}, field id {}",
                   id_,
                   field.field_id());
    }

    // segment have latest schema while insert used old one
    // need to fill insert data with field_meta
    for (auto& [field_id, field_meta] : schema_->get_fields()) {
        if (field_id.get() < START_USER_FIELDID) {
            continue;
        }
        if (field_id_to_offset.count(field_id) > 0) {
            continue;
        }
        LOG_INFO(
            "schema newer than insert data found for segment {}, attach empty "
            "field data"
            "not exist field {}, data type {}",
            id_,
            field_id.get(),
            field_meta.get_data_type());
        auto data = bulk_subscript_not_exist_field(field_meta, num_rows);
        insert_record_proto->add_fields_data()->CopyFrom(*data);
        field_id_to_offset.emplace(field_id, field_offset++);
    }

    // Validate geometry row alignment before mutating any segment-owned
    // storage. Geometry scalars are dense at this boundary (nullable rows keep
    // an empty physical payload slot), and valid_data is one entry per logical
    // row. Treating a truncated internal message as NULL later in the index or
    // cache path would be too late: the raw column and validity vectors copy
    // num_rows entries first.
    for (const auto& [field_id, field_meta] : schema_->get_fields()) {
        if (field_id.get() < START_USER_FIELDID ||
            field_meta.get_data_type() != DataType::GEOMETRY) {
            continue;
        }
        auto data_it = field_id_to_offset.find(field_id);
        AssertInfo(data_it != field_id_to_offset.end(),
                   "geometry field {} missing from insert",
                   field_id.get());
        ValidateGeometryInsertDataShape(
            insert_record_proto->fields_data(data_it->second),
            field_meta,
            num_rows);
    }

    // step 2: sort timestamp
    // query node already guarantees that the timestamp is ordered, avoid field data copy in c++

    // step 3: fill into Segment.ConcurrentVector, no mmap_descriptor is used for timestamps
    insert_record_.timestamps_.set_data_raw(
        reserved_offset, timestamps_raw, num_rows);
    stats_.mem_size += num_rows * sizeof(Timestamp);

    for (auto& [field_id, field_meta] : schema_->get_fields()) {
        if (field_id.get() < START_USER_FIELDID) {
            continue;
        }
        AssertInfo(field_id_to_offset.count(field_id),
                   fmt::format("can't find field {}", field_id.get()));
        auto data_offset = field_id_to_offset[field_id];
        if (field_meta.is_nullable()) {
            insert_record_.get_valid_data(field_id)->set_data_raw(
                reserved_offset,
                num_rows,
                &insert_record_proto->fields_data(data_offset),
                field_meta,
                /*allow_gap=*/true);
        }
        if (!indexing_record_.HasRawData(field_id)) {
            insert_record_.get_data_base(field_id)->set_data_raw(
                reserved_offset,
                num_rows,
                &insert_record_proto->fields_data(data_offset),
                field_meta);
        }

        //insert vector data into index
        if (segcore_config_.get_enable_interim_segment_index()) {
            indexing_record_.AppendingIndex(
                reserved_offset,
                num_rows,
                field_id,
                &insert_record_proto->fields_data(data_offset),
                insert_record_,
                field_meta);
        }

        if (struct_representative_fields_.count(field_id) > 0) {
            auto offsets_it = array_offsets_map_.find(field_id);
            if (offsets_it != array_offsets_map_.end()) {
                std::vector<int32_t> array_lengths(num_rows);
                ExtractArrayLengths(
                    insert_record_proto->fields_data(data_offset),
                    field_meta,
                    num_rows,
                    array_lengths.data());
                offsets_it->second->Insert(
                    reserved_offset, array_lengths.data(), num_rows);
            }
        }

        // index text.
        if (field_meta.enable_match()) {
            // TODO: iterate texts and call `AddText` instead of `AddTexts`. This may cost much more memory.
            std::vector<std::string> texts(
                insert_record_proto->fields_data(data_offset)
                    .scalars()
                    .string_data()
                    .data()
                    .begin(),
                insert_record_proto->fields_data(data_offset)
                    .scalars()
                    .string_data()
                    .data()
                    .end());
            FixedVector<bool> texts_valid_data(
                insert_record_proto->fields_data(data_offset)
                    .valid_data()
                    .begin(),
                insert_record_proto->fields_data(data_offset)
                    .valid_data()
                    .end());
            AddTexts(field_id,
                     texts.data(),
                     texts_valid_data.data(),
                     num_rows,
                     reserved_offset);
        }

        // update average row data size
        auto field_data_size = GetRawDataSizeOfDataArray(
            &insert_record_proto->fields_data(data_offset),
            field_meta,
            num_rows);
        if (IsVariableDataType(field_meta.get_data_type())) {
            SegmentInternalInterface::set_field_avg_size(
                field_id, num_rows, field_data_size);
        }

        // Build geometry cache for GEOMETRY fields
        if (field_meta.get_data_type() == DataType::GEOMETRY &&
            segcore_config_.get_enable_geometry_cache()) {
            BuildGeometryCacheForInsert(
                field_id,
                &insert_record_proto->fields_data(data_offset),
                reserved_offset,
                num_rows);
        }

        stats_.mem_size += field_data_size;

        try_remove_chunks(field_id);
    }

    // step 4: set pks to offset
    auto field_id = schema_->get_primary_field_id().value_or(FieldId(-1));
    AssertInfo(field_id.get() != INVALID_FIELD_ID, "Primary key is -1");
    std::vector<PkType> pks(num_rows);
    ParsePksFromFieldData(pks,
                          *insert_record_proto->mutable_fields_data(
                              field_id_to_offset[field_id]));
    for (int i = 0; i < num_rows; ++i) {
        insert_record_.insert_pk(pks[i], reserved_offset + i);
    }

    // step 5: update the resource usage
    UpdateResourceTracking();

    // step 6: update small indexes
    insert_record_.ack_responder_.AddSegment(reserved_offset,
                                             reserved_offset + num_rows);
}

void
SegmentGrowingImpl::LoadFieldData(const LoadFieldDataInfo& infos,
                                  milvus::OpContext* op_ctx) {
    milvus::OpContext fallback_ctx;
    op_ctx = op_ctx ? op_ctx : &fallback_ctx;
    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadFieldData()");
    switch (infos.storage_version) {
        case 2:
            load_column_group_data_internal(infos, op_ctx);
            break;
        default:
            load_field_data_internal(infos, op_ctx);
            break;
    }
}

void
SegmentGrowingImpl::load_field_data_internal(const LoadFieldDataInfo& infos,
                                             milvus::OpContext* op_ctx) {
    CheckCancellation(
        op_ctx, id_, "SegmentGrowingImpl::load_field_data_internal()");
    AssertInfo(infos.field_infos.find(TimestampFieldID.get()) !=
                   infos.field_infos.end(),
               "timestamps field data should be included");
    AssertInfo(
        infos.field_infos.find(RowFieldID.get()) != infos.field_infos.end(),
        "rowID field data should be included");
    auto primary_field_id =
        schema_->get_primary_field_id().value_or(FieldId(-1));
    AssertInfo(primary_field_id.get() != INVALID_FIELD_ID, "Primary key is -1");
    AssertInfo(infos.field_infos.find(primary_field_id.get()) !=
                   infos.field_infos.end(),
               "primary field data should be included");

    size_t num_rows = storage::GetNumRowsForLoadInfo(infos);
    auto reserved_offset = PreInsert(num_rows);
    const auto cancel_token =
        op_ctx ? op_ctx->cancellation_token : folly::CancellationToken{};
    for (auto& [id, info] : infos.field_infos) {
        auto field_id = FieldId(id);
        CheckCancellation(op_ctx,
                          id_,
                          field_id.get(),
                          "SegmentGrowingImpl::load_field_data_internal()");
        auto insert_files = info.insert_files;
        storage::SortByPath(insert_files);

        auto channel = std::make_shared<FieldDataChannel>();
        auto& pool =
            ThreadPools::GetThreadPool(milvus::ThreadPoolPriority::MIDDLE);

        int total = 0;
        for (int num : info.entries_nums) {
            total += num;
        }
        if (total != info.row_count) {
            AssertInfo(total <= info.row_count,
                       "binlog number should less than or equal row_count");
            auto field_meta = get_schema()[field_id];
            AssertInfo(field_meta.is_nullable(),
                       "nullable must be true when lack rows");
            auto lack_num = info.row_count - total;
            auto field_data =
                storage::CreateFieldData(field_meta.get_data_type(),
                                         field_meta.get_element_type(),
                                         true,
                                         1,
                                         lack_num);
            field_data->FillFieldData(field_meta.default_value(), lack_num);
            channel->push(field_data);
        }

        LOG_INFO("segment {} loads field {} with num_rows {}",
                 this->get_segment_id(),
                 field_id.get(),
                 num_rows);
        auto load_future = pool.Submit(LoadFieldDatasFromRemote,
                                       insert_files,
                                       channel,
                                       infos.load_priority,
                                       cancel_token);
        auto drain_load =
            folly::makeGuard([&]() { storage::DrainFuture(load_future); });

        LOG_INFO("segment {} submits load field {} task to thread pool",
                 this->get_segment_id(),
                 field_id.get());
        auto field_data = storage::CollectFieldDataChannel(channel);
        CheckCancellation(op_ctx,
                          id_,
                          field_id.get(),
                          "SegmentGrowingImpl::load_field_data_internal()");
        load_field_data_common(
            field_id, reserved_offset, field_data, primary_field_id, num_rows);
        // Build geometry cache for GEOMETRY fields, matching both storage-v2
        // load paths. Without this the rows loaded here are acked below
        // (readable) but have no cache entry, so once a later insert populates
        // the cache at its own absolute offsets, every query against these
        // historical rows reads an unfilled slot and silently reports no
        // match.
        //
        // The system fields (RowID, Timestamp) come through this loop too and
        // are absent from schema_->fields_, so guard the schema lookup the
        // same way load_field_data_common does.
        if (field_id != TimestampFieldID && field_id != RowFieldID &&
            schema_->operator[](field_id).get_data_type() ==
                DataType::GEOMETRY &&
            segcore_config_.get_enable_geometry_cache()) {
            BuildGeometryCacheForLoad(field_id, field_data, reserved_offset);
        }
    }

    CheckCancellation(
        op_ctx, id_, "SegmentGrowingImpl::load_field_data_internal()");
    // step 5: update small indexes
    insert_record_.ack_responder_.AddSegment(reserved_offset,
                                             reserved_offset + num_rows);
}

void
SegmentGrowingImpl::load_field_data_common(
    FieldId field_id,
    size_t reserved_offset,
    const std::vector<FieldDataPtr>& field_data,
    FieldId primary_field_id,
    size_t num_rows) {
    if (field_id == TimestampFieldID) {
        // step 2: sort timestamp
        // query node already guarantees that the timestamp is ordered, avoid field data copy in c++

        // step 3: fill into Segment.ConcurrentVector
        insert_record_.timestamps_.set_data_raw(reserved_offset, field_data);
        return;
    }

    if (field_id == RowFieldID) {
        return;
    }

    auto field_meta = (*schema_)[field_id];

    if (!indexing_record_.HasRawData(field_id)) {
        if (insert_record_.is_valid_data_exist(field_id)) {
            insert_record_.get_valid_data(field_id)->set_data_raw(field_data);
        }
        insert_record_.get_data_base(field_id)->set_data_raw(reserved_offset,
                                                             field_data);
    }
    if (segcore_config_.get_enable_interim_segment_index()) {
        auto offset = reserved_offset;
        for (auto& data : field_data) {
            auto row_count = data->get_num_rows();
            indexing_record_.AppendingIndex(
                offset, row_count, field_id, data, insert_record_, field_meta);
            offset += row_count;
        }
    }
    try_remove_chunks(field_id);

    if (field_id == primary_field_id) {
        insert_record_.insert_pks(field_data);
    }

    // update average row data size
    if (IsVariableDataType(field_meta.get_data_type())) {
        SegmentInternalInterface::set_field_avg_size(
            field_id, num_rows, storage::GetByteSizeOfFieldDatas(field_data));
    }

    // build text match index
    if (field_meta.enable_match()) {
        auto pinned = GetTextIndex(nullptr, field_id);
        auto index = pinned.get();
        index->BuildIndexFromFieldData(field_data, field_meta.is_nullable());
        index->Commit();
        // Reload reader so that the index can be read immediately
        index->Reload();
    }

    if (struct_representative_fields_.count(field_id) > 0) {
        auto offsets_it = array_offsets_map_.find(field_id);
        if (offsets_it != array_offsets_map_.end()) {
            std::vector<int32_t> array_lengths(num_rows);
            ExtractArrayLengthsFromFieldData(
                field_data, field_meta, array_lengths.data());
            offsets_it->second->Insert(
                reserved_offset, array_lengths.data(), num_rows);
        }
    }

    // update the mem size
    stats_.mem_size += storage::GetByteSizeOfFieldDatas(field_data);

    LOG_INFO("segment {} loads field {} done",
             this->get_segment_id(),
             field_id.get());
}

void
SegmentGrowingImpl::load_column_group_data_internal(
    const LoadFieldDataInfo& infos, milvus::OpContext* op_ctx) {
    CheckCancellation(
        op_ctx, id_, "SegmentGrowingImpl::load_column_group_data_internal()");
    auto primary_field_id =
        schema_->get_primary_field_id().value_or(FieldId(-1));

    size_t num_rows = storage::GetNumRowsForLoadInfo(infos);
    auto reserved_offset = PreInsert(num_rows);
    auto parallel_degree =
        static_cast<uint64_t>(DEFAULT_FIELD_MAX_MEMORY_LIMIT / FILE_SLICE_SIZE);

    const auto& fields = schema_->get_fields();
    for (auto& [id, info] : infos.field_infos) {
        auto column_group_id = FieldId(id);
        CheckCancellation(
            op_ctx,
            id_,
            column_group_id.get(),
            "SegmentGrowingImpl::load_column_group_data_internal()");
        auto insert_files = info.insert_files;
        storage::SortByPath(insert_files);
        auto fs = milvus_storage::ArrowFileSystemSingleton::GetInstance()
                      .GetArrowFileSystem();
        LOG_INFO(
            "[StorageV2] segment {} loads column group {} with num_rows {}",
            this->get_segment_id(),
            column_group_id.get(),
            num_rows);

        auto prepared_files = PrepareGrowingParquetFiles(insert_files,
                                                         fs,
                                                         infos.load_priority,
                                                         op_ctx,
                                                         id_,
                                                         column_group_id.get());
        std::unordered_map<FieldId, std::vector<FieldDataPtr>> field_data_map;
        static const std::string operation =
            "SegmentGrowingImpl::load_column_group_data_internal()";
        std::mutex scratch_mutex;
        auto convert = [&](const arrow::Table& table, auto&& append) {
            size_t batch_num_rows = table.num_rows();
            for (int i = 0; i < table.schema()->num_fields(); ++i) {
                CheckCancellation(
                    op_ctx, id_, column_group_id.get(), operation);
                AssertInfo(
                    table.schema()->field(i)->metadata()->Contains(
                        milvus_storage::ARROW_FIELD_ID_KEY),
                    "[StorageV2] field id not found in metadata for field "
                    "{}",
                    table.schema()->field(i)->name());
                auto field_id =
                    std::stoll(table.schema()
                                   ->field(i)
                                   ->metadata()
                                   ->Get(milvus_storage::ARROW_FIELD_ID_KEY)
                                   ->data());
                const auto it = fields.find(FieldId(field_id));
                if (it == fields.end()) {
                    continue;
                }

                const auto& field = it->second;
                auto data_type = field.get_data_type();
                auto field_data = storage::CreateFieldData(
                    data_type,
                    field.get_element_type(),
                    field.is_nullable(),
                    IsVectorDataType(data_type) &&
                            !IsSparseFloatVectorDataType(data_type)
                        ? field.get_dim()
                        : 1,
                    batch_num_rows);
                // Bound temporary decoded buffers to one column per group.
                if (IsArrayDataType(data_type) ||
                    IsSparseFloatVectorDataType(data_type) ||
                    data_type == DataType::BOOL) {
                    std::lock_guard lock(scratch_mutex);
                    CheckCancellation(
                        op_ctx, id_, column_group_id.get(), operation);
                    field_data->FillFieldData(table.column(i));
                } else {
                    field_data->FillFieldData(table.column(i));
                }
                append(it->first, std::move(field_data));
            }
        };

        auto append = [&](FieldId id, FieldDataPtr data) {
            field_data_map[id].push_back(std::move(data));
        };

        // Keep only out-of-order results. Never wait for an earlier file under admission.
        using Columns = std::vector<std::pair<FieldId, FieldDataPtr>>;
        std::mutex merge_mutex;
        size_t next = 0;
        std::unordered_map<size_t, Columns> pending;
        auto consume = [&](size_t index, const arrow::Table& table) {
            Columns columns;
            columns.reserve(table.num_columns());
            convert(table, [&](FieldId id, FieldDataPtr data) {
                columns.emplace_back(id, std::move(data));
            });

            std::lock_guard lock(merge_mutex);
            CheckCancellation(op_ctx, id_, column_group_id.get(), operation);
            if (index != next) {
                pending.emplace(index, std::move(columns));
                return;
            }
            for (;;) {
                for (auto& [id, data] : columns) {
                    append(id, std::move(data));
                }
                auto it = pending.find(++next);
                if (it == pending.end()) {
                    break;
                }
                columns = std::move(it->second);
                pending.erase(it);
            }
        };
        if (!TryReadGrowingRowGroups(insert_files,
                                     prepared_files,
                                     infos.load_priority,
                                     op_ctx,
                                     consume)) {
            auto column_group_info =
                FieldDataInfo(column_group_id.get(), num_rows, "");
            column_group_info.arrow_reader_channel->set_capacity(
                parallel_degree);

            auto& pool =
                ThreadPools::GetThreadPool(milvus::ThreadPoolPriority::MIDDLE);

            // Get all row groups for each file
            std::vector<std::vector<int64_t>> row_group_lists;
            row_group_lists.reserve(insert_files.size());
            for (const auto& prepared : prepared_files) {
                auto& groups = row_group_lists.emplace_back(
                    prepared->row_group_metadata().size());
                std::iota(groups.begin(), groups.end(), 0);
            }

            // create parallel degree split strategy
            auto strategy =
                std::make_unique<ParallelDegreeSplitStrategy>(parallel_degree);

            auto load_future = pool.Submit([&]() {
                return LoadWithStrategy(insert_files,
                                        column_group_info.arrow_reader_channel,
                                        DEFAULT_FIELD_MAX_MEMORY_LIMIT,
                                        std::move(strategy),
                                        row_group_lists,
                                        fs,
                                        nullptr,
                                        infos.load_priority,
                                        prepared_files,
                                        op_ctx);
            });

            LOG_INFO(
                "[StorageV2] segment {} submits load column group {} task to "
                "thread pool",
                this->get_segment_id(),
                column_group_id.get());

            // The load task captures this frame by reference and may be blocked
            // pushing into the bounded channel. If the consumer loop below throws
            // (e.g. on cancellation), drain the channel and join load_future before
            // unwinding.
            bool channel_exhausted = false;
            auto drain_on_unwind = folly::makeGuard([&]() {
                if (!channel_exhausted) {
                    try {
                        std::shared_ptr<milvus::ArrowDataWrapper> discard;
                        while (column_group_info.arrow_reader_channel->pop(
                            discard)) {
                        }
                    } catch (...) {
                    }
                }
                storage::DrainFuture(load_future);
            });

            std::shared_ptr<milvus::ArrowDataWrapper> r;

            while (column_group_info.arrow_reader_channel->pop(r)) {
                CheckCancellation(
                    op_ctx, id_, column_group_id.get(), operation);
                for (const auto& table_info : r->arrow_tables) {
                    convert(*table_info.table, append);
                }
            }
            // The loop consumed the close marker, even if the producer failed.
            channel_exhausted = true;
            // access underlying feature to get exception if any
            load_future.get();
            drain_on_unwind.dismiss();
        }

        for (auto& [field_id, field_data] : field_data_map) {
            CheckCancellation(
                op_ctx,
                id_,
                field_id.get(),
                "SegmentGrowingImpl::load_column_group_data_internal()");
            load_field_data_common(field_id,
                                   reserved_offset,
                                   field_data,
                                   primary_field_id,
                                   num_rows);
            // Build geometry cache for GEOMETRY fields
            if (schema_->operator[](field_id).get_data_type() ==
                    DataType::GEOMETRY &&
                segcore_config_.get_enable_geometry_cache()) {
                BuildGeometryCacheForLoad(
                    field_id, field_data, reserved_offset);
            }
        }
    }

    CheckCancellation(
        op_ctx, id_, "SegmentGrowingImpl::load_column_group_data_internal()");
    // step 5: update small indexes
    insert_record_.ack_responder_.AddSegment(reserved_offset,
                                             reserved_offset + num_rows);
}

SegcoreError
SegmentGrowingImpl::Delete(int64_t size,
                           const IdArray* ids,
                           const Timestamp* timestamps_raw) {
    auto field_id = schema_->get_primary_field_id().value_or(FieldId(-1));
    AssertInfo(field_id.get() != -1, "Primary key is -1");
    auto& field_meta = schema_->operator[](field_id);
    std::vector<PkType> pks(size);
    ParsePksFromIDs(pks, field_meta.get_data_type(), *ids);

    // filter out the deletions that the primary key not exists
    std::vector<std::tuple<Timestamp, PkType>> ordering(size);
    for (int i = 0; i < size; i++) {
        ordering[i] = std::make_tuple(timestamps_raw[i], pks[i]);
    }
    auto end =
        std::remove_if(ordering.begin(),
                       ordering.end(),
                       [&](const std::tuple<Timestamp, PkType>& record) {
                           return !insert_record_.contain(std::get<1>(record));
                       });
    size = end - ordering.begin();
    ordering.resize(size);
    if (size == 0) {
        return SegcoreError::success();
    }

    // step 1: sort timestamp
    std::sort(ordering.begin(), ordering.end());
    std::vector<PkType> sort_pks(size);
    std::vector<Timestamp> sort_timestamps(size);

    for (int i = 0; i < size; i++) {
        auto [t, pk] = ordering[i];
        sort_timestamps[i] = t;
        sort_pks[i] = pk;
    }

    // step 2: fill delete record
    deleted_record_.StreamPush(sort_pks, sort_timestamps.data());

    // step 3: update resource tracking
    UpdateResourceTracking();

    return SegcoreError::success();
}

void
SegmentGrowingImpl::LoadDeletedRecord(const LoadDeletedRecordInfo& info) {
    AssertInfo(info.row_count > 0, "The row count of deleted record is 0");
    AssertInfo(info.primary_keys, "Deleted primary keys is null");
    AssertInfo(info.timestamps, "Deleted timestamps is null");
    // step 1: get pks and timestamps
    auto field_id =
        schema_->get_primary_field_id().value_or(FieldId(INVALID_FIELD_ID));
    AssertInfo(field_id.get() != INVALID_FIELD_ID,
               "Primary key has invalid field id");
    auto& field_meta = schema_->operator[](field_id);
    int64_t size = info.row_count;
    std::vector<PkType> pks(size);
    ParsePksFromIDs(pks, field_meta.get_data_type(), *info.primary_keys);
    auto timestamps = reinterpret_cast<const Timestamp*>(info.timestamps);

    // step 2: push delete info to delete_record
    deleted_record_.LoadPush(pks, timestamps);
}

PinWrapper<SpanBase>
SegmentGrowingImpl::chunk_data_impl(milvus::OpContext* op_ctx,
                                    FieldId field_id,
                                    int64_t chunk_id) const {
    return PinWrapper<SpanBase>(
        get_insert_record().get_span_base(field_id, chunk_id));
}

void
SegmentGrowingImpl::ApplyFieldValidData(milvus::OpContext* op_ctx,
                                        FieldId field_id,
                                        int64_t chunk_id,
                                        int64_t offset,
                                        int64_t size,
                                        TargetBitmapView valid_result) const {
    (void)op_ctx;
    if (size == 0) {
        return;
    }
    auto& field_meta = schema_->operator[](field_id);
    if (!field_meta.is_nullable()) {
        return;
    }

    auto valid_vec_ptr = insert_record_.get_valid_data(field_id);
    auto data = insert_record_.get_data_base(field_id);
    auto row_offset = data->get_size_per_chunk() * chunk_id + offset;
    auto valid_data = valid_vec_ptr->get_chunk_data(row_offset);
    for (int64_t i = 0; i < size; ++i) {
        if (!valid_data[i]) {
            valid_result[i] = false;
        }
    }
}

PinWrapper<std::pair<std::vector<std::string_view>, ValidityView>>
SegmentGrowingImpl::chunk_string_view_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    ThrowInfo(ErrorCode::NotImplemented,
              "chunk string view impl not implement for growing segment");
}

PinWrapper<std::pair<std::vector<ArrayView>, ValidityView>>
SegmentGrowingImpl::chunk_array_view_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    ThrowInfo(ErrorCode::NotImplemented,
              "chunk array view impl not implement for growing segment");
}

PinWrapper<std::pair<std::vector<VectorArrayView>, ValidityView>>
SegmentGrowingImpl::chunk_vector_array_view_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    ThrowInfo(ErrorCode::NotImplemented,
              "chunk vector array view impl not implement for growing segment");
}

PinWrapper<std::pair<std::vector<std::string_view>, FixedVector<bool>>>
SegmentGrowingImpl::chunk_string_views_by_offsets(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    const FixedVector<int32_t>& offsets) const {
    ThrowInfo(ErrorCode::NotImplemented,
              "chunk view by offsets not implemented for growing segment");
}

PinWrapper<std::pair<std::vector<ArrayView>, FixedVector<bool>>>
SegmentGrowingImpl::chunk_array_views_by_offsets(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    int64_t chunk_id,
    const FixedVector<int32_t>& offsets) const {
    ThrowInfo(
        ErrorCode::NotImplemented,
        "chunk array views by offsets not implemented for growing segment");
}

int64_t
SegmentGrowingImpl::num_chunk(FieldId field_id) const {
    auto size = get_insert_record().ack_responder_.GetAck();
    return upper_div(size, segcore_config_.get_chunk_rows());
}

DataType
SegmentGrowingImpl::GetFieldDataType(milvus::FieldId field_id) const {
    auto& field_meta = schema_->operator[](field_id);
    return field_meta.get_data_type();
}

void
SegmentGrowingImpl::search_batch_pks(
    const std::vector<PkType>& pks,
    const Timestamp* timestamps,
    bool include_same_ts,
    const std::function<void(const SegOffset offset, const Timestamp ts)>&
        callback) const {
    for (size_t i = 0; i < pks.size(); ++i) {
        auto timestamp = timestamps[i];
        auto offsets =
            insert_record_.search_pk(pks[i], timestamp, include_same_ts);
        for (auto offset : offsets) {
            callback(offset, timestamp);
        }
    }
}

void
SegmentGrowingImpl::vector_search(SearchInfo& search_info,
                                  const void* query_data,
                                  const size_t* query_offsets,
                                  int64_t query_count,
                                  Timestamp timestamp,
                                  const BitsetView& bitset,
                                  milvus::OpContext* op_context,
                                  SearchResult& output) const {
    query::SearchOnGrowing(*this,
                           search_info,
                           query_data,
                           query_offsets,
                           query_count,
                           timestamp,
                           bitset,
                           op_context,
                           output);
}

std::unique_ptr<DataArray>
SegmentGrowingImpl::bulk_subscript(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const int64_t* seg_offsets,
    int64_t count,
    const std::vector<std::string>& dynamic_field_names) const {
    Assert(!dynamic_field_names.empty());
    auto& field_meta = schema_->operator[](field_id);
    auto vec_ptr = insert_record_.get_data_base(field_id);
    auto result = CreateEmptyScalarDataArray(count, field_meta);
    if (field_meta.is_nullable()) {
        auto valid_data_ptr = insert_record_.get_valid_data(field_id);
        auto res = result->mutable_valid_data()->mutable_data();
        for (int64_t i = 0; i < count; ++i) {
            auto offset = seg_offsets[i];
            res[i] = valid_data_ptr->is_valid(offset);
        }
    }
    auto vec = dynamic_cast<const ConcurrentVector<Json>*>(vec_ptr);
    auto dst = result->mutable_scalars()->mutable_json_data()->mutable_data();
    auto& src = *vec;
    for (int64_t i = 0; i < count; ++i) {
        auto offset = seg_offsets[i];
        dst->at(i) =
            ExtractSubJson(std::string_view(src[offset]), dynamic_field_names);
    }
    return result;
}

std::unique_ptr<DataArray>
SegmentGrowingImpl::bulk_subscript(milvus::OpContext* op_ctx,
                                   FieldId field_id,
                                   const int64_t* seg_offsets,
                                   int64_t count) const {
    auto& field_meta = schema_->operator[](field_id);
    auto vec_ptr = insert_record_.get_data_base(field_id);
    if (field_meta.is_vector()) {
        int64_t valid_count = count;
        const bool* valid_data = nullptr;
        const int64_t* valid_offsets = seg_offsets;
        ValidResult filter_result;

        if (field_meta.is_nullable()) {
            filter_result =
                FilterVectorValidOffsets(op_ctx, field_id, seg_offsets, count);
            valid_count = filter_result.valid_count;
            valid_data = filter_result.valid_data.get();
            valid_offsets = filter_result.valid_offsets.data();
        }

        auto result = CreateEmptyVectorDataArray(
            count, valid_count, valid_data, field_meta);
        if (valid_count == 0) {
            return result;
        }
        if (field_meta.get_data_type() == DataType::VECTOR_FLOAT) {
            bulk_subscript_impl<FloatVector>(op_ctx,
                                             field_id,
                                             field_meta.get_sizeof(),
                                             vec_ptr,
                                             valid_offsets,
                                             valid_count,
                                             result->mutable_vectors()
                                                 ->mutable_float_vector()
                                                 ->mutable_data()
                                                 ->mutable_data());
        } else if (field_meta.get_data_type() == DataType::VECTOR_BINARY) {
            bulk_subscript_impl<BinaryVector>(
                op_ctx,
                field_id,
                field_meta.get_sizeof(),
                vec_ptr,
                valid_offsets,
                valid_count,
                result->mutable_vectors()->mutable_binary_vector()->data());
        } else if (field_meta.get_data_type() == DataType::VECTOR_FLOAT16) {
            bulk_subscript_impl<Float16Vector>(
                op_ctx,
                field_id,
                field_meta.get_sizeof(),
                vec_ptr,
                valid_offsets,
                valid_count,
                result->mutable_vectors()->mutable_float16_vector()->data());
        } else if (field_meta.get_data_type() == DataType::VECTOR_BFLOAT16) {
            bulk_subscript_impl<BFloat16Vector>(
                op_ctx,
                field_id,
                field_meta.get_sizeof(),
                vec_ptr,
                valid_offsets,
                valid_count,
                result->mutable_vectors()->mutable_bfloat16_vector()->data());
        } else if (field_meta.get_data_type() ==
                   DataType::VECTOR_SPARSE_U32_F32) {
            bulk_subscript_sparse_float_vector_impl(
                op_ctx,
                field_id,
                (const ConcurrentVector<SparseFloatVector>*)vec_ptr,
                valid_offsets,
                valid_count,
                result->mutable_vectors()->mutable_sparse_float_vector());
            result->mutable_vectors()->set_dim(
                result->vectors().sparse_float_vector().dim());
        } else if (field_meta.get_data_type() == DataType::VECTOR_INT8) {
            bulk_subscript_impl<Int8Vector>(
                op_ctx,
                field_id,
                field_meta.get_sizeof(),
                vec_ptr,
                valid_offsets,
                valid_count,
                result->mutable_vectors()->mutable_int8_vector()->data());
        } else if (field_meta.get_data_type() == DataType::VECTOR_ARRAY) {
            bulk_subscript_vector_array_impl(op_ctx,
                                             *vec_ptr,
                                             seg_offsets,
                                             count,
                                             result->mutable_vectors()
                                                 ->mutable_vector_array()
                                                 ->mutable_data());
        } else {
            ThrowInfo(DataTypeInvalid, "logical error");
        }
        return result;
    }

    AssertInfo(!field_meta.is_vector(),
               "Scalar field meta type is vector type");

    auto result = CreateEmptyScalarDataArray(count, field_meta);
    if (field_meta.is_nullable()) {
        auto valid_data_ptr = insert_record_.get_valid_data(field_id);
        auto res = result->mutable_valid_data()->mutable_data();
        for (int64_t i = 0; i < count; ++i) {
            auto offset = seg_offsets[i];
            res[i] = valid_data_ptr->is_valid(offset);
        }
    }
    switch (field_meta.get_data_type()) {
        case DataType::BOOL: {
            bulk_subscript_impl<bool>(op_ctx,
                                      vec_ptr,
                                      seg_offsets,
                                      count,
                                      result->mutable_scalars()
                                          ->mutable_bool_data()
                                          ->mutable_data()
                                          ->mutable_data());
            break;
        }
        case DataType::INT8: {
            bulk_subscript_impl<int8_t>(op_ctx,
                                        vec_ptr,
                                        seg_offsets,
                                        count,
                                        result->mutable_scalars()
                                            ->mutable_int_data()
                                            ->mutable_data()
                                            ->mutable_data());
            break;
        }
        case DataType::INT16: {
            bulk_subscript_impl<int16_t>(op_ctx,
                                         vec_ptr,
                                         seg_offsets,
                                         count,
                                         result->mutable_scalars()
                                             ->mutable_int_data()
                                             ->mutable_data()
                                             ->mutable_data());
            break;
        }
        case DataType::INT32: {
            bulk_subscript_impl<int32_t>(op_ctx,
                                         vec_ptr,
                                         seg_offsets,
                                         count,
                                         result->mutable_scalars()
                                             ->mutable_int_data()
                                             ->mutable_data()
                                             ->mutable_data());
            break;
        }
        case DataType::INT64: {
            bulk_subscript_impl<int64_t>(op_ctx,
                                         vec_ptr,
                                         seg_offsets,
                                         count,
                                         result->mutable_scalars()
                                             ->mutable_long_data()
                                             ->mutable_data()
                                             ->mutable_data());
            break;
        }
        case DataType::FLOAT: {
            bulk_subscript_impl<float>(op_ctx,
                                       vec_ptr,
                                       seg_offsets,
                                       count,
                                       result->mutable_scalars()
                                           ->mutable_float_data()
                                           ->mutable_data()
                                           ->mutable_data());
            break;
        }
        case DataType::DOUBLE: {
            bulk_subscript_impl<double>(op_ctx,
                                        vec_ptr,
                                        seg_offsets,
                                        count,
                                        result->mutable_scalars()
                                            ->mutable_double_data()
                                            ->mutable_data()
                                            ->mutable_data());
            break;
        }
        case DataType::TIMESTAMPTZ: {
            bulk_subscript_impl<int64_t>(op_ctx,
                                         vec_ptr,
                                         seg_offsets,
                                         count,
                                         result->mutable_scalars()
                                             ->mutable_timestamptz_data()
                                             ->mutable_data()
                                             ->mutable_data());
            break;
        }
        case DataType::VARCHAR:
        case DataType::TEXT: {
            bulk_subscript_ptr_impl<std::string>(op_ctx,
                                                 vec_ptr,
                                                 seg_offsets,
                                                 count,
                                                 result->mutable_scalars()
                                                     ->mutable_string_data()
                                                     ->mutable_data());
            break;
        }
        case DataType::JSON: {
            bulk_subscript_ptr_impl<Json>(
                op_ctx,
                vec_ptr,
                seg_offsets,
                count,
                result->mutable_scalars()->mutable_json_data()->mutable_data());
            break;
        }
        case DataType::GEOMETRY: {
            bulk_subscript_ptr_impl<std::string>(op_ctx,
                                                 vec_ptr,
                                                 seg_offsets,
                                                 count,
                                                 result->mutable_scalars()
                                                     ->mutable_geometry_data()
                                                     ->mutable_data());
            break;
        }
        case DataType::ARRAY: {
            // element
            bulk_subscript_array_impl(op_ctx,
                                      *vec_ptr,
                                      seg_offsets,
                                      count,
                                      result->mutable_scalars()
                                          ->mutable_array_data()
                                          ->mutable_data());
            break;
        }
        default: {
            ThrowInfo(
                DataTypeInvalid,
                fmt::format("unsupported type {}", field_meta.get_data_type()));
        }
    }
    return result;
}

void
SegmentGrowingImpl::bulk_subscript_sparse_float_vector_impl(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    const ConcurrentVector<SparseFloatVector>* vec_raw,
    const int64_t* seg_offsets,
    int64_t count,
    milvus::proto::schema::SparseFloatArray* output) const {
    AssertInfo(HasRawData(field_id.get()), "Growing segment loss raw data");

    // if index has finished building, grab from index without any
    // synchronization operations.
    if (indexing_record_.SyncDataWithIndex(field_id)) {
        indexing_record_.GetDataFromIndex(
            field_id, seg_offsets, count, 0, output);
        return;
    }
    {
        std::lock_guard<std::shared_mutex> guard(chunk_mutex_);
        // check again after lock to make sure: if index has finished building
        // after the above check but before we grabbed the lock, we should grab
        // from index as the data in chunk may have been removed in
        // try_remove_chunks.
        if (!indexing_record_.SyncDataWithIndex(field_id)) {
            // copy from raw data
            SparseRowsToProto(
                [&](size_t i) {
                    auto offset = seg_offsets[i];
                    return offset != INVALID_SEG_OFFSET
                               ? vec_raw->get_physical_element(offset)
                               : nullptr;
                },
                count,
                output);
            return;
        }
        // else: release lock and copy from index
    }
    indexing_record_.GetDataFromIndex(field_id, seg_offsets, count, 0, output);
}

template <typename S>
void
SegmentGrowingImpl::bulk_subscript_ptr_impl(
    milvus::OpContext* op_ctx,
    const VectorBase* vec_raw,
    const int64_t* seg_offsets,
    int64_t count,
    google::protobuf::RepeatedPtrField<std::string>* dst) const {
    auto vec = dynamic_cast<const ConcurrentVector<S>*>(vec_raw);
    auto& src = *vec;
    for (int64_t i = 0; i < count; ++i) {
        auto offset = seg_offsets[i];
        if (IsVariableTypeSupportInChunk<S> && src.is_mmap()) {
            dst->at(i) = std::move(std::string(src.view_element(offset)));
        } else {
            dst->at(i) = std::move(std::string(src[offset]));
        }
    }
}

template <typename T>
void
SegmentGrowingImpl::bulk_subscript_impl(milvus::OpContext* op_ctx,
                                        FieldId field_id,
                                        int64_t element_sizeof,
                                        const VectorBase* vec_raw,
                                        const int64_t* seg_offsets,
                                        int64_t count,
                                        void* output_raw) const {
    static_assert(IsVector<T>);
    auto vec_ptr = dynamic_cast<const ConcurrentVector<T>*>(vec_raw);
    AssertInfo(vec_ptr, "Pointer of vec_raw is nullptr");
    auto& vec = *vec_ptr;

    // HasRawData interface guarantees that data can be fetched from growing segment
    AssertInfo(HasRawData(field_id.get()), "Growing segment loss raw data");

    // if index has finished building, grab from index without any
    // synchronization operations.
    if (indexing_record_.HasRawData(field_id)) {
        indexing_record_.GetDataFromIndex(
            field_id, seg_offsets, count, element_sizeof, output_raw);
        return;
    }
    {
        std::lock_guard<std::shared_mutex> guard(chunk_mutex_);
        // check again after lock to make sure: if index has finished building
        // after the above check but before we grabbed the lock, we should grab
        // from index as the data in chunk may have been removed in
        // try_remove_chunks.
        if (!indexing_record_.HasRawData(field_id)) {
            auto output_base = reinterpret_cast<char*>(output_raw);
            for (int i = 0; i < count; ++i) {
                auto dst = output_base + i * element_sizeof;
                auto offset = seg_offsets[i];
                auto src = (const uint8_t*)vec.get_physical_element(offset);
                memcpy(dst, src, element_sizeof);
            }
            return;
        }
        // else: release lock and copy from index
    }
    indexing_record_.GetDataFromIndex(
        field_id, seg_offsets, count, element_sizeof, output_raw);
}

template <typename S, typename T>
void
SegmentGrowingImpl::bulk_subscript_impl(milvus::OpContext* op_ctx,
                                        const VectorBase* vec_raw,
                                        const int64_t* seg_offsets,
                                        int64_t count,
                                        T* output) const {
    static_assert(IsScalar<S>);
    auto vec_ptr = dynamic_cast<const ConcurrentVector<S>*>(vec_raw);
    AssertInfo(vec_ptr, "Pointer of vec_raw is nullptr");
    auto& vec = *vec_ptr;
    for (int64_t i = 0; i < count; ++i) {
        auto offset = seg_offsets[i];
        output[i] = vec[offset];
    }
}

template <typename T>
void
SegmentGrowingImpl::bulk_subscript_array_impl(
    milvus::OpContext* op_ctx,
    const VectorBase& vec_raw,
    const int64_t* seg_offsets,
    int64_t count,
    google::protobuf::RepeatedPtrField<T>* dst) const {
    auto vec_ptr = dynamic_cast<const ConcurrentVector<Array>*>(&vec_raw);
    AssertInfo(vec_ptr, "Pointer of vec_raw is nullptr");
    auto& vec = *vec_ptr;
    for (int64_t i = 0; i < count; ++i) {
        auto offset = seg_offsets[i];
        if (offset != INVALID_SEG_OFFSET) {
            dst->at(i) = vec[offset].output_data();
        }
    }
}

template <typename T>
void
SegmentGrowingImpl::bulk_subscript_vector_array_impl(
    milvus::OpContext* op_ctx,
    const VectorBase& vec_raw,
    const int64_t* seg_offsets,
    int64_t count,
    google::protobuf::RepeatedPtrField<T>* dst) const {
    auto vec_ptr = dynamic_cast<const ConcurrentVector<VectorArray>*>(&vec_raw);
    AssertInfo(vec_ptr, "Pointer of vec_raw is nullptr");
    auto& vec = *vec_ptr;
    for (int64_t i = 0; i < count; ++i) {
        auto offset = seg_offsets[i];
        if (offset != INVALID_SEG_OFFSET) {
            dst->at(i) = vec[offset].output_data();
        }
    }
}

void
SegmentGrowingImpl::bulk_subscript(milvus::OpContext* op_ctx,
                                   SystemFieldType system_type,
                                   const int64_t* seg_offsets,
                                   int64_t count,
                                   void* output) const {
    switch (system_type) {
        case SystemFieldType::Timestamp:
            bulk_subscript_impl<Timestamp>(op_ctx,
                                           &this->insert_record_.timestamps_,
                                           seg_offsets,
                                           count,
                                           static_cast<Timestamp*>(output));
            break;
        case SystemFieldType::RowId:
            ThrowInfo(ErrorCode::Unsupported,
                      "RowId retrieve is not supported");
            break;
        default:
            ThrowInfo(DataTypeInvalid, "unknown subscript fields");
    }
}

void
SegmentGrowingImpl::search_ids(BitsetType& bitset,
                               const IdArray& id_array) const {
    auto field_id = schema_->get_primary_field_id().value_or(FieldId(-1));
    AssertInfo(field_id.get() != -1, "Primary key is -1");
    auto& field_meta = schema_->operator[](field_id);
    auto data_type = field_meta.get_data_type();
    auto ids_size = GetSizeOfIdArray(id_array);
    std::vector<PkType> pks(ids_size);
    ParsePksFromIDs(pks, data_type, id_array);

    BitsetTypeView bitset_view(bitset);
    for (auto& pk : pks) {
        insert_record_.search_pk_range(
            pk, proto::plan::OpType::Equal, bitset_view);
    }
}

int64_t
SegmentGrowingImpl::get_active_count(Timestamp ts) const {
    auto row_count = this->get_row_count();
    auto& ts_vec = this->get_insert_record().timestamps_;
    auto iter = std::upper_bound(
        boost::make_counting_iterator(static_cast<int64_t>(0)),
        boost::make_counting_iterator(row_count),
        ts,
        [&](Timestamp ts, int64_t index) { return ts < ts_vec[index]; });
    return *iter;
}

void
SegmentGrowingImpl::mask_with_timestamps(BitsetTypeView& bitset_chunk,
                                         Timestamp timestamp,
                                         Timestamp collection_ttl) const {
    if (collection_ttl > 0) {
        auto& timestamps = get_timestamps();
        auto size = bitset_chunk.size();
        if (timestamps[size - 1] <= collection_ttl) {
            bitset_chunk.set();
            return;
        }
        auto pilot = upper_bound(timestamps, 0, size, collection_ttl);
        BitsetType bitset;
        bitset.reserve(size);
        bitset.resize(pilot, true);
        bitset.resize(size, false);
        bitset_chunk |= bitset;
    }
}

void
SegmentGrowingImpl::CreateTextIndex(FieldId field_id,
                                    milvus::OpContext* op_ctx) {
    // Check for cancellation before starting
    CheckCancellation(op_ctx, id_, field_id.get(), "CreateTextIndex");

    auto index = BuildTextIndexForMeta(schema_->operator[](field_id));
    std::unique_lock lock(mutex_);
    text_indexes_[field_id] = std::move(index);
}

// Builds a standalone index without publishing it into text_indexes_; the
// meta is passed in because Reopen runs before the field is in schema_.
std::unique_ptr<index::TextMatchIndex>
SegmentGrowingImpl::BuildTextIndexForMeta(const FieldMeta& field_meta) {
    AssertInfo(IsStringDataType(field_meta.get_data_type()),
               "cannot create text index on non-string type");
    std::string unique_id = GetUniqueFieldId(field_meta.get_id().get());
    // todo: make this(200) configurable.
    auto index = std::make_unique<index::TextMatchIndex>(
        200,
        unique_id.c_str(),
        "milvus_tokenizer",
        field_meta.get_analyzer_params().c_str(),
        /*enable_background_merge=*/true);
    index->Commit();
    index->CreateReader(milvus::index::SetBitsetGrowing);
    index->RegisterTokenizer("milvus_tokenizer",
                             field_meta.get_analyzer_params().c_str());
    return index;
}

void
SegmentGrowingImpl::BackfillAbsentTextIndex(index::TextMatchIndex& index,
                                            const FieldMeta& field_meta,
                                            int64_t row_count) {
    if (row_count > 0) {
        const bool has_default = field_meta.default_value().has_value();
        const std::string default_text =
            has_default ? field_meta.default_value()->string_data()
                        : std::string();
        constexpr int64_t kTextBackfillBatchSize = 1024;
        const auto batch_limit =
            std::min<int64_t>(row_count, kTextBackfillBatchSize);
        std::vector<std::string> texts(batch_limit, default_text);
        FixedVector<bool> texts_valid_data(has_default ? 0 : batch_limit,
                                           false);
        for (int64_t offset = 0; offset < row_count; offset += batch_limit) {
            const auto n = std::min<int64_t>(batch_limit, row_count - offset);
            index.AddTextsGrowing(
                n,
                texts.data(),
                has_default ? nullptr : texts_valid_data.data(),
                offset);
        }
    }
    index.Commit();
    index.Reload();
}

void
SegmentGrowingImpl::CreateTextIndexes() {
    for (auto [field_id, field_meta] : schema_->get_fields()) {
        if (IsStringDataType(field_meta.get_data_type()) &&
            field_meta.enable_match()) {
            CreateTextIndex(FieldId(field_id));
        }
    }
}

void
SegmentGrowingImpl::AddTexts(milvus::FieldId field_id,
                             const std::string* texts,
                             const bool* texts_valid_data,
                             size_t n,
                             int64_t offset_begin) {
    std::unique_lock lock(mutex_);
    auto iter = text_indexes_.find(field_id);
    if (iter == text_indexes_.end()) {
        throw SegcoreError(
            ErrorCode::TextIndexNotFound,
            fmt::format("text index not found for field {}", field_id.get()));
    }
    // only unique_ptr is supported for growing segment
    if (auto p = std::get_if<std::unique_ptr<milvus::index::TextMatchIndex>>(
            &iter->second)) {
        (*p)->AddTextsGrowing(n, texts, texts_valid_data, offset_begin);
    } else {
        throw SegcoreError(ErrorCode::UnexpectedError,
                           fmt::format("text index of growing segment is not a "
                                       "unique_ptr for field {}",
                                       field_id.get()));
    }
}

void
SegmentGrowingImpl::BulkGetJsonData(
    milvus::OpContext* op_ctx,
    FieldId field_id,
    std::function<void(milvus::Json, size_t, bool)> fn,
    const int64_t* offsets,
    int64_t count) const {
    auto vec_ptr = dynamic_cast<const ConcurrentVector<Json>*>(
        insert_record_.get_data_base(field_id));
    auto& src = *vec_ptr;
    auto& field_meta = schema_->operator[](field_id);
    if (field_meta.is_nullable()) {
        auto valid_data_ptr = insert_record_.get_valid_data(field_id);
        for (int64_t i = 0; i < count; ++i) {
            auto offset = offsets[i];
            fn(src[offset], i, valid_data_ptr->is_valid(offset));
        }
    } else {
        for (int64_t i = 0; i < count; ++i) {
            auto offset = offsets[i];
            fn(src[offset], i, true);
        }
    }
}

void
SegmentGrowingImpl::LazyCheckSchema(SchemaPtr sch) {
    if (sch->get_schema_version() > schema_->get_schema_version()) {
        LOG_INFO(
            "lazy check schema segment {} found newer schema version, "
            "current "
            "schema version {}, new schema version {}",
            id_,
            schema_->get_schema_version(),
            sch->get_schema_version());
        Reopen(sch);
    }
}

void
SegmentGrowingImpl::Reopen(SchemaPtr sch) {
    std::unique_lock lck(sch_mutex_);

    // double check condition, avoid multiple assignment
    if (sch->get_schema_version() > schema_->get_schema_version()) {
        auto absent_fields = sch->AbsentFields(*schema_);

        for (const auto& field_meta : *absent_fields) {
            fill_empty_field(field_meta);
        }

        auto row_count = insert_record_.row_count();
        // #50484: build and backfill text indexes for new enable_match fields
        // before advancing schema_. Backfill every pre-existing row (default
        // value or nulls, same as fill_empty_field): doc offsets must stay
        // dense and aligned with insert_record_ rows. Commit+Reload so queries
        // see the backfill immediately. Stage all new indexes locally and
        // insert them into text_indexes_ together under mutex_ only after every
        // field succeeds, so a mid-build throw publishes nothing and leaves
        // schema_ un-advanced for a clean retry. (On 2.6, schema_ itself
        // remains a plain SchemaPtr updated under sch_mutex_ as in baseline;
        // lock-free/atomic schema_ snapshotting is a separate concern.)
        std::vector<std::pair<FieldId, std::unique_ptr<index::TextMatchIndex>>>
            staged_text_indexes;
        for (const auto& field_meta : *absent_fields) {
            if (sch->IsBM25FunctionOutput(field_meta.get_id())) {
                continue;
            }
            auto field_id = field_meta.get_id();
            if (IsStringDataType(field_meta.get_data_type()) &&
                field_meta.enable_match() &&
                text_indexes_.find(field_id) == text_indexes_.end()) {
                auto index = BuildTextIndexForMeta(field_meta);
                BackfillAbsentTextIndex(*index, field_meta, row_count);
                staged_text_indexes.emplace_back(field_id, std::move(index));
            }
        }
        if (!staged_text_indexes.empty()) {
            std::unique_lock lock(mutex_);
            for (auto& [field_id, index] : staged_text_indexes) {
                text_indexes_[field_id] = std::move(index);
            }
        }

        schema_ = sch;
    }

    UpdateResourceTracking();
}

void
SegmentGrowingImpl::Reopen(
    milvus::OpContext* op_ctx,
    const milvus::proto::segcore::SegmentLoadInfo& new_load_info) {
    ThrowInfo(milvus::UnexpectedError,
              "Unexpected reopening growing segment {} with load info",
              id_);
}

void
SegmentGrowingImpl::Load(milvus::tracer::TraceContext& trace_ctx,
                         milvus::OpContext* op_ctx) {
    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::Load()");
    // Convert load_info_ (SegmentLoadInfo) to LoadFieldDataInfo
    LoadFieldDataInfo field_data_info;

    // Set storage version
    field_data_info.storage_version = load_info_.storageversion();

    // Set load priority
    field_data_info.load_priority = load_info_.priority();

    auto manifest_path = load_info_.manifest_path();
    if (manifest_path != "") {
        LoadColumnsGroups(manifest_path, op_ctx);
        CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::Load()");
        FillAbsentFields();
        return;
    }

    // Convert binlog_paths to field_infos
    for (const auto& field_binlog : load_info_.binlog_paths()) {
        FieldBinlogInfo binlog_info;
        binlog_info.field_id = field_binlog.fieldid();

        // Process each binlog
        int64_t total_row_count = 0;
        for (const auto& binlog : field_binlog.binlogs()) {
            binlog_info.entries_nums.push_back(binlog.entries_num());
            binlog_info.insert_files.push_back(binlog.log_path());
            binlog_info.memory_sizes.push_back(binlog.memory_size());
            total_row_count += binlog.entries_num();
        }
        binlog_info.row_count = total_row_count;

        // Set child field ids
        for (const auto& child_field : field_binlog.child_fields()) {
            binlog_info.child_field_ids.push_back(child_field);
        }

        // Add to field_infos map
        field_data_info.field_infos[binlog_info.field_id] =
            std::move(binlog_info);
    }

    // Call LoadFieldData with the converted info
    if (!field_data_info.field_infos.empty()) {
        LoadFieldData(field_data_info, op_ctx);
    }
}

void
SegmentGrowingImpl::FinishLoad() {
    FillAbsentFields();

    // Update resource tracking
    UpdateResourceTracking();
}

void
SegmentGrowingImpl::FillAbsentFields() {
    auto row_count = insert_record_.row_count();
    if (row_count == 0) {
        return;
    }
    for (const auto& [field_id, field_meta] : schema_->get_fields()) {
        if (field_id.get() < START_USER_FIELDID) {
            continue;
        }
        if (IsVectorDataType(field_meta.get_data_type())) {
            // A vector field may be legally absent from the loaded data only
            // when it is nullable (added by AddField after the binlogs were
            // written). Backfill its validity bitmap so that queries observe
            // all-null values instead of an uninitialized column.
            if (field_meta.is_nullable() &&
                insert_record_.is_data_exist(field_id) &&
                insert_record_.is_valid_data_exist(field_id) &&
                insert_record_.get_valid_data(field_id)->empty()) {
                fill_empty_field(field_meta);
            }
            continue;
        }
        // append_data is called according to schema before
        // so we must check data empty here
        if (insert_record_.get_data_base(field_id)->empty()) {
            fill_empty_field(field_meta);
            if (field_meta.enable_match()) {
                auto pinned = GetTextIndex(nullptr, field_id);
                BackfillAbsentTextIndex(*pinned.get(), field_meta, row_count);
            }
        }
    }
}

void
SegmentGrowingImpl::LoadColumnsGroups(std::string manifest_path,
                                      milvus::OpContext* op_ctx) {
    milvus::OpContext fallback_ctx;
    op_ctx = op_ctx ? op_ctx : &fallback_ctx;
    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnsGroups()");
    LOG_INFO(
        "Loading segment {} field data with manifest {}", id_, manifest_path);
    // size_t num_rows = storage::GetNumRowsForLoadInfo(infos);
    auto num_rows = load_info_.num_of_rows();
    auto primary_field_id =
        schema_->get_primary_field_id().value_or(FieldId(-1));
    auto properties = milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
                          .GetProperties();
    auto column_groups = GetColumnGroups(manifest_path, properties);
    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnsGroups()");

    auto arrow_schema = schema_->ConvertToArrowSchema();
    reader_ = milvus_storage::api::Reader::create(
        column_groups, arrow_schema, nullptr, *properties);

    auto& pool = ThreadPools::GetThreadPool(milvus::ThreadPoolPriority::MIDDLE);
    std::vector<
        std::future<std::unordered_map<FieldId, std::vector<FieldDataPtr>>>>
        load_group_futures;
    auto futures_guard = folly::makeGuard(
        [&load_group_futures]() { storage::DrainFutures(load_group_futures); });
    for (int64_t i = 0; i < column_groups->size(); ++i) {
        CheckCancellation(
            op_ctx, id_, "SegmentGrowingImpl::LoadColumnsGroups()");
        auto future =
            pool.Submit([this, column_groups, properties, i, num_rows, op_ctx] {
                return LoadColumnGroup(
                    column_groups, properties, i, num_rows, op_ctx);
            });
        load_group_futures.emplace_back(std::move(future));
    }

    std::vector<std::unordered_map<FieldId, std::vector<FieldDataPtr>>>
        column_group_results;
    std::vector<std::exception_ptr> load_exceptions;
    for (auto& future : load_group_futures) {
        try {
            column_group_results.emplace_back(future.get());
        } catch (...) {
            load_exceptions.push_back(std::current_exception());
        }
    }

    // If any exceptions occurred during index loading, handle them
    if (!load_exceptions.empty()) {
        LOG_ERROR("Failed to load {} out of {} indexes for segment {}",
                  load_exceptions.size(),
                  load_group_futures.size(),
                  id_);

        // Rethrow the first exception
        std::rethrow_exception(load_exceptions[0]);
    }

    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnsGroups()");
    AssertInfo(primary_field_id.get() != INVALID_FIELD_ID, "Primary key is -1");
    AssertLoadedFieldRows(
        column_group_results, primary_field_id, num_rows, "primary");
    AssertAllLoadedFieldRows(column_group_results, num_rows);
    auto timestamp_rows =
        GetLoadedFieldRows(column_group_results, TimestampFieldID);

    auto reserved_offset = PreInsert(num_rows);

    if (timestamp_rows == -1 && num_rows > 0) {
        std::vector<Timestamp> timestamps(num_rows, 0);
        insert_record_.timestamps_.set_data_raw(
            reserved_offset, timestamps.data(), num_rows);
        stats_.mem_size += num_rows * sizeof(Timestamp);
    }

    for (auto& column_group_result : column_group_results) {
        CheckCancellation(
            op_ctx, id_, "SegmentGrowingImpl::LoadColumnsGroups()");
        for (auto& [field_id, field_data] : column_group_result) {
            load_field_data_common(field_id,
                                   reserved_offset,
                                   field_data,
                                   primary_field_id,
                                   num_rows);
            // Build geometry cache for GEOMETRY fields
            if (schema_->operator[](field_id).get_data_type() ==
                    DataType::GEOMETRY &&
                segcore_config_.get_enable_geometry_cache()) {
                BuildGeometryCacheForLoad(
                    field_id, field_data, reserved_offset);
            }
        }
    }

    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnsGroups()");
    insert_record_.ack_responder_.AddSegment(reserved_offset,
                                             reserved_offset + num_rows);
}

std::unordered_map<FieldId, std::vector<FieldDataPtr>>
SegmentGrowingImpl::LoadColumnGroup(
    const std::shared_ptr<milvus_storage::api::ColumnGroups>& column_groups,
    const std::shared_ptr<milvus_storage::api::Properties>& properties,
    int64_t index,
    int64_t row_limit,
    milvus::OpContext* op_ctx) {
    AssertInfo(index < column_groups->size(),
               "load column group index out of range");
    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnGroup()");
    auto column_group = column_groups->get_column_group(index);
    LOG_INFO("Loading segment {} column group {}", id_, index);

    auto chunk_reader_result = reader_->get_chunk_reader(index);
    AssertInfo(chunk_reader_result.ok(),
               "get chunk reader failed, segment {}, column group index {}",
               get_segment_id(),
               index);

    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnGroup()");
    auto chunk_reader = std::move(chunk_reader_result.ValueOrDie());

    auto parallel_degree =
        static_cast<uint64_t>(DEFAULT_FIELD_MAX_MEMORY_LIMIT / FILE_SLICE_SIZE);

    AssertInfo(row_limit >= 0,
               "load column group row limit should be non-negative, got {}",
               row_limit);
    auto chunk_rows_result = chunk_reader->get_chunk_rows();
    AssertInfo(chunk_rows_result.ok(),
               "get chunk rows failed, segment {}, column group index {}, "
               "error: {}",
               get_segment_id(),
               index,
               chunk_rows_result.status().ToString());

    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnGroup()");
    auto chunk_rows = std::move(chunk_rows_result).ValueOrDie();
    std::vector<int64_t> row_groups_to_load;
    row_groups_to_load.reserve(chunk_rows.size());
    auto rows_to_read = int64_t{0};
    for (auto chunk_index = size_t{0};
         chunk_index < chunk_rows.size() && rows_to_read < row_limit;
         ++chunk_index) {
        row_groups_to_load.push_back(static_cast<int64_t>(chunk_index));
        rows_to_read += static_cast<int64_t>(chunk_rows[chunk_index]);
    }
    AssertInfo(rows_to_read >= row_limit,
               "column group {} has fewer rows than checkpoint row count, "
               "loaded rows {}, expected rows {}",
               index,
               rows_to_read,
               row_limit);

    // create parallel degree split strategy
    auto strategy =
        std::make_unique<ParallelDegreeSplitStrategy>(parallel_degree);
    auto split_result = strategy->split(row_groups_to_load);

    auto& thread_pool =
        ThreadPools::GetThreadPool(milvus::ThreadPoolPriority::HIGH);

    auto part_futures = std::vector<
        std::future<std::vector<std::shared_ptr<arrow::RecordBatch>>>>();
    auto futures_guard = folly::makeGuard(
        [&part_futures]() { storage::DrainFutures(part_futures); });
    for (const auto& part : split_result) {
        CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnGroup()");
        part_futures.emplace_back(thread_pool.Submit(
            [chunk_reader = chunk_reader.get(), part, op_ctx, id = id_]() {
                CheckCancellation(
                    op_ctx, id, "SegmentGrowingImpl::LoadColumnGroup()");
                std::vector<int64_t> chunk_ids(part.count);
                std::iota(chunk_ids.begin(), chunk_ids.end(), part.offset);

                auto result = chunk_reader->get_chunks(chunk_ids, 1);
                AssertInfo(result.ok(), "get chunks failed");
                CheckCancellation(
                    op_ctx, id, "SegmentGrowingImpl::LoadColumnGroup()");
                return result.ValueOrDie();
            }));
    }

    std::unordered_map<FieldId, std::vector<FieldDataPtr>> field_data_map;
    // Growing recovery may reuse a manifest that already contains rows past the
    // segment checkpoint. Only load rows covered by SegmentLoadInfo so WAL
    // replay can append the remaining rows at the expected offsets.
    int64_t loaded_rows = 0;
    storage::ProcessFuturesInOrder(part_futures, [&](auto part_result) {
        for (auto& record_batch : part_result) {
            CheckCancellation(
                op_ctx, id_, "SegmentGrowingImpl::LoadColumnGroup()");
            if (loaded_rows >= row_limit) {
                break;
            }
            auto batch_num_rows = record_batch->num_rows();
            auto rows_to_load =
                std::min<int64_t>(batch_num_rows, row_limit - loaded_rows);
            for (auto i = 0; i < column_group->columns.size(); ++i) {
                auto column = column_group->columns[i];
                auto field_id = FieldId(std::stoll(column));

                auto field = schema_->operator[](field_id);
                auto data_type = field.get_data_type();

                auto field_data = storage::CreateFieldData(
                    data_type,
                    field.get_element_type(),
                    field.is_nullable(),
                    IsVectorDataType(data_type) &&
                            !IsSparseFloatVectorDataType(data_type)
                        ? field.get_dim()
                        : 1,
                    rows_to_load);
                auto array = record_batch->column(i);
                if (rows_to_load < batch_num_rows) {
                    array = array->Slice(0, rows_to_load);
                }
                field_data->FillFieldData(array);
                field_data_map[FieldId(field_id)].push_back(field_data);
            }
            loaded_rows += rows_to_load;
        }
    });

    CheckCancellation(op_ctx, id_, "SegmentGrowingImpl::LoadColumnGroup()");
    LOG_INFO("Finished loading segment {} column group {}", id_, index);
    return field_data_map;
}

void
SegmentGrowingImpl::fill_empty_field(const FieldMeta& field_meta) {
    auto field_id = field_meta.get_id();
    LOG_INFO("start fill empty field {} (data type {}) for growing segment {}",
             field_meta.get_data_type(),
             field_id.get(),
             id_);
    // append meta only needed when schema is old
    // loading old segment with new schema will have meta appended
    if (!insert_record_.is_data_exist(field_id)) {
        insert_record_.append_field_meta(
            field_id, field_meta, size_per_chunk(), mmap_descriptor_);
    }

    auto total_row_num = insert_record_.row_count();
    auto* column = insert_record_.get_data_base(field_id);
    // Only a real mapping knows how much of the column is already filled;
    // NoOpOffsetMapping's counts carry no row information (they are 0 by
    // definition), so a column without one is refilled from 0. That refill is
    // offset-addressed for both raw data and valid_data and therefore
    // idempotent across Reopen retries.
    const auto& column_mapping = column->get_offset_mapping();
    const int64_t filled =
        column_mapping.IsEnabled() ? column_mapping.GetTotalCount() : 0;
    AssertInfo(filled <= total_row_num,
               "field {} backfill holds {} rows, more than segment row count "
               "{} for growing segment {}",
               field_id.get(),
               filled,
               total_row_num,
               id_);
    const auto missing = total_row_num - filled;
    if (missing == 0) {
        LOG_INFO(
            "field {} (data type {}) already backfilled for growing segment "
            "{}, skip",
            field_id.get(),
            field_meta.get_data_type(),
            id_);
        return;
    }

    auto data = bulk_subscript_not_exist_field(field_meta, missing);
    if (insert_record_.is_valid_data_exist(field_id)) {
        // Offset-addressed write: idempotent when `filled` is 0 for a
        // non-mapping column being refilled, unlike the appending overload,
        // which would double the validity length on a Reopen retry.
        insert_record_.get_valid_data(field_id)->set_data_raw(
            filled, missing, data.get(), field_meta);
    }
    column->set_data_raw(filled, missing, data.get(), field_meta);

    // Feed backfilled GEOMETRY rows into the growing R-Tree index initialized
    // from schema + index_meta. On online Reopen, newly added fields are absent
    // from indexing_record_, so AppendingIndex is a no-op; on growing reload
    // (Load -> FillAbsentFields), skipping GEOMETRY would leave historical rows
    // missing from the R-Tree (and leave null rows unmarked in null_offset_).
    // (Newly added nullable vector fields carry 0 valid rows and never reach
    // VectorFieldIndexing's build threshold during backfill.)
    if (segcore_config_.get_enable_interim_segment_index() &&
        field_meta.get_data_type() == DataType::GEOMETRY) {
        indexing_record_.AppendingIndex(
            filled, missing, field_id, data.get(), insert_record_, field_meta);
    }

    // Backfilled GEOMETRY rows must reach the cache too. Once ANY cache entry
    // exists for a field, the filter path takes the cache branch exclusively
    // (GISFunctionFilterExpr's cache lookup), and a newly added field has no
    // growing R-Tree because Reopen does not rebuild indexing_record_. So if
    // these rows were left out, the first insert would create the cache and
    // write only at its own absolute offsets, leaving [filled, total_row_num)
    // as default-invalid gaps -- every backfilled row would then read as
    // nullptr and be judged non-matching, silently dropping rows that the
    // default geometry should match (or flipping to false positives under a
    // negated predicate), while the same query is correct with the cache
    // disabled.
    // The write is addressed at `filled` (idempotent on a Reopen retry).
    if (field_meta.get_data_type() == DataType::GEOMETRY &&
        segcore_config_.get_enable_geometry_cache() && missing > 0) {
        BuildGeometryCacheForInsert(field_id, data.get(), filled, missing);
    }

    LOG_INFO("fill empty field {} (data type {}) for growing segment {} done",
             field_meta.get_data_type(),
             field_id.get(),
             id_);
}

void
SegmentGrowingImpl::BuildGeometryCacheForInsert(FieldId field_id,
                                                const DataArray* data_array,
                                                int64_t reserved_offset,
                                                int64_t num_rows) {
    // Rows are written at their reserved ABSOLUTE offsets
    // (SimpleGeometryCache::AppendDataAt), matching how readers address the
    // cache (GetByOffset) and how the R-Tree index path's AddGeometry
    // works. This makes the write idempotent: a batch retried after a
    // mid-batch retriable failure (e.g. a transient GEOS allocation throw)
    // addresses its own slots instead of re-appending after the partial
    // prefix and shifting every later row to the wrong offset (the slots it
    // already published are simply skipped -- first writer wins). It also
    // removes the old tail-append ORDERING DEPENDENCY on strictly serialized,
    // in-order Insert() batches.
    try {
        // Get geometry cache for this segment+field
        auto geometry_cache =
            milvus::exec::SimpleGeometryCacheManager::Instance()
                .GetOrCreateCache(
                    segment_instance_uid(), get_segment_id(), field_id);

        // Process geometry data from DataArray
        const auto& geometry_data = data_array->scalars().geometry_data();
        const auto& valid_data = data_array->valid_data();

        AssertInfo(geometry_data.data_size() == num_rows,
                   "geometry payload size {} must match cache append size {}",
                   geometry_data.data_size(),
                   num_rows);
        AssertInfo(valid_data.empty() || valid_data.size() == num_rows,
                   "geometry valid_data size {} must be empty or match cache "
                   "append size {}",
                   valid_data.size(),
                   num_rows);

        for (int64_t i = 0; i < num_rows; ++i) {
            bool is_valid = valid_data.empty() || valid_data[i];
            if (is_valid) {
                // Valid geometry data
                const auto& wkb_data = geometry_data.data(i);
                geometry_cache->AppendDataAt(
                    reserved_offset + i, wkb_data.data(), wkb_data.size());
            } else {
                // Null/invalid geometry
                geometry_cache->AppendDataAt(reserved_offset + i, nullptr, 0);
            }
        }

        LOG_INFO(
            "Successfully appended {} geometries to cache for growing "
            "segment "
            "{} field {}",
            num_rows,
            get_segment_id(),
            field_id.get());

    } catch (const SegcoreError&) {
        // Already typed (e.g. a retriable MemAllocateFailed from a transient
        // GEOS allocation failure) -- rethrow as-is; re-wrapping would collapse
        // the code into a non-retriable UnexpectedError.
        throw;
    } catch (const std::bad_alloc&) {
        // Container/std allocation OOM (e.g. the cache's geometries_.resize)
        // is the same transient resource failure as a GEOS allocation failure
        // and must stay retriable -- the generic handler below would collapse
        // it into a non-retriable UnexpectedError.
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "out of memory building geometry cache for growing segment "
                  "{} field {} insert",
                  get_segment_id(),
                  field_id.get());
    } catch (const std::exception& e) {
        ThrowInfo(UnexpectedError,
                  "Failed to build geometry cache for growing segment {} field "
                  "{} insert: {}",
                  get_segment_id(),
                  field_id.get(),
                  e.what());
    }
}

void
SegmentGrowingImpl::BuildGeometryCacheForLoad(
    FieldId field_id,
    const std::vector<FieldDataPtr>& field_data,
    int64_t reserved_offset) {
    try {
        // Get geometry cache for this segment+field
        auto geometry_cache =
            milvus::exec::SimpleGeometryCacheManager::Instance()
                .GetOrCreateCache(
                    segment_instance_uid(), get_segment_id(), field_id);

        // Process each field data chunk, writing rows at their reserved
        // absolute offsets so a retried load lands on the same slots (see
        // BuildGeometryCacheForInsert).
        int64_t absolute_offset = reserved_offset;
        for (const auto& data : field_data) {
            auto num_rows = data->get_num_rows();

            for (int64_t i = 0; i < num_rows; ++i, ++absolute_offset) {
                if (data->is_valid(i)) {
                    // Valid geometry data
                    auto wkb_data =
                        static_cast<const std::string*>(data->RawValue(i));
                    geometry_cache->AppendDataAt(
                        absolute_offset, wkb_data->data(), wkb_data->size());
                } else {
                    // Null/invalid geometry
                    geometry_cache->AppendDataAt(absolute_offset, nullptr, 0);
                }
            }
        }

        size_t total_rows = 0;
        for (const auto& data : field_data) {
            total_rows += data->get_num_rows();
        }

        LOG_INFO(
            "Successfully loaded {} geometries to cache for growing "
            "segment {} "
            "field {}",
            total_rows,
            get_segment_id(),
            field_id.get());

    } catch (const SegcoreError&) {
        // Already typed -- rethrow as-is to keep the code (see the insert-path
        // catch above).
        throw;
    } catch (const std::bad_alloc&) {
        // Container/std allocation OOM stays retriable (see the insert-path
        // catch above).
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "out of memory building geometry cache for growing segment "
                  "{} field {} load",
                  get_segment_id(),
                  field_id.get());
    } catch (const std::exception& e) {
        ThrowInfo(UnexpectedError,
                  "Failed to build geometry cache for growing segment {} field "
                  "{} load: {}",
                  get_segment_id(),
                  field_id.get(),
                  e.what());
    }
}

SegmentGrowingImpl::ValidResult
SegmentGrowingImpl::FilterVectorValidOffsets(milvus::OpContext* op_ctx,
                                             FieldId field_id,
                                             const int64_t* seg_offsets,
                                             int64_t count) const {
    ValidResult result;
    result.valid_count = count;

    if (indexing_record_.SyncDataWithIndex(field_id)) {
        const auto& field_indexing =
            indexing_record_.get_vec_field_indexing(field_id);
        auto indexing = field_indexing.get_segment_indexing();
        auto vec_index = dynamic_cast<index::VectorIndex*>(indexing.get());

        if (vec_index != nullptr && vec_index->HasValidData()) {
            result.valid_data = std::make_unique<bool[]>(count);
            vec_index->GetOffsetMapping().FilterValidLogicalOffsets(
                seg_offsets,
                count,
                result.valid_data.get(),
                result.valid_offsets);
            result.valid_count = result.valid_offsets.size();
        }
    } else {
        auto vec_base = insert_record_.get_data_base(field_id);
        if (vec_base != nullptr) {
            // Avoid vec_base->get_valid_data(): it materializes a flat copy of
            // the WHOLE validity bitmap (O(segment rows)) while this path only
            // needs `count` offsets (and, on the mapping-storage branch, only
            // an emptiness check).
            auto valid_data_ptr = insert_record_.is_valid_data_exist(field_id)
                                      ? insert_record_.get_valid_data(field_id)
                                      : nullptr;
            bool is_mapping_storage = vec_base->is_mapping_storage();
            if (valid_data_ptr != nullptr && !valid_data_ptr->empty()) {
                result.valid_data = std::make_unique<bool[]>(count);

                if (is_mapping_storage) {
                    vec_base->get_offset_mapping().FilterValidLogicalOffsets(
                        seg_offsets,
                        count,
                        result.valid_data.get(),
                        result.valid_offsets);
                } else {
                    result.valid_offsets.reserve(count);
                    valid_data_ptr->bulk_is_valid(
                        seg_offsets, count, result.valid_data.get());
                }
                result.valid_count = result.valid_offsets.size();
            }
        }
    }
    return result;
}

}  // namespace milvus::segcore
