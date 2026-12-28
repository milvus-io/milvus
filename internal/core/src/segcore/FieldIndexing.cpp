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

#include <string.h>
#include "common/FastMem.h"
#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <exception>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include "segcore/default_fs.h"

#include "IndexConfigGenerator.h"
#include "common/EasyAssert.h"
#include "common/FieldDataInterface.h"
#include "common/OffsetMapping.h"
#include "common/TypeTraits.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/VectorTrait.h"
#include "common/type_c.h"
#include "fmt/core.h"
#include "folly/FBVector.h"
#include "index/GrowingIndexCatchupCost.h"
#include "index/RTreeIndex.h"
#include "index/ScalarIndexSort.h"
#include "index/StringIndexMarisa.h"
#include "index/VectorIndexValidDataUtils.h"
#include "index/VectorMemIndex.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/comp/knowhere_config.h"
#include "knowhere/dataset.h"
#include "knowhere/expected.h"
#include "knowhere/object.h"
#include "knowhere/sparse_utils.h"
#include "knowhere/version.h"
#include "milvus-storage/filesystem/fs.h"
#include "monitor/Monitor.h"
#include "nlohmann/json.hpp"
#include "pb/schema.pb.h"
#include "segcore/ConcurrentVector.h"
#include "segcore/FieldIndexing.h"
#include "storage/ChunkManager.h"
#include "storage/FileManager.h"
#include "storage/LocalChunkManagerSingleton.h"
#include "storage/ThreadPool.h"

namespace milvus::segcore {
using std::unique_ptr;

namespace {

struct NullableAppendInfo {
    std::unique_ptr<bool[]> batch_valid_data;
    int64_t logical_begin = 0;
    int64_t logical_count = 0;
    int64_t valid_before_new = 0;
    int64_t add_count = 0;

    bool
    HasLogicalRange() const {
        return logical_count > 0;
    }

    bool
    HasPayload() const {
        return add_count > 0;
    }

    const bool*
    ValidDataForNewRange(int64_t reserved_offset) const {
        return batch_valid_data.get() + (logical_begin - reserved_offset);
    }
};

NullableAppendInfo
PrepareNullableAppendInfo(const VectorBase* field_raw_data,
                          int64_t reserved_offset,
                          int64_t size,
                          int64_t indexed_logical_count) {
    AssertInfo(size >= 0, "nullable index append size is negative");
    const auto logical_end = reserved_offset + size;
    if (size == 0 || indexed_logical_count >= logical_end) {
        NullableAppendInfo info;
        info.logical_begin = logical_end;
        return info;
    }
    AssertInfo(indexed_logical_count >= reserved_offset,
               "nullable index id map lags behind append batch, indexed "
               "logical count: {}, reserved offset: {}",
               indexed_logical_count,
               reserved_offset);

    NullableAppendInfo info;
    info.logical_begin = indexed_logical_count;
    info.logical_count = logical_end - indexed_logical_count;
    info.batch_valid_data = std::make_unique<bool[]>(static_cast<size_t>(size));
    field_raw_data->bulk_is_valid_range(
        reserved_offset, size, info.batch_valid_data.get());

    for (int64_t i = 0; i < size; ++i) {
        if (!info.batch_valid_data[i]) {
            continue;
        }
        if (reserved_offset + i < info.logical_begin) {
            ++info.valid_before_new;
        } else {
            ++info.add_count;
        }
    }
    return info;
}

}  // namespace

std::function<void(VectorFieldIndexing::GrowingBuildPhase)>
    VectorFieldIndexing::growing_build_test_hook_ = nullptr;

namespace {

void
CallBuildHook(VectorFieldIndexing::GrowingBuildPhase phase) {
    if (VectorFieldIndexing::growing_build_test_hook_) {
        VectorFieldIndexing::growing_build_test_hook_(phase);
    }
}

double
ElapsedMs(const std::chrono::steady_clock::time_point& since) {
    return std::chrono::duration<double, std::milli>(
               std::chrono::steady_clock::now() - since)
        .count();
}

class CatchupDeadlineExceeded final : public std::runtime_error {
 public:
    using std::runtime_error::runtime_error;
};

// Executor for async growing-index first builds. Sized to the knowhere
// build pool ratio so this layer never out-submits it; tasks spend most
// of their life blocked on the knowhere pool, which is why we do not
// reuse ThreadPools::LOW (that would starve segment load). See spec §4.5.
milvus::ThreadPool&
GrowingIndexBuildPool() {
    static milvus::ThreadPool pool(
        SegcoreConfig::default_config().get_growing_index_build_pool_ratio(),
        "growing_index_build");
    [[maybe_unused]] static const bool metrics_wired = [] {
        pool.SetMetrics(
            /*capacity=*/nullptr,
            /*active=*/nullptr,
            /*idle=*/nullptr,
            &milvus::monitor::internal_core_growing_index_pool_queue_depth,
            /*submitted=*/nullptr,
            /*completed=*/nullptr,
            /*queue_duration=*/nullptr,
            /*execute_duration=*/nullptr);
        return true;
    }();
    return pool;
}

}  // namespace

void
IndexingRecord::AppendingIndex(int64_t reserved_offset,
                               int64_t size,
                               FieldId fieldId,
                               const DataArray* stream_data,
                               const InsertRecord<false>& record,
                               const FieldMeta& field_meta) {
    // Check if field has indexing created
    auto it = field_indexings_.find(fieldId);
    if (it == field_indexings_.end()) {
        return;
    }

    FieldIndexing* indexing_ptr = it->second.get();
    auto type = indexing_ptr->get_data_type();
    auto field_raw_data = record.get_data_base(fieldId);

    auto* vec_indexing = dynamic_cast<VectorFieldIndexing*>(indexing_ptr);
    const bool async_vec =
        vec_indexing != nullptr && vec_indexing->is_async_build_enabled();

    int64_t valid_count = reserved_offset + size;
    if (field_meta.is_nullable() && field_raw_data->is_mapping_storage()) {
        valid_count = field_raw_data->get_valid_count();
    }
    const bool should_append_vec =
        async_vec ? (size > 0)
                  : (valid_count >= indexing_ptr->get_build_threshold());

    if (type == DataType::VECTOR_FLOAT && should_append_vec) {
        indexing_ptr->AppendSegmentIndexDense(
            reserved_offset,
            size,
            field_raw_data,
            stream_data->vectors().float_vector().data().data());
    } else if (type == DataType::VECTOR_FLOAT16 && should_append_vec) {
        indexing_ptr->AppendSegmentIndexDense(
            reserved_offset,
            size,
            field_raw_data,
            stream_data->vectors().float16_vector().data());
    } else if (type == DataType::VECTOR_BFLOAT16 && should_append_vec) {
        indexing_ptr->AppendSegmentIndexDense(
            reserved_offset,
            size,
            field_raw_data,
            stream_data->vectors().bfloat16_vector().data());
    } else if (type == DataType::VECTOR_SPARSE_U32_F32 && should_append_vec) {
        if (async_vec) {
            vec_indexing->AppendSegmentIndexSparseProto(
                reserved_offset, size, stream_data, field_raw_data);
        } else {
            auto data = SparseBytesToRows(
                stream_data->vectors().sparse_float_vector().contents());
            indexing_ptr->AppendSegmentIndexSparse(
                reserved_offset,
                size,
                stream_data->vectors().sparse_float_vector().dim(),
                field_raw_data,
                data.get());
        }
    } else if (type == DataType::GEOMETRY) {
        // For geometry fields, append data incrementally to RTree index
        indexing_ptr->AppendSegmentIndex(
            reserved_offset, size, field_raw_data, stream_data);
    }
}

// concurrent, reentrant
void
IndexingRecord::AppendingIndex(int64_t reserved_offset,
                               int64_t size,
                               FieldId fieldId,
                               const FieldDataPtr data,
                               const InsertRecord<false>& record,
                               const FieldMeta& field_meta) {
    // Check if field has indexing created
    auto it = field_indexings_.find(fieldId);
    if (it == field_indexings_.end()) {
        return;
    }

    FieldIndexing* indexing_ptr = it->second.get();
    auto type = indexing_ptr->get_data_type();
    const void* p = data->Data();
    auto vec_base = record.get_data_base(fieldId);

    auto* vec_indexing = dynamic_cast<VectorFieldIndexing*>(indexing_ptr);
    const bool async_vec =
        vec_indexing != nullptr && vec_indexing->is_async_build_enabled();

    int64_t valid_count = reserved_offset + size;
    if (field_meta.is_nullable() && vec_base->is_mapping_storage()) {
        // Load can materialize the full column before dispatching its
        // batches. Gate the first build on the prefix this batch covers.
        valid_count = vec_base->get_offset_mapping().ValidCountBelow(
            reserved_offset + size);
    }
    const bool should_append_vec =
        async_vec ? (size > 0)
                  : (valid_count >= indexing_ptr->get_build_threshold());

    if ((type == DataType::VECTOR_FLOAT || type == DataType::VECTOR_FLOAT16 ||
         type == DataType::VECTOR_BFLOAT16) &&
        should_append_vec) {
        indexing_ptr->AppendSegmentIndexDense(
            reserved_offset, size, vec_base, p);
    } else if (type == DataType::VECTOR_SPARSE_U32_F32 && should_append_vec) {
        indexing_ptr->AppendSegmentIndexSparse(
            reserved_offset,
            size,
            std::dynamic_pointer_cast<const FieldData<SparseFloatVector>>(data)
                ->Dim(),
            vec_base,
            p);
    } else if (type == DataType::GEOMETRY) {
        // For geometry fields, append data incrementally to RTree index
        indexing_ptr->AppendSegmentIndex(reserved_offset, size, vec_base, data);
    }
}

VectorFieldIndexing::VectorFieldIndexing(const FieldMeta& field_meta,
                                         const FieldIndexMeta& field_index_meta,
                                         int64_t segment_max_row_count,
                                         const SegcoreConfig& segcore_config,
                                         VectorBase* field_raw_data)
    : FieldIndexing(field_meta, segcore_config),
      raw_column_(field_raw_data),
      built_(false),
      sync_with_index_(false),
      index_unavailable_(false),
      // Snapshot the async switch exactly once, at construction: this is
      // what makes "a hot toggle only affects growing segments created
      // afterwards" true, and it keeps the per-dispatch read race-free
      // regardless of concurrent config-watcher stores to the atomic source.
      async_build_enabled_(
          segcore_config.get_enable_async_growing_index_build()),
      async_finalize_budget_ms_(
          segcore_config.get_async_growing_index_finalize_budget_ms()),
      async_catchup_deadline_ms_(
          segcore_config.get_async_growing_index_catchup_deadline_ms()),
      config_(std::make_unique<VecIndexConfig>(
          segment_max_row_count,
          field_index_meta,
          segcore_config,
          SegmentType::Growing,
          IsSparseFloatVectorDataType(field_meta.get_data_type()))) {
    recreate_index(field_meta.get_data_type(), field_raw_data);
}

VectorFieldIndexing::~VectorFieldIndexing() {
    // Lifetime precondition: the caller guarantees no Insert (and thus no
    // AppendSegmentIndex*) is concurrently in flight for this field while the
    // segment is being destroyed -- that is why build_ctrl_ (assigned only
    // under append_mutex_ in StartBuildLocked) may be read here without the
    // lock. Every other member access in this class rests on the same
    // implicit contract; SegmentGrowingImpl provides it by fencing reads and
    // writes off through its ptrLock before release.
    //
    // Queued task: abandon it, no wait -- once scheduled it exits after
    // reading only the shared control block (the FinishGuard and TryStart both
    // touch ctrl only, never `this`). Running task: join it; worst case one
    // full first-build (knowhere Build is not interruptible; cancelled is
    // honored at phase boundaries only). Safe to join: IndexingRecord
    // (SegmentGrowingImpl.h) is declared after InsertRecord, so we are
    // destroyed first and field_raw_data outlives this join.
    if (build_ctrl_ == nullptr) {
        return;
    }
    build_ctrl_->cancelled.store(true);
    if (build_ctrl_->TryAbandon()) {
        return;
    }
    // Lost the race: the task body is running (or already finished) and may
    // still dereference `this`. Join on the control block, NOT on build_task_:
    // Submit can throw *after* enqueueing the task, leaving build_task_
    // invalid while the task runs -- waiting on build_task_ would then return
    // immediately and free the object under the running task.
    // Invariant at this point: phase is kRunning, never kAbandoned. The only
    // two call sites that can win the TryAbandon() CAS are this destructor
    // (which returns immediately above, never reaching here) and the
    // submission failure handler (which resets build_ctrl_ to nullptr
    // on a win, so the destructor takes the early `build_ctrl_ == nullptr`
    // return instead of getting here). TryAbandon() above already lost, so
    // the running task owns the state machine and phase can only be
    // kRunning.
    AssertInfo(build_ctrl_->phase.load() != BuildTaskCtrl::Phase::kAbandoned,
               "abandoned build ctrl must have been cleared before the "
               "destructor waits");
    build_ctrl_->finished.wait();
}

std::unique_ptr<index::VectorIndex>
VectorFieldIndexing::make_empty_index(DataType data_type,
                                      const VectorBase* field_raw_data) const {
    const auto index_version = segcore_config_.get_interim_index_version();
    if (IsSparseFloatVectorDataType(data_type)) {
        return std::make_unique<index::VectorMemIndex<sparse_u32_f32>>(
            DataType::NONE,
            config_->GetIndexType(),
            config_->GetMetricType(),
            index_version);
    } else if (data_type == DataType::VECTOR_FLOAT) {
        auto concurrent_fp32_vec =
            reinterpret_cast<const ConcurrentVector<FloatVector>*>(
                field_raw_data);
        AssertInfo(concurrent_fp32_vec != nullptr,
                   "Fail to generate a concurrent vector when create_index in "
                   "growing segment.");
        knowhere::ViewDataOp view_data = [field_raw_data_ptr =
                                              concurrent_fp32_vec](size_t id) {
            return (const void*)field_raw_data_ptr->get_physical_element(id);
        };
        return std::make_unique<index::VectorMemIndex<float>>(
            DataType::NONE,
            config_->GetIndexType(),
            config_->GetMetricType(),
            index_version,
            view_data);
    } else if (data_type == DataType::VECTOR_FLOAT16) {
        auto concurrent_fp16_vec =
            reinterpret_cast<const ConcurrentVector<Float16Vector>*>(
                field_raw_data);
        AssertInfo(concurrent_fp16_vec != nullptr,
                   "Fail to generate a concurrent vector when create_index "
                   "in growing segment.");
        knowhere::ViewDataOp view_data = [field_raw_data_ptr =
                                              concurrent_fp16_vec](size_t id) {
            return (const void*)field_raw_data_ptr->get_physical_element(id);
        };
        return std::make_unique<index::VectorMemIndex<float16>>(
            DataType::NONE,
            config_->GetIndexType(),
            config_->GetMetricType(),
            index_version,
            view_data);
    } else if (data_type == DataType::VECTOR_BFLOAT16) {
        auto concurrent_bf16_vec =
            reinterpret_cast<const ConcurrentVector<BFloat16Vector>*>(
                field_raw_data);
        AssertInfo(concurrent_bf16_vec != nullptr,
                   "Fail to generate a concurrent vector when create_index "
                   "in growing segment.");
        knowhere::ViewDataOp view_data = [field_raw_data_ptr =
                                              concurrent_bf16_vec](size_t id) {
            return (const void*)field_raw_data_ptr->get_physical_element(id);
        };
        return std::make_unique<index::VectorMemIndex<bfloat16>>(
            DataType::NONE,
            config_->GetIndexType(),
            config_->GetMetricType(),
            index_version,
            view_data);
    }
    return nullptr;
}

void
VectorFieldIndexing::recreate_index(DataType data_type,
                                    const VectorBase* field_raw_data) {
    index_ = make_empty_index(data_type, field_raw_data);
    built_.store(false);
    sync_with_index_.store(false);
    index_cur_.store(0);
    index_unavailable_.store(false);
}

void
VectorFieldIndexing::DisableIndexAfterBuildFailure() {
    built_.store(false);
    sync_with_index_.store(false);
    index_cur_.store(0);
    index_unavailable_.store(true);
}

// for sparse float vector:
//   * element_size is not used
//   * output_raw pooints at a milvus::schema::proto::SparseFloatArray.
void
VectorFieldIndexing::GetDataFromIndex(const int64_t* seg_offsets,
                                      int64_t count,
                                      int64_t element_size,
                                      void* output) {
    AssertInfo(index_ != nullptr, "vector index is unavailable");
    auto ids_ds = std::make_shared<knowhere::DataSet>();
    ids_ds->SetRows(count);
    ids_ds->SetDim(1);
    ids_ds->SetIds(seg_offsets);
    ids_ds->SetIsOwner(false);
    if (IsSparseFloatVectorDataType(get_data_type())) {
        auto vector = index_->GetSparseVector(ids_ds);
        SparseRowsToProto(
            [vec_ptr = vector.get()](size_t i) { return vec_ptr + i; },
            count,
            reinterpret_cast<milvus::proto::schema::SparseFloatArray*>(output));
    } else {
        auto vector = index_->GetVector(ids_ds);
        milvus::fastmem::FastMemcpy(
            output, vector.data(), count * element_size);
    }
}

const void*
VectorFieldIndexing::CopyDenseRows(const VectorBase* vec,
                                   int64_t from,
                                   int64_t to,
                                   size_t vec_length,
                                   std::unique_ptr<char[]>& staging) const {
    auto size_per_chunk = vec->get_size_per_chunk();
    int64_t start_chunk = from / size_per_chunk;
    int64_t end_chunk = (to - 1) / size_per_chunk;
    if (start_chunk == end_chunk) {
        auto chunk_data =
            static_cast<const char*>(vec->get_chunk_data(start_chunk));
        return chunk_data + (from - start_chunk * size_per_chunk) * vec_length;
    }
    staging = std::make_unique<char[]>((to - from) * vec_length);
    int64_t copied = 0;
    for (int64_t chunk_id = start_chunk; chunk_id <= end_chunk; ++chunk_id) {
        auto chunk_data =
            static_cast<const char*>(vec->get_chunk_data(chunk_id));
        int64_t copy_start = std::max(from, chunk_id * size_per_chunk);
        int64_t copy_end = std::min(to, (chunk_id + 1) * size_per_chunk);
        int64_t copy_count = copy_end - copy_start;
        auto src =
            chunk_data + (copy_start - chunk_id * size_per_chunk) * vec_length;
        milvus::fastmem::FastMemcpy(
            staging.get() + copied * vec_length, src, copy_count * vec_length);
        copied += copy_count;
    }
    return staging.get();
}

const void*
VectorFieldIndexing::CopySparseRows(
    const VectorBase* vec,
    int64_t from,
    int64_t to,
    std::vector<knowhere::sparse::SparseRow<SparseValueType>>& staging) const {
    using value_type = knowhere::sparse::SparseRow<SparseValueType>;
    auto size_per_chunk = vec->get_size_per_chunk();
    int64_t start_chunk = from / size_per_chunk;
    int64_t end_chunk = (to - 1) / size_per_chunk;
    if (start_chunk == end_chunk) {
        auto chunk_data =
            static_cast<const value_type*>(vec->get_chunk_data(start_chunk));
        return chunk_data + (from - start_chunk * size_per_chunk);
    }
    staging.clear();
    staging.reserve(to - from);
    for (int64_t chunk_id = start_chunk; chunk_id <= end_chunk; ++chunk_id) {
        int64_t copy_start = std::max(from, chunk_id * size_per_chunk);
        int64_t copy_end = std::min(to, (chunk_id + 1) * size_per_chunk);
        int64_t copy_count = copy_end - copy_start;
        auto chunk_data =
            static_cast<const value_type*>(vec->get_chunk_data(chunk_id));
        int64_t chunk_offset = copy_start - chunk_id * size_per_chunk;
        for (int64_t i = 0; i < copy_count; ++i) {
            const auto& source = chunk_data[chunk_offset + i];
            staging.emplace_back(
                source.size(),
                const_cast<uint8_t*>(
                    static_cast<const uint8_t*>(source.data())),
                /*own_data=*/false);
        }
    }
    return staging.data();
}

void
VectorFieldIndexing::RegisterNullLogicalTail(const VectorBase* field_raw_data,
                                             int64_t logical_target) {
    if (!field_raw_data->is_mapping_storage()) {
        return;
    }
    int64_t index_logical = index_->GetLogicalCount();
    if (logical_target <= index_logical) {
        return;
    }
    // IdMap couples logical registration with the physical rows of the same
    // Add, so a standalone registration is only legal for a null-only range:
    // every valid logical row below logical_target maps to a physical row
    // that the caller has already drained into the index.
    int64_t count = logical_target - index_logical;
    auto validity = std::make_unique<bool[]>(count);
    field_raw_data->bulk_is_valid_range(index_logical, count, validity.get());
    auto dataset = knowhere::GenDataSet(0, get_dim(), nullptr);
    if (IsSparseFloatVectorDataType(get_data_type())) {
        dataset->SetIsSparse(true);
    }
    dataset->SetIdMapData(knowhere::IdMapData::FromValidData(
        validity.get(), static_cast<size_t>(count)));
    index_->AddWithDataset(dataset, get_build_params(get_data_type()));
}

void
VectorFieldIndexing::BuildFirstIndexDense(const VectorBase* field_raw_data) {
    auto dim = get_dim();
    auto conf = get_build_params(get_data_type());
    auto build_threshold = get_build_threshold();
    bool is_mapping_storage = field_raw_data->is_mapping_storage();

    size_t vec_length;
    if (get_data_type() == DataType::VECTOR_FLOAT) {
        vec_length = dim * sizeof(float);
    } else if (get_data_type() == DataType::VECTOR_FLOAT16) {
        vec_length = dim * sizeof(float16);
    } else {
        vec_length = dim * sizeof(bfloat16);
    }

    std::unique_ptr<char[]> staging;
    // Chunk data stores valid vectors compactly for both nullable and non-nullable
    const void* data_ptr =
        CopyDenseRows(field_raw_data, 0, build_threshold, vec_length, staging);

    auto dataset = knowhere::GenDataSet(build_threshold, dim, data_ptr);
    std::unique_ptr<bool[]> id_map_valid_data;
    if (is_mapping_storage) {
        auto logical_offset =
            field_raw_data->get_logical_offset(build_threshold - 1);
        auto update_count = logical_offset + 1;
        index_->SetGrowingMapping();
        // IdMapData only keeps a view of the buffer; keep it alive until the
        // synchronous Build call consumes the dataset.
        id_map_valid_data = std::make_unique<bool[]>(update_count);
        field_raw_data->bulk_is_valid_range(
            0, update_count, id_map_valid_data.get());
        dataset->SetIdMapData(knowhere::IdMapData::FromValidData(
            id_map_valid_data.get(), static_cast<size_t>(update_count)));
    }
    index_->BuildWithDataset(dataset, conf);
    built_ = true;
    index_cur_.fetch_add(build_threshold);
}

void
VectorFieldIndexing::BuildFirstIndexSparse(const VectorBase* field_raw_data,
                                           int64_t new_data_dim) {
    using value_type = knowhere::sparse::SparseRow<SparseValueType>;
    auto conf = get_build_params(get_data_type());
    auto dim = new_data_dim;
    auto build_threshold = get_build_threshold();
    bool is_mapping_storage = field_raw_data->is_mapping_storage();

    std::vector<value_type> staging;
    const void* data_ptr =
        CopySparseRows(field_raw_data, 0, build_threshold, staging);
    const auto* rows = static_cast<const value_type*>(data_ptr);
    for (int64_t i = 0; i < build_threshold; ++i) {
        dim = std::max(dim, rows[i].dim());
    }

    auto dataset = knowhere::GenDataSet(build_threshold, dim, data_ptr);
    dataset->SetIsSparse(true);
    std::unique_ptr<bool[]> id_map_valid_data;
    if (is_mapping_storage) {
        auto logical_offset =
            field_raw_data->get_logical_offset(build_threshold - 1);
        auto update_count = logical_offset + 1;
        index_->SetGrowingMapping();
        // IdMapData only keeps a view of the buffer; keep it alive until the
        // synchronous Build call consumes the dataset.
        id_map_valid_data = std::make_unique<bool[]>(update_count);
        field_raw_data->bulk_is_valid_range(
            0, update_count, id_map_valid_data.get());
        dataset->SetIdMapData(knowhere::IdMapData::FromValidData(
            id_map_valid_data.get(), static_cast<size_t>(update_count)));
    }
    index_->BuildWithDataset(dataset, conf);
    built_ = true;
    index_cur_.fetch_add(build_threshold);
}

void
VectorFieldIndexing::AddBatchDense(int64_t reserved_offset,
                                   int64_t size,
                                   const VectorBase* field_raw_data,
                                   const void* data_source) {
    auto dim = get_dim();
    auto conf = get_build_params(get_data_type());
    bool is_mapping_storage = field_raw_data->is_mapping_storage();

    size_t vec_length;
    if (get_data_type() == DataType::VECTOR_FLOAT) {
        vec_length = dim * sizeof(float);
    } else if (get_data_type() == DataType::VECTOR_FLOAT16) {
        vec_length = dim * sizeof(float16);
    } else {
        vec_length = dim * sizeof(bfloat16);
    }

    //append rest data when index has built
    int64_t add_count = 0;
    int64_t total_count = 0;
    if (!is_mapping_storage) {
        add_count = reserved_offset + size - index_cur_.load();
        total_count = size;
        if (add_count <= 0) {
            sync_with_index_.store(true);
            return;
        }
        AssertInfo(
            add_count <= total_count,
            "growing index cursor ({}) lags behind append batch offset ({})",
            index_cur_.load(),
            reserved_offset);
        auto data_ptr = static_cast<const char*>(data_source) +
                        (total_count - add_count) * vec_length;
        auto dataset = knowhere::GenDataSet(add_count, dim, data_ptr);
        try {
            index_->AddWithDataset(dataset, conf);
            index_cur_.fetch_add(add_count);
            sync_with_index_.store(true);
        } catch (SegcoreError& error) {
            LOG_ERROR("growing index add error: {}", error.what());
            throw;
        }
    } else {
        auto append_info = PrepareNullableAppendInfo(
            field_raw_data, reserved_offset, size, index_->GetLogicalCount());
        if (!append_info.HasLogicalRange()) {
            sync_with_index_.store(true);
            return;
        }
        auto data_ptr = append_info.HasPayload()
                            ? static_cast<const char*>(data_source) +
                                  append_info.valid_before_new * vec_length
                            : nullptr;
        auto dataset =
            knowhere::GenDataSet(append_info.add_count, dim, data_ptr);
        dataset->SetIdMapData(knowhere::IdMapData::FromValidData(
            append_info.ValidDataForNewRange(reserved_offset),
            static_cast<size_t>(append_info.logical_count)));
        try {
            index_->AddWithDataset(dataset, conf);
            index_cur_.fetch_add(append_info.add_count);
            sync_with_index_.store(true);
        } catch (SegcoreError& error) {
            LOG_ERROR("growing index add error: {}", error.what());
            throw;
        }
    }
}

void
VectorFieldIndexing::AddBatchSparse(int64_t reserved_offset,
                                    int64_t size,
                                    int64_t new_data_dim,
                                    const VectorBase* field_raw_data,
                                    const void* data_source) {
    using value_type = knowhere::sparse::SparseRow<SparseValueType>;
    auto conf = get_build_params(get_data_type());
    auto dim = new_data_dim;
    bool is_mapping_storage = field_raw_data->is_mapping_storage();
    auto source = static_cast<const value_type*>(data_source);

    // Append rest data when index has been built
    int64_t add_count = 0;
    int64_t total_count = 0;
    if (!is_mapping_storage) {
        // Non-nullable case: add all rows
        add_count = reserved_offset + size - index_cur_.load();
        total_count = size;
        if (add_count <= 0) {
            sync_with_index_.store(true);
            return;
        }
        AssertInfo(add_count <= total_count,
                   "growing sparse index cursor ({}) lags behind append batch "
                   "offset ({})",
                   index_cur_.load(),
                   reserved_offset);
        auto data_ptr = source + (total_count - add_count);
        auto dataset = knowhere::GenDataSet(add_count, dim, data_ptr);
        dataset->SetIsSparse(true);
        try {
            index_->AddWithDataset(dataset, conf);
            index_cur_.fetch_add(add_count);
            sync_with_index_.store(true);
        } catch (SegcoreError& error) {
            LOG_ERROR("growing sparse index add error: {}", error.what());
            throw;
        }
    } else {
        auto append_info = PrepareNullableAppendInfo(
            field_raw_data, reserved_offset, size, index_->GetLogicalCount());
        if (!append_info.HasLogicalRange()) {
            sync_with_index_.store(true);
            return;
        }
        auto dataset =
            append_info.HasPayload()
                ? knowhere::GenDataSet(append_info.add_count,
                                       dim,
                                       source + append_info.valid_before_new)
                : knowhere::GenDataSet(0, dim, nullptr);
        dataset->SetIsSparse(true);
        dataset->SetIdMapData(knowhere::IdMapData::FromValidData(
            append_info.ValidDataForNewRange(reserved_offset),
            static_cast<size_t>(append_info.logical_count)));
        try {
            index_->AddWithDataset(dataset, conf);
            index_cur_.fetch_add(append_info.add_count);
            sync_with_index_.store(true);
        } catch (SegcoreError& error) {
            LOG_ERROR("growing sparse index add error: {}", error.what());
            throw;
        }
    }
}

void
VectorFieldIndexing::AppendSegmentIndexSparseProto(
    int64_t reserved_offset,
    int64_t size,
    const DataArray* stream_data,
    const VectorBase* field_raw_data) {
    AssertInfo(get_data_type() == DataType::VECTOR_SPARSE_U32_F32,
               "Data type of vector field is not VECTOR_SPARSE_U32_F32");
    auto field_source =
        dynamic_cast<const ConcurrentVector<SparseFloatVector>*>(
            field_raw_data);
    AssertInfo(field_source,
               "field_raw_data can't cast to "
               "ConcurrentVector<SparseFloatVector> type");
    if (index_unavailable_.load() || size <= 0) {
        return;
    }
    const int64_t new_data_dim =
        stream_data->vectors().sparse_float_vector().dim();
    if (!async_build_enabled_) {
        auto rows = SparseBytesToRows(
            stream_data->vectors().sparse_float_vector().contents());
        AppendSegmentIndexSparse(
            reserved_offset, size, new_data_dim, field_raw_data, rows.get());
        return;
    }

    std::lock_guard<std::mutex> lock(append_mutex_);
    switch (state_.load(std::memory_order_relaxed)) {
        case GrowingIndexState::kNotBuilt: {
            const int64_t contiguous_end =
                RecordAsyncRawRangeLocked(reserved_offset, size, new_data_dim);
            const int64_t valid_ready =
                field_raw_data->is_mapping_storage()
                    ? PhysicalTarget(field_raw_data, contiguous_end)
                    : contiguous_end;
            if (valid_ready >= get_build_threshold()) {
                StartBuildLocked(
                    field_raw_data, contiguous_end, max_sparse_dim_);
            }
            break;
        }
        case GrowingIndexState::kBuilding:
            RecordAsyncRawRangeLocked(reserved_offset, size, new_data_dim);
            break;
        case GrowingIndexState::kSynced: {
            auto rows = SparseBytesToRows(
                stream_data->vectors().sparse_float_vector().contents());
            AddBatchSparse(reserved_offset,
                           size,
                           new_data_dim,
                           field_raw_data,
                           rows.get());
            break;
        }
        case GrowingIndexState::kDisabled:
            break;
    }
}

void
VectorFieldIndexing::AppendSegmentIndexSparse(int64_t reserved_offset,
                                              int64_t size,
                                              int64_t new_data_dim,
                                              const VectorBase* field_raw_data,
                                              const void* data_source) {
    AssertInfo(get_data_type() == DataType::VECTOR_SPARSE_U32_F32,
               "Data type of vector field is not VECTOR_SPARSE_U32_F32");
    auto field_source =
        dynamic_cast<const ConcurrentVector<SparseFloatVector>*>(
            field_raw_data);
    AssertInfo(field_source,
               "field_raw_data can't cast to "
               "ConcurrentVector<SparseFloatVector> type");
    if (index_unavailable_.load() || size <= 0) {
        return;
    }

    if (!async_build_enabled_) {
        // Legacy synchronous path, matching master's sync-build semantics
        // (index_unavailable_ gating + DisableIndexAfterBuildFailure).
        if (!built_) {
            try {
                BuildFirstIndexSparse(field_raw_data, new_data_dim);
            } catch (SegcoreError& error) {
                LOG_ERROR("growing sparse index build error: {}", error.what());
                DisableIndexAfterBuildFailure();
                return;
            }
        }
        AddBatchSparse(
            reserved_offset, size, new_data_dim, field_raw_data, data_source);
        return;
    }

    // Async path. Reading state_ and acting on it must be one critical
    // section: a lock-free read races the background finalizer and can
    // publish sync_with_index_=true while this batch is missing from the
    // index -- later kSynced batches would then compute a negative source
    // offset in AddBatchSparse (out-of-bounds read). See spec §4.2.
    std::lock_guard<std::mutex> lock(append_mutex_);
    switch (state_.load(std::memory_order_relaxed)) {
        case GrowingIndexState::kNotBuilt: {
            const int64_t contiguous_end =
                RecordAsyncRawRangeLocked(reserved_offset, size, new_data_dim);
            const int64_t valid_ready =
                field_raw_data->is_mapping_storage()
                    ? PhysicalTarget(field_raw_data, contiguous_end)
                    : contiguous_end;
            if (valid_ready >= get_build_threshold()) {
                StartBuildLocked(
                    field_raw_data, contiguous_end, max_sparse_dim_);
            }
            break;
        }
        case GrowingIndexState::kBuilding:
            RecordAsyncRawRangeLocked(reserved_offset, size, new_data_dim);
            break;
        case GrowingIndexState::kSynced:
            AddBatchSparse(reserved_offset,
                           size,
                           new_data_dim,
                           field_raw_data,
                           data_source);
            break;
        case GrowingIndexState::kDisabled:
            break;
    }
}

void
VectorFieldIndexing::AppendSegmentIndexDense(int64_t reserved_offset,
                                             int64_t size,
                                             const VectorBase* field_raw_data,
                                             const void* data_source) {
    AssertInfo(get_data_type() == DataType::VECTOR_FLOAT ||
                   get_data_type() == DataType::VECTOR_FLOAT16 ||
                   get_data_type() == DataType::VECTOR_BFLOAT16,
               "Data type of vector field is not in (VECTOR_FLOAT, "
               "VECTOR_FLOAT16,VECTOR_BFLOAT16)");
    AssertInfo(ConcurrentDenseVectorCheck(field_raw_data, get_data_type()),
               "vec_base can't cast to ConcurrentVector type");
    if (index_unavailable_.load() || size <= 0) {
        return;
    }
    if (!async_build_enabled_) {
        // Legacy synchronous path, matching master's sync-build semantics
        // (index_unavailable_ gating + DisableIndexAfterBuildFailure).
        if (!built_) {
            try {
                BuildFirstIndexDense(field_raw_data);
            } catch (SegcoreError& error) {
                LOG_ERROR("growing index build error: {}", error.what());
                DisableIndexAfterBuildFailure();
                return;
            }
        }
        AddBatchDense(reserved_offset, size, field_raw_data, data_source);
        return;
    }

    // Async path; see the note in AppendSegmentIndexSparse for why state_ must
    // be read and acted on inside append_mutex_.
    std::lock_guard<std::mutex> lock(append_mutex_);
    switch (state_.load(std::memory_order_relaxed)) {
        case GrowingIndexState::kNotBuilt: {
            const int64_t contiguous_end = RecordAsyncRawRangeLocked(
                reserved_offset, size, /*new_data_dim=*/0);
            const int64_t valid_ready =
                field_raw_data->is_mapping_storage()
                    ? PhysicalTarget(field_raw_data, contiguous_end)
                    : contiguous_end;
            if (valid_ready >= get_build_threshold()) {
                StartBuildLocked(
                    field_raw_data, contiguous_end, /*new_data_dim=*/0);
            }
            break;
        }
        case GrowingIndexState::kBuilding:
            RecordAsyncRawRangeLocked(
                reserved_offset, size, /*new_data_dim=*/0);
            break;
        case GrowingIndexState::kSynced:
            AddBatchDense(reserved_offset, size, field_raw_data, data_source);
            break;
        case GrowingIndexState::kDisabled:
            break;
    }
}

void
VectorFieldIndexing::StartBuildLocked(const VectorBase* field_raw_data,
                                      int64_t upto,
                                      int64_t new_data_dim) {
    auto handle_submit_error = [&](const char* reason) {
        // The executor can throw after enqueue. The worker owns the index
        // once TryStart wins. Otherwise abandon the queued callable before
        // releasing the control block owned by this field.
        const bool abandoned =
            build_ctrl_ == nullptr || build_ctrl_->TryAbandon();
        if (abandoned) {
            build_ctrl_.reset();
            try {
                milvus::monitor::internal_core_growing_index_submit_failures
                    .Increment();
            } catch (...) {
            }
            state_.store(GrowingIndexState::kDisabled,
                         std::memory_order_release);
        }
        // The raw write already succeeded. Keep submission failure local to
        // the optional index even if recording the failure also throws.
        try {
            if (abandoned) {
                LOG_WARN(
                    "failed to submit async growing index build, "
                    "disabling interim index for this field: {}",
                    reason);
            } else {
                LOG_WARN(
                    "async growing index submission reported an error "
                    "after the task started: {}",
                    reason);
            }
        } catch (...) {
        }
    };

    try {
        build_ctrl_ = std::make_shared<BuildTaskCtrl>();
        pending_upto_.store(upto);
        // A worker can start as soon as the task is enqueued.
        state_.store(GrowingIndexState::kBuilding, std::memory_order_release);
        build_task_ = GrowingIndexBuildPool().SubmitOrThrow(
            [this, ctrl = build_ctrl_, field_raw_data, new_data_dim] {
                BuildTaskCtrl::FinishGuard done{ctrl.get()};
                // An abandoned task may run after the field was destroyed.
                if (ctrl->TryStart()) {
                    BuildAsync(field_raw_data, new_data_dim);
                }
            });
    } catch (const std::exception& error) {
        handle_submit_error(error.what());
    } catch (...) {
        handle_submit_error("unknown exception");
    }
}

void
VectorFieldIndexing::BuildAsync(const VectorBase* field_raw_data,
                                int64_t new_data_dim) {
    enum class FailureKind { kBuild, kDeadline };
    auto handle_failure = [&](const char* reason, FailureKind kind) {
        if (sync_with_index_.load(std::memory_order_acquire)) {
            // The index is already published: CatchUp flips sync_with_index_
            // and state_ under append_mutex_, and only post-publish
            // bookkeeping (the metric Observe calls) runs after that.
            // Recreating the index here would swap a live, searchable index
            // out from under concurrent readers and hand them an empty one.
            // Nothing to undo: the build itself succeeded.
            LOG_WARN(
                "async growing index build threw after publishing the index; "
                "the index stays live, only post-publish bookkeeping was "
                "lost: {}",
                reason);
            return;
        }
        // Unconditionally release the half-built index under append_mutex_ and
        // destroy it outside the lock so failure teardown never depends on a
        // fresh heap allocation (e.g. under OOM) and never leaves readers
        // observing kDisabled before index_ and metrics reach terminal state.
        std::unique_ptr<index::VectorIndex> retired;
        {
            std::lock_guard<std::mutex> lock(append_mutex_);
            built_.store(false);
            sync_with_index_.store(false);
            index_cur_.store(0);
            index_unavailable_.store(true, std::memory_order_release);
            retired = std::move(index_);
            try {
                if (kind == FailureKind::kDeadline) {
                    milvus::monitor::
                        internal_core_growing_index_deadline_failures
                            .Increment();
                } else {
                    milvus::monitor::internal_core_growing_index_build_failures
                        .Increment();
                }
            } catch (...) {
            }
            state_.store(GrowingIndexState::kDisabled,
                         std::memory_order_release);
        }

        retired.reset();
        try {
            if (kind == FailureKind::kBuild) {
                LOG_WARN(
                    "async growing index build failed, disabling interim "
                    "index for this field, falling back to brute-force scan "
                    "permanently: {}",
                    reason);
            }
        } catch (...) {
        }
    };

    try {
        CallBuildHook(GrowingBuildPhase::kBeforeBuild);
        if (!IsCancelled()) {
            // Nullable growing vector fields always use mapping storage
            // (InsertRecord::append_data passes the two together), and
            // PhysicalTarget's logical->physical conversion depends on it.
            // get_valid_data() is O(1) in this branch: a non-mapping vector
            // holds no validity bitmap pointer at all.
            AssertInfo(field_raw_data->is_mapping_storage() ||
                           field_raw_data->get_valid_data().empty(),
                       "nullable growing vector without mapping storage is not "
                       "supported by async growing index build");
            auto build_start = std::chrono::steady_clock::now();
            // Phase 1: no lock held -- while state_ == kBuilding insert never
            // touches index_, which is the core invariant of the state machine.
            // Rows [0, get_build_threshold()) are guaranteed already written:
            // AppendingIndex only reaches us once the raw watermark crossed the
            // threshold, and set_data_raw precedes AppendingIndex.
            if (IsSparseFloatVectorDataType(get_data_type())) {
                BuildFirstIndexSparse(field_raw_data, new_data_dim);
            } else {
                BuildFirstIndexDense(field_raw_data);
            }
            milvus::monitor::internal_core_growing_index_build_latency.Observe(
                ElapsedMs(build_start));
            CallBuildHook(GrowingBuildPhase::kAfterBuild);
            CatchUp(field_raw_data);
        }
    } catch (const CatchupDeadlineExceeded& error) {
        handle_failure(error.what(), FailureKind::kDeadline);
    } catch (const std::exception& error) {
        handle_failure(error.what(), FailureKind::kBuild);
    } catch (...) {
        handle_failure("unknown exception", FailureKind::kBuild);
    }
}

void
VectorFieldIndexing::CatchUp(const VectorBase* field_raw_data) {
    auto catchup_start = std::chrono::steady_clock::now();
    index::GrowingIndexCatchupCost cost;
    auto consume_rate = [&] {
        return cost.elapsed_ms > 0 ? cost.logical_rows / cost.elapsed_ms : 0;
    };
    const auto slice = CatchupSliceRows();
    auto fits_budget = [&](int64_t rows, double estimate_ms) {
        return rows <= slice && estimate_ms <= async_finalize_budget_ms_;
    };
    auto throw_deadline = [&](int64_t gap,
                              int64_t physical_gap,
                              double estimate_ms) {
        double elapsed_ms = ElapsedMs(catchup_start);
        double rate = consume_rate();
        const auto logical_tail = gap - physical_gap;
        LOG_WARN(
            "async growing index catch-up deadline exceeded, discarding the "
            "unpublished index and falling back to raw search permanently: "
            "elapsed_ms={}, deadline_ms={}, gap_rows={}, consumed_rows={}, "
            "consumed_ms={}, consume_rows_per_ms={}, "
            "estimated_finalize_ms={}, finalize_budget_ms={}, "
            "logical_tail_rows={}",
            elapsed_ms,
            async_catchup_deadline_ms_,
            gap,
            cost.logical_rows,
            cost.elapsed_ms,
            rate,
            estimate_ms,
            async_finalize_budget_ms_,
            logical_tail);
        throw CatchupDeadlineExceeded(fmt::format(
            "async growing index catch-up exceeded deadline: elapsed_ms={}, "
            "deadline_ms={}, gap_rows={}, consume_rows_per_ms={}, "
            "estimated_finalize_ms={}, finalize_budget_ms={}, "
            "logical_tail_rows={}",
            elapsed_ms,
            async_catchup_deadline_ms_,
            gap,
            rate,
            estimate_ms,
            async_finalize_budget_ms_,
            logical_tail));
    };

    const bool mapping = field_raw_data->is_mapping_storage();
    auto logical_cursor = [&]() -> int64_t {
        return mapping ? index_->GetLogicalCount() : index_cur_.load();
    };
    int64_t last_deferred_hole_pending = -1;
    int64_t last_deferred_hole_max = -1;
    for (;;) {
        if (IsCancelled()) {
            // Segment tearing down: stay kBuilding, never publish.
            return;
        }
        int64_t pending_snapshot = pending_upto_.load();
        const auto round_from = logical_cursor();
        const auto gap = pending_snapshot - round_from;
        if (gap > 0 && ElapsedMs(catchup_start) >= async_catchup_deadline_ms_) {
            const auto vectors =
                PhysicalTarget(field_raw_data, pending_snapshot) -
                index_cur_.load();
            const auto ms = cost.EstimateMs(gap, vectors);
            if (!fits_budget(gap, ms)) {
                throw_deadline(gap, vectors, ms);
            }
        }
        if (gap > 0) {
            const auto physical_from = index_cur_.load();
            auto round_start = std::chrono::steady_clock::now();
            const auto logical_end = round_from + std::min(gap, slice);
            AddRange(field_raw_data,
                     PhysicalTarget(field_raw_data, logical_end),
                     /*interruptible=*/true);
            if (IsCancelled()) {
                return;
            }
            RegisterNullLogicalTail(field_raw_data, logical_end);
            double round_ms = ElapsedMs(round_start);
            const auto round_rows = logical_end - round_from;
            cost.Observe(
                round_rows, index_cur_.load() - physical_from, round_ms);
            CallBuildHook(GrowingBuildPhase::kAfterCatchupRound);

            const auto latest = pending_upto_.load();
            const auto latest_gap = latest - logical_cursor();
            const auto latest_vectors =
                latest_gap > 0
                    ? PhysicalTarget(field_raw_data, latest) - index_cur_.load()
                    : 0;
            const auto estimate_ms =
                cost.EstimateMs(latest_gap, latest_vectors);
            const double rate = consume_rate();
            LOG_DEBUG(
                "async growing index catch-up round completed: "
                "round_rows={}, round_ms={}, consumed_rows={}, "
                "consumed_ms={}, consume_rows_per_ms={}, latest_gap_rows={}, "
                "estimated_finalize_ms={}, finalize_budget_ms={}, "
                "catchup_elapsed_ms={}, catchup_deadline_ms={}, decision={}",
                round_rows,
                round_ms,
                cost.logical_rows,
                cost.elapsed_ms,
                rate,
                latest_gap,
                estimate_ms,
                async_finalize_budget_ms_,
                ElapsedMs(catchup_start),
                async_catchup_deadline_ms_,
                fits_budget(latest_gap, estimate_ms) ? "try_finalize"
                                                     : "continue");

            if (!fits_budget(latest_gap, estimate_ms)) {
                if (ElapsedMs(catchup_start) >= async_catchup_deadline_ms_) {
                    throw_deadline(latest_gap, latest_vectors, estimate_ms);
                }
                continue;
            }
        }

        CallBuildHook(GrowingBuildPhase::kBeforeFinalize);
        auto lock_wait_start = std::chrono::steady_clock::now();
        std::unique_lock<std::mutex> lock(append_mutex_);
        double lock_wait_ms = ElapsedMs(lock_wait_start);
        if (IsCancelled()) {
            return;
        }
        // Under append_mutex_ no insert can advance pending_upto_. Recompute
        // the frozen gap because rows may have slipped in while the background
        // task was competing for the lock. Never turn that race into an
        // unbounded locked finalize.
        int64_t pending = pending_upto_.load();
        const bool has_disjoint_tail = max_raw_end_ > pending;
        int64_t final_target = PhysicalTarget(field_raw_data, pending);
        int64_t frozen_gap =
            final_target - static_cast<int64_t>(index_cur_.load());
        const auto logical_gap = pending - logical_cursor();
        const auto logical_tail = logical_gap - frozen_gap;
        const auto frozen_estimate_ms =
            cost.EstimateMs(logical_gap, frozen_gap);
        // GrowingIndexCatchupCost budgets logical and physical work
        // separately; unsampled or over-budget null tails defer outside the
        // lock while small sampled null tails can finalize immediately. Also
        // wait for any out-of-order reservation hole below max_raw_end_ to
        // close before publishing kSynced or reclaiming raw chunks.
        if (has_disjoint_tail ||
            (logical_gap > 0 &&
             !fits_budget(logical_gap, frozen_estimate_ms))) {
            const auto max_raw_end = max_raw_end_;
            lock.unlock();
            const bool repeated_hole_spin =
                has_disjoint_tail && logical_gap == 0 &&
                pending == last_deferred_hole_pending &&
                max_raw_end == last_deferred_hole_max;
            if (!repeated_hole_spin) {
                if (has_disjoint_tail && logical_gap == 0) {
                    last_deferred_hole_pending = pending;
                    last_deferred_hole_max = max_raw_end;
                }
                LOG_DEBUG(
                    "async growing index finalize deferred after locking: "
                    "frozen_gap_rows={}, estimated_finalize_ms={}, "
                    "finalize_budget_ms={}, logical_tail_rows={}, "
                    "pending_upto={}, max_raw_end={}, "
                    "consume_rows_per_ms={}, "
                    "lock_wait_ms={}, catchup_elapsed_ms={}, decision=continue",
                    frozen_gap,
                    frozen_estimate_ms,
                    async_finalize_budget_ms_,
                    logical_tail,
                    pending,
                    max_raw_end,
                    consume_rate(),
                    lock_wait_ms,
                    ElapsedMs(catchup_start));
            }
            const double elapsed_ms = ElapsedMs(catchup_start);
            if (elapsed_ms >= async_catchup_deadline_ms_) {
                throw_deadline(logical_gap, frozen_gap, frozen_estimate_ms);
            }
            if (has_disjoint_tail && logical_gap == 0) {
                if (repeated_hole_spin) {
                    const auto remaining_us = std::max<int64_t>(
                        1,
                        static_cast<int64_t>(
                            (async_catchup_deadline_ms_ - elapsed_ms) *
                            1000.0));
                    std::this_thread::sleep_for(std::chrono::microseconds(
                        std::min<int64_t>(1000, remaining_us)));
                } else {
                    std::this_thread::yield();
                }
            }
            continue;
        }

        auto lock_hold_start = std::chrono::steady_clock::now();
        AddRange(field_raw_data, final_target, /*interruptible=*/false);
        if (mapping) {
            // Everything valid below `pending` is physical and drained; the
            // remaining logical tail is nulls by construction.
            RegisterNullLogicalTail(field_raw_data, pending);
            AssertInfo(
                index_->GetLogicalCount() == pending,
                "id map logical count ({}) did not reach frozen watermark ({})",
                index_->GetLogicalCount(),
                pending);
        }
        // Atomic with the final AddRange under the same lock: readers that
        // observe sync_with_index_==true are guaranteed the index covers
        // every row whose AppendingIndex call has returned.
        sync_with_index_.store(true, std::memory_order_release);
        state_.store(GrowingIndexState::kSynced, std::memory_order_release);
        const bool release_raw = has_raw_data();
        lock.unlock();
        double lock_hold_ms = ElapsedMs(lock_hold_start);
        LOG_INFO(
            "async growing index finalized and published: frozen_gap_rows={}, "
            "estimated_finalize_ms={}, finalize_budget_ms={}, "
            "consume_rows_per_ms={}, lock_wait_ms={}, lock_hold_ms={}, "
            "catchup_elapsed_ms={}, decision=publish",
            frozen_gap,
            frozen_estimate_ms,
            async_finalize_budget_ms_,
            consume_rate(),
            lock_wait_ms,
            lock_hold_ms,
            ElapsedMs(catchup_start));
        if (release_raw) {
            raw_column_->ReclaimRawChunks();
        }
        milvus::monitor::internal_core_growing_index_catchup_latency.Observe(
            ElapsedMs(catchup_start));
        return;
    }
}

int64_t
VectorFieldIndexing::PhysicalTarget(const VectorBase* vec,
                                    int64_t logical_upto) const {
    return vec->get_offset_mapping().ValidCountBelow(logical_upto);
}

int64_t
VectorFieldIndexing::CatchupSliceRows() const {
    if (IsSparseFloatVectorDataType(get_data_type())) {
        return kCatchupSparseRows;
    }
    int64_t bytes_per_row = 0;
    if (get_data_type() == DataType::VECTOR_FLOAT) {
        bytes_per_row = get_dim() * sizeof(float);
    } else if (get_data_type() == DataType::VECTOR_FLOAT16) {
        bytes_per_row = get_dim() * sizeof(float16);
    } else {
        bytes_per_row = get_dim() * sizeof(bfloat16);
    }
    return std::max<int64_t>(1, kCatchupStagingBytes / bytes_per_row);
}

// For mapping storage, attaches the IdMapData covering the logical range that
// the physical slice ending at `to_physical` completes:
// [GetLogicalCount(), get_logical_offset(to_physical - 1) + 1). Returns
// the validity buffer, which must stay alive until AddWithDataset consumed
// the dataset (IdMapData only keeps a view). No-op for non-mapping storage.
std::unique_ptr<bool[]>
VectorFieldIndexing::AttachSliceIdMapData(const VectorBase* field_raw_data,
                                          knowhere::DataSet* dataset,
                                          int64_t to_physical) {
    if (!field_raw_data->is_mapping_storage()) {
        return nullptr;
    }
    int64_t logical_begin = index_->GetLogicalCount();
    int64_t logical_end =
        field_raw_data->get_logical_offset(to_physical - 1) + 1;
    AssertInfo(logical_end > logical_begin,
               "slice logical range is empty: [{}, {})",
               logical_begin,
               logical_end);
    int64_t logical_count = logical_end - logical_begin;
    auto validity = std::make_unique<bool[]>(logical_count);
    field_raw_data->bulk_is_valid_range(
        logical_begin, logical_count, validity.get());
    dataset->SetIdMapData(knowhere::IdMapData::FromValidData(
        validity.get(), static_cast<size_t>(logical_count)));
    return validity;
}

void
VectorFieldIndexing::AddRange(const VectorBase* field_raw_data,
                              int64_t target,
                              bool interruptible) {
    auto conf = get_build_params(get_data_type());
    if (IsSparseFloatVectorDataType(get_data_type())) {
        using value_type = knowhere::sparse::SparseRow<SparseValueType>;
        while (static_cast<int64_t>(index_cur_.load()) < target) {
            if (interruptible && IsCancelled()) {
                return;
            }
            int64_t from = static_cast<int64_t>(index_cur_.load());
            int64_t to = std::min(target, from + kCatchupSparseRows);
            std::vector<value_type> staging;
            auto rows = static_cast<const value_type*>(
                CopySparseRows(field_raw_data, from, to, staging));
            // Dim semantics must match today's Add path, which passes the
            // triggering proto batch's dim (its max index + 1). knowhere only
            // uses it to widen its running max_dim_, so the max over this
            // slice is the value-identical reconstruction for chunk-sourced
            // slices that do not align with batch boundaries.
            int64_t slice_dim = 0;
            for (int64_t i = 0; i < to - from; ++i) {
                slice_dim = std::max(slice_dim, rows[i].dim());
            }
            auto dataset = knowhere::GenDataSet(to - from, slice_dim, rows);
            dataset->SetIsSparse(true);
            auto id_map_valid_data =
                AttachSliceIdMapData(field_raw_data, dataset.get(), to);
            index_->AddWithDataset(dataset, conf);
            index_cur_.fetch_add(to - from);
        }
        return;
    }
    size_t vec_length;
    if (get_data_type() == DataType::VECTOR_FLOAT) {
        vec_length = get_dim() * sizeof(float);
    } else if (get_data_type() == DataType::VECTOR_FLOAT16) {
        vec_length = get_dim() * sizeof(float16);
    } else {
        vec_length = get_dim() * sizeof(bfloat16);
    }
    int64_t budget_rows = CatchupSliceRows();
    while (static_cast<int64_t>(index_cur_.load()) < target) {
        if (interruptible && IsCancelled()) {
            return;
        }
        int64_t from = static_cast<int64_t>(index_cur_.load());
        int64_t to = std::min(target, from + budget_rows);
        std::unique_ptr<char[]> staging;
        auto data_ptr =
            CopyDenseRows(field_raw_data, from, to, vec_length, staging);
        auto dataset = knowhere::GenDataSet(to - from, get_dim(), data_ptr);
        auto id_map_valid_data =
            AttachSliceIdMapData(field_raw_data, dataset.get(), to);
        index_->AddWithDataset(dataset, conf);
        index_cur_.fetch_add(to - from);
    }
}

int64_t
VectorFieldIndexing::resolve_build_thread_num() const {
    // Resolved against the live build pool size, the cpu budget of index
    // building. Clamped to [1, pool size] because knowhere declares
    // num_build_thread without a range and passes it to omp_set_num_threads,
    // and this config is refreshable.
    auto rate = segcore_config_.get_growing_index_build_thread_rate();
    if (!std::isfinite(rate) || rate <= 0.0f) {
        return 1;
    }
    auto pool_size = static_cast<int64_t>(
        knowhere::KnowhereConfig::GetBuildThreadPoolSize());
    if (pool_size <= 1) {
        return 1;
    }
    // Cap the rate before scaling so the product can never overflow llround.
    auto capped_rate = std::min(static_cast<double>(rate), 1.0);
    auto thread_num = static_cast<int64_t>(
        std::llround(capped_rate * static_cast<double>(pool_size)));
    return std::clamp<int64_t>(thread_num, 1, pool_size);
}

knowhere::Json
VectorFieldIndexing::get_build_params(DataType data_type) const {
    auto config = config_->GetBuildBaseParams(data_type);
    if (!IsSparseFloatVectorDataType(get_data_type())) {
        config[knowhere::meta::DIM] = std::to_string(get_dim());
    }
    config[knowhere::meta::NUM_BUILD_THREAD] =
        std::to_string(resolve_build_thread_num());
    // for sparse float vector: drop_ratio_build config is not allowed to be set
    // on growing segment index.
    return config;
}

SearchInfo
VectorFieldIndexing::get_search_params(const SearchInfo& searchInfo) const {
    auto conf = config_->GetSearchConf(searchInfo);
    return conf;
}

bool
VectorFieldIndexing::sync_data_with_index() const {
    return !index_unavailable_.load() && sync_with_index_.load();
}

bool
VectorFieldIndexing::has_raw_data() const {
    return !index_unavailable_.load(std::memory_order_acquire) &&
           index_ != nullptr &&
           config_->GetIndexType() !=
               knowhere::IndexEnum::INDEX_FAISS_SCANN_DVR &&
           index_->HasRawData();
}

template <typename T>
ScalarFieldIndexing<T>::ScalarFieldIndexing(
    const FieldMeta& field_meta,
    const FieldIndexMeta& field_index_meta,
    int64_t segment_max_row_count,
    const SegcoreConfig& segcore_config,
    const VectorBase* field_raw_data)
    : FieldIndexing(field_meta, segcore_config),
      built_(false),
      sync_with_index_(false),
      config_(std::make_unique<FieldIndexMeta>(field_index_meta)) {
    recreate_index(field_meta, field_raw_data);
}

template <typename T>
void
ScalarFieldIndexing<T>::recreate_index(const FieldMeta& field_meta,
                                       const VectorBase* field_raw_data) {
    if constexpr (std::is_same_v<T, std::string>) {
        if (field_meta.get_data_type() == DataType::GEOMETRY) {
            // Create chunk manager for file operations
            auto chunk_manager =
                milvus::storage::LocalChunkManagerSingleton::GetInstance()
                    .GetChunkManager();
            auto fs = milvus::segcore::GetDefaultArrowFileSystem();

            // Create FieldDataMeta for RTree index
            storage::FieldDataMeta field_data_meta;
            field_data_meta.field_id = field_meta.get_id().get();

            // Create a minimal field schema from FieldMeta
            field_data_meta.field_schema.set_fieldid(field_meta.get_id().get());
            field_data_meta.field_schema.set_name(field_meta.get_name().get());
            field_data_meta.field_schema.set_data_type(
                static_cast<proto::schema::DataType>(
                    field_meta.get_data_type()));
            field_data_meta.field_schema.set_nullable(field_meta.is_nullable());

            // Create IndexMeta for RTree index
            storage::IndexMeta index_meta;
            index_meta.segment_id = 0;
            index_meta.field_id = field_meta.get_id().get();
            index_meta.build_id = 0;
            index_meta.index_version = 1;
            index_meta.key = "rtree_index";
            index_meta.field_name = field_meta.get_name().get();
            index_meta.field_type = field_meta.get_data_type();
            index_meta.index_non_encoding = false;

            // Create FileManagerContext with all required components
            storage::FileManagerContext ctx(
                field_data_meta, index_meta, chunk_manager, fs);

            index_ = std::make_unique<index::RTreeIndex<std::string>>(ctx);
            built_ = false;
            sync_with_index_ = false;
            index_cur_ = 0;
            LOG_INFO(
                "Created R-Tree index for geometry fieldID: {} with "
                "FileManagerContext",
                field_meta.get_id().get());
            return;
        }
        index_ = index::CreateStringIndexMarisa();
    } else {
        index_ = index::CreateScalarIndexSort<T>();
    }

    built_ = false;
    sync_with_index_ = false;
    index_cur_ = 0;

    LOG_INFO("Created scalar index for data type: {}",
             field_meta.get_data_type());
}

template <typename T>
void
ScalarFieldIndexing<T>::AppendSegmentIndex(int64_t reserved_offset,
                                           int64_t size,
                                           const VectorBase* vec_base,
                                           const DataArray* stream_data) {
    // Special handling for geometry fields (stored as std::string)
    if constexpr (std::is_same_v<T, std::string>) {
        if (get_data_type() == DataType::GEOMETRY) {
            // Extract geometry data from stream_data
            if (stream_data->has_scalars() &&
                stream_data->scalars().has_geometry_data()) {
                const auto& geometry_array =
                    stream_data->scalars().geometry_data();
                const auto& valid_data = GetFieldDataRowValidData(*stream_data);

                AssertInfo(geometry_array.data_size() == size,
                           "geometry payload size {} must match append size {}",
                           geometry_array.data_size(),
                           size);
                AssertInfo(valid_data.empty() || valid_data.size() == size,
                           "geometry valid_data size {} must be empty or match "
                           "append size {}",
                           valid_data.size(),
                           size);

                // Create accessor for DataArray
                auto accessor = [&geometry_array, &valid_data](
                                    int64_t i) -> std::pair<std::string, bool> {
                    bool is_valid = valid_data.empty() || valid_data[i];
                    if (is_valid) {
                        return {geometry_array.data(i), true};
                    }
                    return {"", false};
                };

                process_geometry_data(
                    reserved_offset, size, vec_base, accessor, "DataArray");
            }
            return;
        }
    }

    // For other scalar fields, not implemented yet
    ThrowInfo(Unsupported,
              "ScalarFieldIndexing::AppendSegmentIndex from DataArray not "
              "implemented for non-geometry scalar fields. Type: {}",
              get_data_type());
}

template <typename T>
void
ScalarFieldIndexing<T>::AppendSegmentIndex(int64_t reserved_offset,
                                           int64_t size,
                                           const VectorBase* vec_base,
                                           const FieldDataPtr& field_data) {
    // Special handling for geometry fields (stored as std::string)
    if constexpr (std::is_same_v<T, std::string>) {
        if (get_data_type() == DataType::GEOMETRY) {
            // Extract geometry data from field_data
            const void* raw_data = field_data->Data();
            if (raw_data) {
                const auto* string_array =
                    static_cast<const std::string*>(raw_data);

                // Create accessor for FieldDataPtr
                auto accessor = [field_data, string_array](
                                    int64_t i) -> std::pair<std::string, bool> {
                    bool is_valid = field_data->is_valid(i);
                    if (is_valid) {
                        return {string_array[i], true};
                    }
                    return {"", false};
                };

                process_geometry_data(
                    reserved_offset, size, vec_base, accessor, "FieldData");
            }
            return;
        }
    }

    // For other scalar fields, not implemented yet
    ThrowInfo(Unsupported,
              "ScalarFieldIndexing::AppendSegmentIndex from FieldDataPtr not "
              "implemented for non-geometry scalar fields. Type: {}",
              get_data_type());
}

template <typename T>
template <typename GeometryDataAccessor>
void
ScalarFieldIndexing<T>::process_geometry_data(int64_t reserved_offset,
                                              int64_t size,
                                              const VectorBase* vec_base,
                                              GeometryDataAccessor&& accessor,
                                              const std::string& log_source) {
    // Special handling for geometry fields (stored as std::string)
    if constexpr (std::is_same_v<T, std::string>) {
        if (get_data_type() == DataType::GEOMETRY) {
            // Cast to R-Tree index for geometry data
            auto* rtree_index =
                dynamic_cast<index::RTreeIndex<std::string>*>(index_.get());
            if (!rtree_index) {
                ThrowInfo(UnexpectedError,
                          "Failed to cast to R-Tree index for geometry field");
            }

            // Initialize R-Tree index on first data arrival (no threshold waiting)
            if (!built_) {
                try {
                    // Initialize R-Tree for building immediately when first data arrives
                    rtree_index->InitForBuildIndex(true);
                    built_ = true;
                    sync_with_index_ = true;
                    LOG_INFO(
                        "Initialized R-Tree index for immediate incremental "
                        "building from {}",
                        log_source);
                } catch (const SegcoreError&) {
                    // Already typed -- rethrow as-is; re-wrapping would
                    // collapse the code (same ordered handlers as the
                    // AddGeometry loop below).
                    throw;
                } catch (const std::bad_alloc&) {
                    // Wrapper allocation OOM on the first batch is the same
                    // transient resource failure as on the AddGeometry path
                    // -- keep it retriable.
                    ThrowInfo(ErrorCode::MemAllocateFailed,
                              "out of memory initializing R-Tree index from "
                              "{}",
                              log_source);
                } catch (std::exception& error) {
                    ThrowInfo(UnexpectedError,
                              "R-Tree index initialization error: {}",
                              error.what());
                }
            }

            // Always add geometries incrementally (no bulk build phase)
            int64_t added_count = 0;
            for (int64_t i = 0; i < size; ++i) {
                int64_t global_offset = reserved_offset + i;

                // Use the accessor to get geometry data and validity.
                // is_valid MUST reach AddGeometry: it is the only signal that
                // distinguishes a genuinely null row from a valid row with an
                // empty payload (see RTreeIndex::AddGeometry).
                auto [wkb_data, is_valid] = accessor(i);

                try {
                    rtree_index->AddGeometry(wkb_data, global_offset, is_valid);
                    added_count++;
                } catch (const SegcoreError&) {
                    // Already typed (e.g. a retriable MemAllocateFailed from a
                    // transient GEOS allocation failure) -- rethrow as-is;
                    // re-wrapping would collapse the code into a non-retriable
                    // UnexpectedError.
                    throw;
                } catch (const std::bad_alloc&) {
                    // Container/std allocation OOM (e.g. the R-Tree wrapper's
                    // values_.push_back / rtree_.insert) is the same transient
                    // resource failure as a GEOS allocation failure and must
                    // stay retriable -- the generic handler below would
                    // collapse it into a non-retriable UnexpectedError.
                    ThrowInfo(ErrorCode::MemAllocateFailed,
                              "out of memory adding geometry at offset {}",
                              global_offset);
                } catch (std::exception& error) {
                    ThrowInfo(UnexpectedError,
                              "Failed to add geometry at offset {}: {}",
                              global_offset,
                              error.what());
                }
            }

            // Update statistics
            index_cur_.fetch_add(added_count);
            sync_with_index_.store(true);

            LOG_INFO("Added {} geometries to R-Tree index immediately from {}",
                     added_count,
                     log_source);
        }
    }
}

std::unique_ptr<FieldIndexing>
CreateIndex(const FieldMeta& field_meta,
            const FieldIndexMeta& field_index_meta,
            int64_t segment_max_row_count,
            const SegcoreConfig& segcore_config,
            VectorBase* field_raw_data) {
    if (field_meta.is_vector()) {
        if (field_meta.get_data_type() == DataType::VECTOR_FLOAT ||
            field_meta.get_data_type() == DataType::VECTOR_FLOAT16 ||
            field_meta.get_data_type() == DataType::VECTOR_BFLOAT16 ||
            field_meta.get_data_type() == DataType::VECTOR_INT8 ||
            field_meta.get_data_type() == DataType::VECTOR_SPARSE_U32_F32) {
            return std::make_unique<VectorFieldIndexing>(field_meta,
                                                         field_index_meta,
                                                         segment_max_row_count,
                                                         segcore_config,
                                                         field_raw_data);
        } else {
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported vector type in index: {}",
                                  field_meta.get_data_type()));
        }
    }
    switch (field_meta.get_data_type()) {
        case DataType::BOOL:
            return std::make_unique<ScalarFieldIndexing<bool>>(field_meta,
                                                               segcore_config);
        case DataType::INT8:
            return std::make_unique<ScalarFieldIndexing<int8_t>>(
                field_meta, segcore_config);
        case DataType::INT16:
            return std::make_unique<ScalarFieldIndexing<int16_t>>(
                field_meta, segcore_config);
        case DataType::INT32:
            return std::make_unique<ScalarFieldIndexing<int32_t>>(
                field_meta, segcore_config);
        case DataType::INT64:
            return std::make_unique<ScalarFieldIndexing<int64_t>>(
                field_meta, segcore_config);
        case DataType::FLOAT:
            return std::make_unique<ScalarFieldIndexing<float>>(field_meta,
                                                                segcore_config);
        case DataType::DOUBLE:
            return std::make_unique<ScalarFieldIndexing<double>>(
                field_meta, segcore_config);
        case DataType::TIMESTAMPTZ:
            return std::make_unique<ScalarFieldIndexing<int64_t>>(
                field_meta, segcore_config);
        case DataType::VARCHAR:
            return std::make_unique<ScalarFieldIndexing<std::string>>(
                field_meta, segcore_config);
        case DataType::GEOMETRY:
            return std::make_unique<ScalarFieldIndexing<std::string>>(
                field_meta,
                field_index_meta,
                segment_max_row_count,
                segcore_config,
                field_raw_data);
        default:
            ThrowInfo(DataTypeInvalid,
                      fmt::format("unsupported scalar type in index: {}",
                                  field_meta.get_data_type()));
    }
}

// Explicit template instantiation for ScalarFieldIndexing
template class ScalarFieldIndexing<std::string>;

}  // namespace milvus::segcore
