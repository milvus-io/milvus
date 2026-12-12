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

#pragma once

#include <assert.h>
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <vector>

#include <tbb/concurrent_vector.h>
#include <index/Index.h>
#include <index/ScalarIndex.h>

#include "InsertRecord.h"
#include "cachinglayer/CacheSlot.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "common/IndexMeta.h"
#include "IndexConfigGenerator.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/protobuf_utils.h"
#include "glog/logging.h"
#include "knowhere/config.h"
#include "knowhere/dataset.h"
#include "log/Log.h"
#include "segcore/AckResponder.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/InsertRecord.h"
#include "index/VectorIndex.h"

namespace milvus::segcore {

// this should be concurrent
// All concurrent
class FieldIndexing {
 public:
    explicit FieldIndexing(const FieldMeta& field_meta,
                           const SegcoreConfig& segcore_config)
        : data_type_(field_meta.get_data_type()),
          dim_(IsVectorDataType(field_meta.get_data_type()) &&
                       !IsSparseFloatVectorDataType(field_meta.get_data_type())
                   ? field_meta.get_dim()
                   : 1),
          segcore_config_(segcore_config) {
    }
    FieldIndexing(const FieldIndexing&) = delete;
    FieldIndexing&
    operator=(const FieldIndexing&) = delete;
    virtual ~FieldIndexing() = default;

    virtual void
    AppendSegmentIndexDense(int64_t reserved_offset,
                            int64_t size,
                            const VectorBase* vec_base,
                            const void* data_source) = 0;

    // new_data_dim is the dimension of the new data being appended(data_source)
    virtual void
    AppendSegmentIndexSparse(int64_t reserved_offset,
                             int64_t size,
                             int64_t new_data_dim,
                             const VectorBase* vec_base,
                             const void* data_source) = 0;

    // For scalar fields (including geometry), append data incrementally
    virtual void
    AppendSegmentIndex(int64_t reserved_offset,
                       int64_t size,
                       const VectorBase* vec_base,
                       const DataArray* stream_data) = 0;

    // For scalar fields (including geometry), append data incrementally (FieldDataPtr version)
    virtual void
    AppendSegmentIndex(int64_t reserved_offset,
                       int64_t size,
                       const VectorBase* vec_base,
                       const FieldDataPtr& field_data) = 0;

    virtual void
    GetDataFromIndex(const int64_t* seg_offsets,
                     int64_t count,
                     int64_t element_size,
                     void* output) = 0;

    virtual int64_t
    get_build_threshold() const = 0;

    virtual bool
    sync_data_with_index() const = 0;

    virtual bool
    has_raw_data() const {
        return true;
    }

    DataType
    get_data_type() const {
        return data_type_;
    }

    int64_t
    get_dim() const {
        return dim_;
    }

    int64_t
    get_size_per_chunk() const {
        return segcore_config_.get_chunk_rows();
    }

    virtual PinWrapper<index::IndexBase*>
    get_chunk_indexing(int64_t chunk_id) const = 0;

    virtual PinWrapper<index::IndexBase*>
    get_segment_indexing() const = 0;

 protected:
    // additional info
    const DataType data_type_;
    const int64_t dim_;
    const SegcoreConfig& segcore_config_;
};

template <typename T>
class ScalarFieldIndexing : public FieldIndexing {
 public:
    using FieldIndexing::FieldIndexing;

    explicit ScalarFieldIndexing(const FieldMeta& field_meta,
                                 const FieldIndexMeta& field_index_meta,
                                 int64_t segment_max_row_count,
                                 const SegcoreConfig& segcore_config,
                                 const VectorBase* field_raw_data);

    void
    AppendSegmentIndexDense(int64_t reserved_offset,
                            int64_t size,
                            const VectorBase* vec_base,
                            const void* data_source) override {
        ThrowInfo(Unsupported,
                  "scalar index doesn't support append vector segment index");
    }

    void
    AppendSegmentIndexSparse(int64_t reserved_offset,
                             int64_t size,
                             int64_t new_data_dim,
                             const VectorBase* vec_base,
                             const void* data_source) override {
        ThrowInfo(Unsupported,
                  "scalar index doesn't support append vector segment index");
    }

    void
    AppendSegmentIndex(int64_t reserved_offset,
                       int64_t size,
                       const VectorBase* vec_base,
                       const DataArray* stream_data) override;

    void
    AppendSegmentIndex(int64_t reserved_offset,
                       int64_t size,
                       const VectorBase* vec_base,
                       const FieldDataPtr& field_data) override;

    void
    GetDataFromIndex(const int64_t* seg_offsets,
                     int64_t count,
                     int64_t element_size,
                     void* output) override {
        ThrowInfo(Unsupported,
                  "scalar index don't support get data from index");
    }

    bool
    has_raw_data() const override {
        return index_->HasRawData();
    }

    int64_t
    get_build_threshold() const override {
        return 0;
    }

    bool
    sync_data_with_index() const override {
        // For geometry fields, check if index is built and synchronized
        if constexpr (std::is_same_v<T, std::string>) {
            if (data_type_ == DataType::GEOMETRY) {
                bool is_built = built_.load();
                bool is_synced = sync_with_index_.load();
                LOG_DEBUG(
                    "ScalarFieldIndexing::sync_data_with_index for geometry "
                    "field: built={}, synced={}",
                    is_built,
                    is_synced);
                return is_built && is_synced;
            }
        }
        // For other scalar fields, not supported yet
        return false;
    }

    // concurrent
    PinWrapper<index::IndexBase*>
    get_chunk_indexing(int64_t chunk_id) const override {
        Assert(!IsVectorDataType(data_type_));
        return data_.at(chunk_id).get();
    }

    PinWrapper<index::IndexBase*>
    get_segment_indexing() const override {
        // For geometry fields, return the single index
        if constexpr (std::is_same_v<T, std::string>) {
            if (data_type_ == DataType::GEOMETRY) {
                return index_.get();
            }
        }
        // For other scalar fields, not supported yet
        return nullptr;
    }

 private:
    void
    recreate_index(const FieldMeta& field_meta,
                   const VectorBase* field_raw_data);

    // Helper function to process geometry data and add to R-Tree index
    template <typename GeometryDataAccessor>
    void
    process_geometry_data(int64_t reserved_offset,
                          int64_t size,
                          const VectorBase* vec_base,
                          GeometryDataAccessor&& accessor,
                          const std::string& log_source);

    // current number of rows in index.
    std::atomic<idx_t> index_cur_ = 0;
    // whether the growing index has been built.
    std::atomic<bool> built_ = false;
    // whether all inserted data has been added to growing index and can be searched.
    std::atomic<bool> sync_with_index_ = false;

    // Configuration for scalar index building
    std::unique_ptr<FieldIndexMeta> config_;

    // Single scalar index for incremental indexing (new approach)
    std::unique_ptr<index::ScalarIndex<T>> index_;

    // Chunk-based indexes for compatibility (old approach)
    tbb::concurrent_vector<index::ScalarIndexPtr<T>> data_;
};

class VectorFieldIndexing : public FieldIndexing {
 public:
    using FieldIndexing::FieldIndexing;

    // Write-side lifecycle of the growing interim index (spec §4.1). Only
    // A field enters kBuilding once its task is prepared and then reaches
    // kSynced or kDisabled. A preparation failure can disable it directly.
    // A field builds at most once. This state
    // is invisible to the read path, which keeps consuming built_ /
    // sync_with_index_ with their pre-change meaning.
    enum class GrowingIndexState : uint8_t {
        kNotBuilt,  // no index yet, raw data lives entirely in ConcurrentVector
        kBuilding,  // background first build / catch-up in progress
        kSynced,    // index covers every row whose AppendingIndex has returned
        kDisabled,  // build failed, permanently degraded to brute-force scan
    };

    // Phase boundaries of the background task, exposed for tests only.
    enum class GrowingBuildPhase {
        kBeforeBuild,
        kAfterBuild,
        kAfterCatchupRound,
        kBeforeFinalize
    };

    // Test-only observation / fault-injection hook, called on the background
    // build thread at phase boundaries. Set it before the first insert and
    // clear it after every segment that could have queued a task is destroyed;
    // it is a process-wide static, so a stale hook leaks across tests.
    static std::function<void(GrowingBuildPhase)> growing_build_test_hook_;

    explicit VectorFieldIndexing(const FieldMeta& field_meta,
                                 const FieldIndexMeta& field_index_meta,
                                 int64_t segment_max_row_count,
                                 const SegcoreConfig& segcore_config,
                                 VectorBase* field_raw_data,
                                 std::shared_mutex* chunk_mutex = nullptr);

    ~VectorFieldIndexing() override;

    // For tests/diagnostics only; the read path must not branch on this.
    GrowingIndexState
    get_growing_index_state() const {
        return state_.load(std::memory_order_acquire);
    }

    int64_t
    get_async_pending_upto_for_test() const {
        return pending_upto_.load(std::memory_order_acquire);
    }

    bool
    is_async_build_enabled() const {
        return async_build_enabled_;
    }

    void
    AppendSegmentIndexSparseProto(int64_t reserved_offset,
                                  int64_t size,
                                  const DataArray* stream_data,
                                  const VectorBase* field_raw_data);

    void
    AppendSegmentIndexDense(int64_t reserved_offset,
                            int64_t size,
                            const VectorBase* field_raw_data,
                            const void* data_source) override;

    void
    AppendSegmentIndexSparse(int64_t reserved_offset,
                             int64_t size,
                             int64_t new_data_dim,
                             const VectorBase* field_raw_data,
                             const void* data_source) override;

    void
    AppendSegmentIndex(int64_t reserved_offset,
                       int64_t size,
                       const VectorBase* vec_base,
                       const DataArray* stream_data) override {
        ThrowInfo(Unsupported,
                  "vector index should use AppendSegmentIndexDense/Sparse");
    }

    void
    AppendSegmentIndex(int64_t reserved_offset,
                       int64_t size,
                       const VectorBase* vec_base,
                       const FieldDataPtr& field_data) override {
        ThrowInfo(Unsupported,
                  "vector index should use AppendSegmentIndexDense/Sparse");
    }

    // for sparse float vector:
    //   * element_size is not used
    //   * output_raw pooints at a milvus::schema::proto::SparseFloatArray.
    void
    GetDataFromIndex(const int64_t* seg_offsets,
                     int64_t count,
                     int64_t element_size,
                     void* output) override;

    int64_t
    get_build_threshold() const override {
        return config_->GetBuildThreshold();
    }

    // concurrent
    PinWrapper<index::IndexBase*>
    get_chunk_indexing(int64_t chunk_id) const override {
        Assert(IsVectorDataType(data_type_));
        return PinWrapper<index::IndexBase*>(data_.at(chunk_id).get());
    }

    PinWrapper<index::IndexBase*>
    get_segment_indexing() const override {
        return PinWrapper<index::IndexBase*>(index_.get());
    }

    bool
    sync_data_with_index() const override;

    bool
    has_raw_data() const override;

    knowhere::Json
    get_build_params(DataType data_type) const;

    SearchInfo
    get_search_params(const SearchInfo& searchInfo) const;

 private:
    VectorBase* const raw_column_;  // InsertRecord outlives the build worker.
    std::shared_mutex* const chunk_mutex_;

    void
    ReclaimRawChunks() {
        if (raw_column_ == nullptr || raw_column_->num_chunk() <= 0) {
            return;
        }
        if (chunk_mutex_ != nullptr) {
            std::unique_lock<std::shared_mutex> guard(*chunk_mutex_);
            if (raw_column_->num_chunk() > 0) {
                raw_column_->clear();
            }
            return;
        }
        raw_column_->clear();
    }

    std::unique_ptr<index::VectorIndex>
    make_empty_index(DataType data_type,
                     const VectorBase* field_raw_data) const;

    void
    recreate_index(DataType data_type, const VectorBase* field_raw_data);

    void
    DisableIndexAfterBuildFailure();

    // Number of threads a single growing index build/add may use, derived from
    // queryNode.segcore.interimIndex.growingBuildThreadRate.
    int64_t
    resolve_build_thread_num() const;

    // Copy dense physical rows [from, to) into contiguous memory; when the
    // range falls entirely within a single chunk, returns the chunk pointer
    // directly and leaves staging unallocated (zero-copy fast path).
    // NOTE: the fast-path pointer aliases live chunk memory, so it is only
    // valid while the chunks are unreclaimed — guaranteed before the index
    // synchronizes, because HasRawData() stays false (and therefore
    // try_remove_chunks is a no-op) until sync_with_index_ flips.
    const void*
    CopyDenseRows(const VectorBase* vec,
                  int64_t from,
                  int64_t to,
                  size_t vec_length,
                  std::unique_ptr<char[]>& staging) const;

    // Sparse counterpart of CopyDenseRows. Single-chunk ranges directly
    // borrow the chunk's SparseRow array; cross-chunk ranges build a
    // contiguous array of non-owning SparseRow views, avoiding one heap
    // allocation + memcpy per row. The views are consumed synchronously by
    // knowhere before staging is destroyed.
    const void*
    CopySparseRows(const VectorBase* vec,
                   int64_t from,
                   int64_t to,
                   std::vector<knowhere::sparse::SparseRow<SparseValueType>>&
                       staging) const;

    // First build: BuildWithDataset over physical rows [0, get_build_threshold()),
    // UpdateValidData for mapping storage, then mark built_ = true and advance
    // index_cur_. Failures are thrown, not caught here — the caller decides the
    // failure/recovery strategy.
    void
    BuildFirstIndexDense(const VectorBase* field_raw_data);
    // Same as BuildFirstIndexDense, for sparse float vectors. new_data_dim is
    // the dimension of the data that triggered this build (see
    // AppendSegmentIndexSparse), used for the GenDataSet call exactly as the
    // pre-refactor code did.
    void
    BuildFirstIndexSparse(const VectorBase* field_raw_data,
                          int64_t new_data_dim);

    // Advance the index-side logical validity mapping to `logical_target`
    // using only the missing range. This is safe before publication and lets
    // async catch-up keep bounded logical slices outside append_mutex_.
    void
    UpdateValidDataTo(const VectorBase* field_raw_data, int64_t logical_target);

    // Append data to an already-built index.
    void
    AddBatchDense(int64_t reserved_offset,
                  int64_t size,
                  const VectorBase* field_raw_data,
                  const void* data_source);
    void
    AddBatchSparse(int64_t reserved_offset,
                   int64_t size,
                   int64_t new_data_dim,
                   const VectorBase* field_raw_data,
                   const void* data_source);

    // ---- async first build (spec §4.4-§4.7) ----------------------------------

    // Publishes kBuilding + the initial watermark and submits the background
    // task. Must be called with append_mutex_ held and only from kNotBuilt.
    // new_data_dim is meaningful for sparse only (see BuildFirstIndexSparse).
    void
    StartBuildLocked(const VectorBase* field_raw_data,
                     int64_t upto,
                     int64_t new_data_dim);

    // Records completed raw range [reserved_offset, reserved_offset + size)
    // and advances pending_upto_ only to the contiguous completed prefix
    // [0, raw_ready_.GetAck()). Caller holds append_mutex_.
    int64_t
    RecordAsyncRawRangeLocked(int64_t reserved_offset,
                              int64_t size,
                              int64_t new_data_dim) {
        if (size > 0) {
            raw_ready_.AddSegment(reserved_offset, reserved_offset + size);
            max_raw_end_ = std::max(max_raw_end_, reserved_offset + size);
        }
        max_sparse_dim_ = std::max(max_sparse_dim_, new_data_dim);
        const int64_t contiguous_end = raw_ready_.GetAck();
        pending_upto_.store(contiguous_end);
        return contiguous_end;
    }

    // Background task body: first build, then catch up, then publish. Any
    // failure lands in kDisabled — never retried.
    void
    BuildAsync(const VectorBase* field_raw_data, int64_t new_data_dim);

    // Phase 2: drain the raw-data watermark into the index, then flip
    // sync_with_index_ atomically with the last Add under append_mutex_.
    void
    CatchUp(const VectorBase* field_raw_data);

    // Adds physical rows [index_cur_, target) to the index in staging-budget
    // sized slices, checking IsCancelled() between slices when `interruptible`.
    // CatchUp bounds each unlocked call to one slice so it can re-check the
    // absolute deadline between calls. The finalize call may cover multiple
    // slices under append_mutex_, but only after the measured ETA fits the
    // finalize budget.
    // knowhere failures propagate to BuildAsync's handler.
    void
    AddRange(const VectorBase* field_raw_data,
             int64_t target,
             bool interruptible);

    // Logical watermark -> physical row count. Identity for non-mapping
    // storage; for mapping storage a binary search over the monotone
    // physical -> logical map.
    int64_t
    PhysicalTarget(const VectorBase* vec, int64_t logical_upto) const;

    int64_t
    CatchupSliceRows() const;

    static constexpr int64_t kCatchupStagingBytes = 8 << 20;
    static constexpr int64_t kCatchupSparseRows = 4096;

    // Destructor/task handshake (spec §4.6). The task CASes kQueued->kRunning
    // on the control block BEFORE touching `this`; the destructor CASes
    // kQueued->kAbandoned. Exactly one wins: abandoned tasks return touching
    // only the shared_ptr-kept control block (no UAF, no destructor wait);
    // running tasks are joined (<= one build).
    struct BuildTaskCtrl {
        enum class Phase : uint8_t { kQueued, kRunning, kAbandoned };
        std::atomic<Phase> phase{Phase::kQueued};
        std::atomic<bool> cancelled{false};
        // Submission can report an error after enqueue, before the caller
        // receives the pool's future. Join through this control block, which
        // is available before submission and signaled by every running task.
        std::promise<void> finished_promise;
        std::shared_future<void> finished;

        BuildTaskCtrl() : finished(finished_promise.get_future()) {
        }

        // RAII: fulfils `finished` on every exit path of the task lambda --
        // normal return, the abandoned early return, and exceptions.
        struct FinishGuard {
            BuildTaskCtrl* ctrl;
            ~FinishGuard() {
                try {
                    ctrl->finished_promise.set_value();
                } catch (...) {
                    // Only reachable if the promise were already satisfied,
                    // which cannot happen (one guard per task); never let a
                    // destructor throw.
                }
            }
        };

        bool
        TryStart() {
            auto e = Phase::kQueued;
            return phase.compare_exchange_strong(e, Phase::kRunning);
        }
        bool
        TryAbandon() {
            auto e = Phase::kQueued;
            return phase.compare_exchange_strong(e, Phase::kAbandoned);
        }
    };

    bool
    IsCancelled() const {
        return build_ctrl_ != nullptr && build_ctrl_->cancelled.load();
    }

    // current number of rows in index.
    std::atomic<idx_t> index_cur_ = 0;
    // whether the growing index has been built.
    std::atomic<bool> built_;
    // whether all insertd data has been added to growing index and can be
    // searched.
    std::atomic<bool> sync_with_index_;
    // whether growing index build has failed and future appends should keep
    // using brute force over raw chunks.
    std::atomic<bool> index_unavailable_;

    // Write-side state machine; see GrowingIndexState.
    // Per-field snapshot of SegcoreConfig's atomic asyncGrowingBuild switch,
    // taken once at construction. Immutable afterwards, so the per-dispatch
    // read is race-free and a hot toggle only affects growing segments
    // created later.
    const bool async_build_enabled_;
    // Per-field snapshots of the async catch-up policy. As with the enable
    // switch, hot updates affect only growing segments created afterwards.
    const int64_t async_finalize_budget_ms_;
    const int64_t async_catchup_deadline_ms_;

    std::atomic<GrowingIndexState> state_{GrowingIndexState::kNotBuilt};
    // Contiguous logical raw-data watermark: the largest prefix [0, ack) whose
    // set_data_raw has completed across all earlier reservations. Written under
    // append_mutex_ by insert, read lock-free by the background task.
    std::atomic<int64_t> pending_upto_{0};
    AckResponder raw_ready_;
    int64_t max_raw_end_{0};
    int64_t max_sparse_dim_{0};
    // Serializes every mutation of index_ plus the state_ read-and-act on the
    // insert side (spec §4.2).
    std::mutex append_mutex_;
    // Assigned exactly once, under append_mutex_, on kNotBuilt -> kBuilding.
    // Cleared back to nullptr only when Submit failed *and* we won the abandon
    // race, i.e. when no task body will ever run and nothing needs joining.
    std::shared_ptr<BuildTaskCtrl> build_ctrl_;
    // Only holds the pool's future so it is not discarded mid-flight; the
    // destructor joins on build_ctrl_->finished instead (see BuildTaskCtrl).
    std::future<void> build_task_;
    std::unique_ptr<VecIndexConfig> config_;
    std::unique_ptr<index::VectorIndex> index_;
    tbb::concurrent_vector<std::unique_ptr<index::VectorIndex>> data_;
};

std::unique_ptr<FieldIndexing>
CreateIndex(const FieldMeta& field_meta,
            const FieldIndexMeta& field_index_meta,
            int64_t segment_max_row_count,
            const SegcoreConfig& segcore_config,
            VectorBase* field_raw_data = nullptr,
            std::shared_mutex* chunk_mutex = nullptr);

class IndexingRecord {
 public:
    explicit IndexingRecord(const Schema& schema,
                            const IndexMetaPtr& indexMetaPtr,
                            const SegcoreConfig& segcore_config,
                            const InsertRecord<false>* insert_record,
                            std::shared_mutex* chunk_mutex = nullptr)
        : index_meta_(indexMetaPtr), segcore_config_(segcore_config) {
        Initialize(schema, insert_record, chunk_mutex);
    }

    void
    Initialize(const Schema& schema,
               const InsertRecord<false>* insert_record,
               std::shared_mutex* chunk_mutex = nullptr) {
        int offset_id = 0;
        auto enable_growing_mmap = storage::MmapManager::GetInstance()
                                       .GetMmapConfig()
                                       .GetEnableGrowingMmap();
        for (auto& [field_id, field_meta] : schema.get_fields()) {
            ++offset_id;
            if (field_meta.is_vector() &&
                segcore_config_.get_enable_interim_segment_index() &&
                !enable_growing_mmap) {
                // TODO: skip binary small index now, reenable after config.yaml is ready
                if (field_meta.get_data_type() == DataType::VECTOR_BINARY) {
                    continue;
                }

                if (index_meta_ == nullptr) {
                    LOG_INFO("miss index meta for growing interim index");
                    continue;
                }
                //Small-Index enabled, create index for vector field only
                if (index_meta_->GetIndexMaxRowCount() > 0 &&
                    index_meta_->HasField(field_id)) {
                    auto vec_field_meta =
                        index_meta_->GetFieldIndexMeta(field_id);
                    //Disable growing index for flat and embedding list
                    if (!vec_field_meta.IsFlatIndex() &&
                        field_meta.get_data_type() != DataType::VECTOR_ARRAY) {
                        auto field_raw_data =
                            insert_record->get_data_base(field_id);
                        field_indexings_.try_emplace(
                            field_id,
                            CreateIndex(field_meta,
                                        vec_field_meta,
                                        index_meta_->GetIndexMaxRowCount(),
                                        segcore_config_,
                                        field_raw_data,
                                        chunk_mutex));
                    }
                }
            } else if (field_meta.get_data_type() == DataType::GEOMETRY) {
                if (index_meta_ == nullptr) {
                    LOG_INFO("miss index meta for growing interim index");
                    continue;
                }

                if (index_meta_->GetIndexMaxRowCount() > 0 &&
                    index_meta_->HasField(field_id)) {
                    auto geo_field_meta =
                        index_meta_->GetFieldIndexMeta(field_id);
                    auto field_raw_data =
                        insert_record->get_data_base(field_id);
                    field_indexings_.try_emplace(
                        field_id,
                        CreateIndex(field_meta,
                                    geo_field_meta,
                                    index_meta_->GetIndexMaxRowCount(),
                                    segcore_config_,
                                    field_raw_data,
                                    chunk_mutex));
                }
            }
        }
        assert(offset_id == schema.size());
    }

    void
    AppendingIndex(int64_t reserved_offset,
                   int64_t size,
                   FieldId fieldId,
                   const DataArray* stream_data,
                   const InsertRecord<false>& record,
                   const FieldMeta& field_meta);

    void
    AppendingIndex(int64_t reserved_offset,
                   int64_t size,
                   FieldId fieldId,
                   const FieldDataPtr data,
                   const InsertRecord<false>& record,
                   const FieldMeta& field_meta);

    // for sparse float vector:
    //   * element_size is not used
    //   * output_raw pooints at a milvus::schema::proto::SparseFloatArray.
    void
    GetDataFromIndex(FieldId fieldId,
                     const int64_t* seg_offsets,
                     int64_t count,
                     int64_t element_size,
                     void* output_raw) const {
        if (is_in(fieldId)) {
            auto& indexing = field_indexings_.at(fieldId);
            auto data_type = indexing->get_data_type();
            if (data_type == DataType::VECTOR_FLOAT ||
                data_type == DataType::VECTOR_FLOAT16 ||
                data_type == DataType::VECTOR_BFLOAT16 ||
                data_type == DataType::VECTOR_SPARSE_U32_F32) {
                indexing->GetDataFromIndex(
                    seg_offsets, count, element_size, output_raw);
            }
        }
    }

    // result shows the index has synchronized with all inserted data or not
    bool
    SyncDataWithIndex(FieldId fieldId) const {
        if (is_in(fieldId)) {
            const FieldIndexing& indexing = get_field_indexing(fieldId);
            return indexing.sync_data_with_index();
        }
        return false;
    }

    bool
    HasRawData(FieldId fieldId) const {
        if (is_in(fieldId) && SyncDataWithIndex(fieldId)) {
            const FieldIndexing& indexing = get_field_indexing(fieldId);
            return indexing.has_raw_data();
        }
        return false;
    }

    // concurrent
    int64_t
    get_finished_ack() const {
        return finished_ack_.GetAck();
    }

    const FieldIndexing&
    get_field_indexing(FieldId field_id) const {
        Assert(field_indexings_.count(field_id));
        return *field_indexings_.at(field_id);
    }

    const VectorFieldIndexing&
    get_vec_field_indexing(FieldId field_id) const {
        auto& field_indexing = get_field_indexing(field_id);
        auto ptr = dynamic_cast<const VectorFieldIndexing*>(&field_indexing);
        AssertInfo(ptr, "invalid indexing");
        return *ptr;
    }

    const FieldIndexMeta&
    get_field_index_meta(FieldId fieldId) const {
        return index_meta_->GetFieldIndexMeta(fieldId);
    }

    bool
    is_in(FieldId field_id) const {
        return field_indexings_.count(field_id);
    }

    template <typename T>
    auto
    get_scalar_field_indexing(FieldId field_id) const
        -> const ScalarFieldIndexing<T>& {
        auto& entry = get_field_indexing(field_id);
        auto ptr = dynamic_cast<const ScalarFieldIndexing<T>*>(&entry);
        AssertInfo(ptr, "invalid indexing");
        return *ptr;
    }

 private:
    IndexMetaPtr index_meta_;
    const SegcoreConfig& segcore_config_;

    // control info
    std::atomic<int64_t> resource_ack_ = 0;
    //    std::atomic<int64_t> finished_ack_ = 0;
    AckResponder finished_ack_;

    // field_offset => indexing
    std::map<FieldId, std::unique_ptr<FieldIndexing>> field_indexings_;
};

}  // namespace milvus::segcore
