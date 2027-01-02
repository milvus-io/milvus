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

#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/IndexMeta.h"
#include "common/Schema.h"
#include "common/Types_fwd.h"
#include "index/contracts/growing/IGrowingIndex.h"
#include "index/contracts/query/ReaderCaps.h"
#include "index/growing/GrowingBuildOptions.h"
#include "index/growing/GrowingVectorSource.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/indexing/FieldIndexCapability.h"

// Segment teardown waits for in-flight calls; acquired pins may outlive this
// set. Schema reopen stages and backfills new owners before RegisterBatch makes
// them visible. Text, configured R-Tree and supported interim-vector owners use
// this same ownership and publication path.
namespace milvus::segcore {

// Threads one growing interim index build/add may use, resolved from
// queryNode.segcore.interimIndex.growingBuildThreadRate (#53030) against the
// live knowhere build thread pool and clamped to [1, pool size]. Exposed so
// the resolution rule is testable without a per-field build-params accessor.
int64_t
ResolveGrowingBuildThreadNum(const SegcoreConfig& segcore_config);

class InsertRecordGrowing;
class VectorBase;

std::shared_ptr<const index::GrowingVectorSource<
    index::GrowingVectorStorageType<sparse_u32_f32>>>
MakeSparseGrowingVectorSource(const VectorBase* column);

class GrowingIndexSet {
 public:
    struct DeferredColumnRelease;
    struct Appender {
        Appender(FieldId field_id,
                 index::ReaderCaps reader_caps,
                 std::unique_ptr<index::IGrowingIndex> owner,
                 bool source_backed = false);

        index::GrowingIndexSnapshotPin
        PinOwnedVectorData(milvus::OpContext* op_ctx) const;

        index::ReaderCaps caps;
        std::unique_ptr<index::IGrowingIndex> owner;
        // SCANN_DVR refines through the growing column; other connected
        // families can release the column after a covering reader owns raw.
        bool source_backed{false};
        FieldIndexCapability capability;
        std::shared_ptr<DeferredColumnRelease> deferred_release;
    };

    using AppenderMap = std::map<FieldId, Appender>;

    // Test-only observer of successfully accepted owner Append calls. The
    // pointer is null in production and thread-local so background builders
    // and other callers cannot contribute to a test's feed trace.
    using AppendObserver = std::function<void(FieldId, int64_t, size_t)>;
    static thread_local const AppendObserver* append_observer_for_testing;

    void
    Initialize(const Schema& schema,
               const IndexMetaPtr& index_meta,
               const SegcoreConfig& segcore_config,
               int64_t segment_id,
               const InsertRecordGrowing& insert_record,
               const std::function<bool(FieldId)>& include_field);

    // Construct without registering. Reopen backfills and flushes this owner
    // through the segment's stable raw prefix before registering the complete
    // batch; any reader it publishes remains private until registration.
    std::optional<Appender>
    StageAppender(const FieldMeta& field_meta,
                  const IndexMetaPtr& index_meta,
                  const SegcoreConfig& segcore_config,
                  int64_t segment_id,
                  const VectorBase* field_raw_data = nullptr) const;

    // All nodes and rollback bookkeeping are allocated before appenders_ is
    // changed. A failure leaves the shared map unchanged.
    void
    RegisterBatch(AppenderMap staged);

    bool
    Has(FieldId field_id) const;

    // True only when a fixed reader covers the query-visible prefix and can
    // reproduce original values without borrowing the growing column.
    bool
    CanReleaseVectorColumn(FieldId field_id, int64_t visible_row_end) const;

    // Returns a single independent raw-data reader covering all requested IDs.
    index::GrowingIndexSnapshotPin
    PinVectorDataForOffsets(milvus::OpContext* op_ctx,
                            FieldId field_id,
                            std::span<const int64_t> offsets) const;

    // Called under the segment feed mutex. A staged writer can touch raw
    // storage until its input has been accepted by all registered owners.
    void
    SuspendRawColumnRelease();

    void
    ArmRawColumnRelease(FieldId field_id, VectorBase* column, int64_t row_end);

    // The insert path binds the checked IAppendable<Batch> capability from
    // owner using field schema. It must not retain an owning reader pointer.
    template <typename Batch>
    void
    Append(FieldId field_id, int64_t row_begin, const Batch& batch) {
        std::shared_lock lock(mutex_);
        auto it = appenders_.find(field_id);
        if (it == appenders_.end()) {
            return;
        }
        AppendTo(it->second, field_id, row_begin, batch);
    }

    template <typename Batch>
    static void
    AppendTo(Appender& appender,
             FieldId field_id,
             int64_t row_begin,
             const Batch& batch) {
        AssertInfo(appender.owner != nullptr,
                   "growing field {} has no index owner",
                   field_id.get());
        auto* typed =
            dynamic_cast<index::IAppendable<Batch>*>(appender.owner.get());
        AssertInfo(typed != nullptr,
                   "growing field {} does not accept the requested batch",
                   field_id.get());
        typed->Append(row_begin, batch);
        if (append_observer_for_testing != nullptr) {
            (*append_observer_for_testing)(
                field_id, row_begin, batch.row_count);
        }
    }

    // Load/reopen boundary: an already-built owner returns only after all
    // accepted rows are represented by fixed published records. A vector cold
    // Build failure may return with an empty pin only while complete raw data
    // remains the safe fallback. Built Add failures still propagate.
    void
    FlushAll();

    static void
    Flush(Appender& appender, FieldId field_id);

    // One generation, one coverage boundary; no family-specific read getters.
    // Invokes the owner's maintenance hook, which may trigger commit or
    // publication for deferred publishers. Synchronous vector owners only
    // check published failure state before pinning the available record.
    index::GrowingIndexSnapshotPin
    PinSnapshot(milvus::OpContext* op_ctx,
                FieldId field_id,
                int64_t required_row_end = 0) const {
        std::shared_lock lock(mutex_);
        auto it = appenders_.find(field_id);
        if (it == appenders_.end() || !it->second.owner) {
            return {};
        }
        it->second.owner->CommitIfNeeded(required_row_end);
        return it->second.owner->PinSnapshot(op_ctx);
    }

    FieldIndexCapability
    Capability(FieldId field_id) const;

 private:
    struct RawReleaseWindow;
    std::shared_ptr<RawReleaseWindow> release_window_;
    mutable std::shared_mutex mutex_;
    AppenderMap appenders_;
    // Capture at segment construction; schema reopen on an existing segment
    // must not adopt a later hot update when staging a new field owner.
    std::once_flag growing_build_options_once_;
    index::GrowingBuildOptions growing_build_options_;
};

}  // namespace milvus::segcore
