// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership. The Foundation
// licenses this file to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "segcore/segment_c.h"

#include <folly/CancellationToken.h>
#include <algorithm>
#include <memory>
#include <numeric>
#include <unordered_set>
#include <vector>

#include "common/CGoCatch.h"
#include "common/OpContext.h"
#include "index/contracts/IIndex.h"
#include "milvus-storage/format/vortex/vortex_translater.h"
#include "milvus-storage/lob_column/lob_reference.h"
#include "mmap/VortexColumn.h"
#include "segcore/TextColumnCache.h"
#include "segcore/default_fs.h"
#include "storage/MmapManager.h"
#include "storage/loon_ffi/property_singleton.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/json_stats/JsonKeyStats.h"
#include "segcore/storagev2translator/SystemIndexTranslator.h"

namespace milvus::segcore {

// The read fork is immutable. Retaining the same accessors that regular
// reads use prevents both explicit and pressure eviction. A failed acquire
// owns its partial result until the caller joins cancellation and releases it.
class SegmentCachePin {
 public:
    void
    Acquire(const ChunkedSegmentSealedImpl& segment) {
        auto runtime = segment.CaptureRuntimeResourceState();
        for (const auto& [field, column] : runtime->fields) {
            PinColumn(column);
            auto lob = runtime->text_lob_paths.find(field);
            if (lob != runtime->text_lob_paths.end()) {
                PinTextFiles(*column, lob->second);
            }
        }
        PinSlot(runtime->timestamp_index_slot);
        PinSlot(runtime->pk_index_slot);
        for (const auto& [_, slot] : runtime->json_stats) {
            auto accessor = SemiInlineGet(slot->PinAllCells(&ctx_));
            auto* stats = accessor->get_cell_of(0);
            slots_.push_back(std::move(accessor));
            bson_.push_back(stats->GetBsonIndex(&ctx_));
            for (const auto& [_, column] : stats->shredding_columns_) {
                PinColumn(column);
            }
            if (stats->shared_column_) {
                PinColumn(stats->shared_column_);
            }
        }
        for (const auto& entry : runtime->indexes.SnapshotEntries()) {
            const auto& index = entry->Resolve(&ctx_).index;
            // Optional interim indexes can decline construction. Their raw
            // columns have already been pinned above.
            if (index) {
                auto reader = index->CreateReader(&ctx_);
                AssertInfo(reader != nullptr, "missing index reader");
                reader->Prefetch();
                readers_.push_back(std::move(reader));
            }
        }
    }

    void
    Cancel() {
        cancel_.requestCancellation();
    }

 private:
    template <typename T>
    void
    PinSlot(const std::shared_ptr<CacheSlot<T>>& slot) {
        if (slot && seen_.insert(slot.get()).second) {
            slots_.push_back(SemiInlineGet(slot->PinAllCells(&ctx_)));
        }
    }

    void
    PinColumn(const std::shared_ptr<ColumnInterface>& column) {
        column->Prepare(&ctx_);
        if (auto* vortex = dynamic_cast<VortexColumn*>(column.get())) {
            // Vortex uses sparse file cells shared by all columns in a
            // group. GetAllChunks is intentionally unavailable here.
            for (const auto& file : vortex->column_group_->files()) {
                PinSlot(file.slot);
            }
            return;
        }
        auto* storage = dynamic_cast<ChunkStorage*>(column.get());
        AssertInfo(storage != nullptr, "missing pinnable column storage");
        chunks_.push_back(storage->GetAllChunks(&ctx_));
    }

    void
    PinTextFiles(const ColumnInterface& column, const std::string& path) {
        using namespace milvus_storage::lob_column;
        std::unordered_set<std::string> ids;
        const int64_t rows = column.NumRows();
        std::vector<int64_t> offsets(kTextLobIndexBuildBatchSize);
        for (int64_t start = 0; start < rows; start += offsets.size()) {
            const auto count = std::min<int64_t>(offsets.size(), rows - start);
            std::iota(offsets.begin(), offsets.end(), start);
            auto take = column.Take(
                &ctx_,
                ColumnInterface::TakeOptions{
                    ColumnInterface::OffsetView::From(offsets.data(), count),
                    ColumnInterface::TargetType::StringView,
                    nullptr,
                    TakePinPolicy::Batch});
            AssertInfo(take && take->Size() == count, "incomplete TEXT column");
            const auto values = take->Access<std::string_view>();
            for (int64_t i = 0; i < count; ++i) {
                auto item = values[i];
                if (!item.is_valid || item.value->empty()) {
                    continue;
                }
                auto ref = MakeTextLobEncodedRef(item.value->data(),
                                                 item.value->size());
                if (!IsInlineData(ref.data)) {
                    AssertInfo(ref.size == LOB_REFERENCE_SIZE &&
                                   ref.data[0] == FLAG_LOB_REFERENCE,
                               "invalid TEXT LOB reference");
                    ids.emplace(DecodeLOBReference(ref.data).file_id);
                }
            }
        }
        if (!ids.empty()) {
            slots_.push_back(GetGlobalTextColumnCache().PinFiles(
                ctx_,
                storage::MmapManager::GetInstance()
                    .GetMmapConfig()
                    .GetMmapPath(),
                path,
                GetDefaultArrowFileSystem(),
                storage::LoonFFIPropertiesSingleton::GetInstance()
                    .GetProperties(),
                std::move(ids)));
        }
    }

    folly::CancellationSource cancel_;
    OpContext ctx_{cancel_.getToken()};
    std::unordered_set<const void*> seen_;
    std::vector<std::shared_ptr<void>> slots_;
    std::vector<std::vector<PinWrapper<Chunk*>>> chunks_;
    std::vector<PinWrapper<index::BsonInvertedIndex*>> bson_;
    std::vector<index::IIndexReaderBasePtr> readers_;
};
}  // namespace milvus::segcore

CStatus
NewSegmentCachePin(CSegmentCachePin* pin) {
    try {
        *pin = new milvus::segcore::SegmentCachePin();
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
AcquireSegmentCachePin(CSegmentCachePin pin, CSegmentInterface segment) {
    try {
        auto* sealed = dynamic_cast<milvus::segcore::ChunkedSegmentSealedImpl*>(
            static_cast<milvus::segcore::SegmentInterface*>(segment));
        AssertInfo(sealed != nullptr, "cache pin requires a sealed read state");
        static_cast<milvus::segcore::SegmentCachePin*>(pin)->Acquire(*sealed);
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

void
CancelSegmentCachePin(CSegmentCachePin pin) {
    static_cast<milvus::segcore::SegmentCachePin*>(pin)->Cancel();
}

void
ReleaseSegmentCachePin(CSegmentCachePin pin) {
    delete static_cast<milvus::segcore::SegmentCachePin*>(pin);
}
