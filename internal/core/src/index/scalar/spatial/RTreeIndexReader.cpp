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

#include "index/scalar/spatial/RTreeIndexReader.h"

#include <algorithm>
#include <limits>
#include <utility>

#include "common/EasyAssert.h"
#include "common/Geometry.h"

namespace milvus::index {
namespace {

class GeosContextGuard {
 public:
    // InitGEOSContext turns the bad_alloc GEOS_init_r raises on OOM into a
    // retriable MemAllocateFailed instead of letting it reach cgo as
    // UnexpectedError(2001).
    GeosContextGuard() : context_(InitGEOSContext("R-Tree query")) {
        if (context_ == nullptr) {
            ThrowInfo(ErrorCode::MemAllocateFailed,
                      "failed to initialize GEOS for R-Tree query");
        }
    }

    GeosContextGuard(const GeosContextGuard&) = delete;
    GeosContextGuard&
    operator=(const GeosContextGuard&) = delete;

    ~GeosContextGuard() {
        GEOS_finish_r(context_);
    }

    GEOSContextHandle_t
    Get() const {
        return context_;
    }

 private:
    GEOSContextHandle_t context_;
};

}  // namespace

RTreeIndexState::RTreeIndexState(
    std::vector<std::shared_ptr<const RTreeQueryEngine>> engines,
    SharedValidityBitmap::Snapshot validity,
    int64_t total_num_rows,
    int64_t memory_usage)
    : engines_(std::move(engines)),
      validity_(std::move(validity)),
      total_num_rows_(total_num_rows),
      memory_usage_(memory_usage) {
}

std::unique_ptr<RTreeIndexState>
RTreeIndexState::Create(std::shared_ptr<const RTreeQueryEngine> engine,
                        std::shared_ptr<const std::vector<size_t>> null_offsets,
                        int64_t total_num_rows) {
    AssertInfo(engine != nullptr, "R-Tree state engine must not be null");
    AssertInfo(null_offsets != nullptr,
               "R-Tree state NULL offsets must not be null");
    AssertInfo(total_num_rows >= 0,
               "R-Tree state row count must not be negative");
    size_t previous = 0;
    bool first = true;
    for (const auto offset : *null_offsets) {
        if ((!first && offset <= previous) ||
            offset >= static_cast<size_t>(total_num_rows)) {
            ThrowInfo(DataFormatBroken,
                      "invalid R-Tree null offset {} for row count {}",
                      offset,
                      total_num_rows);
        }
        previous = offset;
        first = false;
    }
    engine->ValidateCoordinates(total_num_rows, *null_offsets);
    std::vector<std::shared_ptr<const RTreeQueryEngine>> engines;
    engines.push_back(std::move(engine));
    auto validity = SharedValidityBitmap::FromValidatedNullOffsets(
        static_cast<size_t>(total_num_rows), *null_offsets);
    return CreateFromValidatedShards(
        std::move(engines), std::move(validity), total_num_rows);
}

std::unique_ptr<RTreeIndexState>
RTreeIndexState::CreateFromValidatedShards(
    std::vector<std::shared_ptr<const RTreeQueryEngine>> engines,
    SharedValidityBitmap::Snapshot validity,
    int64_t total_num_rows) {
    AssertInfo(total_num_rows >= 0,
               "R-Tree state row count must not be negative");
    int64_t memory_usage = static_cast<int64_t>(sizeof(RTreeIndexState));
    const auto add_bytes = [&](uint64_t bytes) {
        if (bytes > static_cast<uint64_t>(std::numeric_limits<int64_t>::max() -
                                          memory_usage)) {
            memory_usage = std::numeric_limits<int64_t>::max();
        } else {
            memory_usage += static_cast<int64_t>(bytes);
        }
    };
    const auto add_capacity = [&](size_t count, size_t item_bytes) {
        if (count > static_cast<size_t>(
                        (std::numeric_limits<int64_t>::max() - memory_usage) /
                        static_cast<int64_t>(item_bytes))) {
            memory_usage = std::numeric_limits<int64_t>::max();
        } else {
            add_bytes(static_cast<uint64_t>(count * item_bytes));
        }
    };
    AssertInfo(validity.Count() == static_cast<size_t>(total_num_rows),
               "R-Tree validity count disagrees with its reader");
    add_bytes(validity.BufferBytes());
    add_capacity(engines.capacity(),
                 sizeof(std::shared_ptr<const RTreeQueryEngine>));
    for (const auto& engine : engines) {
        AssertInfo(engine != nullptr, "R-Tree state engine must not be null");
        const auto engine_bytes = engine->ByteSize();
        AssertInfo(engine_bytes >= 0,
                   "R-Tree engine memory size must not be negative");
        add_bytes(static_cast<uint64_t>(engine_bytes));
    }
    return std::unique_ptr<RTreeIndexState>(new RTreeIndexState(
        std::move(engines), std::move(validity), total_num_rows, memory_usage));
}

const std::vector<std::shared_ptr<const RTreeQueryEngine>>&
RTreeIndexState::Engines() const {
    return engines_;
}

const SharedValidityBitmap::Snapshot&
RTreeIndexState::Validity() const {
    return validity_;
}

int64_t
RTreeIndexState::Count() const {
    return total_num_rows_;
}

int64_t
RTreeIndexState::MemoryUsage() const {
    return memory_usage_;
}

RTreeIndex::RTreeIndex(std::shared_ptr<const RTreeIndexState> state)
    : storage_(state) {
    AssertInfo(state != nullptr, "R-Tree reader state must not be null");
}

RTreeIndex::RTreeIndex(
    std::shared_ptr<cachinglayer::CacheSlot<RTreeIndexState>> slot,
    int64_t count)
    : storage_(CachedStorage{std::move(slot), count}) {
    AssertInfo(std::get<CachedStorage>(storage_).slot != nullptr,
               "R-Tree requires a cache slot");
    AssertInfo(count >= 0, "R-Tree count must not be negative");
}

IndexMetadata
RTreeIndex::Metadata() const {
    const auto* resident =
        std::get_if<std::shared_ptr<const RTreeIndexState>>(&storage_);
    return {ReaderCaps{.spatial = true, .exact = false},
            Domain::Row,
            DataType::GEOMETRY,
            resident ? (*resident)->Count()
                     : std::get<CachedStorage>(storage_).count};
}

std::shared_ptr<const RTreeIndexState>
RTreeIndex::PinStorage(milvus::OpContext* op_ctx) const {
    if (const auto* resident =
            std::get_if<std::shared_ptr<const RTreeIndexState>>(&storage_)) {
        return *resident;
    }
    const auto& cached = std::get<CachedStorage>(storage_);
    std::shared_ptr<const RTreeIndexState> storage;
    if (const auto* resident = cached.slot->TryBorrowCell(0)) {
        storage = {cached.slot, resident};
    } else {
        auto pin =
            cachinglayer::SemiInlineGet(cached.slot->PinCells(op_ctx, {0}));
        const auto* cell = pin->get_ith_cell(0);
        storage = {std::move(pin), cell};
    }
    AssertInfo(storage != nullptr && storage->Count() == cached.count,
               "R-Tree storage disagrees with index metadata");
    return storage;
}

void
RTreeIndex::CancelWarmup() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        cached->slot->CancelWarmup();
    }
}

bool
RTreeIndex::IsCached() const {
    if (const auto* cached = std::get_if<CachedStorage>(&storage_)) {
        return cached->slot->IsCached(0);
    }
    return true;
}

IIndexReaderBasePtr
RTreeIndex::CreateReader(milvus::OpContext* op_ctx) const {
    return IIndexReaderBasePtr(
        new RTreeIndexReader(shared_from_this(), op_ctx));
}

RTreeIndexReader::RTreeIndexReader(std::shared_ptr<const RTreeIndexState> state)
    : RTreeIndexReader(std::make_shared<RTreeIndex>(std::move(state)),
                       nullptr) {
}

RTreeIndexReader::RTreeIndexReader(std::shared_ptr<const RTreeIndex> index,
                                   milvus::OpContext* op_ctx)
    : index_(std::move(index)), op_ctx_(op_ctx) {
}

const std::shared_ptr<const RTreeIndexState>&
RTreeIndexReader::GetStorage(milvus::OpContext* ctx) const {
    std::call_once(storage_once_, [this, ctx] {
        storage_ = index_->PinStorage(ctx ? ctx : op_ctx_);
    });
    return storage_;
}

RTreeIndexReader::~RTreeIndexReader() = default;

ReaderCaps
RTreeIndexReader::Caps() const {
    // The MBR filter returns a superset; execution refines against exact geometry.
    return index_->Metadata().caps;
}

Domain
RTreeIndexReader::CoordDomain() const {
    return Domain::Row;
}

int64_t
RTreeIndexReader::Count() const {
    return *index_->Metadata().count;
}

DataType
RTreeIndexReader::ValueType() const {
    return DataType::GEOMETRY;
}

cachinglayer::ResourceUsage
RTreeIndexState::CellByteSize() const {
    // Every referenced Boost shard is resident. No mmap/file-backed bytes
    // remain owned by this state. MemoryUsage counts a shared shard once per
    // generation and is not additive across concurrently pinned generations;
    // growing accounting must take the union of shared engine and validity-buffer
    // owners. The embedded validity snapshot is included in sizeof(state).
    return {MemoryUsage(), 0};
}

TargetBitmap
RTreeIndexReader::Candidates(SpatialOp op, const Geometry& query_geom) const {
    static_cast<void>(op);
    const auto& storage = GetStorage();
    if (!query_geom.IsValid() || storage->Engines().empty()) {
        return storage->Validity().ToBitmap();
    }
    GeosContextGuard context;
    TargetBitmap result(static_cast<size_t>(storage->Count()), false);
    for (const auto& engine : storage->Engines()) {
        const auto has_query_box = engine->ForEachCandidate(
            query_geom.GetGeometry(), context.Get(), [&](int64_t offset) {
                AssertInfo(offset >= 0 && offset < storage->Count(),
                           "R-Tree candidate offset {} is outside [0, {})",
                           offset,
                           storage->Count());
                result.set(static_cast<size_t>(offset));
            });
        if (!has_query_box) {
            return storage->Validity().ToBitmap();
        }
    }
    return result;
}

std::shared_ptr<const SharedValidityBitmap::Snapshot>
RTreeIndexReader::Validity() const {
    const auto& storage = GetStorage();
    const auto* validity = &storage->Validity();
    return {storage, validity};
}

TargetBitmap
RTreeIndexReader::IsNull() const {
    auto result = IsNotNull();
    result.flip();
    return result;
}

TargetBitmap
RTreeIndexReader::IsNotNull() const {
    return GetStorage()->Validity().ToBitmap();
}

}  // namespace milvus::index
