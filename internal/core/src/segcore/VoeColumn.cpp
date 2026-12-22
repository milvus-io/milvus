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

#include "segcore/VoeColumn.h"

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstring>
#include <limits>
#include <chrono>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <folly/futures/Future.h>
#include <folly/synchronization/DistributedMutex.h>
#include <mutex>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "cachinglayer/LoadOverheadController.h"
#include "cachinglayer/Manager.h"
#include "common/StructElementOffsets.h"
#include "common/ValidityView.h"
#include "index/LoadResource.h"
#include "mmap/ChunkedColumnGroup.h"
#include "segcore/SegmentLoadInfo.h"
#include "segcore/Utils.h"
#include "segcore/default_fs.h"
#include "segcore/json_stats/utils.h"
#include "storage/EntryStreamUtils.h"
#include "storage/IndexEntryFormat.h"
#include "storage/LoadConfig.h"
#include "storage/VoeFormat.h"
#include "storage/VoeStream.h"
#include "storage/loon_ffi/util.h"

namespace milvus::segcore {

using cachinglayer::cid_t;

struct VoeCell {
    std::string bytes;

    cachinglayer::ResourceUsage
    CellByteSize() const {
        return {static_cast<int64_t>(bytes.capacity()), 0};
    }
};

class VoeTranslator final : public cachinglayer::Translator<VoeCell> {
 public:
    VoeTranslator(std::string key,
                  std::shared_ptr<const storage::VoeStream> stream)
        : key_(std::move(key)), stream_(std::move(stream)) {
        // ReadEntry holds the load lease for the lifetime of its scratch.
        const auto reads =
            Estimate(std::views::iota(size_t{0}, num_cells())).second;
        auto group =
            cachinglayer::LoadMemoryOverheadController::GetInstance()
                .GetOrCreate(storage::InitialLoadOverheadExecutorSlots());
        meta_.loading_overhead_config = cachinglayer::LoadingOverheadConfig{
            cachinglayer::LoadingOverheadGroupBinding{
                std::move(group),
                std::min<uint64_t>(reads.largest_task, INT64_MAX)},
            std::nullopt};
    }

    size_t
    num_cells() const override {
        return stream_->Cells().size();
    }

    cid_t
    cell_id_of(cachinglayer::uid_t uid) const override {
        return uid;
    }

    int64_t
    cells_storage_bytes(const std::vector<cid_t>& ids) const override {
        return std::min<uint64_t>(Estimate(ids).second.storage_bytes,
                                  INT64_MAX);
    }

    cachinglayer::LoadingResourceUsage
    estimated_loading_usage(const std::vector<cid_t>& ids) const override {
        const auto [resident, reads] = Estimate(ids);
        // Each concurrent pin reserves its own scratch. Within a pin,
        // LoadCells reads one slice at a time.
        const int64_t scratch =
            std::min<uint64_t>(reads.largest_task, INT64_MAX - resident);
        return {{resident, 0}, {}, {scratch, 0}};
    }

    const std::string&
    key() const override {
        return key_;
    }

    cachinglayer::Meta*
    meta() override {
        return &meta_;
    }

    using Cells = std::vector<std::pair<cid_t, std::unique_ptr<VoeCell>>>;

    Cells
    get_cells(OpContext* ctx, const std::vector<cid_t>& ids) override {
        return folly::coro::blockingWait(LoadCells(ctx, ids));
    }

    folly::coro::Task<Cells>
    get_cells_async(OpContext* ctx, const std::vector<cid_t>& ids) override {
        return LoadCells(ctx, ids);
    }

 private:
    std::pair<int64_t, index::PackedReadEstimate>
    Estimate(const auto& ids) const {
        int64_t resident = 0;
        index::PackedReadEstimate reads;
        for (auto id : ids) {
            const auto& cell = stream_->Cells()[id];
            const auto& entry = cell.Entry();
            resident += entry.plaintext_size;
            reads.AddEntry(
                entry, cell.file->IsAsync(), /*may_write_files=*/false);
        }
        return {resident, reads};
    }

    folly::coro::Task<Cells>
    LoadCells(OpContext* ctx, const std::vector<cid_t>& ids) const {
        Cells result;
        result.reserve(ids.size());
        for (auto id : ids) {
            if (ctx) {
                storage::ThrowIfCancelled(ctx->cancellation_token, "VOE Cell");
            }
            auto cell = std::make_unique<VoeCell>();
            cell->bytes = co_await stream_->Cells()[id].ReadAsync(ctx);
            result.emplace_back(id, std::move(cell));
        }
        co_return result;
    }

    const std::string key_;
    const std::shared_ptr<const storage::VoeStream> stream_;
    cachinglayer::Meta meta_{cachinglayer::StorageType::MEMORY,
                             cachinglayer::CellIdMappingMode::IDENTICAL,
                             cachinglayer::CellDataType::SCALAR_FIELD,
                             CacheWarmupPolicy_Disable,
                             /*support_eviction=*/true};
};

namespace {

// CacheSlot releases a failed load. Avoid fetching the same bad entry once
// per scan batch, while allowing a later request to retry transient I/O.
struct VoeReadBackoff {
    using Clock = std::chrono::steady_clock;
    std::atomic<Clock::time_point> retry_at{Clock::time_point{}};

    bool
    Blocked() const {
        const auto until = retry_at.load(std::memory_order_relaxed);
        return until != Clock::time_point{} && Clock::now() < until;
    }

    bool
    Record(ErrorCode code) {
        const auto now = Clock::now();
        // Missing immutable files can only be replaced by a new binding.
        const auto until = (code == DataFormatBroken || code == ObjectNotExist)
                               ? Clock::time_point::max()
                               : now + std::chrono::seconds(1);
        auto previous = retry_at.load(std::memory_order_relaxed);
        return previous <= now &&
               retry_at.compare_exchange_strong(
                   previous, until, std::memory_order_relaxed);
    }
};

}  // namespace

struct VoeColumn::Stream {
    Stream(Group& owner, std::string key) : group(owner), name(std::move(key)) {
    }

    // Each binding retains both owning groups for the lifetime of its streams.
    Group& group;
    const std::string name;
    std::atomic<bool> ready{false};
    int64_t size = 0;
    std::shared_ptr<const storage::VoeStream> stream;
    std::shared_ptr<cachinglayer::CacheSlot<VoeCell>> slot;
    std::unique_ptr<VoeReadBackoff[]> failures;
};

struct VoeColumn::Group {
    Group(const SegmentLoadInfo& info,
          const milvus_storage::api::VoeGroup& group)
        : descriptor(group),
          segment(info.GetSegmentID()),
          collection(info.GetCollectionID()),
          rows(info.GetNumOfRows()) {
    }

    ~Group() {
        if (directory_bytes) {
            cachinglayer::Manager::GetInstance().RefundLoadedResource(
                {directory_bytes, 0});
        }
    }

    const milvus_storage::api::VoeGroup descriptor;
    const int64_t segment;
    const int64_t collection;
    const int64_t rows;
    folly::DistributedMutex mutex;
    VoeReadBackoff open_failure;
    mutable std::atomic_flag missing_warned{};
    std::optional<storage::VoeDirectory> directory;
    int64_t directory_bytes = 0;

    // Binding may project several physical children onto the same parent.
    // Do not wait behind file I/O when reusing an immutable group.
    std::mutex streams_mutex;
    std::unordered_map<std::string, std::shared_ptr<Stream>> streams;

    std::shared_ptr<Stream>
    GetStream(const std::string& name) {
        std::lock_guard lock(streams_mutex);
        auto& stream = streams[name];
        if (!stream) {
            stream = std::make_shared<Stream>(*this, name);
        }
        return stream;
    }

    void
    Fallback(OpContext* ctx,
             const SegcoreError& error,
             int64_t version,
             const std::string& stream,
             std::string_view stage,
             const std::string& path,
             const std::string& entry = "-",
             VoeReadBackoff* failure = nullptr) const {
        CheckCancellation(ctx, segment, "VOE fallback");
        // Untagged storage failures may include access denial.
        switch (error.get_error_code()) {
            case ObjectNotExist:
            case FileReadFailed:
            case StorageTransientError:
            case DataFormatBroken:
                break;
            case FollyCancel:
                // A shared Cell reports its loader's cancellation to every
                // waiter. Our token is still live, and the Cell can be retried.
                if (stage != "cell") {
                    throw;
                }
                failure = nullptr;
                break;
            default:
                throw;
        }
        if (failure && !failure->Record(error.get_error_code())) {
            return;
        }
        // Several cold Cells may discover the same missing local file.
        if (error.get_error_code() == ObjectNotExist &&
            missing_warned.test_and_set(std::memory_order_relaxed)) {
            return;
        }
        LOG_WARN(
            "[VOE] falling back to binlog, segment {}, manifest version {}, "
            "group {}, stream {}, stage {}, file {}, entry {}, code {}, reason "
            "{}",
            segment,
            version,
            descriptor.group_id,
            stream,
            stage,
            path,
            entry,
            static_cast<int>(error.get_error_code()),
            error.what());
    }

    auto
    LockDirectory(OpContext* ctx) {
        // A waiter can cancel while another request is opening the directory.
        std::unique_lock lock(mutex, std::defer_lock);
        while (!lock.try_lock_for(std::chrono::milliseconds(10))) {
            CheckCancellation(ctx, segment, "VOE metadata");
        }
        CheckCancellation(ctx, segment, "VOE metadata");
        return lock;
    }

    // Called under mutex. Never publish a partial directory.
    bool
    Open(OpContext* ctx, int64_t version, const std::string& stream) {
        if (directory) {
            return true;
        }
        if (open_failure.Blocked()) {
            return false;
        }
        storage::VoeDirectory opened;
        for (const auto& path : descriptor.files) {
            CheckCancellation(ctx, segment, "VOE open");
            try {
                opened.AddFile(
                    GetDefaultArrowFileSystem(), path, collection, ctx);
            } catch (const SegcoreError& e) {
                Fallback(
                    ctx, e, version, stream, "open", path, "-", &open_failure);
                return false;
            }
        }
        const auto bytes = opened.MemoryUsage();
        cachinglayer::Manager::GetInstance().ChargeLoadedResource({bytes, 0});
        directory_bytes = bytes;
        directory.emplace(std::move(opened));
        return true;
    }
};

void
VoeColumn::Bind(
    OpContext* ctx,
    const SegmentLoadInfo& info,
    const SealedFieldLayout& layout,
    const std::unordered_map<FieldId, std::shared_ptr<ColumnInterface>>& fields,
    Bindings& bindings) {
    const auto& groups = info.GetCachedManifestMetadata().voe;
    if (!groups || !info.HasManifestPath() ||
        info.GetStorageVersion() != STORAGE_V3 ||
        layout.is_external_collection()) {
        bindings.clear();
        return;
    }
    const auto revision = ParseLoonManifestPath(info.GetManifestPath());
    if (!revision) {
        ThrowInfo(DataFormatBroken,
                  "Invalid manifest path for segment {}",
                  info.GetSegmentID());
    }
    std::unordered_map<int64_t, std::shared_ptr<Group>> previous;
    for (const auto& [_, column] : bindings) {
        for (const auto& group : {column->group_, column->child_group_}) {
            if (group) {
                previous.emplace(group->descriptor.group_id, group);
            }
        }
    }
    std::unordered_map<int64_t, std::shared_ptr<Group>> owners;
    for (const auto& descriptor : *groups) {
        if (descriptor.fields.empty()) {
            continue;
        }
        std::shared_ptr<Group> group;
        if (auto it = previous.find(descriptor.group_id);
            it != previous.end()) {
            const auto& old = it->second;
            // Immutable files survive member removal. Rebind only current owners below.
            if (old->segment == info.GetSegmentID() &&
                old->collection == info.GetCollectionID() &&
                old->rows == info.GetNumOfRows() &&
                old->descriptor.files == descriptor.files) {
                group = old;
            }
        }
        if (!group) {
            group = std::make_shared<Group>(info, descriptor);
        }
        for (const auto id : descriptor.fields) {
            owners.emplace(id, group);
        }
    }
    Bindings next;
    for (const auto& [field, data] : fields) {
        if (!data || !layout.has_field(field)) {
            continue;
        }
        const auto& meta = layout[field];
        const auto type = meta.get_data_type();
        const bool array =
            type == DataType::ARRAY || type == DataType::VECTOR_ARRAY;
        if (!array && type != DataType::JSON &&
            (!meta.is_nullable() || IsVectorDataType(type))) {
            continue;
        }
        auto owner = field;
        if (const auto name = GetStructNameForArrayField(meta)) {
            const auto parent = layout.GetStructFieldId(*name);
            if (!parent) {
                continue;
            }
            owner = *parent;
        }
        const auto root = owners.find(owner.get());
        const auto direct = owners.find(field.get());
        if (root == owners.end() && direct == owners.end()) {
            continue;
        }
        const auto parent = root == owners.end() ? nullptr : root->second;
        const auto inner = direct == owners.end() ? parent : direct->second;
        auto& column = next[field];
        column.reset(new VoeColumn(parent ? parent : inner, revision->version));
        if (parent && inner != parent) {
            column->child_group_ = inner;
        }
        auto add = [&](const std::shared_ptr<Group>& group,
                       int64_t key,
                       size_t depth,
                       bool nullable,
                       bool list) {
            column->levels_.push_back(
                {group && nullable ? group->GetStream(storage::VoeStreamKey(
                                         key, depth, false))
                                   : nullptr,
                 group && list
                     ? group->GetStream(storage::VoeStreamKey(key, depth, true))
                     : nullptr});
        };
        // No parent group on a legacy segment. Its outer coordinates still
        // come from the binlog, never from the new child's first stream.
        add(parent, owner.get(), 0, meta.is_nullable(), array);
        if (array) {
            size_t depth = owner == field ? 1 : 0;
            if (type == DataType::ARRAY && meta.is_native_list_array()) {
                auto* node = &meta.get_array_type_schema();
                while (node->has_array_element()) {
                    node = &node->array_element();
                    add(inner,
                        field.get(),
                        depth++,
                        node->nullable(),
                        node->has_array_element());
                }
            } else if (meta.is_element_nullable()) {
                add(inner, field.get(), depth, true, false);
            }
        }
        const auto* proxy = dynamic_cast<const ProxyChunkColumn*>(data.get());
        if (!proxy || !proxy->IsLazy()) {
            const auto& first = column->levels_.front();
            if (first.validity) {
                column->Prepare(ctx, *first.validity, parent->rows);
            }
            if (first.offsets && parent->rows < INT64_MAX) {
                column->Prepare(ctx, *first.offsets, parent->rows + 1);
            }
            if (inner != parent ||
                (type == DataType::JSON && !first.validity)) {
                auto lock = inner->LockDirectory(ctx);
                inner->Open(
                    ctx, revision->version, std::to_string(field.get()));
            }
        }
    }
    bindings = std::move(next);
}

bool
VoeColumn::Prepare(OpContext* ctx, Stream& value, int64_t size) const {
    auto& group = value.group;
    CheckCancellation(ctx, group.segment, "VOE metadata");
    if (value.ready.load(std::memory_order_acquire)) {
        return value.slot && value.size == size;
    }

    auto lock = group.LockDirectory(ctx);
    if (value.ready.load(std::memory_order_relaxed)) {
        return value.slot && value.size == size;
    }
    if (!group.Open(ctx, version_, value.name)) {
        return false;
    }
    try {
        auto stream =
            storage::VoeStream::Open(*group.directory, value.name, size);
        if (stream) {
            value.failures =
                std::make_unique<VoeReadBackoff[]>(stream->Cells().size());
            value.stream =
                std::make_shared<storage::VoeStream>(std::move(*stream));
            auto key = fmt::format("voe/{}/{}/{}/{}",
                                   group.segment,
                                   version_,
                                   group.descriptor.group_id,
                                   value.name);
            value.slot =
                cachinglayer::Manager::GetInstance().CreateCacheSlot<VoeCell>(
                    std::make_unique<VoeTranslator>(std::move(key),
                                                    value.stream),
                    ctx);
        }
    } catch (const SegcoreError& e) {
        const auto& files = group.descriptor.files;
        group.Fallback(ctx,
                       e,
                       version_,
                       value.name,
                       "directory",
                       files.size() == 1 ? files.front() : "-");
        if (e.get_error_code() != DataFormatBroken) {
            return false;
        }
    }
    value.size = size;
    value.ready.store(true, std::memory_order_release);
    return value.slot && value.size == size;
}

template <typename Consume>
bool
VoeColumn::Read(OpContext* ctx,
                Stream& value,
                const Rows& rows,
                int64_t size,
                Consume consume) const {
    const auto& group = value.group;
    const auto* range = std::get_if<ColumnInterface::RowRange>(&rows);
    const auto count = range ? range->count : std::get<OffsetView>(rows).size;
    AssertInfo(
        count >= 0 && (!range || (range->start >= 0 && range->start <= size &&
                                  count <= size - range->start)),
        "Invalid VOE read for {} positions",
        count);
    if (count == 0) {
        return true;
    }
    if (!Prepare(ctx, value, size)) {
        return false;
    }
    const auto& stream = *value.stream;
    const auto cells = stream.Cells();
    const storage::VoeStream::Cell* current = nullptr;
    using Pin = std::shared_ptr<cachinglayer::CellAccessor<VoeCell>>;
    Pin pin;
    std::vector<folly::Try<Pin>> pins;
    size_t first = 0;
    const uint8_t* data = nullptr;
    auto request = [&](size_t id) {
        return value.slot->PinCells(ctx, {static_cast<cid_t>(id)});
    };
    auto seek = [&](int64_t row) {
        if (current && row >= current->begin && row < current->end) {
            return true;
        }
        const auto id = stream.CellIndex(row);
        auto& failure = value.failures[id];
        if (failure.Blocked()) {
            return false;
        }
        current = &cells[id];
        pin.reset();
        if (range && id >= first + pins.size()) {
            pins.clear();
            const auto end = range->start + count;
            if (current->file->IsAsync() && current->end < end) {
                // CacheSlot broadcasts a batch failure to every ID. Pin
                // independently so only the failed Cell enters backoff.
                constexpr size_t kMaxConcurrentReads = 4;
                std::vector<folly::SemiFuture<Pin>> pending;
                pending.reserve(kMaxConcurrentReads);
                pending.push_back(request(id));
                for (size_t i = id + 1;
                     i < cells.size() && cells[i].begin < end &&
                     pending.size() < kMaxConcurrentReads;
                     ++i) {
                    if (value.failures[i].Blocked()) {
                        return false;
                    }
                    pending.push_back(request(i));
                }
                first = id;
                pins = cachinglayer::SemiInlineGet(
                    folly::collectAll(pending.begin(), pending.end()));
            }
        }
        try {
            pin = pins.empty() ? cachinglayer::SemiInlineGet(request(id))
                               : std::move(pins[id - first]).value();
        } catch (const SegcoreError& e) {
            group.Fallback(ctx,
                           e,
                           version_,
                           value.name,
                           "cell",
                           group.descriptor.files[current->file_index],
                           current->Entry().name,
                           &failure);
            return false;
        }
        data = reinterpret_cast<const uint8_t*>(
            pin->get_cell_of(id)->bytes.data());
        return true;
    };
    if (range) {
        for (int64_t i = 0; i < count;) {
            const auto row = range->start + i;
            if (!seek(row)) {
                return false;
            }
            const auto n = std::min(count - i, current->end - row);
            consume(data, row - current->begin, i, n);
            i += n;
        }
    } else {
        const auto& offsets = std::get<OffsetView>(rows);
        // Only a backward Cell transition can cause a repeated pin.
        // Keep the common single-Cell and ordered paths allocation-free.
        bool ordered = true;
        if (cells.size() > 1) {
            size_t id = 0;
            for (int64_t i = 0; i < count; ++i) {
                const auto row = offsets[i];
                if (row < cells[id].begin) {
                    ordered = false;
                    break;
                }
                if (row >= cells[id].end) {
                    id = stream.CellIndex(row);
                }
            }
        }
        if (ordered) {
            for (int64_t i = 0; i < count; ++i) {
                const auto row = offsets[i];
                if (!seek(row)) {
                    return false;
                }
                consume(data, row - current->begin, i, 1);
            }
        } else {
            // MATCH can expand a batch of parents into millions of elements.
            constexpr int64_t window = (1 << 20) / sizeof(int64_t);
            for (int64_t begin = 0; begin < count;) {
                const auto end = begin + std::min(window, count - begin);
                std::unordered_map<size_t, std::vector<int64_t>> positions;
                for (auto i = begin; i < end; ++i) {
                    positions[stream.CellIndex(offsets[i])].push_back(i);
                }
                for (const auto& [_, indices] : positions) {
                    if (!seek(offsets[indices.front()])) {
                        return false;
                    }
                    for (auto i : indices) {
                        consume(data, offsets[i] - current->begin, i, 1);
                    }
                }
                begin = end;
            }
        }
    }
    CheckCancellation(ctx, group.segment, "VOE read");
    return true;
}

std::optional<TargetBitmap>
VoeColumn::ReadValidity(OpContext* ctx,
                        const Rows& rows,
                        std::optional<Domain> domain) const {
    const auto [level, size] = domain.value_or(Domain{0, group_->rows});
    if (level >= levels_.size() || !levels_[level].validity) {
        return std::nullopt;
    }
    const auto* range = std::get_if<ColumnInterface::RowRange>(&rows);
    const auto count = range ? range->count : std::get<OffsetView>(rows).size;
    AssertInfo(
        count >= 0 && (!range || (range->start >= 0 && range->start <= size &&
                                  count <= size - range->start)),
        "Invalid VOE validity range");
    TargetBitmap result(count, true);
    auto consume =
        [&](const uint8_t* data, int64_t from, int64_t to, int64_t n) {
            const auto bits = ValidityView::FromPacked(data);
            if (n == 1) {
                result[to] = bits[from];
            } else {
                bits.Subview(from).ApplyMask(result + to, n);
            }
        };
    if (!Read(ctx, *levels_[level].validity, rows, size, consume)) {
        return std::nullopt;
    }
    return result;
}

std::optional<std::vector<int64_t>>
VoeColumn::ReadArrayLengths(OpContext* ctx,
                            const Rows& rows,
                            std::optional<Domain> domain) const {
    static_assert(std::endian::native == std::endian::little);
    using Range = ColumnInterface::RowRange;
    const auto [level, size] = domain.value_or(Domain{0, group_->rows});
    if (level >= levels_.size() || !levels_[level].offsets ||
        size == INT64_MAX) {
        return std::nullopt;
    }
    const auto* range = std::get_if<Range>(&rows);
    const auto count = range ? range->count : std::get<OffsetView>(rows).size;
    AssertInfo(
        count >= 0 && (!range || (range->start >= 0 && range->start <= size &&
                                  count <= size - range->start)),
        "Invalid VOE Array range");
    if (count == 0) {
        return std::vector<int64_t>{};
    }
    auto& offsets = *levels_[level].offsets;
    if (!Prepare(ctx, offsets, size + 1)) {
        return std::nullopt;
    }
    std::optional<TargetBitmap> validity;
    if (levels_[level].validity) {
        validity = ReadValidity(ctx, rows, domain);
        if (!validity) {
            return std::nullopt;
        }
    }

    // Adjacent rows share one boundary. For Take, let Read bucket the
    // requested pairs by Cell, retaining duplicates and original order.
    Rows positions;
    std::vector<int64_t> indices;
    if (range) {
        positions = Range{range->start, count + 1};
    } else {
        const auto& take = std::get<OffsetView>(rows);
        AssertInfo(count <= INT64_MAX / 2, "Too many VOE Array positions");
        indices.reserve(2 * count);
        for (int64_t i = 0; i < count; ++i) {
            const auto row = take[i];
            AssertInfo(row >= 0 && row < size, "Invalid VOE Array row {}", row);
            indices.push_back(row);
            indices.push_back(row + 1);
        }
        positions = OffsetView::From(indices.data(), 2 * count);
    }
    std::vector<int64_t> result(range ? count + 1 : 2 * count);
    auto copy = [&](const uint8_t* data, int64_t from, int64_t to, int64_t n) {
        std::memcpy(result.data() + to,
                    data + from * sizeof(int64_t),
                    n * sizeof(int64_t));
    };
    if (!Read(ctx, offsets, positions, size + 1, copy)) {
        return std::nullopt;
    }
    for (int64_t i = 0; i < count; ++i) {
        const auto j = range ? i : 2 * i;
        const auto row = range ? range->start + i : indices[j];
        const auto left = result[j], right = result[j + 1];
        const bool valid = !validity || (*validity)[i];
        if (left < 0 || right < left || (row == 0 && left != 0) ||
            (!valid && left != right)) {
            const auto id = offsets.stream->CellIndex(row);
            const auto& cell = offsets.stream->Cells()[id];
            const SegcoreError error(
                DataFormatBroken,
                fmt::format("Invalid VOE Array bounds [{}, {}) at row {}",
                            left,
                            right,
                            row));
            offsets.group.Fallback(
                ctx,
                error,
                version_,
                offsets.name,
                "bounds",
                offsets.group.descriptor.files[cell.file_index],
                cell.Entry().name,
                &offsets.failures[id]);
            return std::nullopt;
        }
        result[i] = valid ? right - left : -1;
    }
    result.resize(count);
    return result;
}

std::optional<std::unique_ptr<VoeColumn>>
VoeColumn::BindJsonArray(OpContext* ctx,
                         int64_t field,
                         const std::string& pointer) const {
    const auto column =
        index::JsonKey(pointer, index::JSONType::ARRAY).ToColumnName();
    const auto name = storage::VoeJsonKey(field, column, true);
    {
        // Only cache materialized keys. Queries may name arbitrarily many
        // missing or SHARED paths.
        auto lock = group_->LockDirectory(ctx);
        if (!group_->Open(ctx, version_, name)) {
            return std::nullopt;
        }
        if (!group_->directory->Contains(name)) {
            return std::unique_ptr<VoeColumn>{};
        }
    }
    auto array = std::unique_ptr<VoeColumn>(new VoeColumn(group_, version_));
    array->levels_.push_back(
        {group_->GetStream(storage::VoeJsonKey(field, column, false)),
         group_->GetStream(name)});
    return array;
}

std::shared_ptr<StructElementOffsetsSealed>
VoeColumn::ReadStructOffsets(OpContext* ctx, int64_t rows) const {
    if (rows != group_->rows || rows < 0 || rows == INT64_MAX ||
        levels_.empty() || !levels_.front().offsets) {
        return nullptr;
    }
    std::vector<int32_t> starts(rows + 1);
    TargetBitmap valid(rows, true);
    // Only the final mapping needs to span the segment.
    constexpr int64_t batch_rows = (1 << 20) / sizeof(int64_t);
    for (int64_t begin = 0; begin < rows;) {
        const auto count = std::min(batch_rows, rows - begin);
        const auto lengths =
            ReadArrayLengths(ctx, ColumnInterface::RowRange{begin, count});
        if (!lengths) {
            return nullptr;
        }
        for (int64_t i = begin; i < begin + count; ++i) {
            if ((i & 4095) == 0) {
                CheckCancellation(ctx, group_->segment, "VOE struct offsets");
            }
            const auto n = (*lengths)[i - begin];
            valid[i] = n >= 0;
            if (n > std::numeric_limits<int32_t>::max() - starts[i]) {
                const SegcoreError error(
                    DataFormatBroken,
                    fmt::format("VOE struct offsets exceed int32 at row {}",
                                i));
                group_->Fallback(ctx,
                                 error,
                                 version_,
                                 levels_.front().offsets->name,
                                 "bounds",
                                 "-");
                return nullptr;
            }
            starts[i + 1] =
                starts[i] + static_cast<int32_t>(std::max<int64_t>(n, 0));
        }
        begin += count;
    }
    return StructElementOffsetsSealed::BuildFromStarts(std::move(starts),
                                                       std::move(valid));
}

}  // namespace milvus::segcore
