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

#include <algorithm>
#include <functional>
#include <vector>

#include "folly/coro/BlockingWait.h"
#include "folly/coro/Collect.h"
#include "folly/coro/Mutex.h"
#include "index/IndexCacheConfig.h"
#include "index/IndexLoadContext.h"
#include "index/scalar/sort/SortedIndexReader.h"
#include "index/scalar/sort/SortedIndexFormat.h"
#include "storage/EntryStreamUtils.h"
#include "storage/LoadScheduling.h"
#include "storage/ThreadPools.h"

namespace milvus::index {

// Key cells own an ordered value slice with global postings. Forward cells
// own a disjoint slice of the row -> ordinal map and its validity bits.
template <typename T>
struct SortedBlockStorage {
    explicit SortedBlockStorage(typename SortedIndexStorage<T>::OpenArgs args)
        : state(std::move(args.state)) {
        if (!state.valid_bitset) {
            values.emplace(std::move(args.storage));
        }
    }
    cachinglayer::ResourceUsage
    CellByteSize() const {
        int64_t sidecar = 0;
        for (const auto* bitmap : {json_exists.get(), json_null_values.get()}) {
            if (bitmap) {
                sidecar += static_cast<int64_t>(sizeof(TargetBitmap) +
                                                bitmap->size_in_bytes());
            }
        }
        if (values) {
            return {values->MemoryUsage() + sidecar, values->FileUsage()};
        }
        return {static_cast<int64_t>(state.valid_bitset->size_in_bytes() +
                                     state.idx_to_offsets_heap_bytes) +
                    sidecar,
                static_cast<int64_t>(state.idx_to_offsets_file_bytes)};
    }
    sorted_reader_detail::SortedReaderState state;
    std::optional<sorted_reader_detail::SortedStorageView<T>> values;
    std::shared_ptr<const TargetBitmap> json_exists;
    std::shared_ptr<const TargetBitmap> json_null_values;
};

// Keep a cache cell per block. Read bounded runs of adjacent misses through
// the shared packed source, even when warmup requests every cell at once.
template <typename T>
class SortedBlockTranslator final
    : public cachinglayer::Translator<SortedBlockStorage<T>> {
    using Storage = SortedBlockStorage<T>;
    using Results =
        std::vector<std::pair<cachinglayer::cid_t, std::unique_ptr<Storage>>>;

 public:
    struct Size {
        int64_t bytes;
        cachinglayer::ResourceUsage resident;
        int64_t read_scratch{0};
        int64_t staging{0};
        bool encrypted{false};
        int64_t largest_file{0};
    };
    static constexpr size_t kMaxMappedBlocks = 64;
    using Batch = std::vector<std::unique_ptr<Storage>>;
    using Load = std::function<folly::coro::Task<std::unique_ptr<Batch>>(
        size_t, size_t, OpContext*)>;

    SortedBlockTranslator(IndexCacheConfig cache,
                          std::vector<Size> sizes,
                          bool async,
                          Load load)
        : cache_(std::move(cache)),
          sizes_(std::move(sizes)),
          async_(async),
          load_(std::move(load)) {
        cache_.meta.cell_id_mapping_mode =
            cachinglayer::CellIdMappingMode::IDENTICAL;
        // The generic packed estimate covers slice fallback. This translator
        // can also lease one slot for an entire coalesced read, in either mode.
        auto& overhead = cache_.meta.loading_overhead_config;
        if (overhead && overhead->memory &&
            overhead->memory->max_runtime_unit) {
            auto& unit = *overhead->memory->max_runtime_unit;
            unit = std::max(unit, MaxBatchScratch());
        }
    }
    size_t
    num_cells() const override {
        return sizes_.size();
    }
    cachinglayer::cid_t
    cell_id_of(cachinglayer::uid_t id) const override {
        return id;
    }
    const std::string&
    key() const override {
        return cache_.key;
    }
    cachinglayer::Meta*
    meta() override {
        return &cache_.meta;
    }
    int64_t
    cells_storage_bytes(
        const std::vector<cachinglayer::cid_t>& ids) const override {
        int64_t bytes = 0;
        for (auto id : ids) bytes += sizes_.at(id).bytes;
        return bytes;
    }
    cachinglayer::LoadingResourceUsage
    estimated_loading_usage(
        const std::vector<cachinglayer::cid_t>& ids) const override {
        if (ids.empty())
            return {};
        cachinglayer::ResourceUsage resident;
        int64_t read_peak = 0, staging_peak = 0, file_peak = 0;
        for (const auto& wave : Waves(ids)) {
            int64_t scratch = 0;
            int64_t files = 0;
            int64_t staging = 0;
            for (auto [first, end] : wave) {
                for (size_t id = first; id < end; ++id) {
                    const auto& size = sizes_[id];
                    resident += size.resident;
                    scratch += size.read_scratch;
                    files += size.resident.file_bytes;
                    staging += size.staging;
                }
            }
            staging_peak = std::max(staging_peak, staging);
            read_peak = std::max(read_peak, scratch);
            file_peak = std::max(file_peak, files);
        }
        if (!cache_.meta.loading_overhead_config) {
            // Explicit admission overrides do not identify shareable scratch.
            return {resident,
                    cache_.loading_overhead,
                    cache_.shared_loading_overhead};
        }
        return {resident, {staging_peak, file_peak}, {read_peak, 0}};
    }
    Results
    get_cells(OpContext* ctx,
              const std::vector<cachinglayer::cid_t>& ids) override {
        return folly::coro::blockingWait(get_cells_async(ctx, ids));
    }
    folly::coro::Task<Results>
    get_cells_async(OpContext* parent,
                    const std::vector<cachinglayer::cid_t>& ids) override {
        IndexLoadContext context(parent, cache_.load_priority);
        context.ctx.cancellation_token = folly::cancellation_token_merge(
            context.ctx.cancellation_token,
            co_await folly::coro::co_current_cancellation_token);
        Results result;
        result.reserve(ids.size());
        auto append = [&](size_t first,
                          size_t end,
                          std::unique_ptr<Batch> batch) {
            AssertInfo(batch->size() == end - first, "incomplete sorted batch");
            for (size_t id = first; id < end; ++id) {
                result.emplace_back(id, std::move((*batch)[id - first]));
            }
        };
        for (const auto& wave : Waves(ids)) {
            if (!async_) {
                // The sync reader temporarily installs its load context.
                auto lock = co_await mutex_.co_scoped_lock();
                const auto [first, end] = wave.front();
                append(first, end, co_await load_(first, end, &context.ctx));
                continue;
            }
            // Async reads use disjoint destinations and share the caller token.
            // Drain a whole wave before releasing its staging memory or throwing.
            std::vector<folly::coro::Task<std::unique_ptr<Batch>>> tasks;
            tasks.reserve(wave.size());
            for (auto [first, end] : wave) {
                tasks.emplace_back(load_(first, end, &context.ctx));
            }
            auto batches = co_await folly::coro::co_withExecutor(
                storage::ResolveLoadExecutor(
                    {}, &context.ctx, ResolveLoadPriority(&context.ctx)),
                folly::coro::collectAllRange(std::move(tasks)));
            for (size_t i = 0; i < wave.size(); ++i) {
                append(wave[i].first, wave[i].second, std::move(batches[i]));
            }
        }
        co_return result;
    }

 private:
    bool
    FitsBatch(size_t first, size_t last, size_t bytes) const {
        return bytes <= sort_format::kReadBatchBytes &&
               (!sizes_[first].resident.file_bytes ||
                last - first < kMaxMappedBlocks);
    }

    // Any cell can start a batch after pruning or cache hits. Slide over
    // consecutive plain blocks rather than just the full warmup partition.
    // TryReadContiguous leases the buffer plus one file target at a time.
    // The two independent maxima give a conservative bound for any subset.
    int64_t
    MaxBatchScratch() const {
        const int64_t slice = storage::DefaultStreamSliceSize();
        int64_t bytes = 0, max_bytes = 0, max_file = 0;
        size_t first = 0;
        for (size_t i = 0; i < sizes_.size(); ++i) {
            const auto& block = sizes_[i];
            if (block.encrypted || block.bytes > slice) {
                first = i + 1;
                bytes = 0;
                continue;
            }
            bytes += block.bytes;
            // A single oversized block can still fit in a stream slice.
            while (first < i &&
                   (bytes > slice || !FitsBatch(first, i, bytes))) {
                bytes -= sizes_[first++].bytes;
            }
            max_bytes = std::max(max_bytes, bytes);
            max_file = std::max(max_file, block.largest_file);
        }
        return max_bytes + max_file;
    }

    // CacheSlot supplies an unordered set. Bound staging descriptors even
    // when the caller selects very small row blocks. Encrypted entries keep
    // their independently authenticated stream slices.
    using Wave = std::vector<std::pair<size_t, size_t>>;
    std::vector<Wave>
    Waves(std::vector<cachinglayer::cid_t> ids) const {
        std::sort(ids.begin(), ids.end());
        const size_t width = async_ ? sort_format::kMaxConcurrentBatches : 1;
        std::vector<Wave> waves;
        for (size_t i = 0; i < ids.size();) {
            const size_t first = ids[i++];
            const auto& size = sizes_.at(first);
            size_t end = first + 1;
            size_t bytes = size.bytes;
            while (i < ids.size() && static_cast<size_t>(ids[i]) == end &&
                   !size.encrypted && !sizes_.at(end).encrypted &&
                   FitsBatch(first, end, bytes + sizes_[end].bytes)) {
                bytes += sizes_[end].bytes;
                ++end;
                ++i;
            }
            if (waves.empty() || waves.back().size() == width) {
                waves.emplace_back().reserve(width);
            }
            waves.back().emplace_back(first, end);
        }
        return waves;
    }

    IndexCacheConfig cache_;
    std::vector<Size> sizes_;
    bool async_;
    Load load_;
    folly::coro::Mutex mutex_;
};

}  // namespace milvus::index
