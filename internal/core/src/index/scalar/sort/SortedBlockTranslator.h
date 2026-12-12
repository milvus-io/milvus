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
#include "folly/coro/Mutex.h"
#include "index/IndexCacheConfig.h"
#include "index/IndexLoadContext.h"
#include "index/scalar/sort/SortedIndexReader.h"
#include "storage/LoadScheduling.h"
#include "storage/ThreadPools.h"

namespace milvus::index {

// Each row block is one cache cell. A batch retains all requested resident
// cells but streams them sequentially through the shared packed reader.
template <typename T>
class SortedBlockTranslator final
    : public cachinglayer::Translator<SortedIndexStorage<T>> {
    using Storage = SortedIndexStorage<T>;
    using Results =
        std::vector<std::pair<cachinglayer::cid_t, std::unique_ptr<Storage>>>;

 public:
    struct Size {
        int64_t bytes;
        cachinglayer::ResourceUsage resident;
        int64_t read_scratch{0};
        int64_t staging{0};
    };
    using Load = std::function<folly::coro::Task<std::unique_ptr<Storage>>(
        size_t, OpContext*)>;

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
        for (auto id : ids) {
            const auto& size = sizes_.at(id);
            resident += size.resident;
            read_peak = std::max(read_peak, size.read_scratch);
            staging_peak = std::max(staging_peak, size.staging);
            file_peak = std::max(file_peak, size.resident.file_bytes);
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
        // Cache requests for disjoint cells may run concurrently. PackedIndexSource
        // requires exclusive access, including the sync reader's cancellation state.
        for (auto id : ids) {
            auto lock = co_await mutex_.co_scoped_lock();
            auto task = load_(id, &context.ctx);
            std::unique_ptr<Storage> block;
            if (async_) {
                block = co_await folly::coro::co_withExecutor(
                    storage::ResolveLoadExecutor(
                        {}, &context.ctx, ResolveLoadPriority(&context.ctx)),
                    std::move(task));
            } else {
                block = co_await std::move(task);
            }
            result.emplace_back(id, std::move(block));
        }
        co_return result;
    }

 private:
    IndexCacheConfig cache_;
    std::vector<Size> sizes_;
    bool async_;
    Load load_;
    folly::coro::Mutex mutex_;
};

}  // namespace milvus::index
