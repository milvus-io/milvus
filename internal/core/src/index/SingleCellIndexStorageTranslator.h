// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <functional>
#include "folly/coro/BlockingWait.h"
#include "index/IndexCacheConfig.h"
#include "index/IndexLoadContext.h"
#include "storage/LoadScheduling.h"
#include "storage/ThreadPools.h"

namespace milvus::index {

/** @brief Optional adapter for indexes loaded as one whole storage cell.
 * The callback owns its source/options; indexes with their own loading bypass this.
 * @note The slot serializes reloads. Mutable sources must not be shared across
 * slots; explicitly concurrent readers such as PackedIndexFile may be shared.
 */
template <typename Storage>
class SingleCellIndexStorageTranslator final
    : public cachinglayer::Translator<Storage>,
      public cachinglayer::AsyncLoadingEstimator {
    using Cells =
        std::vector<std::pair<cachinglayer::cid_t, std::unique_ptr<Storage>>>;

 public:
    using LoadFn =
        std::function<folly::coro::Task<std::unique_ptr<Storage>>(OpContext*)>;

    // Estimates may await independently admitted dependencies, never this cell.
    using EstimateFn =
        std::function<folly::coro::Task<cachinglayer::LoadingResourceUsage>(
            OpContext*)>;

    SingleCellIndexStorageTranslator(IndexCacheConfig config,
                                     bool use_async,
                                     LoadFn load,
                                     EstimateFn estimate = {})
        : config_(std::move(config)),
          use_async_(use_async),
          load_(std::move(load)),
          estimate_(std::move(estimate)) {
    }

    size_t
    num_cells() const override {
        return 1;
    }
    cachinglayer::cid_t
    cell_id_of(cachinglayer::uid_t) const override {
        return 0;
    }
    cachinglayer::LoadingResourceUsage
    estimated_loading_usage(
        const std::vector<cachinglayer::cid_t>& cids) const override {
        if (cids.empty()) {
            return {};
        }
        return {config_.loaded_usage,
                config_.loading_overhead,
                config_.shared_loading_overhead};
    }
    // The context lives through suspension and returns I/O counters on failure.
    folly::coro::Task<cachinglayer::LoadingResourceUsage>
    estimated_loading_usage_async(
        OpContext* parent,
        const std::vector<cachinglayer::cid_t>& cids) const override {
        if (cids.empty() || !estimate_) {
            co_return estimated_loading_usage(cids);
        }
        IndexLoadContext context(parent, config_.load_priority);
        auto task = estimate_(&context.ctx);
        if (use_async_) {
            co_return co_await folly::coro::co_withExecutor(
                storage::ResolveLoadExecutor(
                    {},
                    &context.ctx,
                    milvus::ResolveLoadPriority(&context.ctx)),
                std::move(task));
        }
        co_return co_await std::move(task);
    }
    const std::string&
    key() const override {
        return config_.key;
    }
    cachinglayer::Meta*
    meta() override {
        return &config_.meta;
    }
    int64_t
    cells_storage_bytes(
        const std::vector<cachinglayer::cid_t>&) const override {
        return config_.storage_bytes;
    }
    Cells
    get_cells(OpContext* parent,
              const std::vector<cachinglayer::cid_t>& cids) override {
        return folly::coro::blockingWait(LoadCells(parent, cids));
    }

    folly::coro::Task<Cells>
    get_cells_async(OpContext* parent,
                    const std::vector<cachinglayer::cid_t>& cids) override {
        return LoadCells(parent, cids);
    }

 private:
    folly::coro::Task<Cells>
    LoadCells(OpContext* parent, const std::vector<cachinglayer::cid_t>& cids) {
        AssertInfo(cids.size() == 1 && cids.front() == 0,
                   "single-cell index received invalid cell ids");
        IndexLoadContext context(parent, config_.load_priority);
        context.ctx.cancellation_token = folly::cancellation_token_merge(
            context.ctx.cancellation_token,
            co_await folly::coro::co_current_cancellation_token);
        auto task = load_(&context.ctx);
        std::unique_ptr<Storage> storage;
        // Separate awaits avoid GCC coroutine temporary lifetime bugs in ?:.
        if (use_async_) {
            storage = co_await folly::coro::co_withExecutor(
                storage::ResolveLoadExecutor(
                    {},
                    &context.ctx,
                    milvus::ResolveLoadPriority(&context.ctx)),
                std::move(task));
        } else {
            storage = co_await std::move(task);
        }
        AssertInfo(storage != nullptr, "index storage loader returned null");
        std::vector<std::pair<cachinglayer::cid_t, std::unique_ptr<Storage>>>
            result;
        result.emplace_back(0, std::move(storage));
        co_return result;
    }

    IndexCacheConfig config_;
    const bool use_async_;
    LoadFn load_;
    EstimateFn estimate_;
};

}  // namespace milvus::index
