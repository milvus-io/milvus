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

#include <memory>
#include <utility>

#include "cachinglayer/Manager.h"
#include "folly/coro/WithCancellation.h"
#include "folly/futures/Future.h"
#include "index/LegacyIndexLoad.h"
#include "index/Meta.h"
#include "index/SingleCellIndexStorageTranslator.h"
#include "index/vector/KnowhereEngine.h"
#include "storage/EntryStreamUtils.h"
#include "storage/ThreadPools.h"
#include "storage/LoadScheduling.h"
#include "storage/AsyncLoadExecutor.h"

namespace milvus::index {

template <typename Operation>
inline folly::coro::Task<void>
RunVectorEngineTask(folly::Executor* executor, Operation operation) {
    if (!executor) {
        operation();
        co_return;
    }
    const auto token = co_await folly::coro::co_current_cancellation_token;
    auto run = [&] {
        storage::ThrowIfCancelled(token, "vector load");
        operation();
    };
    // Once started, Knowhere must finish using the borrowed engine and inputs.
    co_await folly::coro::co_withCancellation(folly::CancellationToken{},
                                              folly::via(executor, run).semi());
}

template <typename Load>
auto
CreateVectorSlot(LegacyIndexSource source,
                 storage::LoadOptions options,
                 IndexCacheConfig cache,
                 OpContext* context,
                 Load load_engine) {
    // Keep Knowhere reads on the source's pinned mode across warmup and reloads.
    options.params[ENABLE_ASYNC_LOAD] = source.use_async;
    bool sync_warmup = cache.meta.cache_warmup_policy ==
                       CacheWarmupPolicy::CacheWarmupPolicy_Sync;
    auto load = [source = std::move(source),
                 options = std::move(options),
                 sync_warmup,
                 load_engine](OpContext* ctx) mutable
        -> folly::coro::Task<std::unique_ptr<KnowhereEngine>> {
        folly::Executor::KeepAlive<> executor;
        if (source.use_async) {
            // CreateCacheSlot drives synchronous warmup on its caller, which may
            // already occupy MIDDLE. Never queue back to that pool in this case.
            if (std::exchange(sync_warmup, false)) {
                executor = folly::getKeepAliveToken(
                    co_await folly::coro::co_current_executor);
            } else if (storage::LoadCPUCgroupPolicyEnabled() && ctx &&
                       ctx->runtime_load_priority ==
                           LoadSchedulingPriority::Urgent) {
                // A priority queue cannot preempt a running background
                // deserialization. Keep query reloads off a saturated MIDDLE.
                executor = storage::ResolveLoadExecutor(
                    storage::GetQuerySyncExecutor(), ctx);
            } else {
                executor = ThreadPools::GetMiddleLoadExecutor(ctx);
            }
        }
        auto open = [&](storage::FileSource& files,
                        const storage::LoadOptions& opts,
                        bool async) {
            return load_engine(files, opts, async, executor.get());
        };
        co_return co_await RunLegacyLoad<std::unique_ptr<KnowhereEngine>>(
            source, options, open, ctx);
    };
    // RunLegacyLoad binds ASYNC_LOAD after we capture the warmup executor.
    return cachinglayer::Manager::GetInstance().CreateCacheSlot<KnowhereEngine>(
        std::make_unique<SingleCellIndexStorageTranslator<KnowhereEngine>>(
            std::move(cache), /*use_async=*/false, std::move(load)),
        context);
}

}  // namespace milvus::index
