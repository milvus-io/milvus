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
    auto load = [source = std::move(source),
                 options = std::move(options),
                 load_engine](OpContext* ctx) mutable
        -> folly::coro::Task<std::unique_ptr<KnowhereEngine>> {
        folly::Executor::KeepAlive<> executor;
        if (source.use_async) {
            // The waiting pin or warmup caller drives this executor even after
            // RunLegacyLoad switches to ASYNC_LOAD. Don't requeue to its pool.
            executor = folly::getKeepAliveToken(
                co_await folly::coro::co_current_executor);
        }
        auto open = [&](storage::FileSource& files,
                        const storage::LoadOptions& opts,
                        bool async) {
            return load_engine(files, opts, async, executor.get());
        };
        co_return co_await RunLegacyLoad<std::unique_ptr<KnowhereEngine>>(
            source, options, open, ctx);
    };
    return cachinglayer::Manager::GetInstance().CreateCacheSlot<KnowhereEngine>(
        std::make_unique<SingleCellIndexStorageTranslator<KnowhereEngine>>(
            std::move(cache), /*use_async=*/false, std::move(load)),
        context);
}

}  // namespace milvus::index
