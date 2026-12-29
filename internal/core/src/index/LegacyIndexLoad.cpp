// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "index/LegacyIndexLoad.h"

#include "common/OpContext.h"
#include "folly/ScopeGuard.h"
#include "folly/coro/WithCancellation.h"
#include "storage/EntryStreamUtils.h"
#include "storage/LoadScheduling.h"
#include "storage/ThreadPools.h"

namespace milvus::index::detail {

folly::coro::Task<void>
RunLegacyLoadErased(LegacyIndexSource& source,
                    const storage::LoadOptions& fixed_options,
                    ErasedLegacyLoad load,
                    bool (*has_result)(const void*),
                    void* result_slot,
                    milvus::OpContext* context) {
    auto options = fixed_options;
    options.op_ctx = context;
    const auto priority = milvus::ResolveLoadPriority(options.op_ctx);
    auto set_context = [](storage::FileSource& file_source,
                          proto::common::LoadPriority load_priority,
                          folly::CancellationToken token) {
        if (auto* remote =
                dynamic_cast<storage::V1RemoteSource*>(&file_source)) {
            remote->SetLoadContext(load_priority, std::move(token));
        }
    };
    const auto operation_token =
        context ? context->cancellation_token : folly::CancellationToken{};
    const auto token = folly::cancellation_token_merge(
        operation_token, co_await folly::coro::co_current_cancellation_token);
    auto run = [&]() -> folly::coro::Task<void> {
        storage::ThrowIfCancelled(token, "load legacy index");
        set_context(*source.source, priority, token);
        // Detach this call's token on both success and failure so a cancelled
        // attempt cannot poison a later sequential Load on the same source.
        auto reset = folly::makeGuard([&] {
            set_context(*source.source, proto::common::LoadPriority::HIGH, {});
        });
        co_await load(*source.source, options, source.use_async);
        AssertInfo(has_result(result_slot),
                   "Legacy loader returned null result");
        storage::ThrowIfCancelled(token, "publish legacy index");
        co_return;
    };
    // Sync stays on the caller. Families offload their blocking file phases;
    // orchestration and CPU decoding use the general loading executor.
    if (!source.use_async) {
        co_await run();
        co_return;
    }
    co_await folly::coro::co_withCancellation(
        token,
        folly::coro::co_withExecutor(storage::ResolveLoadExecutor({}, context),
                                     run()));
}

}  // namespace milvus::index::detail
