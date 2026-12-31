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

#pragma once

#include <utility>

#include "common/OpContext.h"

namespace milvus::index {

template <typename Result>
folly::coro::Task<Result>
RunPackedIndexLoad(PackedIndexSource& source,
                   storage::LoadOptions options,
                   PackedPlanFn make_plan,
                   std::type_identity_t<PackedFinish<Result>> finish,
                   milvus::OpContext* context) {
    Result reader;
    detail::ErasedPackedFinish erased_finish =
        [&]() -> detail::ErasedPackedFinish {
        if (const auto* sync = std::get_if<PackedSyncFinish<Result>>(&finish)) {
            auto fn = *sync;
            return detail::ErasedPackedSyncFinish(
                [&reader, fn](IndexLoadPlan& plan,
                              const storage::LoadOptions& opts) {
                    reader = fn(plan, opts);
                });
        }
        auto fn = std::get<PackedAsyncFinish<Result>>(finish);
        return detail::ErasedPackedAsyncFinish(
            [&reader, fn](IndexLoadPlan& plan,
                          const storage::LoadOptions& opts,
                          bool use_async) -> folly::coro::Task<void> {
                reader = co_await fn(plan, opts, use_async);
            });
    }();
    auto has_result = [](const void* slot) -> bool {
        return *static_cast<const Result*>(slot) != nullptr;
    };
    auto reset_result = [](void* slot) { static_cast<Result*>(slot)->reset(); };
    co_await detail::RunPackedIndexLoadErased(source,
                                              std::move(options),
                                              std::move(make_plan),
                                              std::move(erased_finish),
                                              has_result,
                                              reset_result,
                                              &reader,
                                              context);
    co_return std::move(reader);
}

}  // namespace milvus::index
