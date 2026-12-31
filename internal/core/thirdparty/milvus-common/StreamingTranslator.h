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

#include <atomic>
#include <functional>
#include <memory>
#include <utility>
#include <vector>

#include <folly/CancellationToken.h>
#include <folly/executors/InlineExecutor.h>
#include <folly/futures/Future.h>

#include "cachinglayer/Translator.h"

namespace milvus::cachinglayer {

// Internal cache handoff. A demand pin retries the same cell with ordinary admission.
struct PrefetchDeferred final : SegcoreError {
    PrefetchDeferred()
        : SegcoreError(ErrorCode::InsufficientResource,
                       "prefetch admission deferred") {
    }
};

// A cancelled waiter drops its own future. The completion callback retains the
// slot until the underlying NodePin is delivered or destroyed.
template <typename Pin>
folly::coro::Task<Pin>
WaitForSharedCell(std::shared_ptr<void> slot,
                  folly::CancellationToken token,
                  folly::SemiFuture<Pin> future) {
    struct Waiter {
        std::atomic<bool> completed{false};
        folly::Promise<Pin> done;
    };
    auto waiter = std::make_shared<Waiter>();
    auto result = waiter->done.getSemiFuture();
    // Attach the future continuation before registering cancellation so an
    // already-settled deferred SemiFuture delivers its real result or error
    // synchronously instead of being masked by a concurrent cancellation token.
    std::move(future)
        .via(&folly::InlineExecutor::instance())
        .thenTry([slot = std::move(slot), waiter](folly::Try<Pin> pin) {
            if (!waiter->completed.exchange(true)) {
                waiter->done.setTry(std::move(pin));
            }
        });
    folly::CancellationCallback cancel(token, [waiter] {
        if (!waiter->completed.exchange(true)) {
            waiter->done.setException(
                SegcoreError(ErrorCode::FollyCancel, "cache pin cancelled"));
        }
    });
    co_return co_await std::move(result);
}

// Optional sibling interface keeps the pinned Translator ABI intact. The task
// must join every callback before returning, including on failure.
template <typename CellT>
class StreamingTranslator {
 public:
    using Publish = std::function<void(cid_t, std::unique_ptr<CellT>)>;
    virtual ~StreamingTranslator() = default;
    virtual folly::coro::Task<void>
    load_cells(OpContext* ctx,
               const std::vector<cid_t>& ids,
               Publish publish,
               bool speculative) = 0;
};

}  // namespace milvus::cachinglayer
