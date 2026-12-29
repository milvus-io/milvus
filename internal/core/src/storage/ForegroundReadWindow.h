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

#include <atomic>
#include <exception>
#include <memory>
#include <folly/ScopeGuard.h>
#include <folly/coro/Task.h>
#include <folly/fibers/Semaphore.h>
#include "storage/AsyncLoadExecutor.h"
#include "storage/LoadPriority.h"

namespace milvus::storage {

// One producer per operation. Any finishing worker can release the next
// submission. Futures remain in submission order for draining and errors.
class ForegroundReadWindow {
 public:
    explicit ForegroundReadWindow(LoadSchedulingPriority priority) {
        if (priority == LoadSchedulingPriority::Urgent) {
            const auto readers = GetQueryReadWorkerLimit();
            if (readers) {
                permits_ = std::make_unique<folly::fibers::Semaphore>(readers);
            }
        }
    }

    bool
    Enabled() const {
        return permits_ != nullptr;
    }

    // Stop refilling on a worker error. The caller drains issued futures
    // without cancellation and propagates the original exception.
    folly::coro::Task<bool>
    Acquire() {
        co_await folly::coro::co_withCancellation(folly::CancellationToken{},
                                                  permits_->co_wait());
        co_return !failed_.load();
    }

    bool
    Failed() const {
        return failed_.load();
    }

    // The operation owns the window until every submitted task drains.
    auto
    ReleaseOnExit() {
        return folly::makeGuard([this, errors = std::uncaught_exceptions()] {
            if (permits_) {
                if (std::uncaught_exceptions() > errors) {
                    failed_.store(true);
                }
                permits_->signal();
            }
        });
    }

 private:
    std::unique_ptr<folly::fibers::Semaphore> permits_;
    std::atomic<bool> failed_{false};
};

}  // namespace milvus::storage
