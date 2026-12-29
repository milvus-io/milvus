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

#include <folly/CancellationToken.h>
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
    struct State {
        explicit State(size_t n) : permits(n) {
        }
        folly::fibers::Semaphore permits;
        folly::CancellationSource stop;
    };

 public:
    // Folly can reject a submission without invoking its callable. A
    // discarded permit must stop the producer and wake a pending refill.
    class Permit {
     public:
        explicit Permit(std::shared_ptr<State> state)
            : state_(std::move(state)) {
        }
        Permit(Permit&&) noexcept = default;
        ~Permit() {
            if (state_) {
                state_->stop.requestCancellation();
                state_->permits.signal();
            }
        }

        auto
        Start() && {
            return folly::makeGuard([state = std::move(state_),
                                     errors = std::uncaught_exceptions()] {
                if (state) {
                    if (std::uncaught_exceptions() > errors) {
                        state->stop.requestCancellation();
                    }
                    state->permits.signal();
                }
            });
        }

     private:
        std::shared_ptr<State> state_;
    };

    explicit ForegroundReadWindow(LoadSchedulingPriority priority) {
        if (priority == LoadSchedulingPriority::Urgent) {
            if (const auto readers = GetQueryReadWorkerLimit()) {
                state_ = std::make_shared<State>(readers);
            }
        }
    }

    bool
    Enabled() const {
        return state_ != nullptr;
    }
    bool
    Failed() const {
        return state_ && state_->stop.isCancellationRequested();
    }

    folly::CancellationToken
    AdmissionToken(folly::CancellationToken token) const {
        return state_ ? folly::cancellation_token_merge(std::move(token),
                                                        state_->stop.getToken())
                      : std::move(token);
    }

    // The caller drains issued futures without cancellation and propagates
    // their original exceptions, including submission failures.
    folly::coro::Task<bool>
    Acquire() {
        co_await folly::coro::co_withCancellation(folly::CancellationToken{},
                                                  state_->permits.co_wait());
        co_return !Failed();
    }

    [[nodiscard]] Permit
    TakePermit() const {
        return Permit(state_);
    }

 private:
    std::shared_ptr<State> state_;
};
}  // namespace milvus::storage
