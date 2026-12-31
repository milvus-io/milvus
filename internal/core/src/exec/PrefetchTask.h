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

#include <functional>
#include <memory>
#include <folly/CancellationToken.h>

#include "common/PrefetchExecutor.h"

namespace milvus::exec {

// The driver thread submits, consumes and closes tasks. Pool workers access only
// shared state. Closing a queued task releases its captures without dequeuing it.
class BestEffortPrefetchTask {
 public:
    using WorkFn = std::function<void(const folly::CancellationToken&)>;
    BestEffortPrefetchTask() = default;
    ~BestEffortPrefetchTask();
    BestEffortPrefetchTask(const BestEffortPrefetchTask&) = delete;
    BestEffortPrefetchTask&
    operator=(const BestEffortPrefetchTask&) = delete;
    void
    Start(const PrefetchExecutor& executor,
          const folly::CancellationToken& token,
          WorkFn work);
    void
    Start(const PrefetchExecutor& executor, WorkFn work);
    bool
    IsReady() const;
    bool
    IsActive() const {
        return state_ != nullptr;
    }
    void
    Wait();
    void
    Cancel();
    void
    CancelAndJoin();

    // Work that owns its resources may finish on the pool after cancellation.
    void
    CancelAndDetach();

 private:
    struct State;
    std::shared_ptr<State> state_;
};

}  // namespace milvus::exec
