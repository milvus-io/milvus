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

#include <concepts>
#include <cstdint>
#include <memory>
#include <utility>

#include <folly/CancellationToken.h>
#include <folly/Function.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/futures/Future.h>

namespace milvus {

// A driver can retract speculative work independently of foreground queries
// and cache fills that other queries may already share.
class PrefetchExecutor {
 public:
    template <std::derived_from<folly::CPUThreadPoolExecutor> Pool>
    PrefetchExecutor(std::shared_ptr<Pool> pool,
                     folly::CancellationToken stop = {})
        : pool_(std::move(pool)), stop_(std::move(stop)) {
    }

    static PrefetchExecutor
    ForRequest(uint64_t group, folly::CancellationToken stop = {});

    folly::Future<folly::Unit>
    Submit(folly::Function<void()> work) const;

    explicit operator bool() const noexcept {
        return pool_ != nullptr;
    }

    const folly::CancellationToken&
    StopToken() const {
        return stop_;
    }

 private:
    struct Dispatcher;
    std::shared_ptr<Dispatcher> dispatcher_;
    uint64_t group_{0};
    std::shared_ptr<folly::CPUThreadPoolExecutor> pool_;
    folly::CancellationToken stop_;
};

}  // namespace milvus
