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

#include <future>
#include <memory>
#include <string>
#include <thread>
#include <utility>

#include <folly/executors/thread_factory/NamedThreadFactory.h>
#ifdef __linux__
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/thread_factory/PriorityThreadFactory.h>
#endif

namespace milvus::storage {

#ifdef __linux__
// Linux inherits nice from the spawning thread. A LOW submitter growing
// HIGH cannot raise a child from 19 to 10 without extra privileges.
// Keep one startup-priority worker for thread creation only.
inline std::shared_ptr<folly::CPUThreadPoolExecutor>
StorageWorkerCreator() {
    static auto creator = std::make_shared<folly::CPUThreadPoolExecutor>(
        std::pair<size_t, size_t>{1, 1},
        std::make_shared<folly::NamedThreadFactory>("SEGC_SPAWN"));
    return creator;
}

class StorageThreadFactory final : public folly::PriorityThreadFactory {
 public:
    StorageThreadFactory(const std::string& name, int nice)
        : folly::PriorityThreadFactory(
              std::make_shared<folly::NamedThreadFactory>(name), nice),
          creator_(StorageWorkerCreator()) {
    }

    std::thread
    newThread(folly::Func&& func) override {
        std::packaged_task<std::thread()> spawn(
            [this, fn = std::move(func)]() mutable {
                return folly::PriorityThreadFactory::newThread(std::move(fn));
            });
        auto thread = spawn.get_future();
        creator_->add([task = std::move(spawn)]() mutable { task(); });
        return thread.get();
    }

 private:
    std::shared_ptr<folly::CPUThreadPoolExecutor> creator_;
};
#endif

inline std::shared_ptr<folly::ThreadFactory>
MakeStorageThreadFactory(const std::string& name, int nice) {
#ifdef __linux__
    return std::make_shared<StorageThreadFactory>(name, nice);
#else
    return std::make_shared<folly::NamedThreadFactory>(name);
#endif
}

}  // namespace milvus::storage
