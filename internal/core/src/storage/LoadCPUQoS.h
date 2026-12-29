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

#include <memory>
#include <string_view>
#include <folly/executors/thread_factory/ThreadFactory.h>

namespace milvus::storage {

// Startup only. No filesystem access when disabled.
bool
EnableLoadCPUQoS(std::string_view policy) noexcept;

bool
LoadCPUQoSEnabled() noexcept;

// Foreground workers may be spawned by a background submitter. Explicitly
// place both kinds of worker before Folly starts consuming tasks.
std::shared_ptr<folly::ThreadFactory>
WithLoadCPUQoS(std::shared_ptr<folly::ThreadFactory> factory, bool background);

// Shared synchronous workers keep their concurrency limit. Temporarily run
// urgent work in the parent and restore placement even on cancellation.
class ScopedUrgentLoad {
 public:
    explicit ScopedUrgentLoad(bool urgent) noexcept;
    ~ScopedUrgentLoad();
    ScopedUrgentLoad(const ScopedUrgentLoad&) = delete;
    ScopedUrgentLoad&
    operator=(const ScopedUrgentLoad&) = delete;

 private:
    bool restore_;
};

}  // namespace milvus::storage
