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
#include <functional>
#include <folly/executors/thread_factory/ThreadFactory.h>

namespace milvus::storage {

// Startup only. No filesystem access when disabled.
bool
EnableLoadCPUCgroupPolicy(std::string_view policy) noexcept;

namespace detail {
// Synchronization points for deterministic timeout tests.
enum class SetupStage {
    BeforeChanges,
    ChangingHierarchy,
    StartingProbe,
    InChild,
    RetryRemoval
};
using ProbeGate = std::function<void(SetupStage)>;
bool
EnableWithProbeGate(std::string_view policy, ProbeGate gate) noexcept;

// Retry on each sample if the creator could not return to the parent.
void
EnsureSamplerPlacement() noexcept;

// Pool construction starts long-lived sampler threads that inherit the
// creator's cgroup. Only the first lookup needs this scope.
class ScopedPoolInitialization {
 public:
    ScopedPoolInitialization() noexcept;
    ~ScopedPoolInitialization();
    ScopedPoolInitialization(const ScopedPoolInitialization&) = delete;
    ScopedPoolInitialization&
    operator=(const ScopedPoolInitialization&) = delete;

 private:
    bool restore_ = false;
};
}  // namespace detail

bool
LoadCPUCgroupPolicyEnabled() noexcept;

enum class LoadWorker { Shared, Foreground };

// Explicitly place new workers, including those spawned by a background task.
std::shared_ptr<folly::ThreadFactory>
WithLoadCPUCgroupPolicy(std::shared_ptr<folly::ThreadFactory> factory,
                        LoadWorker role);

// Shared pools wait and dequeue in the parent. Only the body of a
// background task runs in the child, after Folly installs RequestContext.
class ScopedLoadTask {
 public:
    ScopedLoadTask();
    ~ScopedLoadTask();
    ScopedLoadTask(const ScopedLoadTask&) = delete;
    ScopedLoadTask&
    operator=(const ScopedLoadTask&) = delete;

 private:
    bool restore_ = false;
};

}  // namespace milvus::storage
