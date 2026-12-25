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

#include "storage/LoadScheduling.h"
#include "storage/LoadSequence.h"

#include <algorithm>
#include <atomic>
#include <cassert>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>

#include <boost/lockfree/queue.hpp>

#include "common/OpContext.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/io/async/Request.h"
#include "folly/portability/Asm.h"
#include "folly/synchronization/ThrottledLifoSem.h"
#include "storage/ThreadPool.h"

namespace milvus::storage {
namespace {

const folly::RequestToken kLoadSequenceToken("milvus.sequence_id");

struct LoadTaskGroup;

// Weak group references avoid a cycle through the group's queued RequestContexts.
// Sequence metadata remains usable when forwarded to an unrelated executor.
class LoadSequenceData final : public folly::RequestData {
 public:
    explicit LoadSequenceData(LoadSchedulingKey key,
                              const std::shared_ptr<LoadTaskGroup>& group = {})
        : key(key), group(group) {
    }
    bool
    hasCallback() override {
        return false;
    }
    const LoadSchedulingKey key;
    const std::weak_ptr<LoadTaskGroup> group;
};

struct LoadGroupRegistry {
    std::mutex mutex;
    std::map<LoadSchedulingKey, std::weak_ptr<LoadTaskGroup>> groups;
};

// Owns one load's FIFO. Adapters and ready-heap entries keep the group alive;
// the registry is weak and drops its entry when the last owner releases it.
struct LoadTaskGroup {
    using Task = folly::CPUThreadPoolExecutor::CPUTask;
    static constexpr size_t kReady = 1;
    static constexpr size_t kTask = 2;

    LoadTaskGroup(std::shared_ptr<LoadGroupRegistry> registry,
                  LoadSchedulingKey key)
        : registry(std::move(registry)), key(key) {
    }

    ~LoadTaskGroup() {
        while (TryDequeue()) {
        }
        std::lock_guard lock(registry->mutex);
        const auto it = registry->groups.find(key);
        // An expired entry may already have been replaced by a new binding.
        if (it != registry->groups.end() && it->second.expired()) {
            registry->groups.erase(it);
        }
    }

    // Both allocations precede publication; retain ownership if push throws.
    void
    Enqueue(Task&& task) {
        auto owned = std::make_unique<Task>(std::move(task));
        if (!tasks_.push(owned.get())) {
            throw std::bad_alloc();
        }
        owned.release();
    }

    // Call only after reserving a published task from this group.
    Task
    Dequeue() {
        auto task = TryDequeue();
        while (!task) {
            folly::asm_volatile_pause();
            task = TryDequeue();
        }
        return std::move(*task);
    }

    // Own the popped task so normal consumption and shutdown both release it.
    std::unique_ptr<Task>
    TryDequeue() {
        Task* task = nullptr;
        if (!tasks_.pop(task)) {
            return nullptr;
        }
        return std::unique_ptr<Task>(task);
    }

    const std::shared_ptr<LoadGroupRegistry> registry;
    const LoadSchedulingKey key;

 private:
    static_assert(std::is_nothrow_move_constructible_v<Task>);
    // Boost requires a trivially assignable/destructible value; it owns nodes,
    // while the group owns the pointed-to tasks. Only the dummy node is eager.
    boost::lockfree::queue<Task*> tasks_{0};

 public:
    // Upper bits count unreserved tasks; bit zero means present in ready_.
    std::atomic<size_t> state{0};
};

// Each pool schedules weighted classes, then orders by sequence within a class.
// Only groups are sorted. Producers on an already-ready group bypass mutex_;
// consumers reserve a group under mutex_ and dequeue its FIFO after unlocking.
class LoadTaskQueue final
    : public folly::BlockingQueue<folly::CPUThreadPoolExecutor::CPUTask> {
    using Task = folly::CPUThreadPoolExecutor::CPUTask;
    using Group = LoadTaskGroup;
    struct Later {
        bool
        operator()(const std::shared_ptr<Group>& left,
                   const std::shared_ptr<Group>& right) const noexcept {
            return right->key.sequence < left->key.sequence;
        }
    };

 public:
    ~LoadTaskQueue() override {
        // A queued callable can own its adapter/group. Release callables before
        // dropping ready_ ownership, otherwise discarded work can form a cycle.
        for (const auto& heap : ready_) {
            for (const auto& group : heap) {
                while (auto task = group->TryDequeue()) {
                }
                group->state.store(0, std::memory_order_relaxed);
            }
        }
    }

    // Bind once per adapter, sharing identical keys across independent adapters.
    // Reserve heap capacity before publishing a group so add cannot allocate a
    // ready entry after it has already committed the task to the FIFO.
    std::shared_ptr<Group>
    GetGroup(LoadSchedulingKey key) {
        {
            std::lock_guard lock(registry_->mutex);
            const auto it = registry_->groups.find(key);
            if (it != registry_->groups.end()) {
                if (auto group = it->second.lock()) {
                    return group;
                }
            }
        }
        // Allocate outside both locks; destroy a losing candidate after unlock.
        auto candidate = std::make_shared<Group>(registry_, key);
        std::lock_guard registry_lock(registry_->mutex);
        const auto it = registry_->groups.find(key);
        if (it != registry_->groups.end()) {
            if (auto group = it->second.lock()) {
                return group;
            }
        }
        {
            std::lock_guard lock(mutex_);
            const auto capacity = registry_->groups.size() + 1;
            auto& heap = ready_[static_cast<size_t>(key.priority)];
            if (heap.capacity() < capacity) {
                heap.reserve(std::max(capacity, heap.capacity() * 2));
            }
        }
        registry_->groups[key] = candidate;
        return candidate;
    }

    folly::BlockingQueueAddResult
    add(Task&& task) override {
        // Folly's join poisons must follow all pending work.
        if (!task.func_) {
            {
                std::lock_guard lock(mutex_);
                ++stop_tasks_;
            }
            return available_.post();
        }
        LoadSchedulingKey key;
        std::shared_ptr<Group> group;
        if (task.context_) {
            const auto* data = static_cast<const LoadSequenceData*>(
                task.context_->getContextData(kLoadSequenceToken));
            if (data != nullptr) {
                key = data->key;
                group = data->group.lock();
            }
        }
        if (key.sequence == 0) {
            // Ordinary tasks have unique, increasing IDs. Assign them under
            // the lock so only the FIFO head needs to compete with the heap.
            {
                std::lock_guard lock(mutex_);
                ordinary_.emplace_back(OpContext{}.sequence_id,
                                       std::move(task));
            }
            return available_.post();
        }
        if (!group || group->registry != registry_) {
            group = GetGroup(key);
        }
        group->Enqueue(std::move(task));
        const auto previous =
            group->state.fetch_add(Group::kTask, std::memory_order_acq_rel);
        if (!(previous & Group::kReady)) {
            std::lock_guard lock(mutex_);
            const auto state = group->state.load(std::memory_order_relaxed);
            // Another producer may have published the group, and consumers may
            // already have reserved every task while this producer waited.
            if (state >= Group::kTask && !(state & Group::kReady)) {
                auto& heap = ready_[static_cast<size_t>(key.priority)];
                heap.push_back(group);
                std::push_heap(heap.begin(), heap.end(), Later{});
                group->state.fetch_or(Group::kReady, std::memory_order_release);
            }
        }
        // Every producer completes ready publication before posting a permit.
        return available_.post();
    }

    Task
    take() override {
        available_.wait();
        return Pop();
    }

    folly::Optional<Task>
    try_take_for(std::chrono::milliseconds timeout) override {
        if (!available_.try_wait_for(timeout)) {
            return folly::none;
        }
        return Pop();
    }

    size_t
    size() override {
        return available_.valueGuess();
    }

 private:
    // Atomically clear readiness when reserving the last task. A racing producer
    // must then republish the group under mutex_ before waking another consumer.
    Task
    Pop() {
        std::shared_ptr<Group> group;
        {
            std::lock_guard lock(mutex_);
            constexpr auto high =
                static_cast<size_t>(LoadSchedulingPriority::High);
            auto index = round_.Select([&](size_t i) {
                return !ready_[i].empty() || (i == high && !ordinary_.empty());
            });
            if (index == ready_.size()) {
                assert(stop_tasks_ != 0);
                --stop_tasks_;
                return Task();
            }
            round_.Consume(index);
            auto& heap = ready_[index];
            if (index == high && !ordinary_.empty() &&
                (heap.empty() ||
                 ordinary_.front().first < heap.front()->key.sequence)) {
                auto task = std::move(ordinary_.front().second);
                ordinary_.pop_front();
                ResetIfIdle();
                return task;
            }
            group = heap.front();
            auto state = group->state.load(std::memory_order_relaxed);
            assert(state >= Group::kTask + Group::kReady &&
                   (state & Group::kReady));
            size_t next;
            do {
                next = state == Group::kTask + Group::kReady
                           ? 0
                           : state - Group::kTask;
            } while (
                !group->state.compare_exchange_weak(state,
                                                    next,
                                                    std::memory_order_acq_rel,
                                                    std::memory_order_relaxed));
            if (next == 0) {
                std::pop_heap(heap.begin(), heap.end(), Later{});
                heap.pop_back();
                ResetIfIdle();
            }
        }
        // Release task storage and retired groups outside the scheduler lock.
        return group->Dequeue();
    }

    void
    ResetIfIdle() noexcept {
        if (ordinary_.empty() && ready_[0].empty() && ready_[1].empty() &&
            ready_[2].empty()) {
            round_ = {};
        }
    }

    const std::shared_ptr<LoadGroupRegistry> registry_ =
        std::make_shared<LoadGroupRegistry>();
    std::mutex mutex_;
    LoadPriorityRound round_;
    std::array<std::vector<std::shared_ptr<Group>>, 3> ready_;
    std::deque<std::pair<uint64_t, Task>> ordinary_;
    size_t stop_tasks_{0};
    folly::ThrottledLifoSem available_;
};

class PriorityThreadPoolExecutor final : public folly::CPUThreadPoolExecutor {
 public:
    PriorityThreadPoolExecutor(std::pair<size_t, size_t> threads,
                               std::shared_ptr<folly::ThreadFactory> factory)
        : folly::CPUThreadPoolExecutor(
              threads, std::make_unique<LoadTaskQueue>(), std::move(factory)) {
    }

    void
    ResizeFixed(size_t count) {
        if (count <= numThreads()) {
            setNumThreads(count);
            return;
        }
        // Folly setNumThreads only raises the maximum. A later submitter
        // could then spawn a worker with its own nice value. Grow under
        // Folly's lock and publish the new limit only after startup succeeds.
        std::unique_lock lock(threadListLock_);
        addThreads(count - numThreads());
        activeThreads_.store(count);
        minThreads_.store(count);
        maxThreads_.store(count);
    }

    std::shared_ptr<LoadTaskGroup>
    GetGroup(LoadSchedulingKey key) {
        return static_cast<LoadTaskQueue*>(getTaskQueue())->GetGroup(key);
    }
};

}  // namespace

std::unique_ptr<folly::CPUThreadPoolExecutor>
MakeLoadPriorityExecutor(std::pair<size_t, size_t> threads,
                         std::shared_ptr<folly::ThreadFactory> thread_factory) {
    return std::make_unique<PriorityThreadPoolExecutor>(
        threads, std::move(thread_factory));
}

void
ResizeFixedLoadExecutor(folly::CPUThreadPoolExecutor& executor, size_t count) {
    dynamic_cast<PriorityThreadPoolExecutor&>(executor).ResizeFixed(count);
}

LoadSchedulingKey
CurrentLoadSchedulingKey() {
    const auto* data = static_cast<const LoadSequenceData*>(
        folly::RequestContext::get()->getContextData(kLoadSequenceToken));
    return data ? data->key : LoadSchedulingKey{};
}

ScopedLoadSequence::ScopedLoadSequence(
    const OpContext* context,
    const ThreadPool* destination,
    std::optional<proto::common::LoadPriority> configured) {
    const auto existing = CurrentLoadSchedulingKey();
    const bool inherit =
        existing.sequence &&
        (!context || existing.sequence == context->sequence_id);
    LoadSchedulingKey key = inherit ? existing : LoadSchedulingKey{};
    if (!inherit) {
        key.sequence = context ? context->sequence_id : OpContext{}.sequence_id;
    }
    if (context &&
        context->runtime_load_priority == kUrgentRuntimeLoadPriority) {
        key.priority = LoadSchedulingPriority::Urgent;
    } else if ((context && context->runtime_load_priority) ||
               (configured && key.priority != LoadSchedulingPriority::Urgent)) {
        key.priority =
            ResolveLoadPriority(
                context,
                configured.value_or(proto::common::LoadPriority::HIGH)) ==
                    proto::common::LoadPriority::LOW
                ? LoadSchedulingPriority::Low
                : LoadSchedulingPriority::High;
    }
    auto* pool = destination ? dynamic_cast<PriorityThreadPoolExecutor*>(
                                   destination->executor_.get())
                             : nullptr;
    if (inherit && key == existing && !pool) {
        return;
    }
    auto group = pool && key.sequence != 0 ? pool->GetGroup(key) : nullptr;
    guard_.emplace(kLoadSequenceToken,
                   std::make_unique<LoadSequenceData>(key, group));
    group_ = std::move(group);
}

}  // namespace milvus::storage
