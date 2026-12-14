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
#include <array>
#include <cassert>
#include <deque>
#include <limits>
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
    explicit LoadSequenceData(uint64_t sequence,
                              const std::shared_ptr<LoadTaskGroup>& group = {})
        : sequence(sequence), group(group) {
    }
    bool
    hasCallback() override {
        return false;
    }
    const uint64_t sequence;
    const std::weak_ptr<LoadTaskGroup> group;
};

// Ordered by priority, then sequence; zero retains the unspecified FIFO group.
struct LoadGroupKey {
    int8_t priority;
    uint64_t sequence;

    bool
    operator<(const LoadGroupKey& other) const noexcept {
        return priority != other.priority ? priority > other.priority
                                          : sequence < other.sequence;
    }
};

struct LoadGroupRegistry {
    std::mutex mutex;
    std::map<LoadGroupKey, std::weak_ptr<LoadTaskGroup>> groups;
};

// Owns one load's FIFO. Adapters and ready-heap entries keep the group alive;
// the registry is weak and drops its entry when the last owner releases it.
struct LoadTaskGroup {
    using Task = folly::CPUThreadPoolExecutor::CPUTask;
    static constexpr size_t kReady = 1;
    static constexpr size_t kTask = 2;

    LoadTaskGroup(std::shared_ptr<LoadGroupRegistry> registry, LoadGroupKey key)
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
    const LoadGroupKey key;

 private:
    static_assert(std::is_nothrow_move_constructible_v<Task>);
    // Boost requires a trivially assignable/destructible value; it owns nodes,
    // while the group owns the pointed-to tasks. Only the dummy node is eager.
    boost::lockfree::queue<Task*> tasks_{0};

 public:
    // Upper bits count unreserved tasks; bit zero means present in ready_.
    std::atomic<size_t> state{0};
};

// Keep master's weighted scheduler to simplify future backports. In 3.0,
// HIGH, MIDDLE and LOW use separate pools, each submitting only MID_PRI.
// Quota accounting still runs, but weights cannot change the dequeue order
// within a pool. The smallest sequence wins, with FIFO ties.
//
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
            return right->key < left->key;
        }
    };

 public:
    explicit LoadTaskQueue(std::array<size_t, 3> weights = {32, 8, 1})
        : weights_(weights), remaining_(weights[0]) {
    }

    void
    SetWeights(std::array<size_t, 3> weights) {
        std::lock_guard lock(mutex_);
        weights_ = weights;
        next_priority_ = 0;
        remaining_ = weights_[0];
    }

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
    GetGroup(int8_t priority, uint64_t sequence) {
        const LoadGroupKey key{
            priority,
            sequence == 0 ? std::numeric_limits<uint64_t>::max() : sequence};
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
            auto& heap = ready_[PriorityIndex(priority)];
            if (heap.capacity() < capacity) {
                heap.reserve(std::max(capacity, heap.capacity() * 2));
            }
        }
        registry_->groups[key] = candidate;
        return candidate;
    }

    folly::BlockingQueueAddResult
    add(Task&& task) override {
        return addWithPriority(std::move(task), folly::Executor::MID_PRI);
    }

    folly::BlockingQueueAddResult
    addWithPriority(Task&& task, int8_t priority) override {
        // Folly's join poisons must follow ALL pending work, not a weighted
        // LOW turn; otherwise every worker could exit with real work queued.
        if (!task.func_) {
            {
                std::lock_guard lock(mutex_);
                ++stop_tasks_;
            }
            return available_.post();
        }
        uint64_t sequence = 0;
        std::shared_ptr<Group> group;
        if (task.func_ && task.context_) {
            const auto* data = static_cast<const LoadSequenceData*>(
                task.context_->getContextData(kLoadSequenceToken));
            if (data != nullptr) {
                sequence = data->sequence;
                group = data->group.lock();
            }
        }
        if (sequence == 0) {
            // Ordinary tasks have unique, increasing IDs. Assign them under
            // the lock so only the FIFO head needs to compete with the heap.
            {
                std::lock_guard lock(mutex_);
                ordinary_[PriorityIndex(priority)].emplace_back(
                    OpContext{}.sequence_id, std::move(task));
            }
            return available_.post();
        }
        // A binding from a different executor or priority cannot reuse its group.
        if (!group || group->registry != registry_ ||
            group->key.priority != priority) {
            group = GetGroup(priority, sequence);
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
                auto& heap = ready_[PriorityIndex(priority)];
                heap.push_back(group);
                std::push_heap(heap.begin(), heap.end(), Later{});
                group->state.fetch_or(Group::kReady, std::memory_order_release);
            }
        }
        // Every producer completes ready publication before posting a permit.
        return available_.post();
    }

    uint8_t
    getNumPriorities() override {
        return 3;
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
    // Folly forwards signed priorities unchanged to the custom blocking queue.
    static constexpr size_t
    PriorityIndex(int8_t priority) noexcept {
        return priority > folly::Executor::MID_PRI
                   ? 0
                   : (priority == folly::Executor::MID_PRI ? 1 : 2);
    }

    bool
    HasWork(size_t index) const noexcept {
        return !ready_[index].empty() || !ordinary_[index].empty();
    }

    bool
    Empty() const noexcept {
        return !HasWork(0) && !HasWork(1) && !HasWork(2);
    }

    void
    ResetRoundIfIdle() noexcept {
        if (Empty()) {
            next_priority_ = 0;
            remaining_ = weights_[0];
        }
    }

    // Called under mutex_. Empty classes forfeit their quota; idle queues reset
    // the round so a new burst starts with Urgent. No clock reads or allocation.
    size_t
    SelectPriority() noexcept {
        for (size_t tried = 0; tried < weights_.size(); ++tried) {
            if (remaining_ != 0 && HasWork(next_priority_)) {
                --remaining_;
                return next_priority_;
            }
            next_priority_ = (next_priority_ + 1) % weights_.size();
            remaining_ = weights_[next_priority_];
        }
        // The starting class may be the only ready class with an exhausted quota.
        assert(HasWork(next_priority_));
        --remaining_;
        return next_priority_;
    }

    // Atomically clear readiness when reserving the last task. A racing producer
    // must then republish the group under mutex_ before waking another consumer.
    Task
    Pop() {
        std::shared_ptr<Group> group;
        {
            std::lock_guard lock(mutex_);
            if (Empty()) {
                assert(stop_tasks_ != 0);
                --stop_tasks_;
                return Task();
            }
            const auto index = SelectPriority();
            auto& heap = ready_[index];
            auto& fifo = ordinary_[index];
            if (!fifo.empty() &&
                (heap.empty() ||
                 fifo.front().first < heap.front()->key.sequence)) {
                auto task = std::move(fifo.front().second);
                fifo.pop_front();
                ResetRoundIfIdle();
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
                ResetRoundIfIdle();
            }
        }
        // Release task storage and retired groups outside the scheduler lock.
        return group->Dequeue();
    }

    const std::shared_ptr<LoadGroupRegistry> registry_ =
        std::make_shared<LoadGroupRegistry>();
    std::mutex mutex_;
    std::array<size_t, 3> weights_;
    std::array<std::vector<std::shared_ptr<Group>>, 3> ready_;
    std::array<std::deque<std::pair<uint64_t, Task>>, 3> ordinary_;
    size_t stop_tasks_{0};
    size_t next_priority_{0};
    size_t remaining_{weights_[0]};
    folly::ThrottledLifoSem available_;
};

class PriorityThreadPoolExecutor final : public folly::CPUThreadPoolExecutor {
 public:
    PriorityThreadPoolExecutor(std::pair<size_t, size_t> threads,
                               std::shared_ptr<folly::ThreadFactory> factory)
        : folly::CPUThreadPoolExecutor(
              threads, std::make_unique<LoadTaskQueue>(), std::move(factory)) {
    }

    std::shared_ptr<LoadTaskGroup>
    GetGroup(int8_t priority, uint64_t sequence) {
        return static_cast<LoadTaskQueue*>(getTaskQueue())
            ->GetGroup(priority, sequence);
    }
};

}  // namespace

std::unique_ptr<folly::CPUThreadPoolExecutor>
MakeLoadPriorityExecutor(std::pair<size_t, size_t> threads,
                         std::shared_ptr<folly::ThreadFactory> thread_factory) {
    return std::make_unique<PriorityThreadPoolExecutor>(
        threads, std::move(thread_factory));
}

ScopedLoadSequence::ScopedLoadSequence(const OpContext* context,
                                       const ThreadPool* destination) {
    const auto* existing = static_cast<const LoadSequenceData*>(
        folly::RequestContext::get()->getContextData(kLoadSequenceToken));
    const bool inherit =
        existing && (!context || existing->sequence == context->sequence_id);
    auto* pool = destination ? dynamic_cast<PriorityThreadPoolExecutor*>(
                                   destination->executor_.get())
                             : nullptr;
    if (inherit && !pool) {
        return;
    }
    const auto sequence = inherit   ? existing->sequence
                          : context ? context->sequence_id
                                    : OpContext{}.sequence_id;
    auto group =
        pool ? pool->GetGroup(folly::Executor::MID_PRI, sequence) : nullptr;
    guard_.emplace(kLoadSequenceToken,
                   std::make_unique<LoadSequenceData>(sequence, group));
    group_ = std::move(group);
}

}  // namespace milvus::storage
