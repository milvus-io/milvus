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
#include "storage/LoadCPUQoS.h"
#include "storage/AsyncLoadExecutor.h"

#include <algorithm>
#include <atomic>
#include <array>
#include <cassert>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <type_traits>
#include <utility>
#include <vector>

#include <boost/lockfree/queue.hpp>

#include "common/EasyAssert.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/io/async/Request.h"
#include "folly/portability/Asm.h"
#include "folly/synchronization/ThrottledLifoSem.h"
#include "storage/ThreadPools.h"
#include "cachinglayer/LoadAdmissionController.h"
#include "storage/LocalFileIOPool.h"

namespace milvus::storage {
namespace {

const folly::RequestToken kLoadSequenceToken("milvus.sequence_id");

struct LoadTaskGroup;

// Weak group references avoid a cycle through the group's queued RequestContexts.
// Sequence metadata remains usable when forwarded to an unrelated executor.
class LoadSequenceData final : public folly::RequestData {
 public:
    explicit LoadSequenceData(uint64_t sequence,
                              bool urgent,
                              const std::shared_ptr<LoadTaskGroup>& group = {})
        : sequence(sequence), urgent(urgent), group(group) {
    }
    bool
    hasCallback() override {
        return false;
    }
    const uint64_t sequence;
    const bool urgent;
    const std::weak_ptr<LoadTaskGroup> group;
};

// Reattaches metadata BEFORE every submission, including coroutine resumption
// from an I/O callback whose RequestContext belongs to another operation.
class LoadExecutor final : public folly::Executor {
 public:
    static folly::Executor::KeepAlive<>
    Create(folly::Executor::KeepAlive<> executor,
           int8_t priority,
           uint64_t sequence,
           LoadSchedulingPriority load_priority);

    void
    add(folly::Func func) override {
        // Coroutine continuations may use this executor after their caller returns.
        auto keep_alive = folly::Executor::getKeepAliveToken(this);
        auto task = [keep_alive = std::move(keep_alive),
                     func = std::move(func)]() mutable { func(); };
        auto enqueue = [&]() {
            if (supports_priorities_) {
                executor_->addWithPriority(std::move(task), priority_);
            } else {
                executor_->add(std::move(task));
            }
        };
        const bool urgent = load_priority_ == LoadSchedulingPriority::Urgent;
        const auto* existing = dynamic_cast<const LoadSequenceData*>(
            folly::RequestContext::get()->getContextData(kLoadSequenceToken));
        if (existing != nullptr && existing->sequence == sequence_ &&
            existing->urgent == urgent &&
            !existing->group.owner_before(group_) &&
            !group_.owner_before(existing->group)) {
            enqueue();
            return;
        }
        folly::ShallowCopyRequestContextScopeGuard context(
            kLoadSequenceToken,
            std::make_unique<LoadSequenceData>(sequence_, urgent, group_));
        enqueue();
    }

    LoadSchedulingPriority
    Priority() const noexcept {
        return load_priority_;
    }

    uint64_t
    Sequence() const noexcept {
        return sequence_;
    }

    folly::Executor::KeepAlive<>
    BaseExecutor() const {
        return executor_.copy();
    }

 private:
    LoadExecutor(folly::Executor::KeepAlive<> executor,
                 int8_t priority,
                 uint64_t sequence,
                 std::shared_ptr<LoadTaskGroup> group,
                 LoadSchedulingPriority load_priority)
        : executor_(std::move(executor)),
          supports_priorities_(executor_->getNumPriorities() > 1),
          priority_(priority),
          load_priority_(load_priority),
          sequence_(sequence),
          group_(std::move(group)) {
    }

    bool
    keepAliveAcquire() noexcept override {
        references_.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    void
    keepAliveRelease() noexcept override {
        if (references_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            delete this;
        }
    }

    std::atomic<size_t> references_{1};
    folly::Executor::KeepAlive<> executor_;
    // Resolve this during setup because Folly can call add() from noexcept code.
    const bool supports_priorities_;
    const int8_t priority_;
    const LoadSchedulingPriority load_priority_;
    const uint64_t sequence_;
    const std::shared_ptr<LoadTaskGroup> group_;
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
        // Foreign contexts and Folly's shutdown tasks cannot reuse another
        // executor's group, or an adapter bound to a different priority.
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

    // Called under mutex_. Empty classes forfeit their quota; idle queues reset
    // the round so a new burst starts with Urgent. No clock reads or allocation.
    size_t
    SelectPriority() noexcept {
        for (size_t tried = 0; tried < weights_.size(); ++tried) {
            if (remaining_ != 0 && !ready_[next_priority_].empty()) {
                --remaining_;
                return next_priority_;
            }
            next_priority_ = (next_priority_ + 1) % weights_.size();
            remaining_ = weights_[next_priority_];
        }
        // The starting class may be the only ready class with an exhausted quota.
        assert(!ready_[next_priority_].empty());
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
            if (ready_[0].empty() && ready_[1].empty() && ready_[2].empty()) {
                assert(stop_tasks_ != 0);
                --stop_tasks_;
                return Task();
            }
            auto& heap = ready_[SelectPriority()];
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
                if (ready_[0].empty() && ready_[1].empty() &&
                    ready_[2].empty()) {
                    next_priority_ = 0;
                    remaining_ = weights_[0];
                }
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
    size_t stop_tasks_{0};
    size_t next_priority_{0};
    size_t remaining_{weights_[0]};
    folly::ThrottledLifoSem available_;
};

// Each pool fixes its queue implementation at construction.
class PriorityThreadPoolExecutor : public folly::CPUThreadPoolExecutor {
 public:
    PriorityThreadPoolExecutor(std::pair<size_t, size_t> threads,
                               std::array<size_t, 3> weights,
                               std::shared_ptr<folly::ThreadFactory> factory,
                               bool use_sequence_queue,
                               uint8_t default_num_priorities)
        : folly::CPUThreadPoolExecutor(
              threads,
              MakeQueue(use_sequence_queue, weights, default_num_priorities),
              std::move(factory)),
          use_sequence_queue_(use_sequence_queue) {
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

    void
    SetWeights(std::array<size_t, 3> weights) {
        if (use_sequence_queue_) {
            static_cast<LoadTaskQueue*>(getTaskQueue())->SetWeights(weights);
        }
    }

    std::shared_ptr<LoadTaskGroup>
    GetGroup(int8_t priority, uint64_t sequence) {
        return use_sequence_queue_ ? static_cast<LoadTaskQueue*>(getTaskQueue())
                                         ->GetGroup(priority, sequence)
                                   : nullptr;
    }

    bool
    UsesSequenceQueue() const noexcept {
        return use_sequence_queue_;
    }

 private:
    static std::unique_ptr<folly::BlockingQueue<CPUTask>>
    MakeQueue(bool use_sequence_queue,
              std::array<size_t, 3> weights,
              uint8_t default_num_priorities) {
        if (use_sequence_queue) {
            return std::make_unique<LoadTaskQueue>(weights);
        }
        return default_num_priorities == 1
                   ? makeDefaultQueue()
                   : makeDefaultPriorityQueue(default_num_priorities);
    }

    const bool use_sequence_queue_;
};

// Bind the destination queue; unrelated executors retain only metadata.
folly::Executor::KeepAlive<>
LoadExecutor::Create(folly::Executor::KeepAlive<> executor,
                     int8_t priority,
                     uint64_t sequence,
                     LoadSchedulingPriority load_priority) {
    std::shared_ptr<LoadTaskGroup> group;
    if (auto* pool =
            dynamic_cast<PriorityThreadPoolExecutor*>(executor.get())) {
        group = pool->GetGroup(priority, sequence);
    }
    return makeKeepAlive(new LoadExecutor(std::move(executor),
                                          priority,
                                          sequence,
                                          std::move(group),
                                          load_priority));
}

// Serialize updates separately from snapshots: never hold snapshot_mutex while
// acquiring a pool's owner lock, since lazy pool creation reads this snapshot.
struct SchedulingState {
    bool use_sequence_queue = true;
    std::mutex update_mutex;
    std::mutex snapshot_mutex;
    std::array<size_t, 3> weights{32, 8, 1};
};

SchedulingState&
GetSchedulingState() {
    static SchedulingState state;
    return state;
}

// Preserve Folly's priority API: urgent=positive, high=zero, low=negative.
[[nodiscard]] constexpr int8_t
ExecutorPriority(LoadSchedulingPriority priority) noexcept {
    switch (priority) {
        case LoadSchedulingPriority::Urgent:
            return folly::Executor::HI_PRI;
        case LoadSchedulingPriority::High:
            return folly::Executor::MID_PRI;
        case LoadSchedulingPriority::Low:
            return folly::Executor::LO_PRI;
    }
    return folly::Executor::MID_PRI;
}

// Folly invokes TaskObserver::taskDequeued before restoring RequestContext.
// Wrap the callable instead so raw submissions and priority-bound tasks both
// see the submitter's runtime priority. Both add overloads funnel through here.
template <typename Base>
class PlacedExecutor final : public Base {
 public:
    using Base::add;
    using Base::Base;

    void
    add(folly::Func fn,
        std::chrono::milliseconds expiration,
        folly::Func expired) override {
        Base::add(Wrap(std::move(fn)), expiration, std::move(expired));
    }

    void
    add(folly::Func fn,
        int8_t priority,
        std::chrono::milliseconds expiration,
        folly::Func expired) override {
        Base::add(
            Wrap(std::move(fn)), priority, expiration, std::move(expired));
    }

 private:
    static folly::Func
    Wrap(folly::Func fn) {
        return [fn = std::move(fn)]() mutable {
            ScopedLoadTask placement;
            fn();
        };
    }
};

// Fixed-role workers only need to retry a failed initial move. They
// do not need the request context or a wrapper on every continuation.
class RetryPlacement final : public folly::ThreadPoolExecutor::TaskObserver {
 public:
    void
    taskDequeued(
        const folly::ThreadPoolExecutor::DequeuedTaskInfo&) noexcept override {
        ScopedLoadTask retry;
    }
};

template <typename Base, typename... Args>
std::unique_ptr<folly::CPUThreadPoolExecutor>
MakeExecutor(Args&&... args) {
    if (LoadCPUQoSEnabled()) {
        return std::make_unique<PlacedExecutor<Base>>(
            std::forward<Args>(args)...);
    }
    return std::make_unique<Base>(std::forward<Args>(args)...);
}

}  // namespace

folly::Executor::KeepAlive<>
BindLoadWorker(ThreadPoolPriority fallback,
               LoadSchedulingPriority priority,
               size_t* concurrency) {
    const bool enabled = LoadCPUQoSEnabled();
    if (enabled && priority == LoadSchedulingPriority::Urgent) {
        if (concurrency) {
            *concurrency = GetQueryReadWorkerLimit();
        }
        return ResolveLoadExecutor(GetQueryReadExecutor(), priority);
    }
    auto& pool = ThreadPools::GetExecutor(fallback);
    if (concurrency) {
        *concurrency = pool.numThreads();
    }
    folly::Executor::KeepAlive<> executor = folly::getKeepAliveToken(&pool);
    if (!enabled) {
        return executor;
    }
    return ResolveLoadExecutor(std::move(executor), priority);
}

bool
CurrentLoadIsUrgent() {
    const auto* data = dynamic_cast<const LoadSequenceData*>(
        folly::RequestContext::get()->getContextData(kLoadSequenceToken));
    return data && data->urgent;
}

std::unique_ptr<folly::CPUThreadPoolExecutor>
MakeLoadFIFOExecutor(std::pair<size_t, size_t> threads,
                     std::shared_ptr<folly::ThreadFactory> thread_factory) {
    return MakeExecutor<folly::CPUThreadPoolExecutor>(
        threads, std::move(thread_factory));
}

void
SetLoadSequenceQueueEnabled(bool enabled) {
    auto& state = GetSchedulingState();
    std::lock_guard lock(state.snapshot_mutex);
    state.use_sequence_queue = enabled;
}

std::unique_ptr<folly::CPUThreadPoolExecutor>
MakeLoadPriorityExecutor(std::pair<size_t, size_t> threads,
                         std::shared_ptr<folly::ThreadFactory> thread_factory,
                         uint8_t default_num_priorities,
                         LoadWorker role) {
    thread_factory = WithLoadCPUQoS(std::move(thread_factory), role);
    auto& state = GetSchedulingState();
    std::array<size_t, 3> weights;
    bool use_sequence_queue;
    {
        std::lock_guard lock(state.snapshot_mutex);
        weights = state.weights;
        use_sequence_queue = state.use_sequence_queue;
    }
    if (LoadCPUQoSEnabled() && role != LoadWorker::Shared) {
        auto pool = std::make_unique<PriorityThreadPoolExecutor>(
            threads,
            weights,
            std::move(thread_factory),
            use_sequence_queue,
            default_num_priorities);
        pool->addTaskObserver(std::make_unique<RetryPlacement>());
        return pool;
    }
    return MakeExecutor<PriorityThreadPoolExecutor>(threads,
                                                    weights,
                                                    std::move(thread_factory),
                                                    use_sequence_queue,
                                                    default_num_priorities);
}

void
ResizeFixedLoadExecutor(folly::CPUThreadPoolExecutor& executor, size_t count) {
    dynamic_cast<PriorityThreadPoolExecutor&>(executor).ResizeFixed(count);
}

void
SetLoadPriorityExecutorWeights(folly::CPUThreadPoolExecutor& executor,
                               std::array<size_t, 3> weights) {
    auto* pool = dynamic_cast<PriorityThreadPoolExecutor*>(&executor);
    AssertInfo(
        pool != nullptr,
        "Scheduling weights require an executor from MakeLoadPriorityExecutor");
    pool->SetWeights(weights);
}

void
SetLoadSchedulingWeights(int urgent, int high, int low) {
    const std::array<size_t, 3> weights =
        urgent > 0 && high > 0 && low > 0
            ? std::array<size_t, 3>{static_cast<size_t>(urgent),
                                    static_cast<size_t>(high),
                                    static_cast<size_t>(low)}
            : std::array<size_t, 3>{32, 8, 1};
    auto& state = GetSchedulingState();
    auto& admission = cachinglayer::LoadAdmissionController::GetInstance();
    {
        std::lock_guard weights_lock(state.update_mutex);
        {
            std::lock_guard lock(state.snapshot_mutex);
            state.weights = weights;
        }
        SetAsyncLoadExecutorWeights(weights);
        ThreadPools::SetMiddleSchedulingWeights(weights);
        LocalFileIOPool::GetInstance().SetSchedulingWeights(weights);
        admission.SetSchedulingWeights(weights);
    }
    // Promise completion may resume inline: hold no configuration lock here.
    admission.NotifyCapacityUpdated();
}

folly::Executor::KeepAlive<>
ResolveLoadExecutor(folly::Executor::KeepAlive<> executor,
                    const LoadSchedulingPriority load_priority,
                    uint64_t sequence_id) {
    if (const auto* bound = dynamic_cast<const LoadExecutor*>(executor.get())) {
        if (sequence_id == 0) {
            sequence_id = bound->Sequence();
        }
        executor = bound->BaseExecutor();
    }
    executor = SelectAsyncLoadExecutor(
        std::move(executor), load_priority == LoadSchedulingPriority::Urgent);
    auto priority = ExecutorPriority(load_priority);
    // Default/external queues retain the original two-class HIGH mapping.
    if (load_priority == LoadSchedulingPriority::High) {
        const auto* pool =
            dynamic_cast<PriorityThreadPoolExecutor*>(executor.get());
        if (!pool || !pool->UsesSequenceQueue()) {
            priority = folly::Executor::HI_PRI;
        }
    }
    return LoadExecutor::Create(
        std::move(executor), priority, sequence_id, load_priority);
}

folly::Executor::KeepAlive<>
ResolveLoadExecutor(folly::Executor::KeepAlive<> executor,
                    milvus::proto::common::LoadPriority priority,
                    uint64_t sequence_id) {
    const auto local_priority =
        ResolveLoadSchedulingPriority(executor.get(), priority);
    return ResolveLoadExecutor(
        std::move(executor), local_priority, sequence_id);
}

folly::Executor::KeepAlive<>
ResolveLoadExecutor(folly::Executor::KeepAlive<> executor,
                    const OpContext* ctx,
                    milvus::proto::common::LoadPriority configured_priority) {
    const auto priority =
        ResolveLoadSchedulingPriority(executor.get(), configured_priority, ctx);
    return ResolveLoadExecutor(
        std::move(executor), priority, ctx ? ctx->sequence_id : 0);
}

LoadSchedulingPriority
ResolveLoadSchedulingPriority(const folly::Executor* executor,
                              milvus::proto::common::LoadPriority fallback,
                              const OpContext* ctx) noexcept {
    return ResolveLoadSchedulingPriority(
        executor,
        cachinglayer::LoadAdmissionController::ResolvePriority(
            ctx, ToLoadSchedulingPriority(fallback)));
}

LoadSchedulingPriority
ResolveLoadSchedulingPriority(const folly::Executor* executor,
                              LoadSchedulingPriority fallback) noexcept {
    const auto* bound = dynamic_cast<const LoadExecutor*>(executor);
    if (bound && bound->Priority() == LoadSchedulingPriority::Urgent) {
        return LoadSchedulingPriority::Urgent;
    }
    return fallback;
}

uint64_t
GetLoadSequence(const folly::Executor* executor) noexcept {
    const auto* load_executor = dynamic_cast<const LoadExecutor*>(executor);
    return load_executor ? load_executor->Sequence() : 0;
}

}  // namespace milvus::storage
