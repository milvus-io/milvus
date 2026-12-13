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

#include "ThreadPool.h"

#include <cassert>
#include <chrono>
#include <cstdint>
#include <list>
#include <map>
#include <memory>
#include <utility>

#include "folly/executors/task_queue/BlockingQueue.h"
#include "folly/synchronization/DistributedMutex.h"
#include "folly/synchronization/ThrottledLifoSem.h"

#include "common/OpContext.h"
#include "log/Log.h"
#include "storage/LoadSequence.h"

namespace milvus {

int CPU_NUM = DEFAULT_CPU_NUM;
std::atomic<int> THREAD_POOL_MAX_THREADS_SIZE(
    DEFAULT_THREAD_POOL_MAX_THREADS_SIZE);

std::atomic<float> HIGH_PRIORITY_THREAD_CORE_COEFFICIENT(
    DEFAULT_HIGH_PRIORITY_THREAD_CORE_COEFFICIENT);
std::atomic<float> MIDDLE_PRIORITY_THREAD_CORE_COEFFICIENT(
    DEFAULT_MIDDLE_PRIORITY_THREAD_CORE_COEFFICIENT);
std::atomic<float> LOW_PRIORITY_THREAD_CORE_COEFFICIENT(
    DEFAULT_LOW_PRIORITY_THREAD_CORE_COEFFICIENT);

void
SetHighPriorityThreadCoreCoefficient(const float coefficient) {
    HIGH_PRIORITY_THREAD_CORE_COEFFICIENT.store(coefficient);
    LOG_INFO("set high priority thread pool core coefficient: {}",
             HIGH_PRIORITY_THREAD_CORE_COEFFICIENT.load());
}

void
SetMiddlePriorityThreadCoreCoefficient(const float coefficient) {
    MIDDLE_PRIORITY_THREAD_CORE_COEFFICIENT.store(coefficient);
    LOG_INFO("set middle priority thread pool core coefficient: {}",
             MIDDLE_PRIORITY_THREAD_CORE_COEFFICIENT.load());
}

void
SetLowPriorityThreadCoreCoefficient(const float coefficient) {
    LOW_PRIORITY_THREAD_CORE_COEFFICIENT.store(coefficient);
    LOG_INFO("set low priority thread pool core coefficient: {}",
             LOW_PRIORITY_THREAD_CORE_COEFFICIENT.load());
}

void
InitCpuNum(const int num) {
    CPU_NUM = num;
}

void
SetThreadPoolMaxThreadsSize(const int size) {
    THREAD_POOL_MAX_THREADS_SIZE.store(size);
    LOG_INFO("set thread pool max threads size: {}", size);
}

namespace {

// The hand-rolled pool used to shrink idle workers back to the minimum after
// WAIT_SECONDS(2). folly's CPUThreadPoolExecutor keeps idle threads alive for
// its global "threadtimeout_ms" (default 60s). Restore the old 2s idle timeout
// so idle workers are reclaimed promptly like before.
constexpr std::chrono::milliseconds kIdleThreadTimeout{2000};

const folly::RequestToken kLoadSequenceToken("milvus.load_sequence");

class LoadSequenceData final : public folly::RequestData {
 public:
    explicit LoadSequenceData(uint64_t sequence) : sequence(sequence) {
    }

    bool
    hasCallback() override {
        return false;
    }

    const uint64_t sequence;
};

const LoadSequenceData*
GetLoadSequence(const folly::RequestContext* context) {
    return context == nullptr
               ? nullptr
               : static_cast<const LoadSequenceData*>(
                     context->getContextData(kLoadSequenceToken));
}

class LoadSequenceQueue final
    : public folly::BlockingQueue<folly::CPUThreadPoolExecutor::CPUTask> {
    using Task = folly::CPUThreadPoolExecutor::CPUTask;

 public:
    folly::BlockingQueueAddResult
    add(Task&& task) override {
        if (!task.func_) {
            // Folly's shutdown markers follow all pending work.
            mutex_.lock_combine([this] { ++stop_tasks_; });
        } else {
            // A combining thread may execute this critical section. Read the
            // binding from the submitted task and allocate its node first.
            const auto* binding = GetLoadSequence(task.context_.get());
            std::list<Task> pending;
            pending.emplace_back(std::move(task));
            mutex_.lock_combine([this, binding, &pending] {
                // Allocate unbound IDs in enqueue order to retain FIFO.
                const auto sequence =
                    binding ? binding->sequence : OpContext{}.sequence_id;
                auto& group = ready_[sequence];
                group.splice(group.end(), pending);
            });
        }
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
    Task
    Pop() {
        std::list<Task> pending;
        mutex_.lock_combine([this, &pending] {
            if (ready_.empty()) {
                assert(stop_tasks_ > 0);
                --stop_tasks_;
                return;
            }
            auto next = ready_.begin();
            auto& group = next->second;
            pending.splice(pending.end(), group, group.begin());
            if (group.empty()) {
                ready_.erase(next);
            }
        });
        // Move the task and destroy its node outside the critical section.
        if (pending.empty()) {
            return Task{};
        }
        return std::move(pending.front());
    }

    folly::DistributedMutex mutex_;
    std::map<uint64_t, std::list<Task>> ready_;
    size_t stop_tasks_{0};
    folly::ThrottledLifoSem available_;
};

}  // namespace

storage::ScopedLoadSequence::ScopedLoadSequence(const OpContext* context) {
    const auto* existing = GetLoadSequence(folly::RequestContext::get());
    if (existing != nullptr &&
        (context == nullptr || existing->sequence == context->sequence_id)) {
        return;
    }
    const auto sequence =
        context == nullptr ? OpContext{}.sequence_id : context->sequence_id;
    guard_.emplace(kLoadSequenceToken,
                   std::make_unique<LoadSequenceData>(sequence));
}

ThreadPool::ThreadPool(float thread_core_coefficient,
                       std::string name,
                       bool order_loads_by_sequence)
    : name_(std::move(name)) {
    int max_threads = ComputeThreadPoolMaxThreads(thread_core_coefficient);
    max_threads_size_.store(max_threads);

    LOG_INFO("Init thread pool:{}", name_)
        << " with min worker num:" << 1
        << " and max worker num:" << max_threads;

    // folly::CPUThreadPoolExecutor(std::pair{a, b}) uses `a` as maxThreads_
    // (via setNumThreads(a)) and `b` as minThreads_. Therefore an elastic pool
    // that scales between 1 and max_threads workers is {max_threads, 1}, NOT
    // {1, max_threads} which would pin the pool to a single worker.
    const auto threads =
        std::pair<size_t, size_t>{static_cast<size_t>(max_threads), 1};
    auto factory = std::make_shared<folly::NamedThreadFactory>(name_);
    executor_ = std::make_unique<folly::CPUThreadPoolExecutor>(
        threads,
        order_loads_by_sequence
            ? std::make_unique<LoadSequenceQueue>()
            : folly::CPUThreadPoolExecutor::makeDefaultQueue(),
        std::move(factory));
    // Reclaim idle workers after the same timeout the hand-rolled pool used
    // (WAIT_SECONDS=2). Use the per-instance setter rather than the global
    // folly "threadtimeout_ms" gflag: the flag is read once in the base
    // constructor, so mutating it would silently change the idle timeout of
    // every folly executor constructed afterwards, not just this pool.
    executor_->setThreadDeathTimeout(kIdleThreadTimeout);
}

ThreadPool::~ThreadPool() {
    ShutDown();
}

size_t
ThreadPool::GetThreadNum() {
    // folly's numActiveThreads() tracks alive (spawned) workers, which matches
    // the previous custom pool's current_threads_size_ semantics rather than a
    // busy-thread count.
    return executor_ ? executor_->numActiveThreads() : 0;
}

size_t
ThreadPool::GetMaxThreadNum() {
    return max_threads_size_.load();
}

void
ThreadPool::Resize(int new_size) {
    new_size = ClampThreadPoolMaxThreads(new_size);
    max_threads_size_.store(new_size);
    if (executor_) {
        executor_->setNumThreads(static_cast<size_t>(new_size));
    }
    if (metric_capacity_) {
        metric_capacity_->Set(new_size);
    }
}

void
ThreadPool::ShutDown() {
    if (!executor_) {
        return;
    }
    LOG_INFO("Start shutting down {}", name_);
    metrics_sampler_stop_.store(true);
    if (metrics_sampler_thread_.joinable()) {
        metrics_sampler_thread_.join();
    }
    executor_->join();
    executor_.reset();
    LOG_INFO("Finish shutting down {}", name_);
}

void
ThreadPool::SetMetrics(prometheus::Gauge* capacity,
                       prometheus::Gauge* active,
                       prometheus::Gauge* idle,
                       prometheus::Gauge* queue_depth,
                       prometheus::Counter* submitted,
                       prometheus::Counter* completed,
                       prometheus::Histogram* queue_duration,
                       prometheus::Histogram* execute_duration) {
    metric_capacity_ = capacity;
    metric_active_ = active;
    metric_idle_ = idle;
    metric_queue_depth_ = queue_depth;
    metric_submitted_ = submitted;
    metric_completed_ = completed;
    metric_queue_duration_ = queue_duration;
    metric_execute_duration_ = execute_duration;
    if (metric_capacity_) {
        metric_capacity_->Set(max_threads_size_.load());
    }
    if (!metrics_sampler_thread_.joinable()) {
        metrics_sampler_stop_.store(false);
        metrics_sampler_thread_ =
            std::thread(&ThreadPool::MetricsSamplerLoop, this);
    }
}

void
ThreadPool::MetricsSamplerLoop() {
    while (!metrics_sampler_stop_.load(std::memory_order_relaxed)) {
        std::this_thread::sleep_for(std::chrono::seconds(2));
        if (metrics_sampler_stop_.load(std::memory_order_relaxed) ||
            !executor_) {
            break;
        }
        auto stats = executor_->getPoolStats();
        if (metric_active_) {
            metric_active_->Set(stats.activeThreadCount);
        }
        if (metric_idle_) {
            metric_idle_->Set(stats.idleThreadCount);
        }
        if (metric_queue_depth_) {
            metric_queue_depth_->Set(stats.pendingTaskCount);
        }
    }
}

}  // namespace milvus
