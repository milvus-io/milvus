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

#ifdef __linux__
#include <sys/resource.h>
#include <cerrno>
#endif

#include <algorithm>

#include "log/Log.h"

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

#ifdef __linux__
std::shared_ptr<ThreadPool>
ThreadPool::WorkerCreator() {
    // A single unprioritized worker inherits the process startup nice.
    // It only launches threads, never runs storage operations.
    static auto creator = std::make_shared<ThreadPool>(0.0f, "SEGC_SPAWN");
    return creator;
}
#endif

void
ThreadPool::SpawnWorker() {
    // The caller holds mutex_ until the new thread is registered. Waiting
    // on the future also propagates thread creation errors to Submit/Init.
    auto spawn = [this] { threads_.emplace_back(&ThreadPool::Worker, this); };
#ifdef __linux__
    if (worker_creator_) {
        worker_creator_->Submit(spawn).get();
        return;
    }
#endif
    spawn();
}

void
ThreadPool::Init() {
#ifdef __linux__
    if (nice_value_ >= 0) {
        worker_creator_ = WorkerCreator();
    }
#endif
    std::lock_guard<std::mutex> lock(mutex_);
    for (int i = 0; i < min_threads_size_; i++) {
        SpawnWorker();
        current_threads_size_++;
    }
}

void
ThreadPool::ShutDown() {
    LOG_INFO("Start shutting down {}", name_);
    {
        std::lock_guard<std::mutex> lock(mutex_);
        shutdown_ = true;
    }
    condition_lock_.notify_all();
    for (auto& thread : threads_) {
        if (thread.joinable()) {
            thread.join();
        }
    }
    LOG_INFO("Finish shutting down {}", name_);
}

void
ThreadPool::FinishThreads() {
    while (!need_finish_threads_.empty()) {
        std::thread::id id;
        auto dequeue = need_finish_threads_.dequeue(id);
        if (dequeue) {
            auto iter = std::find_if(
                threads_.begin(), threads_.end(), [id](const std::thread& t) {
                    return t.get_id() == id;
                });
            assert(iter != threads_.end());
            if (iter->joinable()) {
                iter->join();
            }
            threads_.erase(iter);
        }
    }
}

void
ThreadPool::Worker() {
    std::function<void()> func;
    bool dequeue;
#ifdef __linux__
    // Linux applies PRIO_PROCESS with id 0 to the calling thread only.
    if (nice_value_ >= 0 && setpriority(PRIO_PROCESS, 0, nice_value_) != 0) {
        const int error = errno;
        LOG_WARN("Failed to set nice {} for {} worker, errno {}",
                 nice_value_,
                 name_,
                 error);
    }
#endif
    SetThreadName(name_);
    while (!shutdown_) {
        std::unique_lock<std::mutex> lock(mutex_);
        idle_threads_size_++;
        if (metric_idle_) {
            metric_idle_->Set(idle_threads_size_);
        }
        if (metric_active_) {
            metric_active_->Set(current_threads_size_ - idle_threads_size_);
        }
        auto is_timeout = !condition_lock_.wait_for(
            lock, std::chrono::seconds(WAIT_SECONDS), [this]() {
                return shutdown_ || !work_queue_.empty();
            });
        idle_threads_size_--;
        if (metric_idle_) {
            metric_idle_->Set(idle_threads_size_);
        }
        if (metric_active_) {
            metric_active_->Set(current_threads_size_ - idle_threads_size_);
        }
        if (work_queue_.empty()) {
            // Dynamic reduce thread number
            if (shutdown_) {
                current_threads_size_--;
                if (metric_active_) {
                    metric_active_->Set(current_threads_size_ -
                                        idle_threads_size_);
                }
                return;
            }
            if (is_timeout) {
                FinishThreads();
                if (current_threads_size_ > min_threads_size_) {
                    need_finish_threads_.enqueue(std::this_thread::get_id());
                    current_threads_size_--;
                    if (metric_active_) {
                        metric_active_->Set(current_threads_size_ -
                                            idle_threads_size_);
                    }
                    return;
                }
                continue;
            }
        }
        dequeue = work_queue_.dequeue(func);
        if (metric_queue_depth_) {
            metric_queue_depth_->Set(work_queue_.size());
        }
        lock.unlock();
        if (dequeue) {
            func();
            func = nullptr;
            if (metric_completed_) {
                metric_completed_->Increment();
            }
        }
    }
}
};  // namespace milvus
