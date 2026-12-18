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

#include "common/PrefetchExecutor.h"

#include <mutex>
#include <folly/Synchronized.h>
#include "common/GroupedTaskQueue.h"
#include "storage/PrefetchThreadPool.h"

namespace milvus {
namespace {

struct PendingPrefetch {
    folly::Function<void()> work;
    folly::Promise<folly::Unit> done;

    void
    Discard() {
        work = nullptr;
        done.setValue(folly::unit);
    }
};
}  // namespace

struct PrefetchExecutor::Dispatcher {
    enum class State { Pending, Accepted, Rejected };
    struct Submission {
        folly::Function<void()> run;
        State state{State::Pending};
    };
    using Work = std::shared_ptr<Submission>;

    // Caller holds mutex. Each accepted callback contributes exactly one
    // task to the ring, even if it starts before add() returns.
    void
    Publish(uint64_t group, const Work& submission) {
        if (submission->state == State::Pending) {
            ready.Push(group, submission);
            submission->state = State::Accepted;
        }
    }

    Work
    Claim(uint64_t group, const Work& submission) {
        std::lock_guard lock(mutex);
        if (submission->state == State::Rejected) {
            return {};
        }
        try {
            Publish(group, submission);
        } catch (...) {
            // The worker is already here. If the ring allocation fails,
            // run this submission without consuming another group's turn.
            submission->state = State::Accepted;
            return submission;
        }
        return ready.Pop();
    }

    std::mutex mutex;
    GroupedTaskQueue<uint64_t, Work> ready;
};

PrefetchExecutor
PrefetchExecutor::ForRequest(uint64_t group, folly::CancellationToken stop) {
    PrefetchExecutor executor(GetPrefetchThreadPool(), std::move(stop));
    if (group != 0) {
        static auto dispatcher = std::make_shared<Dispatcher>();
        executor.dispatcher_ = dispatcher;
        executor.group_ = group;
    }
    return executor;
}

folly::Future<folly::Unit>
PrefetchExecutor::Submit(folly::Function<void()> work) const {
    if (!pool_ || stop_.isCancellationRequested()) {
        return folly::makeFuture();
    }
    auto job = std::make_shared<PendingPrefetch>();
    job->work = std::move(work);
    auto future = job->done.getFuture();
    auto on_stop = std::make_unique<folly::CancellationCallback>(
        stop_, [job] { job->Discard(); });

    folly::Function<void()> run =
        [job, stop = stop_, on_stop = std::move(on_stop)]() mutable {
            // Unregistration synchronizes with Discard. Only the worker can
            // claim the callable after reset returns.
            on_stop.reset();
            if (!job->work) {
                return;
            }
            if (stop.isCancellationRequested()) {
                job->Discard();
                return;
            }
            job->done.setWith([&] {
                auto run = std::move(job->work);
                run();
                return folly::unit;
            });
        };
    if (!dispatcher_) {
        // An executor may enqueue and then throw. Either the callback or
        // the rejection path takes the work, never both. Run (or release
        // the captures) after dropping the lock.
        auto pending =
            std::make_shared<folly::Synchronized<folly::Func, std::mutex>>(
                std::move(run));
        try {
            pool_->add([pending] {
                if (auto execute = pending->exchange({})) {
                    execute();
                }
            });
        } catch (...) {
            if (pending->exchange({})) {
                throw;
            }
        }
    } else {
        auto submission = std::make_shared<Dispatcher::Submission>();
        submission->run = std::move(run);
        // Never expose work to another callback before the pool accepts it.
        // Otherwise a rejected add() could leave that callback's task stranded.
        try {
            pool_->add([dispatcher = dispatcher_, group = group_, submission] {
                if (auto task = dispatcher->Claim(group, submission)) {
                    auto execute = std::move(task->run);
                    execute();
                }
            });
            std::lock_guard lock(dispatcher_->mutex);
            dispatcher_->Publish(group_, submission);
        } catch (...) {
            {
                std::lock_guard lock(dispatcher_->mutex);
                if (submission->state == Dispatcher::State::Accepted) {
                    return future;
                }
                submission->state = Dispatcher::State::Rejected;
            }
            // add() may have enqueued a callback before throwing. Release
            // captures outside the lock and make the late callback a no-op.
            submission->run = nullptr;
            throw;
        }
    }
    return future;
}
}  // namespace milvus
