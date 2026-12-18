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

#include "exec/PrefetchTask.h"

#include <atomic>
#include <utility>
#include <folly/synchronization/Baton.h>
#include "common/PrefetchContext.h"

namespace milvus::exec {

struct BestEffortPrefetchTask::State {
    explicit State(const folly::CancellationToken& parent, WorkFn fn)
        : token(folly::cancellation_token_merge(parent, cancel.getToken())),
          work(std::move(fn)) {
    }

    enum class Phase { Queued, Running, Cancelled };
    std::atomic<Phase> phase{Phase::Queued};
    folly::CancellationSource cancel;
    folly::CancellationToken token;
    WorkFn work;
    folly::Baton<> finished;
    std::atomic<const void*> runner{nullptr};

    static const void*
    CurrentThread() {
        static thread_local char id;
        return &id;
    }

    void
    Run() {
        auto expected = Phase::Queued;
        if (!phase.compare_exchange_strong(expected, Phase::Running)) {
            return;
        }
        runner.store(CurrentThread());
        if (!token.isCancellationRequested()) {
            TryPrefetch([&] { work(token); });
        }
        // Dropping the last operator reference here can reenter CancelAndJoin
        // on this worker. Other threads must wait through capture destruction.
        work = {};
        finished.post();
    }

    void
    DiscardQueued() {
        auto expected = Phase::Queued;
        if (phase.compare_exchange_strong(expected, Phase::Cancelled)) {
            runner.store(CurrentThread());
            work = {};
            finished.post();
        }
    }

    void
    Cancel() {
        cancel.requestCancellation();
        DiscardQueued();
    }

    void
    Join() {
        if (runner.load() != CurrentThread()) {
            finished.wait();
        }
    }
};

BestEffortPrefetchTask::~BestEffortPrefetchTask() {
    CancelAndJoin();
}

void
BestEffortPrefetchTask::Start(const PrefetchExecutor& executor,
                              const folly::CancellationToken& token,
                              WorkFn work) {
    CancelAndJoin();
    if (!executor || token.isCancellationRequested() ||
        executor.StopToken().isCancellationRequested()) {
        return;
    }
    auto state = std::make_shared<State>(token, std::move(work));
    if (TryPrefetch([&] {
            executor.Submit([state] { state->Run(); }).ensure([state] {
                state->DiscardQueued();
            });
        })) {
        state_ = std::move(state);
    } else {
        state->Cancel();
        state->Join();
    }
}

void
BestEffortPrefetchTask::Start(const PrefetchExecutor& executor, WorkFn work) {
    Start(executor, executor.StopToken(), std::move(work));
}

bool
BestEffortPrefetchTask::IsReady() const {
    return !state_ || state_->finished.try_wait();
}

void
BestEffortPrefetchTask::Wait() {
    if (auto state = std::move(state_)) {
        state->Run();
        state->Join();
    }
}

void
BestEffortPrefetchTask::Cancel() {
    if (auto state = state_) {
        state->Cancel();
    }
}

void
BestEffortPrefetchTask::CancelAndJoin() {
    if (auto state = std::move(state_)) {
        state->Cancel();
        state->Join();
    }
}

void
BestEffortPrefetchTask::CancelAndDetach() {
    Cancel();
    state_.reset();
}

}  // namespace milvus::exec
