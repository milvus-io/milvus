// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "build/build_workers.h"
#include "base/context.h"
#include <future>
#include <algorithm>
#include <atomic>
#include <exception>
#include <vector>

namespace avocet::detail {
void
RunBuildTasks(folly::Executor* executor,
              size_t concurrency,
              size_t count,
              folly::FunctionRef<void(size_t)> action,
              milvus::OpContext* context) {
    CheckCancelled(context);
    const size_t workers = std::min(count, concurrency);

    // An executor alias may differ from the pool recorded in the blocking context.
    if (!executor || workers < 2 || folly::getExecutorBlockingContext()) {
        for (size_t i = 0; i < count; ++i) {
            CheckCancelled(context);
            action(i);
        }
        CheckCancelled(context);
        return;
    }

    // Pool ownership alone does not prevent stop() from abandoning queued callbacks.
    auto keep_alive = folly::getKeepAliveToken(executor);
    std::atomic<size_t> next = 0;
    std::atomic<bool> stopped = false;

    const auto run = [&] {
        folly::ExecutorBlockingGuard guard(
            folly::ExecutorBlockingGuard::TrackTag{}, executor, "Avocet build");
        try {
            while (!stopped.load(std::memory_order_relaxed)) {
                size_t index = next.load(std::memory_order_relaxed);
                while (index < count &&
                       !next.compare_exchange_weak(
                           index, index + 1, std::memory_order_relaxed)) {
                }
                if (index == count)
                    break;

                CheckCancelled(context);
                action(index);
            }
        } catch (...) {
            stopped.store(true, std::memory_order_relaxed);
            throw;
        }
    };

    std::vector<std::future<void>> pending;
    pending.reserve(workers - 1);
    std::exception_ptr failure;
    try {
        for (size_t worker = 1;
             worker < workers && !stopped.load(std::memory_order_relaxed);
             ++worker) {
            CheckCancelled(context);
            std::promise<void> completed;

            // Hold completion before add: even a submission exception must drain accepted work.
            pending.push_back(completed.get_future());
            executor->add([&, completed = std::move(completed)]() mutable {
                try {
                    run();
                } catch (...) {
                    completed.set_exception(std::current_exception());
                    return;
                }
                completed.set_value();
            });
        }

        // Keep the caller productive instead of handing its whole sort to the pool.
        run();
    } catch (...) {
        stopped.store(true, std::memory_order_relaxed);
        failure = std::current_exception();
    }

    // std::promise futures wait on existing state; Folly waitImpl creates another promise.
    for (auto& completion : pending) {
        try {
            std::move(completion).get();
        } catch (...) {
            stopped.store(true, std::memory_order_relaxed);
            if (!failure)
                failure = std::current_exception();
        }
    }

    if (failure)
        std::rethrow_exception(failure);
    CheckCancelled(context);
}
}  // namespace avocet::detail
