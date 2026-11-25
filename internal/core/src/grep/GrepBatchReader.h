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

#pragma once

#include <algorithm>
#include <deque>
#include <exception>
#include <functional>
#include <optional>
#include <utility>
#include <folly/executors/InlineExecutor.h>
#include <folly/futures/Future.h>

namespace milvus::grep {

// Sequential consumer with up to five batches of lookahead. The caller must
// release the returned batch before Next(). Native I/O runs on the existing
// storage runtime; submission and reference preparation run on the caller.
template <typename Batch>
class GrepBatchReader {
 public:
    static constexpr size_t kPrefetchBatches = 5;

    struct SubmittedBatch {
        folly::SemiFuture<Batch> future;
        bool allow_more = true;
    };

    using Submit = std::function<std::optional<SubmittedBatch>()>;

    explicit GrepBatchReader(Submit submit) : submit_(std::move(submit)) {
    }
    GrepBatchReader(const GrepBatchReader&) = delete;
    GrepBatchReader&
    operator=(const GrepBatchReader&) = delete;
    ~GrepBatchReader() {
        Close();
    }

    std::optional<Batch>
    Next(size_t max_prefetch_batches = kPrefetchBatches) {
        const size_t target_pending =
            std::min(max_prefetch_batches, kPrefetchBatches) + 1;
        while (!stopped_ && pending_.size() < target_pending) {
            if (!StartNext()) {
                break;
            }
        }
        if (pending_.empty()) {
            if (error_)
                std::rethrow_exception(std::exchange(error_, nullptr));
            return std::nullopt;
        }
        auto current = std::move(*pending_.front());
        pending_.pop_front();
        return std::move(current).get();
    }

    // Early limit, cancellation and failure all stop submission and drain.
    // Ignore unconsumed speculative errors; preserve the consumer's outcome.
    void
    Close() noexcept {
        stopped_ = true;
        for (auto& batch : pending_) {
            if (batch) {
                try {
                    std::move(*batch).get();
                } catch (...) {
                }
            }
        }
        pending_.clear();
        error_ = nullptr;
    }

 private:
    bool
    StartNext() {
        if (stopped_)
            return false;
        bool pushed = false;
        try {
            // Reserve the queue slot before starting I/O so an allocation
            // failure cannot strand an untracked read.
            pending_.emplace_back();
            pushed = true;
            auto next = submit_();
            if (!next) {
                pending_.pop_back();
                stopped_ = true;
                return false;
            }
            const bool allow_more = next->allow_more;
            pending_.back().emplace(
                std::move(next->future)
                    .via(&folly::InlineExecutor::instance()));
            return allow_more;
        } catch (...) {
            if (pushed)
                pending_.pop_back();
            // A later batch's preparation error matters only if consumed.
            error_ = std::current_exception();
            stopped_ = true;
            return false;
        }
    }

    Submit submit_;
    std::deque<std::optional<folly::Future<Batch>>> pending_;
    std::exception_ptr error_;
    bool stopped_ = false;
};
}  // namespace milvus::grep
