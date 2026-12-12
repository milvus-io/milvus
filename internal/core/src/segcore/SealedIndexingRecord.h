// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>

#include "common/OpContext.h"
#include "common/Types.h"
#include "index/Index.h"
#include "index/VectorIndex.h"

namespace milvus::segcore {

// Snapshots share validation only while they share the same immutable slot.
class ServingArtifactValidation {
 public:
    template <typename Validate>
    void
    ValidateOnce(OpContext* op_ctx, Validate validate) {
        if (validated_.load(std::memory_order_acquire)) {
            return;
        }
        const auto check_cancelled = [op_ctx] {
            if (op_ctx &&
                op_ctx->cancellation_token.isCancellationRequested()) {
                ThrowInfo(FollyCancel, "required index validation cancelled");
            }
        };
        std::unique_lock lock(mutex_, std::defer_lock);
        do {
            check_cancelled();
        } while (!lock.try_lock_for(std::chrono::milliseconds(10)));
        check_cancelled();
        if (!validated_.load(std::memory_order_relaxed)) {
            validate();
            check_cancelled();
            validated_.store(true, std::memory_order_release);
        }
    }

 private:
    std::timed_mutex mutex_;
    std::atomic<bool> validated_{false};
};

struct SealedIndexingEntry {
    MetricType metric_type_;
    index::CacheIndexBasePtr indexing_;
    std::shared_ptr<ServingArtifactValidation> validation_ =
        std::make_shared<ServingArtifactValidation>();
};

using SealedIndexingEntryPtr = std::shared_ptr<SealedIndexingEntry>;

}  // namespace milvus::segcore
