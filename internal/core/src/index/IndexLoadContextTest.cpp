// Copyright(C) 2019 - 2020 Zilliz.All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <gtest/gtest.h>

#include "index/IndexLoadContext.h"

namespace milvus::index {
namespace {

TEST(IndexLoadContextTest, LoadDefaultsAreLocalAndBothTokensCancelChildren) {
    using proto::common::LoadPriority;
    folly::CancellationSource parent_cancel, caller_cancel;
    OpContext parent(parent_cancel.getToken());
    storage::LoadContext background(
        &parent, LoadPriority::LOW, caller_cancel.getToken());
    storage::LoadContext foreground(&parent, LoadPriority::HIGH);
    EXPECT_FALSE(parent.runtime_load_priority.has_value());
    EXPECT_EQ(background.ctx.runtime_load_priority,
              LoadSchedulingPriority::Low);
    EXPECT_EQ(foreground.ctx.runtime_load_priority,
              LoadSchedulingPriority::High);
    EXPECT_EQ(background.ctx.sequence_id, parent.sequence_id);
    caller_cancel.requestCancellation();
    EXPECT_TRUE(background.ctx.cancellation_token.isCancellationRequested());
    EXPECT_FALSE(foreground.ctx.cancellation_token.isCancellationRequested());
    parent_cancel.requestCancellation();
    EXPECT_TRUE(foreground.ctx.cancellation_token.isCancellationRequested());
}

TEST(IndexLoadContextTest, PriorityOverridePreservesCallerStateAndAccounting) {
    folly::CancellationSource cancel;
    OpContext parent(cancel.getToken());
    parent.coload_fields = {101, 102};
    parent.pinned_segment_state = std::make_shared<const int>(7);
    parent.pinned_state_owner = &parent;
    using Priority = LoadSchedulingPriority;
    for (const auto runtime : {std::optional<Priority>{},
                               std::optional{Priority::High},
                               std::optional{Priority::Low},
                               std::optional{Priority::Urgent}}) {
        parent.runtime_load_priority = runtime;
        {
            IndexLoadContext load(&parent, 1);
            EXPECT_EQ(load.ctx.sequence_id, parent.sequence_id);
            EXPECT_EQ(load.ctx.runtime_load_priority,
                      runtime.value_or(Priority::Low));
            EXPECT_EQ(load.ctx.coload_fields, parent.coload_fields);
            EXPECT_EQ(load.ctx.pinned_segment_state,
                      parent.pinned_segment_state);
            EXPECT_EQ(load.ctx.pinned_state_owner, &parent);
            cancel.requestCancellation();
            EXPECT_TRUE(load.ctx.cancellation_token.isCancellationRequested());
            load.ctx.storage_usage.scanned_cold_bytes = 3;
            load.ctx.storage_usage.scanned_total_bytes = 5;
        }
        EXPECT_EQ(parent.runtime_load_priority, runtime);
    }
    EXPECT_EQ(parent.storage_usage.scanned_cold_bytes, 12);
    EXPECT_EQ(parent.storage_usage.scanned_total_bytes, 20);
    IndexLoadContext warmup(nullptr, 1);
    EXPECT_GT(warmup.ctx.sequence_id, parent.sequence_id);
    EXPECT_EQ(warmup.ctx.runtime_load_priority, Priority::Low);
}

}  // namespace
}  // namespace milvus::index
