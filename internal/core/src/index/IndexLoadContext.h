// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include "monitor/QueryMetrics.h"
#include "storage/LoadContext.h"

namespace milvus::index {

// Each load owns its effective priority without mutating a shared caller context.
// Nested reads made while building a retained pin are physical prefetch I/O.
// Storage counters are returned even when loading throws.
class IndexLoadContext : public storage::LoadContext {
 public:
    IndexLoadContext(milvus::OpContext* parent, int32_t configured_priority)
        : LoadContext(parent, configured_priority), parent_(parent) {
        if (parent_ != nullptr) {
            // Nested reads are speculative too. Only the outer reader keeps
            // its pin for evaluation.
            ctx.speculative = parent_->speculative;
            ctx.build_id = parent_->build_id;
            ctx.coload_fields = parent_->coload_fields;
            ctx.pinned_segment_state = parent_->pinned_segment_state;
            ctx.pinned_state_owner = parent_->pinned_state_owner;
            ctx.trace_context = parent_->trace_context;
            ctx.trace_span = parent_->trace_span;
        }
    }

    ~IndexLoadContext() {
        if (!parent_) {
            return;
        }
        const auto cold = ctx.storage_usage.scanned_cold_bytes.load();
        if (parent_->retain_prefetch_pin) {
            milvus::monitor::ObservePrefetchColdBytes(cold);
            return;
        }
        parent_->storage_usage.scanned_cold_bytes.fetch_add(cold);
        parent_->storage_usage.scanned_total_bytes.fetch_add(
            ctx.storage_usage.scanned_total_bytes.load());
    }

 private:
    milvus::OpContext* parent_;
};

}  // namespace milvus::index
