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

#pragma once

#include <optional>

#include "storage/LoadPriority.h"

namespace milvus::storage {

// Each child starts with independent I/O counters.
struct LoadContext {
    // Inherit only scheduling and cancellation. Translators sharing a parent
    // can bind different configured priorities without changing the parent.
    explicit LoadContext(const OpContext* parent,
                         std::optional<proto::common::LoadPriority> configured =
                             proto::common::LoadPriority::HIGH)
        : LoadContext(
              parent,
              parent && parent->runtime_load_priority
                  ? LoadSchedulingKey{*parent->runtime_load_priority,
                                      parent->sequence_id}
                  : CurrentLoadSchedulingKey().ForLoad(parent, configured)) {
    }

    // Field reads also need the request's co-load hints, snapshot and trace.
    static LoadContext
    ForFieldRead(const OpContext* parent) {
        return LoadContext(FieldRead{}, parent);
    }

    OpContext ctx;

 private:
    struct FieldRead {};

    LoadContext(FieldRead, const OpContext* parent) : LoadContext(parent) {
        if (parent != nullptr) {
            ctx.coload_fields = parent->coload_fields;
            ctx.pinned_segment_state = parent->pinned_segment_state;
            ctx.pinned_state_owner = parent->pinned_state_owner;
            ctx.trace_context = parent->trace_context;
            ctx.trace_span = parent->trace_span;
        }
    }

    LoadContext(const OpContext* parent, LoadSchedulingKey key)
        : ctx(parent ? parent->cancellation_token : folly::CancellationToken{},
              key.sequence) {
        ctx.runtime_load_priority = key.priority;
    }
};

}  // namespace milvus::storage
