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

#include <optional>

#include "common/Tracer.h"
#include "common/type_c.h"
#include "milvus-storage/tracing.h"

namespace milvus::tracer {

// CTraceContext borrows Go memory only for the duration of the cgo call.
inline OwnedTraceContext
CopyTraceContext(CTraceContext parent) noexcept {
    return OwnedTraceContext(
        TraceContext{parent.traceID, parent.spanID, parent.traceFlags});
}

void
ConfigureTrace(const TraceConfig& config);

// Construct on the submitting worker. Storage propagates this parent with
// Folly RequestContext, including across lazy reads and executor handoffs.
class StorageTrace {
 public:
    StorageTrace(const char* name, const OwnedTraceContext& parent) noexcept;
    StorageTrace(const StorageTrace&) = delete;
    StorageTrace&
    operator=(const StorageTrace&) = delete;

    TraceContext&
    Context() {
        return context_;
    }

    SpanPtr
    Span() {
        return active_ ? active_->span.GetSpan() : nullptr;
    }

 private:
    struct Active {
        Active(const char* name, TraceContext& context);

        AutoSpan span;
        milvus_storage::tracing::ParentAttachment attachment;
    };

    OwnedTraceContext parent_;
    TraceContext context_;
    std::optional<Active> active_;
    NestedSpanGuard root_;
};

}  // namespace milvus::tracer
