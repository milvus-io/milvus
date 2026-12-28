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

#include "common/StorageTrace.h"

#include <folly/io/async/Request.h>
#include <opentelemetry/trace/provider.h>

#include <mutex>
#include <shared_mutex>

#include "log/Log.h"

namespace milvus::tracer {
// milvus-common 5555ae1 exports this TLS slot, but SetRootSpan and
// CloseRootSpan both skip restoration if tracing is disabled mid-request.
// Restore the slot unconditionally, including on reused pool threads.
extern thread_local SpanPtr local_span;

namespace {
namespace tracing = milvus_storage::tracing;
std::shared_mutex provider_mutex;
}  // namespace

void
ConfigureTrace(const TraceConfig& config) {
    // Release the old provider on the config thread, outside both the SDK's
    // provider lock and our own lock. Its destructor can wait for export.
    tracing::ProviderPtr previous;
    std::unique_lock lock(provider_mutex);
    previous = trace::Provider::GetTracerProvider();
    initTelemetry(config);
    auto result = tracing::SetTracerProvider(
        IsTraceEnabled() ? trace::Provider::GetTracerProvider() : nullptr);
    if (result != tracing::TraceConfigResult::kOk) {
        tracing::SetTracerProvider(nullptr);
        LOG_WARN("Failed to configure Storage tracing, result={}",
                 static_cast<int>(result));
    }
}

StorageTrace::Active::Active(const char* name, TraceContext& context)
    : span(name, &context),
      attachment(tracing::AttachParent(
          tracing::TraceParent(span.GetSpan()->GetContext()))) {
}

StorageTrace::StorageTrace(const char* name,
                           const OwnedTraceContext& parent) noexcept
    : parent_(parent),
      // milvus-common starts a new root for null pointers. Zero IDs instead
      // select its no-op span and mask any enclosing Storage parent.
      context_{
          parent_.trace_id.data(), parent_.span_id.data(), parent_.trace_flags},
      root_(local_span, nullptr) {
    // Even without an attachment, callees can install temporary TLS roots.
    if ((!parent.HasValue() || !IsTraceEnabled()) &&
        !folly::RequestContext::try_get()) {
        return;
    }
    try {
        std::shared_lock lock(provider_mutex);
        active_.emplace(name, context_);
        local_span = active_->span.GetSpan();
    } catch (...) {
        // Optional tracing must not fail the storage operation.
        LOG_WARN("Failed to attach Storage trace context");
    }
}

}  // namespace milvus::tracer
