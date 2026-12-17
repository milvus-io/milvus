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

#include <memory>
#include <optional>

#include <folly/io/async/Request.h>

#include "storage/LoadPriority.h"

namespace milvus {
class ThreadPool;

namespace storage {

// Bind the operation's priority and sequence to Folly tasks submitted in this scope and
// their synchronous descendants. A null context inherits a current binding,
// or starts a new sequence when there is none.
class ScopedLoadSequence {
 public:
    // Supply the destination for a batch to bind its queue group once.
    explicit ScopedLoadSequence(
        const OpContext* context,
        const ThreadPool* destination = nullptr,
        std::optional<proto::common::LoadPriority> configured = std::nullopt);

 private:
    // Keep the queue-private group alive while submitting. Captured Folly
    // contexts hold only weak references to avoid a cycle through the FIFO.
    std::shared_ptr<void> group_;
    std::optional<folly::ShallowCopyRequestContextScopeGuard> guard_;
};

}  // namespace storage
}  // namespace milvus
