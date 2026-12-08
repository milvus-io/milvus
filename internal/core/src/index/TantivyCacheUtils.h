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

#include <atomic>
#include <memory>
#include "index/IndexCacheConfig.h"

namespace milvus::tantivy {
struct TantivyIndexWrapper;
}

namespace milvus::index {

/** @brief Retains a generation's wrapper and validated count, never a reader pin. */
class TantivyRowCount {
 public:
    explicit TantivyRowCount(
        std::shared_ptr<tantivy::TantivyIndexWrapper> reader);
    // Concurrent estimates may repeat a lookup; failed lookups are not cached.
    folly::coro::Task<int64_t>
    Get(OpContext* ctx);

 private:
    std::shared_ptr<tantivy::TantivyIndexWrapper> reader_;
    std::atomic<int64_t> cached_{-1};
};

// The source lock must cover both decoders' scratch lifetime. External groups
// retain their original private/shared split; unbound dimensions share one unit.
void
ShareLegacyIndexScratch(const IndexCacheConfig& original,
                        IndexCacheConfig& reader,
                        IndexCacheConfig& host);

}  // namespace milvus::index
