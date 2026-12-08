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

#include "index/TantivyCacheUtils.h"

#include <limits>
#include "tantivy-wrapper.h"

namespace milvus::index {

TantivyRowCount::TantivyRowCount(
    std::shared_ptr<tantivy::TantivyIndexWrapper> reader)
    : reader_(std::move(reader)) {
}

folly::coro::Task<int64_t>
TantivyRowCount::Get(OpContext* ctx) {
    auto rows = cached_.load(std::memory_order_relaxed);
    if (rows < 0) {
        auto view = co_await reader_->PinViewAsync(ctx);
        rows = view.count();
        cached_.store(rows, std::memory_order_relaxed);
    }
    co_return rows;
}

void
ShareLegacyIndexScratch(const IndexCacheConfig& original,
                        IndexCacheConfig& reader,
                        IndexCacheConfig& host) {
    auto sum = [](int64_t a, int64_t b) {
        AssertInfo(
            a >= 0 && b >= 0 && a <= std::numeric_limits<int64_t>::max() - b,
            "legacy index loading scratch exceeds resource domain");
        return a + b;
    };
    auto groups = original.meta.loading_overhead_config.value_or(
        cachinglayer::LoadingOverheadConfig{});
    auto share_source_scratch = [&](std::optional<
                                        cachinglayer::
                                            LoadingOverheadGroupBinding>&
                                        binding,
                                    cachinglayer::LoadingOverheadDimension
                                        dimension,
                                    int64_t cachinglayer::ResourceUsage::*
                                        bytes) {
        // External policies cover only their original shared scratch. Keep
        // private reservations separate, even while waiting for the source lock.
        if (binding)
            return;
        const auto scratch = sum(original.loading_overhead.*bytes,
                                 original.shared_loading_overhead.*bytes);
        for (auto* config : {&reader, &host}) {
            config->loading_overhead.*bytes = 0;
            config->shared_loading_overhead.*bytes = scratch;
        }
        if (scratch > 0) {
            binding = cachinglayer::LoadingOverheadGroupBinding{
                cachinglayer::Manager::CreateLoadingOverheadGroup(
                    dimension,
                    cachinglayer::LoadingOverheadPolicy::Executor(1)),
                scratch};
        }
    };
    share_source_scratch(groups.memory,
                         cachinglayer::LoadingOverheadDimension::kMemory,
                         &cachinglayer::ResourceUsage::memory_bytes);
    share_source_scratch(groups.file,
                         cachinglayer::LoadingOverheadDimension::kFile,
                         &cachinglayer::ResourceUsage::file_bytes);
    for (auto* config : {&reader, &host})
        config->meta.loading_overhead_config = groups;
}

}  // namespace milvus::index
