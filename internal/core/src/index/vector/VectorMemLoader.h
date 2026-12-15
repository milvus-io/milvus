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

#include <string_view>
#include <optional>
#include <utility>

#include "index/Families.h"
#include "index/IndexLoader.h"
#include "index/IndexLoadInput.h"
#include "index/contracts/IIndex.h"
#include "storage/artifact/FileSource.h"
#include "storage/artifact/LoadOptions.h"

namespace milvus::index {

class KnowhereEngine;

/**
 * @brief Loads in-memory Knowhere engines from legacy artifacts.
 *
 * Materialized loads populate a BinarySet; mmap loads stream ordered engine
 * entries to a local file, or one supported sealed entry into Device DAX.
 * Embedding-list sidecars and validity remain
 * separate. Load transfers the source and fixed load options to the engine slot.
 */
class VectorMemLoader final : public IndexLoader {
 public:
    static constexpr std::string_view kFamily = families::kVectorMem;

    /** @brief Derive capabilities from runtime parameters without I/O. */
    static ReaderCaps
    DeriveCaps(const Config& index_meta);

    /**
     * @brief Validate legacy entry inventory and runtime vector parameters.
     * @param source Opened storage source owned by the resulting loader.
     * @param options Fixed load options without a retained operation context.
     * @return A ready loader with prepared family metadata.
     */
    static folly::coro::Task<std::unique_ptr<IndexLoader>>
    Create(OpenedIndexSource source, storage::LoadOptions options);

    /** @copydoc IndexLoader::Load */
    IndexPtr
    Load(milvus::OpContext* context, const IndexCacheConfig& cache) override;

 private:
    std::optional<LegacyIndexSource> source_;
    // Retained options never keep the Create caller's op_ctx.
    storage::LoadOptions options_;
    bool use_dax_{false};

    VectorMemLoader(LegacyIndexSource source, storage::LoadOptions options)
        : source_(std::move(source)), options_(std::move(options)) {
    }

    /**
     * @brief Populate Knowhere from buffers, an mmap file, or DAX and load its
     * sidecars.
     * @note Runs inside RunLegacyLoad; the executor is borrowed until completion.
     */
    static folly::coro::Task<std::unique_ptr<KnowhereEngine>>
    LoadEngine(storage::FileSource& source,
               const storage::LoadOptions& opts,
               bool use_async,
               folly::Executor* executor,
               bool use_dax);
};

}  // namespace milvus::index
