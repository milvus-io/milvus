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
#include "index/IndexLoadPlan.h"
#include "storage/IndexEntryFormat.h"
#include "index/contracts/IIndex.h"
#include "storage/artifact/FileSource.h"
#include "storage/artifact/LoadOptions.h"

namespace milvus::index {

template <typename T>
struct InvertedIndexStorage;

/**
 * @brief Loads inverted readers from legacy or packed V3 artifacts.
 *
 * Owns the opened source and fixed load options; each Load creates a new reader.
 */
class InvertedIndexLoader final : public IndexLoader {
 public:
    static constexpr std::string_view kFamily = families::kInverted;

    /** @brief Derive capabilities from runtime parameters without I/O. */
    static ReaderCaps
    DeriveCaps(const Config& index_meta);

    /**
     * @brief Check whether persisted nested metadata matches runtime params
     * without loading payloads.
     */
    static folly::coro::Task<bool>
    CheckNestedCompatible(const OpenedIndexSource& source,
                          const Config& params);

    /**
     * @brief Validate runtime parameters and legacy inventory; packed targets
     * await Load.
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
    friend struct LoaderTestAccess;

    std::optional<OpenedIndexSource> source_;
    // Retained options never keep the Create caller's op_ctx.
    storage::LoadOptions options_;
    int64_t legacy_sidecar_bytes_{0};
    bool legacy_has_nulls_{false};

    InvertedIndexLoader(OpenedIndexSource source, storage::LoadOptions options)
        : source_(std::move(source)), options_(std::move(options)) {
    }

    template <typename T>
    IndexPtr
    LoadTyped(milvus::OpContext* context, const IndexCacheConfig& cache);

    template <typename T>
    IndexPtr
    LoadLegacySplit(milvus::OpContext* context,
                    const IndexCacheConfig& cache,
                    IndexMetadata metadata);

    template <typename T>
    IndexPtr
    LoadPackedSplit(milvus::OpContext* context,
                    const IndexCacheConfig& cache,
                    IndexMetadata metadata);

    template <typename T>
    static folly::coro::Task<std::unique_ptr<InvertedIndexStorage<T>>>
    LoadStorage(OpenedIndexSource& source,
                const storage::LoadOptions& options,
                milvus::OpContext* context);

    /**
     * @brief Allocate payload destinations and state for one packed Load.
     * @note Does not read payloads. RunPackedIndexLoad owns cleanup until commit.
     */
    static IndexLoadPlan
    PlanPacked(const storage::IndexEntryDirectory& directory,
               const nlohmann::json& metadata,
               const storage::LoadOptions& opts);
};

}  // namespace milvus::index
