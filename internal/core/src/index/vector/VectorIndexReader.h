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

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>
#include <variant>

#include "index/contracts/IIndex.h"
#include "index/contracts/query/IVectorReader.h"
#include "index/vector/KnowhereEngine.h"

namespace milvus::cachinglayer {
template <typename T>
class CacheSlot;
}

namespace milvus::index {

class VectorIndexReader;

/** @brief Owns a Knowhere handle and the metadata of one published version. */
class VectorIndex final : public IIndex,
                          public std::enable_shared_from_this<VectorIndex> {
 public:
    explicit VectorIndex(KnowhereEngine engine);
    explicit VectorIndex(std::shared_ptr<const KnowhereEngine> engine);
    /** @brief Own a cold engine slot; reader creation and metadata do no I/O. */
    VectorIndex(std::shared_ptr<cachinglayer::CacheSlot<KnowhereEngine>> slot,
                DataType physical_type,
                IndexType index_type,
                MetricType metric,
                std::optional<uint32_t> disk_ann_beamwidth = std::nullopt,
                IndexVersion index_version =
                    knowhere::Version::GetCurrentVersion().VersionNumber(),
                bool is_embedding_list = false);
    VectorIndex(uint32_t disk_ann_beamwidth, KnowhereEngine engine);
    VectorIndex(KnowhereEngine engine,
                int64_t logical_count,
                int64_t physical_count,
                knowhere::Json search_defaults);

    IndexMetadata
    Metadata() const override;
    IIndexReaderBasePtr
    CreateReader(milvus::OpContext* op_ctx) const override;
    void
    CancelWarmup() const override;

 private:
    friend class VectorIndexReader;
    enum class Backend {
        Memory,
        Disk,
    };

    struct CachedEngine {
        std::shared_ptr<cachinglayer::CacheSlot<KnowhereEngine>> slot;
        DataType physical_type;
        IndexType index_type;
        MetricType metric;
        IndexVersion index_version;
        bool is_embedding_list;
    };
    // Keeps the exact engine cell alive through a reader or iterator.
    std::shared_ptr<const KnowhereEngine>
    PinEngine(milvus::OpContext* op_ctx) const;

    std::variant<std::shared_ptr<const KnowhereEngine>, CachedEngine> engine_;
    Backend backend_{Backend::Memory};
    uint32_t disk_ann_beamwidth_{8};
    std::optional<int64_t> physical_count_;
    // Growing only: the frozen public row count this generation may answer
    // for. Sealed readers read their row domain from the immutable IdMap.
    int64_t logical_count_{0};
    std::optional<knowhere::Json> growing_search_defaults_;
};

class VectorIndexReader final : public IIndexReaderBase, public IVectorReader {
 public:
    // Nullable row mapping lives inside the engine's knowhere IdMap (#50524):
    // bitsets and result ids stay in the segment's logical row space and the
    // reader only exposes logical-row helpers.
    explicit VectorIndexReader(KnowhereEngine engine);

    VectorIndexReader(uint32_t disk_ann_beamwidth, KnowhereEngine engine);

    // A growing generation shares one live Add/Search engine -- including its
    // append-only IdMap -- but freezes the logical row prefix, the physical
    // vector count and growing search defaults at publication. The
    // query consumer may impose a shorter visible prefix.
    VectorIndexReader(KnowhereEngine engine,
                      int64_t logical_count,
                      int64_t physical_count,
                      knowhere::Json search_defaults);

    ~VectorIndexReader() override = default;

    ReaderCaps
    Caps() const override;

    Domain
    CoordDomain() const override;

    int64_t
    Count() const override;

    DataType
    ValueType() const override;

    void
    Prefetch() const override;

    void
    Search(const DatasetPtr& dataset,
           const VectorSearchParams& params,
           const BitsetView& bitset,
           SearchResult& result) const override;

    knowhere::expected<std::vector<knowhere::IndexNode::IteratorPtr>>
    Iterators(const DatasetPtr& dataset,
              const knowhere::Json& json,
              const BitsetView& bitset) const override;

    bool
    RefineEnabled() const override;

    bool
    SupportsFilterStrategy(knowhere::FilterStrategy strategy) const override;

    bool
    IsDiskIndex() const override;

    bool
    HasRawData() const override;

    std::vector<uint8_t>
    GetVector(const DatasetPtr& dataset) const override;

    std::unique_ptr<const knowhere::sparse::SparseRow<SparseValueType>[]>
    GetSparseVector(const DatasetPtr& dataset) const override;

    MetricType
    Metric() const override;

    IndexType
    KnowhereIndexType() const override;

    int64_t
    Dim() const override;

    knowhere::Json
    PrepareSearchParams(const VectorSearchParams& params) const override;

    bool
    HasValidData() const override;

    int64_t
    ValidCount() const override;

    bool
    IsRowValid(int64_t logical_offset) const override;

    void
    ApplyValidDataByRange(int64_t logical_offset,
                          int64_t count,
                          TargetBitmapView valid_result) const override;

    void
    ApplyValidDataByOffsets(const int64_t* offsets,
                            int64_t count,
                            TargetBitmapView valid_result) const override;

    knowhere::expected<knowhere::DataSetPtr>
    CalcDistByIDs(const knowhere::DataSetPtr& query_dataset,
                  const BitsetView& bitset,
                  const int64_t* labels,
                  size_t labels_len,
                  bool is_cosine) const override;

    std::pair<std::vector<uint8_t>, std::vector<size_t>>
    GetEmbListByIds(const DatasetPtr& dataset,
                    const std::string& metric_type) const override;

 private:
    friend class VectorIndex;
    VectorIndexReader(std::shared_ptr<const VectorIndex> index,
                      milvus::OpContext* op_ctx);

    using Backend = VectorIndex::Backend;

    static constexpr std::array<const char*, 5> kGrowingQueryOverrides = {
        "radius",
        "range_filter",
        "drop_ratio_search",
        "dim_max_score_ratio",
        "skip_refine"};

    bool
    IsGrowingGeneration() const;

    VectorSearchParams
    EffectiveSearchParams(const KnowhereEngine& engine,
                          const VectorSearchParams& params) const;

    void
    FillEmptySearchResult(const KnowhereEngine& engine,
                          const DatasetPtr& dataset,
                          const VectorSearchParams& params,
                          SearchResult& result) const;

    void
    SearchMemory(const KnowhereEngine& engine,
                 const DatasetPtr& dataset,
                 const VectorSearchParams& params,
                 const BitsetView& bitset,
                 milvus::OpContext* op_ctx,
                 SearchResult& result) const;

    void
    SearchDisk(const KnowhereEngine& engine,
               const DatasetPtr& dataset,
               const VectorSearchParams& params,
               const BitsetView& bitset,
               milvus::OpContext* op_ctx,
               SearchResult& result) const;

    BitsetView
    BoundSearchBitset(const BitsetView& bitset, TargetBitmap& storage) const;

    BitsetView
    BoundIteratorBitset(const BitsetView& bitset) const;

    // A growing generation must not serve a row only a newer generation
    // covers, so every id-addressed operation is clipped to the frozen
    // logical prefix.
    void
    ValidateGenerationIds(const KnowhereEngine& engine,
                          const DatasetPtr& dataset,
                          const char* operation) const;

    void
    ValidateGenerationIds(const KnowhereEngine& engine,
                          const int64_t* ids,
                          size_t count,
                          const char* operation) const;

    bool
    IsEmptyEngine(const KnowhereEngine& engine) const;

    const std::shared_ptr<const KnowhereEngine>&
    GetEngine() const {
        std::call_once(engine_once_,
                       [this] { engine_ = index_->PinEngine(op_ctx_); });
        return engine_;
    }

    std::shared_ptr<const VectorIndex> index_;
    milvus::OpContext* const op_ctx_;
    mutable std::once_flag engine_once_;
    mutable std::shared_ptr<const KnowhereEngine> engine_;
};

}  // namespace milvus::index
