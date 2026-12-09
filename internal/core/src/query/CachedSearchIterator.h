// Copyright (C) 2019-2024 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <queue>
#include <string>
#include <utility>
#include <vector>

#include "cachinglayer/CacheSlot.h"
#include "common/BitsetView.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/StructElementOffsets.h"
#include "common/Types.h"
#include "common/protobuf_utils.h"
#include "index/VectorIndex.h"
#include "knowhere/dataset.h"
#include "knowhere/index/index_node.h"
#include "mmap/ChunkedColumnInterface.h"
#include "query/helper.h"
#include "segcore/ConcurrentVector.h"

namespace milvus::query {

// Resolves the primary key of the row at a given logical row offset. Used to
// make SearchIterator pagination deterministic across equal-distance ties: rows
// (or elements on element-level searches) tied at a page boundary are ordered
// by (pk[, elem_idx]) and the continuation cursor carries the last returned key.
// Returns nullopt when the pk cannot be resolved (e.g. padding rows).
using PkAccessor = std::function<std::optional<PkType>(int64_t)>;

// This class is used to cache the search results from Knowhere
// search iterators and filter the results based on the last_bound,
// radius and range_filter.
// It provides a number of constructors to support different scenarios,
// including growing/sealed, with/without index.
//
// It does not care about TopK in search_info
// The topk in SearchResult will be set to the batch_size for compatibility
//
// TODO: introduce the pool of results in the near future
// TODO: replace VectorIterator class
class CachedSearchIterator {
 public:
    // For sealed segment with vector index
    CachedSearchIterator(const milvus::index::VectorIndex& index,
                         const knowhere::DataSetPtr& dataset,
                         const SearchInfo& search_info,
                         const BitsetView& bitset,
                         milvus::OpContext* op_context = nullptr,
                         PkAccessor pk_accessor = nullptr);

    // For growing segment with chunked data, BF.
    //
    // `chunks` must be the SAME snapshot the caller is scanning through. A
    // growing column's chunks can be reclaimed by try_remove_chunks at any
    // moment once the interim index owns the raw data, and reading the live
    // container instead would either trip its bounds assertion (after a
    // reclaim) or read a generation this iterator never pinned.
    //
    // `element_nullable`: element-level search on an element-nullable
    // VECTOR_ARRAY, whose rows store only valid vectors.
    CachedSearchIterator(const dataset::SearchDataset& dataset,
                         const segcore::VectorBase* vec_data,
                         const ChunkSnapshot& chunks,
                         const int64_t row_count,
                         const SearchInfo& search_info,
                         const std::map<std::string, std::string>& index_info,
                         const BitsetView& bitset,
                         const milvus::DataType& data_type,
                         bool element_nullable = false,
                         PkAccessor pk_accessor = nullptr);

    // For sealed segment with chunked data, BF
    CachedSearchIterator(ChunkedColumnInterface* column,
                         const dataset::SearchDataset& dataset,
                         const SearchInfo& search_info,
                         const std::map<std::string, std::string>& index_info,
                         const BitsetView& bitset,
                         const milvus::DataType& data_type,
                         milvus::OpContext* op_context = nullptr,
                         PkAccessor pk_accessor = nullptr);

    // This method fetches the next batch of search results based on the provided search information
    // and updates the search_result object with the new batch of results.
    void
    NextBatch(const SearchInfo& search_info, SearchResult& search_result);

    // Disable copy and move
    CachedSearchIterator(const CachedSearchIterator&) = delete;
    CachedSearchIterator&
    operator=(const CachedSearchIterator&) = delete;
    CachedSearchIterator(CachedSearchIterator&&) = delete;
    CachedSearchIterator&
    operator=(CachedSearchIterator&&) = delete;

 private:
    using DisIdPair = std::pair<float, int64_t>;
    using IterIdx = size_t;
    using IterIdDisIdPair = std::pair<IterIdx, DisIdPair>;
    struct ChunkSearchData {
        dataset::RawDataset raw_data;
        BitsetView bitset;
    };
    using GetChunkDataFunc = std::function<ChunkSearchData(int64_t, int64_t)>;

    // used only for sealed segment with chunked data
    std::vector<milvus::cachinglayer::PinWrapper<const void*>> pin_wrappers_;
    // used only for growing segment with VECTOR_ARRAY element-level search:
    // knowhere needs a contiguous flat buffer, but growing stores each row as
    // a separate VectorArray with its own backing allocation, so we flatten
    // per-chunk here and keep the buffers alive alongside the iterators.
    std::vector<std::unique_ptr<uint8_t[]>> chunk_buffers_;
    // Growing element-nullable VECTOR_ARRAY: physical-to-logical element ids
    // per range, referenced by the chunk iterators' bitsets.
    std::vector<std::vector<int32_t>> element_id_buffers_;
    int64_t batch_size_ = 0;
    std::vector<knowhere::IndexNode::IteratorPtr> iterators_;
    // Resolves the primary key of a candidate row (logical row offset). Null
    // when the caller cannot provide pks; equal-distance ties then keep the
    // legacy strict `dist > last_bound` behavior.
    PkAccessor pk_lookup_ = nullptr;
    // Present for element-level (ArrayOfVector) searches: maps Knowhere's
    // element offset to (doc_id, elem_idx) before invoking pk_lookup_.
    std::shared_ptr<const milvus::IStructElementOffsets>
        struct_element_offsets_ = nullptr;
    int8_t sign_ = 1;
    size_t num_chunks_ = 1;
    size_t nq_ = 0;

    // Tie-break key within an equal-distance group: (pk, elem_idx). For
    // row-level searches elem_idx is -1; for element-level searches elem_idx is
    // the non-negative element index within the parent row.
    struct TieBreakKey {
        PkType pk;
        int32_t elem_idx = -1;
    };

    // Decodes the wire-encoded continuation primary key
    // (INT64 -> 8-byte big-endian; VARCHAR/String -> raw bytes).
    static std::optional<PkType>
    DecodePkValue(const std::optional<std::string>& raw,
                  const std::optional<milvus::DataType>& pk_type);

    // Lexicographic comparison of two primary keys (int64 or string).
    // Returns -1/0/1.
    static int
    ComparePk(const PkType& lhs, const PkType& rhs);

    // Total-order comparison of two tie-break keys by (pk, elem_idx).
    // Returns -1/0/1.
    static int
    CompareTieBreakKey(const TieBreakKey& lhs, const TieBreakKey& rhs);

    // Decodes the continuation tie-break key from SearchIteratorV2Info. For
    // element-level searches, requires last_element_index so sibling elements
    // of the same row are never conflated.
    std::optional<TieBreakKey>
    DecodeLastTieBreakKey(const SearchIteratorV2Info& info) const;

    // Resolves the tie-break key for a candidate offset (element offset when
    // struct_element_offsets_ is set; logical row offset otherwise).
    std::optional<TieBreakKey>
    LookupTieBreakKey(int64_t offset) const;

    struct IterIdDisIdPairComparator {
        bool
        operator()(const IterIdDisIdPair& lhs, const IterIdDisIdPair& rhs) {
            if (lhs.second.first == rhs.second.first) {
                return lhs.second.second > rhs.second.second;
            }
            return lhs.second.first > rhs.second.first;
        }
    };
    std::vector<std::priority_queue<IterIdDisIdPair,
                                    std::vector<IterIdDisIdPair>,
                                    IterIdDisIdPairComparator>>
        chunked_heaps_;
    // Lookahead and overflow tie-group candidates already pulled from
    // iterators_ during an earlier NextBatch() on the same instance, kept in
    // (dist, pk[, elem_idx]) order per query_idx.
    std::vector<std::vector<DisIdPair>> buffered_results_;

    inline bool
    IsValid(const DisIdPair& result,
            const std::optional<float>& last_bound,
            const std::optional<TieBreakKey>& last_key,
            const std::optional<float>& radius,
            const std::optional<float>& range_filter) {
        const float dist = result.first;
        if (std::isnan(dist)) {
            return false;
        }
        bool is_valid = true;
        if (last_bound.has_value()) {
            if (dist > last_bound.value()) {
                is_valid = true;
            } else if (dist == last_bound.value()) {
                // Rows/elements tied at the page boundary distance: keep only
                // items whose (pk[, elem_idx]) is greater than the cursor's, so
                // each tied item is returned exactly once across pages. Without
                // a complete continuation key or pk accessor, tie identity is
                // unknown, so keep the legacy strict behavior (dist >
                // last_bound) and drop the tied item.
                if (!last_key.has_value() || !pk_lookup_) {
                    is_valid = false;
                } else {
                    auto key = LookupTieBreakKey(result.second);
                    is_valid = key.has_value() &&
                               CompareTieBreakKey(*key, *last_key) > 0;
                }
            } else {
                is_valid = false;
            }
        }

        if (!is_valid) {
            return false;
        }

        if (!radius.has_value()) {
            return true;
        }

        if (!range_filter.has_value()) {
            return is_valid && dist < radius.value();
        }

        return is_valid && dist < radius.value() &&
               dist >= range_filter.value();
    }

    inline DisIdPair
    ConvertIteratorResult(const std::pair<int64_t, float>& iter_rst) {
        DisIdPair rst;
        rst.first = iter_rst.second * sign_;
        rst.second = iter_rst.first;
        return rst;
    }

    inline std::optional<float>
    ConvertIncomingDistance(std::optional<float> dist) {
        if (dist.has_value()) {
            dist = dist.value() * sign_;
        }
        return dist;
    }

    std::optional<DisIdPair>
    GetNextValidResult(size_t iterator_idx,
                       const std::optional<float>& last_bound,
                       const std::optional<TieBreakKey>& last_key,
                       const std::optional<float>& radius,
                       const std::optional<float>& range_filter);

    void
    MergeChunksResults(size_t query_idx,
                       const std::optional<float>& last_bound,
                       const std::optional<TieBreakKey>& last_key,
                       const std::optional<float>& radius,
                       const std::optional<float>& range_filter,
                       std::vector<DisIdPair>& rst);

    void
    ValidateSearchInfo(const SearchInfo& search_info);

    std::vector<DisIdPair>
    GetBatchedNextResults(size_t query_idx, const SearchInfo& search_info);

    void
    WriteSingleQuerySearchResult(SearchResult& search_result,
                                 const size_t idx,
                                 std::vector<DisIdPair>& rst,
                                 const int64_t round_decimal);

    void
    Init(const SearchInfo& search_info);

    void
    AppendChunkIterators(const dataset::SearchDataset& dataset,
                         const SearchInfo& search_info,
                         const std::map<std::string, std::string>& index_info,
                         const dataset::RawDataset& raw_data,
                         const BitsetView& bitset,
                         const milvus::DataType& data_type);

    // must call get_chunk_data from chunk 0 to chunk num_chunks_ - 1 in order.
    void
    InitializeChunkedIterators(
        const dataset::SearchDataset& dataset,
        const SearchInfo& search_info,
        const std::map<std::string, std::string>& index_info,
        const BitsetView& bitset,
        const milvus::DataType& data_type,
        const GetChunkDataFunc& get_chunk_data);
};
}  // namespace milvus::query
