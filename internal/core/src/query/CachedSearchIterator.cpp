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

#include <math.h>
#include <algorithm>
#include <exception>
#include <iterator>
#include <limits>
#include <memory>
#include <numeric>

#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FastMem.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Utils.h"
#include "common/VectorArray.h"
#include "exec/operator/Utils.h"
#include "index/Utils.h"
#include "index/vector/RangeSearchParams.h"
#include "knowhere/expected.h"
#include "mmap/ChunkStorage.h"
#include "nlohmann/json.hpp"
#include "query/CachedSearchIterator.h"
#include "query/SearchBruteForce.h"
#include "query/Utils.h"
#include "query/helper.h"
#include "segcore/ConcurrentVector.h"

namespace milvus::query {

// For sealed segment with vector index
CachedSearchIterator::CachedSearchIterator(
    const milvus::index::IVectorReader& reader,
    const knowhere::DataSetPtr& query_ds,
    const SearchInfo& search_info,
    const BitsetView& bitset,
    PkAccessor pk_accessor)
    : pk_lookup_(std::move(pk_accessor)) {
    if (query_ds == nullptr) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Query dataset is nullptr, cannot initialize iterator");
    }
    auto offsets =
        query_ds->Get<const size_t*>(knowhere::meta::EMB_LIST_OFFSET);
    if (offsets != nullptr) {
        nq_ = query_ds->Get<int64_t>(knowhere::meta::NQ);
        AssertInfo(nq_ > 0, "embedding list query count is missing");
        auto total_vectors = static_cast<size_t>(query_ds->GetRows());
        AssertInfo(offsets[nq_] == total_vectors,
                   "embedding list query offsets are inconsistent with "
                   "flattened rows: nq={}, terminal_offset={}, rows={}",
                   nq_,
                   offsets[nq_],
                   total_vectors);
    } else {
        nq_ = query_ds->GetRows();
    }
    Init(search_info);

    auto search_params = milvus::exec::ProjectVectorSearchParams(search_info);
    auto search_json = reader.PrepareSearchParams(search_params);
    index::CheckAndUpdateKnowhereRangeSearchParam(
        search_params, batch_size_, reader.Metric(), search_json);

    auto expected_iterators = reader.Iterators(query_ds, search_json, bitset);
    if (expected_iterators.has_value()) {
        iterators_ = std::move(expected_iterators.value());
    } else {
        // Route the knowhere status through the shared mapper so the
        // retriability verdict survives (e.g. malloc_error -> retriable
        // MemAllocateFailed) instead of collapsing to UnexpectedError.
        ThrowInfo(KnowhereStatusToErrorCode(expected_iterators.error()),
                  "Failed to create iterators from index: {}",
                  expected_iterators.what());
    }
}

void
CachedSearchIterator::AppendChunkIterators(
    const dataset::SearchDataset& query_ds,
    const SearchInfo& search_info,
    const std::map<std::string, std::string>& index_info,
    const dataset::RawDataset& raw_data,
    const BitsetView& bitset,
    const milvus::DataType& data_type) {
    auto expected_iterators = GetBruteForceSearchIterators(
        query_ds, raw_data, search_info, index_info, bitset, data_type);
    if (expected_iterators.has_value()) {
        auto& chunk_iterators = expected_iterators.value();
        iterators_.insert(iterators_.end(),
                          std::make_move_iterator(chunk_iterators.begin()),
                          std::make_move_iterator(chunk_iterators.end()));
        ++num_chunks_;
        return;
    }
    // Route the knowhere status through the shared mapper so the retriability
    // verdict survives (e.g. malloc_error -> retriable MemAllocateFailed)
    // instead of collapsing to UnexpectedError.
    ThrowInfo(KnowhereStatusToErrorCode(expected_iterators.error()),
              "Failed to create brute-force iterators: {}",
              expected_iterators.what());
}

void
CachedSearchIterator::InitializeChunkedIterators(
    const dataset::SearchDataset& query_ds,
    const SearchInfo& search_info,
    const std::map<std::string, std::string>& index_info,
    const BitsetView& bitset,
    const milvus::DataType& data_type,
    const GetChunkDataFunc& get_chunk_data) {
    int64_t offset = 0;
    chunked_heaps_.resize(nq_);
    const auto source_chunks = num_chunks_;
    num_chunks_ = 0;
    for (int64_t chunk_id = 0; chunk_id < static_cast<int64_t>(source_chunks);
         ++chunk_id) {
        auto chunk = get_chunk_data(chunk_id, offset);
        AppendChunkIterators(query_ds,
                             search_info,
                             index_info,
                             chunk.raw_data,
                             chunk.bitset,
                             data_type);
        offset += chunk.raw_data.num_raw_data;
    }
}

// For growing segment with chunked data, BF
CachedSearchIterator::CachedSearchIterator(
    const dataset::SearchDataset& query_ds,
    const segcore::VectorBase* vec_data,
    const ChunkSnapshot& chunks,
    const int64_t row_count,
    const SearchInfo& search_info,
    const std::map<std::string, std::string>& index_info,
    const BitsetView& bitset,
    const milvus::DataType& data_type,
    bool element_nullable,
    PkAccessor pk_accessor)
    : pk_lookup_(std::move(pk_accessor)) {
    if (vec_data == nullptr) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Vector data is nullptr, cannot initialize iterator");
    }

    if (row_count <= 0) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Number of rows is 0, cannot initialize iterator");
    }

    const int64_t vec_size_per_chunk = vec_data->get_size_per_chunk();
    const int64_t source_chunks = upper_div(row_count, vec_size_per_chunk);
    nq_ = query_ds.num_queries;
    Init(search_info);

    // VECTOR_ARRAY element-level search: growing stores one VectorArrayView
    // per chunk slot, so we must flatten each chunk into a contiguous buffer
    // that Knowhere can read.
    // struct_element_offsets_ != nullptr is the element-level signal (multi-search-
    // multi emb-list iterator is rejected upstream, so we don't branch on
    // it here).
    const bool is_element_level =
        search_info.struct_element_offsets_ != nullptr;
    const auto* vector_array_column =
        is_element_level
            ? dynamic_cast<const segcore::ConcurrentVector<VectorArray>*>(
                  vec_data)
            : nullptr;
    AssertInfo(!is_element_level || vector_array_column != nullptr,
               "element-level growing iterator requires VECTOR_ARRAY storage");
    if (is_element_level) {
        chunk_buffers_.reserve(source_chunks);
    }
    const bool has_element_id_mapping = is_element_level && element_nullable;

    iterators_.reserve(nq_ * source_chunks);
    chunked_heaps_.resize(nq_);
    num_chunks_ = 0;
    const auto& offset_mapping = vec_data->get_offset_mapping();
    const bool has_offset_mapping = offset_mapping.IsEnabled() &&
                                    !is_element_level &&
                                    data_type != DataType::VECTOR_ARRAY;
    int64_t element_offset = 0;
    int64_t logical_element_offset = 0;

    for (int64_t chunk_id = 0; chunk_id < source_chunks; ++chunk_id) {
        // Read through the caller's snapshot, not the live container: the
        // generation behind `chunks` is pinned and cannot be reclaimed under
        // us. There is no PinWrapper here (unlike the sealed path) because the
        // snapshot itself is the pin, and the caller holds it for at least as
        // long as this iterator lives.
        const void* chunk_data = vec_data->get_chunk_data(chunks, chunk_id);
        const int64_t row_begin = chunk_id * vec_size_per_chunk;
        const int64_t row_end =
            std::min(row_count, (chunk_id + 1) * vec_size_per_chunk);
        auto range_begin = row_begin;
        while (range_begin < row_end) {
            int64_t chunk_size = row_end - range_begin;
            const void* range_data = chunk_data;
            OffsetMappingIdView id_view;
            if (has_offset_mapping) {
                id_view = offset_mapping.GetPhysicalToLogicalIds(range_begin,
                                                                 chunk_size);
                AssertInfo(!id_view.empty(),
                           "empty id map view for non-empty BF iterator range");
                chunk_size = id_view.count;
                range_data = AdvanceVectorDataPointer(chunk_data,
                                                      data_type,
                                                      query_ds.dim,
                                                      range_begin - row_begin);
            }
            auto chunk_bitset = AttachOffsetMappingIds(bitset, id_view);

            dataset::RawDataset raw_data;
            if (!is_element_level) {
                raw_data = {range_begin, query_ds.dim, chunk_size, range_data};
            } else {
                auto flat = FlattenVectorArrayRows(
                    static_cast<const VectorArrayView*>(range_data),
                    chunk_size,
                    false);
                const void* flat_data = flat.payload.get();
                raw_data = {element_offset,
                            query_ds.dim,
                            flat.element_count,
                            flat_data};
                element_offset += flat.element_count;
                chunk_buffers_.emplace_back(std::move(flat.payload));
                if (has_element_id_mapping) {
                    auto& ids = element_id_buffers_.emplace_back();
                    ids.reserve(flat.element_count);
                    logical_element_offset += AppendVectorArrayElementIds(
                        static_cast<const VectorArrayView*>(range_data),
                        chunk_size,
                        logical_element_offset,
                        ids);
                    AssertInfo(
                        static_cast<int64_t>(ids.size()) == flat.element_count,
                        "element id map has {} ids, expected {}",
                        ids.size(),
                        flat.element_count);
                    chunk_bitset = AttachOffsetMappingIds(
                        bitset,
                        OffsetMappingIdView{ids.data(),
                                            static_cast<int64_t>(ids.size())});
                }
            }
            AppendChunkIterators(query_ds,
                                 search_info,
                                 index_info,
                                 raw_data,
                                 chunk_bitset,
                                 data_type);
            range_begin += chunk_size;
        }
    }
}

// For sealed segment with chunked data, BF
CachedSearchIterator::CachedSearchIterator(
    ChunkStorage* column,
    const dataset::SearchDataset& query_ds,
    const SearchInfo& search_info,
    const std::map<std::string, std::string>& index_info,
    const BitsetView& bitset,
    const milvus::DataType& data_type,
    milvus::OpContext* op_context,
    PkAccessor pk_accessor)
    : pk_lookup_(std::move(pk_accessor)) {
    if (column == nullptr) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Column is nullptr, cannot initialize iterator");
    }

    column->Prepare(op_context);
    num_chunks_ = column->num_chunks();
    nq_ = query_ds.num_queries;
    Init(search_info);

    iterators_.reserve(nq_ * num_chunks_);
    pin_wrappers_.reserve(num_chunks_);

    InitializeChunkedIterators(
        query_ds,
        search_info,
        index_info,
        bitset,
        data_type,
        [this, op_context, column, &query_ds, &search_info, &bitset](
            int64_t chunk_id, int64_t physical_begin) {
            auto pw = column->DataOfChunk(op_context, chunk_id)
                          .transform<const void*>([](const auto& x) {
                              return static_cast<const void*>(x);
                          });
            int64_t chunk_size = column->chunk_row_nums(chunk_id);
            const auto& offset_mapping = column->GetOffsetMapping();
            const bool has_offset_mapping =
                offset_mapping.IsEnabled() &&
                search_info.struct_element_offsets_ == nullptr;
            if (has_offset_mapping) {
                chunk_size = column->GetValidCountInChunk(chunk_id);
            }
            // For element-level search on vector array field, chunk_size
            // must be the element count in this chunk, not the row count.
            bool element_nullable = false;
            if (search_info.struct_element_offsets_ != nullptr) {
                auto elem_offsets_pw =
                    column->VectorArrayOffsets(op_context, chunk_id);
                chunk_size = elem_offsets_pw.get()[chunk_size];
                auto chunk_pw = column->GetChunk(op_context, chunk_id);
                element_nullable =
                    static_cast<VectorArrayChunk*>(chunk_pw.get())
                        ->IsElementNullable();
            }
            // pw guarantees chunk_data is kept alive.
            auto chunk_data = pw.get();
            pin_wrappers_.emplace_back(std::move(pw));
            BitsetView chunk_bitset = bitset;
            if (has_offset_mapping) {
                chunk_bitset = AttachOffsetMappingIds(
                    bitset,
                    offset_mapping.GetPhysicalToLogicalIds(physical_begin,
                                                           chunk_size));
            } else if (element_nullable) {
                // The chunk stores only valid vectors; map them to logical
                // element ids. The ids live on the column.
                column->BuildElementPhysicalToLogicalIds(op_context);
                auto id_view = column->GetElementPhysicalToLogicalIds(chunk_id);
                AssertInfo(id_view.count == chunk_size,
                           "element id map of chunk {} has {} ids, expected "
                           "{}",
                           chunk_id,
                           id_view.count,
                           chunk_size);
                chunk_bitset = AttachOffsetMappingIds(bitset, id_view);
            }
            return ChunkSearchData{
                {physical_begin, query_ds.dim, chunk_size, chunk_data},
                chunk_bitset};
        });
}

void
CachedSearchIterator::NextBatch(const SearchInfo& search_info,
                                SearchResult& search_result) {
    if (iterators_.empty()) {
        return;
    }

    if (iterators_.size() != nq_ * num_chunks_) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Iterator size mismatch, expect %d, but got %d",
                  nq_ * num_chunks_,
                  iterators_.size());
    }

    ValidateSearchInfo(search_info);

    search_result.total_nq_ = nq_;
    search_result.unity_topK_ = batch_size_;
    search_result.seg_offsets_.resize(nq_ * batch_size_);
    search_result.distances_.resize(nq_ * batch_size_);

    for (size_t query_idx = 0; query_idx < nq_; ++query_idx) {
        auto rst = GetBatchedNextResults(query_idx, search_info);
        WriteSingleQuerySearchResult(search_result, query_idx, rst);
    }
}

void
CachedSearchIterator::ValidateSearchInfo(const SearchInfo& search_info) {
    if (!search_info.iterator_v2_info_.has_value()) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Iterator v2 SearchInfo is not set");
    }

    const auto& iterator_v2_info = search_info.iterator_v2_info_.value();
    if (iterator_v2_info.batch_size != batch_size_) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Batch size mismatch, expect %d, but got %d",
                  batch_size_,
                  iterator_v2_info.batch_size);
    }
}

std::optional<CachedSearchIterator::DisIdPair>
CachedSearchIterator::GetNextValidResult(
    const size_t iterator_idx,
    const std::optional<float>& last_bound,
    const std::optional<TieBreakKey>& last_key,
    const std::optional<float>& radius,
    const std::optional<float>& range_filter) {
    auto& iterator = iterators_[iterator_idx];
    while (true) {
        auto has_next = iterator->HasNext();
        if (!has_next.has_value()) {
            // knowhere already classified this (OOM, disk read); route it
            // through the mapper so a transient failure stays retriable
            // instead of collapsing into UnexpectedError(2001).
            ThrowInfo(KnowhereStatusToErrorCode(has_next.error()),
                      "knowhere iterator HasNext failed: {}",
                      has_next.what());
        }
        if (!has_next.value()) {
            break;
        }
        auto next = iterator->Next();
        if (!next.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(next.error()),
                      "knowhere iterator Next failed: {}",
                      next.what());
        }
        auto result = ConvertIteratorResult(next.value());
        if (IsValid(result, last_bound, last_key, radius, range_filter)) {
            return result;
        }
    }
    return std::nullopt;
}

// TODO: Optimize this method
void
CachedSearchIterator::MergeChunksResults(
    size_t query_idx,
    const std::optional<float>& last_bound,
    const std::optional<TieBreakKey>& last_key,
    const std::optional<float>& radius,
    const std::optional<float>& range_filter,
    std::vector<DisIdPair>& rst) {
    auto& heap = chunked_heaps_[query_idx];
    std::optional<float> cut_dist = std::nullopt;
    if (rst.size() >= batch_size_) {
        cut_dist = rst[batch_size_ - 1].first;
    }

    if (heap.empty()) {
        for (size_t chunk_id = 0; chunk_id < num_chunks_; ++chunk_id) {
            const size_t iterator_idx = query_idx + chunk_id * nq_;
            if (auto next_result = GetNextValidResult(
                    iterator_idx, last_bound, last_key, radius, range_filter);
                next_result.has_value()) {
                heap.emplace(iterator_idx, next_result.value());
            }
        }
    }

    while (!heap.empty()) {
        const auto [iterator_idx, cur_rst] = heap.top();
        if (cut_dist.has_value() && cur_rst.first > cut_dist.value()) {
            // Boundary tie group is complete; the rest belongs to the next
            // page.
            break;
        }
        heap.pop();

        // last_bound may change between NextBatch calls, discard any invalid results
        if (!IsValid(cur_rst, last_bound, last_key, radius, range_filter)) {
            continue;
        }
        rst.emplace_back(cur_rst);
        if (!cut_dist.has_value() && rst.size() >= batch_size_) {
            cut_dist = rst[batch_size_ - 1].first;
        }

        if (auto next_result = GetNextValidResult(
                iterator_idx, last_bound, last_key, radius, range_filter);
            next_result.has_value()) {
            heap.emplace(iterator_idx, next_result.value());
        }
    }
}

std::vector<CachedSearchIterator::DisIdPair>
CachedSearchIterator::GetBatchedNextResults(size_t query_idx,
                                            const SearchInfo& search_info) {
    const auto& iterator_v2_info = search_info.iterator_v2_info_.value();
    auto last_bound = ConvertIncomingDistance(iterator_v2_info.last_bound);
    auto last_key = DecodeLastTieBreakKey(iterator_v2_info);
    auto radius = ConvertIncomingDistance(
        index::GetValueFromConfig<float>(search_info.search_params_, RADIUS));
    auto range_filter =
        ConvertIncomingDistance(index::GetValueFromConfig<float>(
            search_info.search_params_, RANGE_FILTER));

    std::vector<DisIdPair> collected;
    collected.reserve(batch_size_ * 2);

    auto& pending = buffered_results_[query_idx];
    for (const auto& item : pending) {
        if (IsValid(item, last_bound, last_key, radius, range_filter)) {
            collected.emplace_back(item);
        }
    }
    pending.clear();

    const bool tie_group_complete =
        collected.size() >= batch_size_ &&
        collected.back().first > collected[batch_size_ - 1].first;

    if (!tie_group_complete) {
        if (num_chunks_ == 1) {
            auto& iterator = iterators_[query_idx];
            // The knowhere stream yields rows in distance order but in an
            // unspecified order within a group of equal distances. Pull enough
            // rows so the collected set contains the whole boundary tie group
            // (all rows tied at the distance of the batch cut); sorting by
            // (score, pk[, elem_idx]) below then makes the page a strict prefix
            // of that order, which the continuation cursor can resume exactly.
            std::optional<float> cut_dist = std::nullopt;
            if (collected.size() >= batch_size_) {
                cut_dist = collected[batch_size_ - 1].first;
            }
            while (true) {
                auto has_next = iterator->HasNext();
                if (!has_next.has_value()) {
                    ThrowInfo(KnowhereStatusToErrorCode(has_next.error()),
                              "knowhere iterator HasNext failed: {}",
                              has_next.what());
                }
                if (!has_next.value()) {
                    break;
                }
                auto next = iterator->Next();
                if (!next.has_value()) {
                    ThrowInfo(KnowhereStatusToErrorCode(next.error()),
                              "knowhere iterator Next failed: {}",
                              next.what());
                }
                auto result = ConvertIteratorResult(next.value());
                if (cut_dist.has_value() && result.first > cut_dist.value()) {
                    // Boundary tie group is complete; buffer this lookahead
                    // row for subsequent NextBatch() calls on this instance.
                    pending.emplace_back(result);
                    break;
                }
                if (!IsValid(
                        result, last_bound, last_key, radius, range_filter)) {
                    continue;
                }
                collected.emplace_back(result);
                if (!cut_dist.has_value() && collected.size() >= batch_size_) {
                    // The batch cut lands at this distance; keep pulling until
                    // the next row is strictly farther, so tied rows at the cut
                    // are all collected and ordered by tie-break key.
                    cut_dist = collected[batch_size_ - 1].first;
                }
            }
        } else {
            MergeChunksResults(query_idx,
                               last_bound,
                               last_key,
                               radius,
                               range_filter,
                               collected);
        }
    }

    // Order the batch by (distance, pk[, elem_idx]) so consecutive pages
    // partition the global order exactly.
    if (pk_lookup_) {
        std::sort(collected.begin(),
                  collected.end(),
                  [](const DisIdPair& a, const DisIdPair& b) {
                      return a.first < b.first;
                  });
        for (size_t i = 0; i < collected.size();) {
            size_t j = i + 1;
            while (j < collected.size() &&
                   collected[j].first == collected[i].first) {
                ++j;
            }
            if (j - i > 1) {
                std::vector<std::optional<TieBreakKey>> keys;
                keys.reserve(j - i);
                for (size_t k = i; k < j; ++k) {
                    keys.push_back(LookupTieBreakKey(collected[k].second));
                }
                std::vector<size_t> idx(j - i);
                std::iota(idx.begin(), idx.end(), 0);
                std::stable_sort(
                    idx.begin(), idx.end(), [&](size_t a, size_t b) {
                        if (!keys[a].has_value() || !keys[b].has_value()) {
                            return keys[a].has_value() && !keys[b].has_value();
                        }
                        return CompareTieBreakKey(*keys[a], *keys[b]) < 0;
                    });
                std::vector<DisIdPair> sorted_run;
                sorted_run.reserve(j - i);
                for (auto pos : idx) {
                    sorted_run.push_back(collected[i + pos]);
                }
                std::copy(sorted_run.begin(),
                          sorted_run.end(),
                          collected.begin() + i);
            }
            i = j;
        }
    } else {
        std::sort(collected.begin(), collected.end());
    }

    if (collected.size() > batch_size_) {
        pending.insert(pending.begin(),
                       std::make_move_iterator(collected.begin() + batch_size_),
                       std::make_move_iterator(collected.end()));
        collected.resize(batch_size_);
    }
    if (sign_ == -1) {
        std::for_each(collected.begin(), collected.end(), [this](DisIdPair& x) {
            x.first = x.first * sign_;
        });
    }
    while (collected.size() < batch_size_) {
        collected.emplace_back(1.0f / 0.0f, -1);
    }
    return collected;
}

void
CachedSearchIterator::WriteSingleQuerySearchResult(
    SearchResult& search_result,
    const size_t idx,
    std::vector<DisIdPair>& rst) {
    std::transform(rst.begin(),
                   rst.end(),
                   search_result.distances_.begin() + idx * batch_size_,
                   [](const DisIdPair& x) { return x.first; });

    std::transform(rst.begin(),
                   rst.end(),
                   search_result.seg_offsets_.begin() + idx * batch_size_,
                   [](const DisIdPair& x) { return x.second; });
}

void
CachedSearchIterator::Init(const SearchInfo& search_info) {
    if (!search_info.iterator_v2_info_.has_value()) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Iterator v2 info is not set, cannot initialize iterator");
    }

    const auto& iterator_v2_info = search_info.iterator_v2_info_.value();
    if (iterator_v2_info.batch_size == 0) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Batch size is 0, cannot initialize iterator");
    }
    batch_size_ = iterator_v2_info.batch_size;
    struct_element_offsets_ = search_info.struct_element_offsets_;

    if (search_info.metric_type_.empty()) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Metric type is empty, cannot initialize iterator");
    }
    if (PositivelyRelated(search_info.metric_type_)) {
        sign_ = -1;
    } else {
        sign_ = 1;
    }

    if (nq_ == 0) {
        ThrowInfo(ErrorCode::UnexpectedError,
                  "Number of queries is 0, cannot initialize iterator");
    }

    // disable multi-query for now
    if (nq_ > 1) {
        ThrowInfo(
            ErrorCode::UnexpectedError,
            "Number of queries is greater than 1, cannot initialize iterator");
    }
    buffered_results_.resize(nq_);
}

std::optional<PkType>
CachedSearchIterator::DecodePkValue(
    const std::optional<std::string>& raw,
    const std::optional<milvus::DataType>& pk_type) {
    if (!raw.has_value() || !pk_type.has_value()) {
        return std::nullopt;
    }
    switch (*pk_type) {
        case DataType::INT64: {
            if (raw->size() != sizeof(int64_t)) {
                return std::nullopt;
            }
            // 8-byte big-endian.
            uint64_t be = 0;
            for (size_t i = 0; i < sizeof(int64_t); ++i) {
                be = (be << 8) | static_cast<uint8_t>((*raw)[i]);
            }
            return PkType{static_cast<int64_t>(be)};
        }
        case DataType::VARCHAR:
        case DataType::STRING: {
            return PkType{*raw};
        }
        default: {
            return std::nullopt;
        }
    }
}

int
CachedSearchIterator::ComparePk(const PkType& lhs, const PkType& rhs) {
    if (std::holds_alternative<int64_t>(lhs) &&
        std::holds_alternative<int64_t>(rhs)) {
        auto l = std::get<int64_t>(lhs);
        auto r = std::get<int64_t>(rhs);
        return l < r ? -1 : (l > r ? 1 : 0);
    }
    if (std::holds_alternative<std::string>(lhs) &&
        std::holds_alternative<std::string>(rhs)) {
        const auto& l = std::get<std::string>(lhs);
        const auto& r = std::get<std::string>(rhs);
        return l < r ? -1 : (l > r ? 1 : 0);
    }
    // Mixed/monostate pks: order monostate first, then int64, then string.
    return lhs.index() < rhs.index() ? -1 : (lhs.index() > rhs.index() ? 1 : 0);
}

int
CachedSearchIterator::CompareTieBreakKey(const TieBreakKey& lhs,
                                         const TieBreakKey& rhs) {
    const int pk_cmp = ComparePk(lhs.pk, rhs.pk);
    if (pk_cmp != 0) {
        return pk_cmp;
    }
    if (lhs.elem_idx != rhs.elem_idx) {
        return lhs.elem_idx < rhs.elem_idx ? -1 : 1;
    }
    return 0;
}

std::optional<CachedSearchIterator::TieBreakKey>
CachedSearchIterator::DecodeLastTieBreakKey(
    const SearchIteratorV2Info& info) const {
    auto pk = DecodePkValue(info.last_primary_key, info.primary_key_type);
    if (!pk.has_value()) {
        return std::nullopt;
    }
    if (struct_element_offsets_ != nullptr) {
        if (!info.last_element_index.has_value()) {
            return std::nullopt;
        }
        return TieBreakKey{std::move(*pk), *info.last_element_index};
    }
    return TieBreakKey{std::move(*pk), -1};
}

std::optional<CachedSearchIterator::TieBreakKey>
CachedSearchIterator::LookupTieBreakKey(int64_t offset) const {
    if (!pk_lookup_ || offset < 0) {
        return std::nullopt;
    }
    int64_t doc_offset = offset;
    int32_t elem_idx = -1;
    if (struct_element_offsets_ != nullptr) {
        if (offset > std::numeric_limits<int32_t>::max()) {
            return std::nullopt;
        }
        auto [row_id, idx] = struct_element_offsets_->ElementIDToRowID(
            static_cast<int32_t>(offset));
        if (row_id < 0) {
            return std::nullopt;
        }
        doc_offset = row_id;
        elem_idx = idx;
    }
    auto pk = pk_lookup_(doc_offset);
    if (!pk.has_value()) {
        return std::nullopt;
    }
    return TieBreakKey{std::move(*pk), elem_idx};
}

}  // namespace milvus::query
