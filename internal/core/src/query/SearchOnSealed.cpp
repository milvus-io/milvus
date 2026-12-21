#include <cmath>
// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include <folly/ExceptionWrapper.h>
#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "common/StructElementOffsets.h"
#include "common/BitsetView.h"
#include "common/Chunk.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/OffsetMapping.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "exec/operator/Utils.h"
#include "index/contracts/query/IVectorReader.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/dataset.h"
#include "mmap/ChunkStorage.h"
#include "monitor/ClusterQueryMetrics.h"
#include "query/CachedSearchIterator.h"
#include "query/ClusterQueryBatch.h"
#include "query/SearchBruteForce.h"
#include "query/SearchOnSealed.h"
#include "query/SubSearchResult.h"
#include "query/Utils.h"
#include "query/helper.h"

namespace milvus::query {

void
SearchOnSealedIndex(const FieldMeta& field,
                    const index::IVectorReader& reader,
                    const SearchInfo& search_info,
                    const void* query_data,
                    const size_t* query_offsets,
                    int64_t num_queries,
                    const BitsetView& bitset,
                    SearchResult& search_result,
                    PkAccessor pk_accessor) {
    // The reader stays alive for the lifetime of the SearchResult that owns
    // the recreator.
    const auto* reader_ptr = &reader;
    auto register_vector_search_provider = [&] {
        if (!search_result.allow_filtered_vector_search_ ||
            !CanUseStrictGroupSearch(search_info, num_queries) ||
            !search_result.vector_iterators_.has_value()) {
            return;
        }
        search_result.SetVectorSearchProvider(
            bitset,
            [field,
             reader_ptr,
             phase1_search_info = search_info,
             query_data,
             query_offsets,
             num_queries](const BitsetView& combined_filter,
                          int64_t remaining_topk,
                          SearchResult& filtered_result) {
                SearchOnSealedIndex(
                    field,
                    *reader_ptr,
                    StrictGroupSearchInfo(phase1_search_info, remaining_topk),
                    query_data,
                    query_offsets,
                    num_queries,
                    combined_filter,
                    filtered_result);
            });
    };

    auto topK = search_info.topk_;

    auto field_id = search_info.field_id_;
    // Element-nullable VECTOR_ARRAY supports element-level search only; the
    // reader's IdMap returns logical element ids. Embedding-list search is
    // rejected.
    if (field.get_data_type() == DataType::VECTOR_ARRAY &&
        field.is_element_nullable() &&
        search_info.struct_element_offsets_ == nullptr) {
        ThrowInfo(NotImplemented,
                  "embedding list search on element-nullable VECTOR_ARRAY "
                  "fields is not supported");
    }
    auto is_sparse = field.get_data_type() == DataType::VECTOR_SPARSE_U32_F32;
    // TODO(SPARSE): see todo in PlanImpl.h::PlaceHolder.
    auto dim = is_sparse ? 0 : field.get_dim();

    AssertInfo(reader.Metric() == search_info.metric_type_,
               "Metric type of field index isn't the same with search info,"
               "field index: {}, search info: {}",
               reader.Metric(),
               search_info.metric_type_);

    // Cluster hint fast-path on sealed non-FLAT vector indexes:
    //   1. Gather only queries that target at least one cluster on this segment (dropping empty-hint
    //      queries before Knowhere; if all are empty, Scatter empty results with zero index work).
    //   2. Forward BatchSearchHints directly on the query DataSet; whether to consume or ignore
    //      intra-segment cluster hints is decided by the index implementation itself.
    //   3. After search, `batch->Scatter` restores original [0, orig_nq) positions for reducers.
    int64_t effective_topk = topK;
    std::optional<ClusterQueryBatch> batch;
    std::optional<knowhere::BatchSearchHints> scaled_queries;
    if (const auto& hints = search_info.cluster_search_hints;
        hints && query_offsets == nullptr &&
        IsDenseFloatVectorDataType(field.get_data_type()) &&
        !search_info.has_group_by() &&
        !search_info.iterative_filter_execution &&
        !search_info.iterator_v2_info_.has_value() &&
        !milvus::exec::UseVectorIterator(search_info) &&
        !search_info.search_params_.contains("radius") &&
        !search_info.metric_type_.empty() &&
        IsClusterSupportedKnowhereIndexType(reader.KnowhereIndexType()) &&
        hints->Valid(hints->expected_rows, field_id.get(), num_queries) &&
        reader.MatchesClusterExpectedRows(hints->expected_rows)) {
        batch.emplace(query_data,
                      num_queries,
                      GetDataTypeSize(field.get_data_type(), dim),
                      hints);
        const auto ordinary =
            std::count_if(hints->queries.begin(),
                          hints->queries.end(),
                          [](const auto& query) { return !query.has_value(); });
        milvus::monitor::ObserveClusterLeaf(
            batch->NQ() - ordinary, num_queries - batch->NQ(), ordinary);
        num_queries = batch->NQ();
        if (num_queries == 0) {
            search_result.total_nq_ = 0;
            search_result.unity_topK_ = 0;
            batch->Scatter(search_result, search_info.metric_type_);
            return;
        }
        bool any_unbounded_topk = false;
        bool mutated_per_query_topk = false;
        int64_t max_query_topk = 0;
        for (size_t i = 0; i < hints->queries.size(); ++i) {
            const auto& q = hints->queries[i];
            if (!q.has_value() || q->topk == 0) {
                any_unbounded_topk = true;
                continue;
            }
            int64_t q_topk = static_cast<int64_t>(q->topk);
            if (search_info.global_refine_enable_ &&
                search_info.search_topk_ratio_ > 0) {
                q_topk = static_cast<int64_t>(
                    std::ceil(search_info.search_topk_ratio_ * q_topk));
            }
            if (topK > 0) {
                q_topk = std::clamp<int64_t>(q_topk, 1, topK);
            }
            max_query_topk = std::max(max_query_topk, q_topk);
            if (static_cast<uint64_t>(q_topk) != q->topk) {
                if (!mutated_per_query_topk) {
                    scaled_queries = hints->queries;
                    mutated_per_query_topk = true;
                }
                (*scaled_queries)[i]->topk = static_cast<uint32_t>(q_topk);
            }
        }
        if (!any_unbounded_topk && max_query_topk > 0 &&
            max_query_topk < topK) {
            effective_topk = max_query_topk;
        }
        query_data = batch->Vectors();
    } else if (hints) {
        milvus::monitor::ObserveClusterLeaf(0, 0, num_queries);
    }

    knowhere::DataSetPtr dataset;
    if (query_offsets == nullptr) {
        dataset = knowhere::GenDataSet(num_queries, dim, query_data);
    } else {
        // Rather than non-embedding list search where num_queries equals to the number of vectors,
        // in embedding list search, multiple vectors form an embedding list and the last element of query_offsets
        // stands for the total number of vectors.
        auto num_vectors = query_offsets[num_queries];
        dataset = knowhere::GenDataSet(num_vectors, dim, query_data);
        dataset->Set(knowhere::meta::EMB_LIST_OFFSET, query_offsets);
        dataset->Set(knowhere::meta::EMB_LIST_COUNT, num_queries);
        dataset->Set(knowhere::meta::NQ, num_queries);
    }

    dataset->SetIsSparse(is_sparse);
    if (batch) {
        dataset->SetSearchHints(scaled_queries.has_value()
                                    ? *scaled_queries
                                    : batch->Hints()->queries);
    }

    // Nullable row mapping lives inside the reader's knowhere IdMap (#50524),
    // so the plan's logical bitset and the result offsets both stay in
    // logical row space here.
    const bool is_element_level_search =
        search_info.struct_element_offsets_ != nullptr;
    search_result.element_level_ = is_element_level_search;
    BitsetView search_bitset = bitset;

    if (search_info.iterator_v2_info_.has_value()) {
        CachedSearchIterator cached_iter(reader,
                                         dataset,
                                         search_info,
                                         search_bitset,
                                         std::move(pk_accessor));
        cached_iter.NextBatch(search_info, search_result);
        FinalizeVectorSearchOffsets(search_result,
                                    search_info.struct_element_offsets_.get());
        return;
    }

    bool use_iterator =
        milvus::exec::PrepareVectorIteratorsFromIndex(search_info,
                                                      num_queries,
                                                      dataset,
                                                      search_result,
                                                      search_bitset,
                                                      reader);
    if (!use_iterator) {
        auto search_params =
            milvus::exec::ProjectVectorSearchParams(search_info);
        search_params.topk_ = effective_topk;
        reader.Search(dataset, search_params, search_bitset, search_result);
    }
    FinalizeVectorSearchOffsets(
        search_result,
        use_iterator ? nullptr : search_info.struct_element_offsets_.get());
    search_result.total_nq_ = num_queries;
    search_result.unity_topK_ = use_iterator ? topK : effective_topk;
    if (batch) {
        batch->Scatter(search_result, search_info.metric_type_);
    }
    register_vector_search_provider();
}

void
SearchOnSealedColumn(const FieldMeta& field,
                     ChunkStorage* column,
                     const SearchInfo& search_info,
                     const std::map<std::string, std::string>& index_info,
                     const void* query_data,
                     const size_t* query_offsets,
                     int64_t num_queries,
                     int64_t row_count,
                     const BitsetView& bitview,
                     milvus::OpContext* op_context,
                     SearchResult& result,
                     PkAccessor pk_accessor) {
    auto field_id = search_info.field_id_;
    if (field.get_data_type() == DataType::VECTOR_ARRAY &&
        field.is_element_nullable() &&
        search_info.struct_element_offsets_ == nullptr) {
        ThrowInfo(NotImplemented,
                  "embedding list search on element-nullable VECTOR_ARRAY "
                  "fields is not supported");
    }

    auto data_type = field.get_data_type();
    auto element_type = field.get_element_type();
    // TODO(SPARSE): see todo in PlanImpl.h::PlaceHolder.
    auto dim =
        data_type == DataType::VECTOR_SPARSE_U32_F32 ? 0 : field.get_dim();

    // Cluster hint pruning on unindexed sealed L2 segments:
    // Drop PRUNED_EMPTY queries before brute-force chunk scanning (a sealed L2 segment's
    // ClusterGroupId is immutable at Shuffle time, so skipping queries whose Head Top-K
    // never hits this segment's group is exact even before vector index build finishes).
    std::optional<ClusterQueryBatch> batch;
    if (const auto& hints = search_info.cluster_search_hints;
        hints && query_offsets == nullptr &&
        IsDenseFloatVectorDataType(data_type) && !search_info.has_group_by() &&
        !search_info.iterative_filter_execution &&
        !search_info.iterator_v2_info_.has_value() &&
        !milvus::exec::UseVectorIterator(search_info) &&
        !search_info.search_params_.contains("radius") &&
        !search_info.metric_type_.empty() &&
        row_count == hints->expected_rows &&
        hints->Valid(hints->expected_rows, field_id.get(), num_queries)) {
        batch.emplace(
            query_data, num_queries, GetDataTypeSize(data_type, dim), hints);
        milvus::monitor::ObserveClusterLeaf(
            0, num_queries - batch->NQ(), batch->NQ());
        num_queries = batch->NQ();
        if (num_queries == 0) {
            result.total_nq_ = 0;
            result.unity_topK_ = search_info.topk_;
            batch->Scatter(result, search_info.metric_type_);
            return;
        }
        query_data = batch->Vectors();
    } else if (hints) {
        milvus::monitor::ObserveClusterLeaf(0, 0, num_queries);
    }

    auto register_vector_search_provider = [&] {
        if (!result.allow_filtered_vector_search_ ||
            !CanUseStrictGroupSearch(search_info, num_queries) ||
            !result.vector_iterators_.has_value()) {
            return;
        }
        result.SetVectorSearchProvider(
            bitview,
            [field,
             column,
             phase1_search_info = search_info,
             phase1_index_info = index_info,
             query_data,
             query_offsets,
             num_queries,
             row_count,
             op_context](const BitsetView& combined_filter,
                         int64_t remaining_topk,
                         SearchResult& filtered_result) {
                SearchOnSealedColumn(
                    field,
                    column,
                    StrictGroupSearchInfo(phase1_search_info, remaining_topk),
                    phase1_index_info,
                    query_data,
                    query_offsets,
                    num_queries,
                    row_count,
                    combined_filter,
                    op_context,
                    filtered_result);
            });
    };

    query::dataset::SearchDataset query_dataset{search_info.metric_type_,
                                                num_queries,
                                                search_info.topk_,
                                                search_info.round_decimal_,
                                                dim,
                                                query_data,
                                                query_offsets};

    CheckBruteForceSearchParam(field, search_info);

    const bool is_element_level_search =
        data_type == DataType::VECTOR_ARRAY &&
        search_info.struct_element_offsets_ != nullptr;
    // Nullable vector chunks scan compacted physical rows. Row-level searches
    // need p2l ids; element-level VECTOR_ARRAY searches map element ids later.
    const bool needs_offset_mapping =
        column->IsNullable() && !is_element_level_search;
    if (needs_offset_mapping) {
        column->BuildValidRowIds(op_context);
    }
    // Element-nullable chunks store only valid vectors: scan physical
    // elements and map them to logical element ids through the bitset.
    const bool has_element_id_mapping =
        is_element_level_search && field.is_element_nullable();
    if (has_element_id_mapping) {
        column->BuildElementPhysicalToLogicalIds(op_context);
    }

    // Check for nullable vector field with all null values - must be done before creating iterators
    const auto& offset_mapping = column->GetOffsetMapping();
    result.element_level_ = is_element_level_search;
    BitsetView search_bitview = bitview;
    const auto has_offset_mapping =
        needs_offset_mapping && offset_mapping.IsEnabled();
    if (has_offset_mapping) {
        if (offset_mapping.GetValidCount() == 0) {
            // All vectors are null, return empty result
            FillEmptySearchResult(result, num_queries, search_info.topk_);
            if (batch) {
                batch->Scatter(result, search_info.metric_type_);
            }
            return;
        }
    }

    // For element-level search (embedding-search-embedding), the underlying
    // knowhere search is keyed by the scalar element type rather than
    // VECTOR_ARRAY, and per-chunk sizes must be counted in elements.
    if (is_element_level_search) {
        data_type = element_type;
    }

    if (search_info.iterator_v2_info_.has_value()) {
        // Element-level search has already replaced data_type with
        // element_type above. This assert still guards emb-list
        // (multi-search-multi) iterator, which proxy should have rejected
        // — keep it as a defense-in-depth check.
        AssertInfo(data_type != DataType::VECTOR_ARRAY,
                   "embedding list (multi-search-multi) iterator is not "
                   "supported on vector array fields");

        CachedSearchIterator cached_iter(column,
                                         query_dataset,
                                         search_info,
                                         index_info,
                                         search_bitview,
                                         data_type,
                                         op_context,
                                         std::move(pk_accessor));
        cached_iter.NextBatch(search_info, result);
        FinalizeVectorSearchOffsets(result,
                                    search_info.struct_element_offsets_.get());
        return;
    }

    const bool use_vector_iterator =
        milvus::exec::UseVectorIterator(search_info);

    SubSearchResult final_qr(num_queries,
                             search_info.topk_,
                             search_info.metric_type_,
                             search_info.round_decimal_);

    int64_t offset = 0;
    auto vector_chunks = column->GetAllChunks(op_context);
    auto num_chunk = column->num_chunks();
    for (int i = 0; i < num_chunk; ++i) {
        const auto& pw = vector_chunks[i];
        auto vec_data = pw.get()->Data();
        auto chunk_size = column->chunk_row_nums(i);
        if (has_offset_mapping) {
            chunk_size = column->GetValidCountInChunk(i);
        }

        // For element-level search, get element count from VectorArrayOffsets
        if (is_element_level_search) {
            auto elem_offsets_pw = column->VectorArrayOffsets(op_context, i);
            // offsets[row_count] gives total element count in this chunk
            chunk_size = elem_offsets_pw.get()[chunk_size];
        }

        auto raw_dataset =
            query::dataset::RawDataset{offset, dim, chunk_size, vec_data};
        auto chunk_bitview = search_bitview;
        OffsetMappingIdView id_view;
        if (has_offset_mapping) {
            id_view =
                offset_mapping.GetPhysicalToLogicalIds(offset, chunk_size);
            chunk_bitview = AttachOffsetMappingIds(search_bitview, id_view);
        } else if (has_element_id_mapping) {
            id_view = column->GetElementPhysicalToLogicalIds(i);
            AssertInfo(id_view.count == chunk_size,
                       "element id map of chunk {} has {} ids, expected {}",
                       i,
                       id_view.count,
                       chunk_size);
            chunk_bitview = AttachOffsetMappingIds(search_bitview, id_view);
        }

        PinWrapper<const size_t*> offsets_pw;
        if (data_type == DataType::VECTOR_ARRAY) {
            AssertInfo(
                query_offsets != nullptr,
                "query_offsets is nullptr, but data_type is vector array");

            if (has_offset_mapping) {
                raw_dataset.raw_data_offsets =
                    column->GetValidArrayOffsetsInChunk(i).data();
            } else {
                offsets_pw = column->VectorArrayOffsets(op_context, i);
                raw_dataset.raw_data_offsets = offsets_pw.get();
            }
            if (raw_dataset.raw_data_offsets[chunk_size] == 0) {
                offset += chunk_size;
                continue;
            }
        }

        if (use_vector_iterator) {
            AssertInfo(data_type != DataType::VECTOR_ARRAY,
                       "vector array(embedding list) is not supported for "
                       "vector iterator");
            auto sub_qr =
                PackBruteForceSearchIteratorsIntoSubResult(query_dataset,
                                                           raw_dataset,
                                                           search_info,
                                                           index_info,
                                                           chunk_bitview,
                                                           data_type);
            final_qr.merge(sub_qr);
        } else {
            auto sub_qr = BruteForceSearch(query_dataset,
                                           raw_dataset,
                                           search_info,
                                           index_info,
                                           chunk_bitview,
                                           data_type,
                                           element_type,
                                           op_context);
            final_qr.merge(sub_qr);
        }
        offset += chunk_size;
    }
    if (use_vector_iterator) {
        bool larger_is_closer = PositivelyRelated(search_info.metric_type_);
        result.AssembleChunkVectorIterators(num_queries,
                                            num_chunk,
                                            final_qr.chunk_iterators(),
                                            larger_is_closer);
    } else {
        // See FinalizeVectorSearchOffsets for the rationale: element-level
        // and row-level remapping are mutually exclusive.
        if (search_info.struct_element_offsets_ != nullptr) {
            auto [seg_offsets, elem_indicies] =
                final_qr.convert_to_element_offsets(
                    search_info.struct_element_offsets_.get());
            result.seg_offsets_ = std::move(seg_offsets);
            result.element_indices_ = std::move(elem_indicies);
            result.element_level_ = true;
        } else {
            result.seg_offsets_ = std::move(final_qr.mutable_offsets());
        }
        result.distances_ = std::move(final_qr.mutable_distances());
    }
    result.unity_topK_ = query_dataset.topk;
    result.total_nq_ = query_dataset.num_queries;
    if (batch) {
        batch->Scatter(result, search_info.metric_type_);
    }
    register_vector_search_provider();
}

}  // namespace milvus::query
