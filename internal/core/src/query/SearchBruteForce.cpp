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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "SearchBruteForce.h"
#include "SubSearchResult.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/QueryInfo.h"
#include "common/RangeSearchHelper.h"
#include "common/FastMem.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/TypesKnowhere.h"
#include "common/Utils.h"
#include "glog/logging.h"
#include "knowhere/comp/brute_force.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/config.h"
#include "knowhere/dataset.h"
#include "knowhere/index/index_node.h"
#include "knowhere/sparse_utils.h"
#include "index/vector/KnowhereEngine.h"
#include "log/Log.h"
#include "nlohmann/json.hpp"
#include "query/helper.h"

namespace milvus::query {

void
CheckBruteForceSearchParam(const FieldMeta& field,
                           const SearchInfo& search_info) {
    auto data_type = field.get_data_type();
    auto& metric_type = search_info.metric_type_;

    AssertInfo(IsVectorDataType(data_type),
               "[BruteForceSearch] Data type isn't vector type");
    if (IsBinaryVectorDataType(data_type)) {
        AssertInfo(IsBinaryVectorMetricType(metric_type),
                   "[BruteForceSearch] Binary vector, data type and metric "
                   "type miss-match");
    } else if (IsFloatVectorDataType(data_type)) {
        AssertInfo(IsFloatVectorMetricType(metric_type),
                   "[BruteForceSearch] Float vector, data type and metric type "
                   "miss-match");
    } else if (IsIntVectorDataType(data_type)) {
        AssertInfo(IsIntVectorMetricType(metric_type),
                   "[BruteForceSearch] Int vector, data type and metric type "
                   "miss-match");
    } else {
        AssertInfo(IsVectorDataType(data_type),
                   "[BruteForceSearch] Unsupported vector data type");
    }
}

knowhere::Json
PrepareBFSearchParams(const SearchInfo& search_info,
                      const std::map<std::string, std::string>& index_info) {
    knowhere::Json search_cfg = search_info.search_params_;

    search_cfg[knowhere::meta::METRIC_TYPE] = search_info.metric_type_;
    search_cfg[knowhere::meta::TOPK] = search_info.topk_;

    // save trace context into search conf
    if (search_info.trace_ctx_.traceID != nullptr &&
        search_info.trace_ctx_.spanID != nullptr) {
        search_cfg[knowhere::meta::TRACE_ID] =
            tracer::GetTraceIDAsHexStr(&search_info.trace_ctx_);
        search_cfg[knowhere::meta::SPAN_ID] =
            tracer::GetSpanIDAsHexStr(&search_info.trace_ctx_);
        search_cfg[knowhere::meta::TRACE_FLAGS] =
            search_info.trace_ctx_.traceFlags;
    }

    // Per-segment index_info is authoritative when present. A segment that
    // predates a field added by add_function_field lacks the field there, so
    // brute force falls back to brute_force_index_params_, sourced from the
    // collection metadata at plan creation (never routed through search_params_,
    // so the query hook cannot drop it).
    if (search_info.metric_type_ == knowhere::metric::BM25) {
        search_cfg[knowhere::meta::BM25_AVGDL] =
            search_info.search_params_[knowhere::meta::BM25_AVGDL];
        if (index_info.empty()) {
            const auto& fallback = search_info.brute_force_index_params_;
            if (fallback.bm25_k1_.has_value()) {
                search_cfg[knowhere::meta::BM25_K1] = fallback.bm25_k1_.value();
            }
            if (fallback.bm25_b_.has_value()) {
                search_cfg[knowhere::meta::BM25_B] = fallback.bm25_b_.value();
            }
        } else {
            auto it_k1 = index_info.find(knowhere::meta::BM25_K1);
            if (it_k1 != index_info.end()) {
                search_cfg[knowhere::meta::BM25_K1] = std::stof(it_k1->second);
            }
            auto it_b = index_info.find(knowhere::meta::BM25_B);
            if (it_b != index_info.end()) {
                search_cfg[knowhere::meta::BM25_B] = std::stof(it_b->second);
            }
        }
    }

    if (search_info.metric_type_ == knowhere::metric::MHJACCARD) {
        if (index_info.empty()) {
            const auto& fallback = search_info.brute_force_index_params_;
            if (fallback.minhash_lsh_band_.has_value()) {
                search_cfg[knowhere::indexparam::MH_LSH_BAND] =
                    fallback.minhash_lsh_band_.value();
            }
            if (fallback.minhash_element_bit_width_.has_value()) {
                search_cfg[knowhere::indexparam::MH_ELEMENT_BIT_WIDTH] =
                    fallback.minhash_element_bit_width_.value();
            }
        } else {
            auto it_band = index_info.find(knowhere::indexparam::MH_LSH_BAND);
            if (it_band != index_info.end()) {
                search_cfg[knowhere::indexparam::MH_LSH_BAND] =
                    std::stoi(it_band->second);
            }

            auto it_width =
                index_info.find(knowhere::indexparam::MH_ELEMENT_BIT_WIDTH);
            if (it_width != index_info.end()) {
                search_cfg[knowhere::indexparam::MH_ELEMENT_BIT_WIDTH] =
                    std::stoi(it_width->second);
            }
        }
    }
    return search_cfg;
}

void
PopulateBruteForceIndexParams(SearchInfo& search_info,
                              const FieldIndexMeta& field_index_meta) {
    const auto& index_params = field_index_meta.GetIndexParams();
    auto& params = search_info.brute_force_index_params_;

    params.mrl_dim_ = -1;
    params.with_mrl_refine_ = false;
    if (auto it = index_params.find(MRL_DIM_KEY); it != index_params.end()) {
        params.mrl_dim_ = std::stoll(it->second);
    }
    if (auto it = index_params.find(WITH_MRL_REFINE_KEY);
        it != index_params.end()) {
        const auto& val = it->second;
        params.with_mrl_refine_ = val.size() == 4 &&
                                  (val[0] == 't' || val[0] == 'T') &&
                                  (val[1] == 'r' || val[1] == 'R') &&
                                  (val[2] == 'u' || val[2] == 'U') &&
                                  (val[3] == 'e' || val[3] == 'E');
    }

    if (search_info.metric_type_ == knowhere::metric::BM25) {
        auto it = index_params.find(knowhere::meta::BM25_K1);
        if (it != index_params.end()) {
            params.bm25_k1_ = std::stof(it->second);
        }
        it = index_params.find(knowhere::meta::BM25_B);
        if (it != index_params.end()) {
            params.bm25_b_ = std::stof(it->second);
        }
    } else if (search_info.metric_type_ == knowhere::metric::MHJACCARD) {
        // Knowhere's construction defaults, materialized so a stale segment
        // uses the same values as an index whose metadata omitted the optional
        // params.
        params.minhash_lsh_band_ = 1;
        params.minhash_element_bit_width_ = 8;
        auto it = index_params.find(knowhere::indexparam::MH_LSH_BAND);
        if (it != index_params.end()) {
            params.minhash_lsh_band_ = std::stoll(it->second);
        }
        it = index_params.find(knowhere::indexparam::MH_ELEMENT_BIT_WIDTH);
        if (it != index_params.end()) {
            params.minhash_element_bit_width_ = std::stoll(it->second);
        }
    }
}

std::pair<knowhere::DataSetPtr, knowhere::DataSetPtr>
PrepareBFDataSet(const dataset::SearchDataset& query_ds,
                 const dataset::RawDataset& raw_ds,
                 DataType data_type) {
    auto base_dataset =
        knowhere::GenDataSet(raw_ds.num_raw_data, raw_ds.dim, raw_ds.raw_data);
    if (raw_ds.raw_data_offsets != nullptr) {
        // knowhere::DataSet count vectors in a flattened manner where as the num_raw_data here is the number
        // of embedding lists where each embedding list contains multiple vectors. So we should use the last element
        // in offsets which equals to the total number of vectors.
        base_dataset->Set(knowhere::meta::EMB_LIST_OFFSET,
                          raw_ds.raw_data_offsets);
        base_dataset->Set(knowhere::meta::EMB_LIST_COUNT, raw_ds.num_raw_data);

        // the length of offsets equals to the number of embedding lists + 1
        base_dataset->SetRows(raw_ds.raw_data_offsets[raw_ds.num_raw_data]);
    }

    auto query_dataset = knowhere::GenDataSet(
        query_ds.num_queries, query_ds.dim, query_ds.query_data);
    if (query_ds.query_offsets != nullptr) {
        // ditto
        query_dataset->Set(knowhere::meta::EMB_LIST_OFFSET,
                           query_ds.query_offsets);
        query_dataset->Set(knowhere::meta::EMB_LIST_COUNT,
                           query_ds.num_queries);
        query_dataset->Set(knowhere::meta::NQ, query_ds.num_queries);

        query_dataset->SetRows(query_ds.query_offsets[query_ds.num_queries]);
    }

    if (data_type == DataType::VECTOR_SPARSE_U32_F32) {
        base_dataset->SetIsSparse(true);
        query_dataset->SetIsSparse(true);
    }
    base_dataset->SetTensorBeginId(raw_ds.begin_id);
    return std::make_pair(query_dataset, base_dataset);
};

SubSearchResult
BruteForceSearch(const dataset::SearchDataset& query_ds,
                 const dataset::RawDataset& raw_ds,
                 const SearchInfo& search_info,
                 const std::map<std::string, std::string>& index_info,
                 const BitsetView& bitset,
                 DataType data_type,
                 DataType element_type,
                 milvus::OpContext* op_context) {
    SubSearchResult sub_result(query_ds.num_queries,
                               query_ds.topk,
                               query_ds.metric_type,
                               query_ds.round_decimal);
    auto topk = query_ds.topk;
    auto nq = query_ds.num_queries;
    auto effective_query = query_ds;
    auto effective_raw = raw_ds;
    std::unique_ptr<uint8_t[]> prefix_query;
    std::unique_ptr<uint8_t[]> prefix_raw;
    const auto& mrl_params = search_info.brute_force_index_params_;
    const auto mrl = index::ResolveMRLConfig(
        index::MRLParams{.mrl_dim = mrl_params.mrl_dim_,
                         .with_refine = mrl_params.with_mrl_refine_},
        raw_ds.dim);
    const bool use_prefix = mrl.enabled && !mrl.with_refine;
    if (use_prefix) {
        AssertInfo(data_type == DataType::VECTOR_FLOAT ||
                       data_type == DataType::VECTOR_FLOAT16 ||
                       data_type == DataType::VECTOR_BFLOAT16,
                   "MRL brute force supports only dense float vectors");
        AssertInfo(query_ds.dim == raw_ds.dim,
                   "MRL query and source dimensions must match");
        const size_t element_size = data_type == DataType::VECTOR_FLOAT
                                        ? sizeof(float)
                                        : sizeof(float16);
        const size_t source_row_size = raw_ds.dim * element_size;
        const size_t prefix_row_size = mrl.mrl_dim * element_size;
        prefix_query =
            std::make_unique<uint8_t[]>(query_ds.num_queries * prefix_row_size);
        prefix_raw =
            std::make_unique<uint8_t[]>(raw_ds.num_raw_data * prefix_row_size);
        for (int64_t row = 0; row < query_ds.num_queries; ++row) {
            milvus::fastmem::FastMemcpy(
                prefix_query.get() + row * prefix_row_size,
                static_cast<const uint8_t*>(query_ds.query_data) +
                    row * source_row_size,
                prefix_row_size);
        }
        for (int64_t row = 0; row < raw_ds.num_raw_data; ++row) {
            milvus::fastmem::FastMemcpy(
                prefix_raw.get() + row * prefix_row_size,
                static_cast<const uint8_t*>(raw_ds.raw_data) +
                    row * source_row_size,
                prefix_row_size);
        }
        effective_query.dim = mrl.mrl_dim;
        effective_query.query_data = prefix_query.get();
        effective_raw.dim = mrl.mrl_dim;
        effective_raw.raw_data = prefix_raw.get();
    }
    auto [query_dataset, base_dataset] =
        PrepareBFDataSet(effective_query, effective_raw, data_type);
    auto search_cfg = PrepareBFSearchParams(search_info, index_info);

    if (mrl.enabled && search_cfg.contains(RADIUS)) {
        ThrowInfo(Unsupported, "MRL range search is not supported");
    }
    // `range_search_k` is only used as one of the conditions for iterator early termination.
    // not gurantee to return exactly `range_search_k` results, which may be more or less.
    // set it to -1 will return all results in the range.
    search_cfg[knowhere::meta::RANGE_SEARCH_K] = topk;
    sub_result.mutable_offsets().resize(nq * topk);
    sub_result.mutable_distances().resize(nq * topk);

    // For vector array (embedding list), element type is used to determine how to operate search.
    if (data_type == DataType::VECTOR_ARRAY) {
        AssertInfo(element_type != DataType::NONE,
                   "Element type is not specified for vector array");
        data_type = element_type;
    }

    if (search_cfg.contains(RADIUS)) {
        if (search_cfg.contains(RANGE_FILTER)) {
            CheckRangeSearchParam(search_cfg[RADIUS],
                                  search_cfg[RANGE_FILTER],
                                  search_info.metric_type_);
        }
        knowhere::expected<knowhere::DataSetPtr> res;
        if (data_type == DataType::VECTOR_FLOAT) {
            res = knowhere::BruteForce::RangeSearch<float>(
                base_dataset, query_dataset, search_cfg, bitset, op_context);
        } else if (data_type == DataType::VECTOR_FLOAT16) {
            res = knowhere::BruteForce::RangeSearch<float16>(
                base_dataset, query_dataset, search_cfg, bitset, op_context);
        } else if (data_type == DataType::VECTOR_BFLOAT16) {
            res = knowhere::BruteForce::RangeSearch<bfloat16>(
                base_dataset, query_dataset, search_cfg, bitset, op_context);
        } else if (data_type == DataType::VECTOR_BINARY) {
            res = knowhere::BruteForce::RangeSearch<bin1>(
                base_dataset, query_dataset, search_cfg, bitset, op_context);
        } else if (data_type == DataType::VECTOR_SPARSE_U32_F32) {
            res = knowhere::BruteForce::RangeSearch<
                knowhere::sparse::SparseRow<SparseValueType>>(
                base_dataset, query_dataset, search_cfg, bitset, op_context);
        } else if (data_type == DataType::VECTOR_INT8) {
            res = knowhere::BruteForce::RangeSearch<int8>(
                base_dataset, query_dataset, search_cfg, bitset, op_context);
        } else {
            ThrowInfo(
                ErrorCode::Unsupported,
                "Unsupported dataType for chunk brute force range search:{}",
                data_type);
        }
        milvus::tracer::AddEvent("knowhere_finish_BruteForce_RangeSearch");
        if (!res.has_value()) {
            ThrowInfo(KnowhereStatusToErrorCode(res.error()),
                      "Brute force range search fail: {}, {}",
                      KnowhereStatusString(res.error()),
                      res.what());
        }
        auto result =
            ReGenRangeSearchResult(res.value(), topk, nq, query_ds.metric_type);
        milvus::tracer::AddEvent("ReGenRangeSearchResult");
        milvus::fastmem::FastMemcpy(
            sub_result.get_offsets(),
            GetDatasetIDs(result),
            nq * topk * sizeof(*sub_result.get_offsets()));
        milvus::fastmem::FastMemcpy(
            sub_result.get_distances(),
            GetDatasetDistance(result),
            nq * topk * sizeof(*sub_result.get_distances()));
    } else {
        knowhere::Status stat;
        if (data_type == DataType::VECTOR_FLOAT) {
            stat = knowhere::BruteForce::SearchWithBuf<float>(
                base_dataset,
                query_dataset,
                sub_result.mutable_offsets().data(),
                sub_result.mutable_distances().data(),
                search_cfg,
                bitset,
                op_context);
        } else if (data_type == DataType::VECTOR_FLOAT16) {
            stat = knowhere::BruteForce::SearchWithBuf<float16>(
                base_dataset,
                query_dataset,
                sub_result.mutable_offsets().data(),
                sub_result.mutable_distances().data(),
                search_cfg,
                bitset,
                op_context);
        } else if (data_type == DataType::VECTOR_BFLOAT16) {
            stat = knowhere::BruteForce::SearchWithBuf<bfloat16>(
                base_dataset,
                query_dataset,
                sub_result.mutable_offsets().data(),
                sub_result.mutable_distances().data(),
                search_cfg,
                bitset,
                op_context);
        } else if (data_type == DataType::VECTOR_BINARY) {
            stat = knowhere::BruteForce::SearchWithBuf<bin1>(
                base_dataset,
                query_dataset,
                sub_result.mutable_offsets().data(),
                sub_result.mutable_distances().data(),
                search_cfg,
                bitset,
                op_context);
        } else if (data_type == DataType::VECTOR_SPARSE_U32_F32) {
            stat = knowhere::BruteForce::SearchSparseWithBuf(
                base_dataset,
                query_dataset,
                sub_result.mutable_offsets().data(),
                sub_result.mutable_distances().data(),
                search_cfg,
                bitset,
                op_context);
        } else if (data_type == DataType::VECTOR_INT8) {
            stat = knowhere::BruteForce::SearchWithBuf<int8>(
                base_dataset,
                query_dataset,
                sub_result.mutable_offsets().data(),
                sub_result.mutable_distances().data(),
                search_cfg,
                bitset,
                op_context);
        } else {
            ThrowInfo(ErrorCode::Unsupported,
                      "Unsupported dataType for chunk brute force search:{}",
                      data_type);
        }
        milvus::tracer::AddEvent("knowhere_finish_BruteForce_SearchWithBuf");
        if (stat != knowhere::Status::success) {
            ThrowInfo(KnowhereStatusToErrorCode(stat),
                      "Brute force search fail: {}",
                      KnowhereStatusString(stat));
        }
    }
    return sub_result;
}

knowhere::expected<std::vector<knowhere::IndexNode::IteratorPtr>>
DispatchBruteForceIteratorByDataType(const knowhere::DataSetPtr& base_dataset,
                                     const knowhere::DataSetPtr& query_dataset,
                                     const knowhere::Json& config,
                                     const BitsetView& bitset,
                                     milvus::DataType data_type) {
    AssertInfo(data_type != DataType::VECTOR_ARRAY,
               "VECTOR_ARRAY is not supported for brute force iterator");

    switch (data_type) {
        case DataType::VECTOR_FLOAT:
            return knowhere::BruteForce::AnnIterator<float>(
                base_dataset, query_dataset, config, bitset, false);
        case DataType::VECTOR_FLOAT16:
            return knowhere::BruteForce::AnnIterator<float16>(
                base_dataset, query_dataset, config, bitset, false);
        case DataType::VECTOR_BFLOAT16:
            return knowhere::BruteForce::AnnIterator<bfloat16>(
                base_dataset, query_dataset, config, bitset, false);
        case DataType::VECTOR_SPARSE_U32_F32:
            return knowhere::BruteForce::AnnIterator<
                knowhere::sparse::SparseRow<SparseValueType>>(
                base_dataset, query_dataset, config, bitset, false);
        case DataType::VECTOR_INT8:
            return knowhere::BruteForce::AnnIterator<int8>(
                base_dataset, query_dataset, config, bitset, false);
        case DataType::VECTOR_BINARY:
            return knowhere::BruteForce::AnnIterator<bin1>(
                base_dataset, query_dataset, config, bitset, false);
        default:
            ThrowInfo(ErrorCode::Unsupported,
                      "Unsupported dataType for chunk brute force iterator:{}",
                      data_type);
    }
}

knowhere::expected<std::vector<knowhere::IndexNode::IteratorPtr>>
GetBruteForceSearchIterators(
    const dataset::SearchDataset& query_ds,
    const dataset::RawDataset& raw_ds,
    const SearchInfo& search_info,
    const std::map<std::string, std::string>& index_info,
    const BitsetView& bitset,
    DataType data_type) {
    const auto& mrl_params = search_info.brute_force_index_params_;
    const auto mrl = index::ResolveMRLConfig(
        index::MRLParams{.mrl_dim = mrl_params.mrl_dim_,
                         .with_refine = mrl_params.with_mrl_refine_},
        raw_ds.dim);
    if (mrl.enabled) {
        return knowhere::
            expected<std::vector<knowhere::IndexNode::IteratorPtr>>::Err(
                knowhere::Status::not_implemented,
                "MRL iterator search is not supported");
    }
    auto [query_dataset, base_dataset] =
        PrepareBFDataSet(query_ds, raw_ds, data_type);
    auto search_cfg = PrepareBFSearchParams(search_info, index_info);
    return DispatchBruteForceIteratorByDataType(
        base_dataset, query_dataset, search_cfg, bitset, data_type);
}

SubSearchResult
PackBruteForceSearchIteratorsIntoSubResult(
    const dataset::SearchDataset& query_ds,
    const dataset::RawDataset& raw_ds,
    const SearchInfo& search_info,
    const std::map<std::string, std::string>& index_info,
    const BitsetView& bitset,
    DataType data_type) {
    auto nq = query_ds.num_queries;
    auto iterators_val = GetBruteForceSearchIterators(
        query_ds, raw_ds, search_info, index_info, bitset, data_type);
    if (iterators_val.has_value()) {
        auto& iterators = iterators_val.value();
        AssertInfo(
            iterators.size() == nq,
            "Wrong state, initialized knowhere_iterators count:{} is not "
            "equal to nq:{} for single chunk",
            iterators.size(),
            nq);
        return SubSearchResult(query_ds.num_queries,
                               query_ds.topk,
                               query_ds.metric_type,
                               query_ds.round_decimal,
                               iterators);
    } else {
        LOG_ERROR(
            "Failed to get valid knowhere brute-force-iterators from chunk, "
            "terminate search_group_by operation");
        ThrowInfo(ErrorCode::Unsupported,
                  "Returned knowhere brute-force-iterator has non-ready "
                  "iterators inside, terminate search_group_by operation");
    }
}

}  // namespace milvus::query
