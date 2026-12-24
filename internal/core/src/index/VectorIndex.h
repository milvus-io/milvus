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

#include <cstring>
#include <limits>
#include "common/FastMem.h"
#include <map>
#include <memory>
#include <string>
#include <vector>
#include <boost/dynamic_bitset.hpp>

#include "Utils.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/index/index.h"
#include "knowhere/index/index_factory.h"
#include "index/Index.h"
#include "common/Types.h"
#include "common/BitsetView.h"
#include "common/QueryResult.h"
#include "common/QueryInfo.h"
#include "common/OpContext.h"
#include "knowhere/comp/index_param.h"
#include "knowhere/version.h"

namespace milvus::index {

// valid data keys for nullable vector index serialization
constexpr const char* VALID_DATA_KEY = "valid_data";
constexpr const char* VALID_DATA_COUNT_KEY = "valid_data_count";

struct PreparedVectorInput {
    Config config;
    DatasetPtr dataset;
    // File-input shape for admission when dataset is null.
    int64_t rows = 0;
    int64_t dim = 0;
    std::vector<uint8_t> validity;
    std::unique_ptr<bool[]> valid_data;
    std::vector<size_t> offsets;
    std::vector<knowhere::sparse::SparseRow<SparseValueType>> sparse_data;
    knowhere::BuildOptions options;
    bool requires_build = false;
};

class VectorIndex : public IndexBase {
 public:
    explicit VectorIndex(const IndexType& index_type,
                         const MetricType& metric_type)
        : IndexBase(index_type), metric_type_(metric_type) {
    }

 public:
    void
    BuildWithRawDataForUT(size_t n,
                          const void* values,
                          const Config& config = {}) override {
        ThrowInfo(Unsupported,
                  "vector index don't support build index with raw data");
    };

    virtual void
    AddWithDataset(const DatasetPtr& dataset, const Config& config) {
        ThrowInfo(Unsupported, "vector index don't support add with dataset");
    }

    virtual void
    Query(const DatasetPtr dataset,
          const SearchInfo& search_info,
          const BitsetView& bitset,
          milvus::OpContext* op_context,
          SearchResult& search_result) const = 0;

    virtual knowhere::expected<std::vector<knowhere::IndexNode::IteratorPtr>>
    VectorIterators(const DatasetPtr dataset,
                    const knowhere::Json& json,
                    const BitsetView& bitset,
                    milvus::OpContext* = nullptr) const {
        ThrowInfo(NotImplemented,
                  "VectorIndex:" + this->GetIndexType() +
                      " didn't implement VectorIterator interface, "
                      "there must be sth wrong in the code");
    }

    virtual const bool
    HasRawData() const override = 0;

    virtual bool
    IsIndexRefineEnabled() const = 0;

    virtual bool
    SupportsFilterStrategy(knowhere::FilterStrategy strategy) const {
        return strategy == knowhere::FilterStrategy::Pre;
    }

    virtual bool
    IsDiskIndex() const {
        return false;
    }

    virtual void
    SetGrowingMapping() {
        ThrowInfo(Unsupported,
                  "growing mapping is not supported by this index");
    }

    virtual knowhere::expected<knowhere::DataSetPtr>
    CalcDistByIDs(const knowhere::DataSetPtr query_dataset,
                  const BitsetView& bitset,
                  const int64_t* labels,
                  size_t labels_len,
                  bool is_cosine,
                  milvus::OpContext* op_context = nullptr) const {
        return knowhere::expected<knowhere::DataSetPtr>::Err(
            knowhere::Status::not_implemented,
            "CalcDistByIDs not supported for current index type");
    }

    virtual std::vector<uint8_t>
    GetVector(const DatasetPtr dataset) const = 0;

    /**
     * @brief Retrieve embedding lists by their IDs from the index.
     *
     * @param dataset Contains the embedding list IDs (rows = count, ids = el_ids)
     * @param metric_type The metric type (e.g., MAX_SIM, MAX_SIM_IP)
     * @return A pair of (raw_vector_data, offsets) where offsets has size count+1
     *         and raw_vector_data contains all vectors concatenated.
     */
    virtual std::pair<std::vector<uint8_t>, std::vector<size_t>>
    GetEmbListByIds(const DatasetPtr dataset,
                    const std::string& metric_type) const {
        ThrowInfo(NotImplemented,
                  "GetEmbListByIds not supported for current index type");
    }

    virtual std::unique_ptr<
        const knowhere::sparse::SparseRow<SparseValueType>[]>
    GetSparseVector(const DatasetPtr dataset) const = 0;

    IndexType
    GetIndexType() const {
        return index_type_;
    }

    MetricType
    GetMetricType() const {
        return metric_type_;
    }

    int64_t
    GetDim() const {
        return dim_;
    }

    void
    SetDim(int64_t dim) {
        dim_ = dim;
    }

    virtual void
    Prepare(const Config& config) = 0;

    virtual bool
    TryReserveBuild(const Config& config) = 0;

    virtual void
    CleanLocalData() {
    }

    virtual void
    CheckCompatible(const IndexVersion& version) {
        std::string err_msg =
            "version not support : " + std::to_string(version) +
            " , knowhere current version " +
            std::to_string(
                knowhere::Version::GetCurrentVersion().VersionNumber());
        AssertInfo(
            knowhere::Version::VersionSupport(knowhere::Version(version)),
            err_msg);
    }

    virtual bool
    IsMmapSupported() const override {
        return knowhere::IndexFactory::Instance().FeatureCheck(
            index_type_, knowhere::feature::MMAP);
    }

    knowhere::Json
    PrepareSearchParams(const SearchInfo& search_info) const {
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

        return search_cfg;
    }

    // Keep nullable mapping access behind Knowhere's semantic Index APIs.
    bool
    IsRowValid(int64_t logical_offset) const {
        const auto result = GetNativeIndex().IsRowValid(logical_offset);
        AssertInfo(result.has_value(),
                   "failed to read row validity: {}",
                   result.what());
        return result.value();
    }

    void
    ApplyValidDataByRange(int64_t logical_offset,
                          int64_t count,
                          TargetBitmapView valid_result) const {
        AssertInfo(
            count >= 0 && valid_result.size() == static_cast<size_t>(count),
            "validity range result size mismatch");
        const auto status =
            GetNativeIndex().IntersectValidity(logical_offset,
                                               static_cast<size_t>(count),
                                               ValidityTarget(valid_result));
        AssertInfo(status == knowhere::Status::success,
                   "failed to apply validity range: {}",
                   KnowhereStatusString(status));
    }

    void
    ApplyValidDataByOffsets(const int64_t* offsets,
                            int64_t count,
                            TargetBitmapView valid_result) const {
        AssertInfo(
            count >= 0 && valid_result.size() == static_cast<size_t>(count),
            "validity offset result size mismatch");
        const auto status = GetNativeIndex().IntersectValidityAt(
            offsets, static_cast<size_t>(count), ValidityTarget(valid_result));
        AssertInfo(status == knowhere::Status::success,
                   "failed to apply validity offsets: {}",
                   KnowhereStatusString(status));
    }

    bool
    HasValidData() const {
        const auto result = GetNativeIndex().HasValidity();
        AssertInfo(result.has_value(),
                   "failed to inspect nullable validity: {}",
                   result.what());
        return result.value();
    }

    int64_t
    GetValidCount() const {
        const auto result = GetNativeIndex().ValidCount();
        AssertInfo(result.has_value(),
                   "failed to read valid count: {}",
                   result.what());
        return static_cast<int64_t>(result.value());
    }

    int64_t
    GetLogicalCount() const {
        const auto result = GetNativeIndex().LogicalCount();
        AssertInfo(result.has_value(),
                   "failed to read logical count: {}",
                   result.what());
        return static_cast<int64_t>(result.value());
    }

 protected:
    bool below_min_effective_rows_ = false;

    virtual const knowhere::Index<knowhere::IndexNode>&
    GetNativeIndex() const = 0;

    static knowhere::MutableBitmapView
    ValidityTarget(TargetBitmapView view) {
        if (view.size() == 0) {
            return {};
        }
        const auto intra = view.offset() % 8;
        AssertInfo(view.size() <= std::numeric_limits<size_t>::max() - intra,
                   "validity window overflows");
        const auto span = intra + view.size();
        auto* bytes = reinterpret_cast<uint8_t*>(view.data());
        AssertInfo(bytes != nullptr, "validity window data is null");
        return {bytes + view.offset() / 8, span / 8 + (span % 8 != 0), intra};
    }

    void
    NormalizeEmptyEmbListOffsets(std::vector<size_t>& offsets) const {
        if (offsets.size() != 1 || !HasValidData()) {
            return;
        }
        // A legacy singleton plus validity describes empty parent lists,
        // including historic L2 indexes. A zero-element marker has no bitmap.
        const auto valid_count = GetValidCount();
        if (valid_count > 0) {
            offsets.resize(static_cast<size_t>(valid_count) + 1, 0);
        }
    }

    void
    CheckEmptyEmbListIds(const int64_t* ids,
                         int64_t rows,
                         int64_t fallback_list_count) const {
        AssertInfo(rows >= 0, "emb list ids row count is negative");
        if (rows == 0) {
            return;
        }
        AssertInfo(ids != nullptr, "emb list ids are null");
        const bool has_valid_data = HasValidData();
        const auto logical_count =
            has_valid_data ? GetLogicalCount() : fallback_list_count;
        for (int64_t i = 0; i < rows; ++i) {
            const auto id = ids[i];
            AssertInfo(id >= 0 && id < logical_count,
                       "emb list id {} out of range {}",
                       id,
                       logical_count);
            if (has_valid_data) {
                AssertInfo(IsRowValid(id), "emb list id {} is null", id);
            }
        }
    }

    template <typename T>
    static std::vector<uint8_t>
    DecodeVectorByIdsResult(const knowhere::DataSetPtr& result) {
        auto tensor = result->GetTensor();
        auto row_num = result->GetRows();
        auto dim = result->GetDim();
        size_t data_size =
            static_cast<size_t>(milvus::GetVecRowSize<T>(dim)) * row_num;
        std::vector<uint8_t> raw_data(data_size);
        milvus::fastmem::FastMemcpy(raw_data.data(), tensor, data_size);
        return raw_data;
    }

    template <typename T>
    static std::pair<std::vector<uint8_t>, std::vector<size_t>>
    DecodeEmbListByIdsResult(const knowhere::DataSetPtr& result) {
        auto tensor = result->GetTensor();
        auto dim = result->GetDim();
        auto num_el_ids = result->GetRows();
        const size_t* offsets_ptr =
            result->Get<const size_t*>(knowhere::meta::EMB_LIST_OFFSET);
        AssertInfo(offsets_ptr != nullptr,
                   "EMB_LIST_OFFSET not found in result");

        size_t total_vecs = offsets_ptr[num_el_ids];
        size_t data_size =
            static_cast<size_t>(milvus::GetVecRowSize<T>(dim)) * total_vecs;
        std::vector<uint8_t> raw_data(data_size);
        milvus::fastmem::FastMemcpy(raw_data.data(), tensor, data_size);

        std::vector<size_t> offsets(offsets_ptr, offsets_ptr + num_el_ids + 1);
        return {std::move(raw_data), std::move(offsets)};
    }

 private:
    MetricType metric_type_;
    int64_t dim_;
};

}  // namespace milvus::index
