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

#include <folly/futures/Future.h>
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/QueryResult.h"
#include "index/IndexFactory.h"
#include "index/IndexInfo.h"
#include "index/Utils.h"
#include "index/VectorIndex.h"
#include "indexbuilder/VecIndexCreator.h"
#include "knowhere/dataset.h"
#include "nlohmann/json.hpp"
#include "storage/Types.h"

namespace milvus::indexbuilder {

VecIndexCreator::VecIndexCreator(
    DataType data_type,
    Config& config,
    const storage::FileManagerContext& file_manager_context)
    : VecIndexCreator(data_type, "", 0, config, file_manager_context) {
}

VecIndexCreator::VecIndexCreator(
    DataType data_type,
    const std::string& field_name,
    const int64_t dim,
    Config& config,
    const storage::FileManagerContext& file_manager_context)
    : config_(config), data_type_(data_type) {
    op_context_.build_id = file_manager_context.indexMeta.build_id;
    if (data_type == DataType::VECTOR_ARRAY) {
        // TODO(SpadeA): record dim in config as there's the dim cannot be inferred in
        // parquet due to the serialize method of vector array.
        // This should be a temp solution.
        config_[DIM_KEY] = file_manager_context.indexMeta.dim;
    }

    config_["build_id"] =
        std::to_string(file_manager_context.indexMeta.build_id);

    index::CreateIndexInfo index_info;
    index_info.field_type = data_type_;
    index_info.index_type = index::GetIndexTypeFromConfig(config_);
    index_info.metric_type = index::GetMetricTypeFromConfig(config_);
    index_info.field_name = field_name;
    index_info.index_engine_version =
        index::GetIndexEngineVersionFromConfig(config_);
    index_info.dim = dim;

    index_ = index::IndexFactory::GetInstance().CreateIndex(
        index_info, file_manager_context);
    AssertInfo(index_ != nullptr,
               "[VecIndexCreator]Index is null after create index");
}

int64_t
VecIndexCreator::dim() {
    return index::GetDimFromConfig(config_);
}

void
VecIndexCreator::Build(const milvus::DatasetPtr& dataset,
                       const bool* valid_data,
                       const int64_t valid_data_len) {
    if (valid_data_len > 0) {
        dataset->SetIdMapData(knowhere::IdMapData::FromValidData(
            valid_data, static_cast<size_t>(valid_data_len)));
    }
    index_->BuildWithDataset(dataset, config_);
}

void
VecIndexCreator::Build() {
    CheckCancellation();
    try {
        dynamic_cast<index::VectorIndex&>(*index_).BuildWithContext(
            config_, GetOpContext());
        CheckCancellation();
    } catch (const folly::FutureCancellation&) {
        CleanLocalData();
        ThrowInfo(FollyCancel,
                  "index build cancelled, build_id={}",
                  op_context_.build_id);
    } catch (...) {
        CleanLocalData();
        throw;
    }
}

void
VecIndexCreator::LoadData() {
    CheckCancellation();
    try {
        dynamic_cast<index::VectorIndex&>(*index_).Prepare(config_,
                                                           GetOpContext());
        CheckCancellation();
    } catch (const folly::FutureCancellation&) {
        CleanLocalData();
        ThrowInfo(FollyCancel,
                  "index build cancelled, build_id={}",
                  op_context_.build_id);
    } catch (...) {
        CleanLocalData();
        throw;
    }
    input_prepared_ = true;
}

bool
VecIndexCreator::TryReserveBuild() {
    CheckCancellation();
    return dynamic_cast<index::VectorIndex&>(*index_).TryReserveBuild(config_);
}

milvus::BinarySet
VecIndexCreator::Serialize() {
    return index_->Serialize(config_);
}

void
VecIndexCreator::Load(const milvus::BinarySet& binary_set) {
    index_->Load(binary_set, config_);
}

std::unique_ptr<SearchResult>
VecIndexCreator::Query(const milvus::DatasetPtr& dataset,
                       const SearchInfo& search_info,
                       const BitsetView& bitset,
                       milvus::OpContext* op_context) {
    auto vector_index = dynamic_cast<index::VectorIndex*>(index_.get());
    auto search_result = std::make_unique<SearchResult>();
    vector_index->Query(
        dataset, search_info, bitset, op_context, *search_result);
    return search_result;
}

index::IndexStatsPtr
VecIndexCreator::Upload() {
    return index_->Upload();
}

void
VecIndexCreator::CleanLocalData() {
    auto vector_index = dynamic_cast<index::VectorIndex*>(index_.get());
    vector_index->CleanLocalData();
}

}  // namespace milvus::indexbuilder
