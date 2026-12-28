#include "segcore/storagev1translator/SealedIndexTranslator.h"

#include <filesystem>
#include <limits>
#include <optional>
#include <utility>

#include "common/EasyAssert.h"
#include "common/common_type_c.h"
#include "common/resource_c.h"
#include "fmt/core.h"
#include "glog/logging.h"
#include "index/Index.h"
#include "index/IndexFactory.h"
#include "index/Meta.h"
#include "index/ScalarIndex.h"
#include "index/Utils.h"
#include "index/VectorIndex.h"
#include "log/Log.h"
#include "nlohmann/json.hpp"
#include "segcore/CacheMetricAttribution.h"
#include "segcore/Types.h"
#include "segcore/Utils.h"
#include "segcore/memory_planner.h"
#include "storage/LoadSequence.h"
#include "storage/EntryStreamUtils.h"
#include "storage/LoadOverheadController.h"
#include "storage/ThreadPools.h"

namespace milvus::segcore::storagev1translator {

namespace {

int64_t
PolicyBytes(size_t bytes) {
    return static_cast<int64_t>(std::min(
        bytes, static_cast<size_t>(std::numeric_limits<int64_t>::max())));
}

}  // namespace

SealedIndexTranslator::SealedIndexTranslator(
    milvus::index::CreateIndexInfo index_info,
    const milvus::segcore::LoadIndexInfo* load_index_info,
    milvus::tracer::TraceContext ctx,
    milvus::storage::FileManagerContext file_manager_context,
    Config config,
    const milvus::OpContext* op_ctx)
    : index_info_(std::move(index_info)),
      ctx_(ctx),
      file_manager_context_(std::move(file_manager_context)),
      config_(std::move(config)),
      index_key_(fmt::format("seg_{}_si_{}",
                             load_index_info->segment_id,
                             load_index_info->field_id)),
      index_load_info_({load_index_info->enable_mmap,
                        load_index_info->mmap_dir_path,
                        load_index_info->field_type,
                        load_index_info->element_type,
                        load_index_info->index_params,
                        load_index_info->index_size,
                        load_index_info->index_engine_version,
                        std::to_string(load_index_info->index_id),
                        std::to_string(load_index_info->segment_id),
                        std::to_string(load_index_info->field_id),
                        load_index_info->num_rows,
                        load_index_info->dim,
                        load_index_info->index_files,
                        load_index_info->warmup_policy,
                        load_index_info->load_resource_request,
                        load_index_info->no_raw_data_mode,
                        load_index_info->no_raw_data_ttl}),
      meta_(
          load_index_info->enable_mmap
              ? milvus::cachinglayer::StorageType::DISK
              : milvus::cachinglayer::StorageType::MEMORY,
          milvus::cachinglayer::CellIdMappingMode::ALWAYS_ZERO,
          milvus::segcore::getCellDataType(
              /* is_vector */ IsVectorDataType(load_index_info->field_type),
              /* is_index */ true),
          milvus::segcore::getCacheWarmupPolicy(
              load_index_info->warmup_policy,
              /* is_vector */ IsVectorDataType(load_index_info->field_type),
              /* is_index */ true),
          /* support_eviction */
          // if index data supports lazy load internally, we don't need to support eviction for index metadata
          // currently only vector index is possible to support lazy load
          !(IsVectorDataType(load_index_info->field_type) &&
            knowhere::IndexFactory::Instance().FeatureCheck(
                index_info_.index_type, knowhere::feature::LAZY_LOAD)),
          std::nullopt,
          milvus::segcore::MetricAttributionFromShard(load_index_info->shard)) {
    std::optional<milvus::storage::EntryStreamLoadInfo> stream_load_info;
    bool use_shared_memory_overhead_group = false;
    load_resource_request_ = EstimateLoadResource(
        &stream_load_info, &use_shared_memory_overhead_group, op_ctx);

    auto scalar_version =
        milvus::index::GetValueFromConfig<int32_t>(
            config_, milvus::index::SCALAR_INDEX_ENGINE_VERSION)
            .value_or(1);
    if (scalar_version >= 3 && !IsVectorDataType(index_load_info_.field_type)) {
        AssertInfo(stream_load_info.has_value(),
                   "missing stream load info for packed scalar V3 index");
        if (use_shared_memory_overhead_group &&
            !index_load_info_.load_resource_request.has_value()) {
            const auto max_task_overhead =
                stream_load_info->positioned_max_task_transient_bytes;
            auto memory_group =
                milvus::storage::LoadMemoryOverheadController::GetInstance()
                    .GetOrCreate(milvus::ThreadPools::GetLoadExecutorWorkers());
            meta_.loading_overhead_config =
                milvus::cachinglayer::LoadingOverheadConfig{
                    milvus::cachinglayer::LoadingOverheadGroupBinding{
                        std::move(memory_group),
                        PolicyBytes(max_task_overhead)},
                    // Materialized files survive worker completion until index
                    // initialization; keep disk overhead request-local.
                    std::nullopt};
        }
    }
}

LoadResourceRequest
SealedIndexTranslator::EstimateLoadResource(
    std::optional<milvus::storage::EntryStreamLoadInfo>* stream_load_info,
    bool* use_shared_memory_overhead_group,
    const milvus::OpContext* op_ctx) const {
    auto estimated =
        milvus::index::IndexFactory::GetInstance().IndexLoadResource(
            index_load_info_.field_type,
            index_load_info_.element_type,
            index_load_info_.index_engine_version,
            index_load_info_.index_size,
            index_load_info_.index_params,
            index_load_info_.enable_mmap,
            index_load_info_.num_rows,
            index_load_info_.dim,
            index_load_info_.index_files,
            file_manager_context_,
            stream_load_info,
            use_shared_memory_overhead_group,
            op_ctx ? op_ctx->cancellation_token : folly::CancellationToken{});
    if (index_load_info_.load_resource_request.has_value()) {
        return *index_load_info_.load_resource_request;
    }
    return estimated;
}

size_t
SealedIndexTranslator::num_cells() const {
    return 1;
}

milvus::cachinglayer::cid_t
SealedIndexTranslator::cell_id_of(milvus::cachinglayer::uid_t uid) const {
    return 0;
}

milvus::cachinglayer::LoadingResourceUsage
SealedIndexTranslator::estimated_loading_usage(
    const std::vector<milvus::cachinglayer::cid_t>& cids) const {
    if (cids.empty()) {
        return {};
    }
    const auto memory_overhead = load_resource_request_.max_memory_cost -
                                 load_resource_request_.final_memory_cost;
    const auto shared_memory =
        meta_.loading_overhead_config ? memory_overhead : 0;
    // this is an estimation, error could be up to 20%.
    // Preserve the historical 2x disk safety margin for temporary file growth
    // during writes. final_disk_cost is already counted as loaded resource, so
    // the file overhead is the remainder of 2 * max_disk_cost.
    return {milvus::cachinglayer::ResourceUsage(
                load_resource_request_.final_memory_cost,
                load_resource_request_.final_disk_cost),
            milvus::cachinglayer::ResourceUsage(
                memory_overhead - shared_memory,
                load_resource_request_.max_disk_cost * 2 -
                    load_resource_request_.final_disk_cost),
            milvus::cachinglayer::ResourceUsage(shared_memory, 0)};
}

const std::string&
SealedIndexTranslator::key() const {
    return index_key_;
}

std::vector<std::pair<milvus::cachinglayer::cid_t,
                      std::unique_ptr<milvus::index::IndexBase>>>
SealedIndexTranslator::get_cells(milvus::OpContext* ctx,
                                 const std::vector<cid_t>& cids) {
    storage::ScopedLoadSequence load_sequence(
        ctx,
        nullptr,
        milvus::index::GetValueFromConfig<milvus::proto::common::LoadPriority>(
            config_, milvus::LOAD_PRIORITY));
    auto config = config_;
    if (ctx != nullptr && ctx->runtime_load_priority.has_value()) {
        config[milvus::LOAD_PRIORITY] = milvus::ResolveLoadPriority(ctx);
    }

    int64_t segment_id = std::stoll(index_load_info_.segment_id);

    std::unique_ptr<milvus::index::IndexBase> index =
        milvus::index::IndexFactory::GetInstance().CreateIndex(
            index_info_, file_manager_context_);
    index->SetCellSize(milvus::cachinglayer::ResourceUsage(
        load_resource_request_.final_memory_cost,
        load_resource_request_.final_disk_cost));
    if (index_load_info_.enable_mmap && index->IsMmapSupported()) {
        AssertInfo(!index_load_info_.mmap_dir_path.empty(),
                   "mmap directory path is empty");
        auto base_path = std::filesystem::path(index_load_info_.mmap_dir_path) /
                         "index_files" / index_load_info_.index_id /
                         index_load_info_.segment_id /
                         index_load_info_.field_id;
        config[milvus::index::ENABLE_MMAP] = "true";
        config[milvus::index::MMAP_FILE_PATH] = (base_path / "index").string();
        config[milvus::index::EMB_LIST_META_PATH] =
            (base_path / index::EMB_LIST_META_FILE_NAME).string();
        config[milvus::index::EMB_LIST_RAW_INDEX_PATH] =
            (base_path / index::EMB_LIST_RAW_INDEX_FILE_NAME).string();
    } else {
        config[milvus::index::ENABLE_MMAP] = "false";
    }

    // Check for cancellation before loading index data
    CheckCancellation(ctx, segment_id, "LoadIndex");

    // Check scalar index engine version for V3 routing
    auto scalar_version =
        milvus::index::GetValueFromConfig<int32_t>(
            config, milvus::index::SCALAR_INDEX_ENGINE_VERSION)
            .value_or(1);
    if (scalar_version >= 3 && !IsVectorDataType(index_info_.field_type)) {
        config[milvus::index::COLLECTION_ID] =
            file_manager_context_.fieldDataMeta.collection_id;
        LOG_DEBUG("load V3 scalar index with configs: {}", config.dump());
        index->LoadUnified(config, ctx);
    } else {
        LOG_DEBUG("load index with configs: {}", config.dump());
        index->Load(ctx_, config);
    }

    if (index_load_info_.no_raw_data_mode &&
        IsVectorDataType(index_info_.field_type)) {
        auto* vector = dynamic_cast<milvus::index::VectorIndex*>(index.get());
        if (!vector || vector->GetIndexType() != index_info_.index_type) {
            ThrowInfo(DataFormatBroken,
                      "persisted ANN reader type mismatch for field {}",
                      index_load_info_.field_id);
        }
        if (vector->Count() <= 0 || vector->GetValidCount() <= 0) {
            ThrowInfo(
                DataFormatBroken,
                "persisted ANN index has no effective vectors for field {}",
                index_load_info_.field_id);
        }
    } else if (index_load_info_.no_raw_data_ttl) {
        auto* scalar =
            dynamic_cast<milvus::index::ScalarIndex<int64_t>*>(index.get());
        if (!scalar ||
            scalar->GetIndexType() != milvus::index::ScalarIndexType::STLSORT) {
            ThrowInfo(DataFormatBroken,
                      "persisted TTL scalar index type mismatch for field {}",
                      index_load_info_.field_id);
        }
    }

    std::vector<std::pair<cid_t, std::unique_ptr<milvus::index::IndexBase>>>
        result;
    result.emplace_back(std::make_pair(0, std::move(index)));
    return result;
}

Meta*
SealedIndexTranslator::meta() {
    return &meta_;
}
}  // namespace milvus::segcore::storagev1translator
