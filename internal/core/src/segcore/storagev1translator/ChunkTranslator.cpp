// Copyright (C) 2019-2025 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include "segcore/storagev1translator/ChunkTranslator.h"

#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "cachinglayer/Utils.h"
#include "segcore/Utils.h"
#include "common/ChunkWriter.h"
#include "common/EasyAssert.h"
#include "common/Types.h"
#include "common/SystemProperty.h"
#include "segcore/Utils.h"
#include "storage/LoadContext.h"
#include "storage/LoadScheduling.h"
#include "storage/AsyncLoadExecutor.h"
#include "storage/ThreadPools.h"
#include "storage/RemoteChunkManagerSingleton.h"
#include "storage/Util.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"
#include "mmap/Types.h"

namespace milvus::segcore::storagev1translator {

void
virtual_chunk_config(int64_t total_row_count,
                     int64_t nr_chunks,
                     const std::vector<int64_t>& num_rows_until_chunk,
                     int64_t& virt_chunk_order,
                     std::vector<int64_t>& vcid_to_cid_arr) {
    // if there is no chunks, just use a single virtual chunk
    if (nr_chunks == 0) {
        virt_chunk_order = 0;
        vcid_to_cid_arr.resize(1);
        vcid_to_cid_arr[0] = 0;
        return;
    }

    // simply assume `avg_num_rows_per_chunk` is far less than 2^64, even far less than 2^32
    auto avg_num_rows_per_chunk = total_row_count / nr_chunks;
    virt_chunk_order = 0;
    while (avg_num_rows_per_chunk >= 2 * (1 << virt_chunk_order)) {
        virt_chunk_order++;
    }
    auto num_rows_per_virt_chunk = 1 << virt_chunk_order;
    auto nr_virt_chunks = total_row_count / num_rows_per_virt_chunk;
    if (total_row_count % num_rows_per_virt_chunk != 0) {
        ++nr_virt_chunks;
    }
    vcid_to_cid_arr.resize(nr_virt_chunks);
    size_t cid = 0;
    for (size_t i = 0; i < vcid_to_cid_arr.size(); i++) {
        // svc is the start row of the virtual chunk, it must be less than `total_row_count`
        int64_t svc = i * num_rows_per_virt_chunk;
        // find the first cid whose end row is greater than svc
        // cid will not be out of range, because svc is always less than `total_row_count`
        // and the last item of `num_rows_until_chunk` is `total_row_count`
        while (svc >= num_rows_until_chunk[cid + 1]) {
            ++cid;
        }
        vcid_to_cid_arr[i] = cid;
    }
}

ChunkTranslator::ChunkTranslator(
    int64_t segment_id,
    FieldMeta field_meta,
    FieldDataInfo field_data_info,
    std::vector<FileInfo>&& file_infos,
    bool use_mmap,
    bool mmap_populate,
    milvus::proto::common::LoadPriority load_priority,
    const std::string& warmup_policy)
    : segment_id_(segment_id),
      field_id_(field_data_info.field_id),
      field_meta_(field_meta),
      key_(fmt::format("seg_{}_f_{}", segment_id, field_meta.get_id().get())),
      use_mmap_(use_mmap),
      mmap_populate_(mmap_populate),
      file_infos_(std::move(file_infos)),
      mmap_dir_path_(field_data_info.mmap_dir_path),
      meta_(use_mmap ? milvus::cachinglayer::StorageType::DISK
                     : milvus::cachinglayer::StorageType::MEMORY,
            milvus::cachinglayer::CellIdMappingMode::IDENTICAL,
            milvus::segcore::getCellDataType(
                IsVectorDataType(field_meta.get_data_type()),
                /* is_index */ false),
            // Use getCacheWarmupPolicy to resolve: user setting > global config
            milvus::segcore::getCacheWarmupPolicy(
                warmup_policy,
                IsVectorDataType(field_meta.get_data_type()),
                /* is_index */ false,
                /* in_load_list*/ field_data_info.in_load_list),
            /* support_eviction */ true,
            field_data_info.shard),
      load_priority_(load_priority) {
    AssertInfo(!SystemProperty::Instance().IsSystem(FieldId(field_id_)),
               "ChunkTranslator not supported for system field");
    meta_.num_rows_until_chunk_.push_back(0);
    for (const auto& info : file_infos_) {
        meta_.num_rows_until_chunk_.push_back(
            meta_.num_rows_until_chunk_.back() + info.row_count);
    }
    if (!(meta_.num_rows_until_chunk_.back() == field_data_info.row_count)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  fmt::format("data lost while loading column {}: found "
                              "num rows {} but expected {}",
                              field_data_info.field_id,
                              meta_.num_rows_until_chunk_.back(),
                              field_data_info.row_count));
    }
    virtual_chunk_config(field_data_info.row_count,
                         file_infos_.size(),
                         meta_.num_rows_until_chunk_,
                         meta_.virt_chunk_order_,
                         meta_.vcid_to_cid_arr_);
}

size_t
ChunkTranslator::num_cells() const {
    return file_infos_.size();
}

milvus::cachinglayer::cid_t
ChunkTranslator::cell_id_of(milvus::cachinglayer::uid_t uid) const {
    // For now, the cell id is identical to the uid, so the meta_.cell_id_mapping_mode is IDENTICAL.
    // Note: if you want to use a customized cell id mapping mode, don't forget to change the meta_.cell_id_mapping_mode to CUSTOMIZED.
    return uid;
}

milvus::cachinglayer::LoadingResourceUsage
ChunkTranslator::estimated_loading_usage(
    const std::vector<milvus::cachinglayer::cid_t>& cids) const {
    int64_t memory_size = 0;
    for (const auto cid : cids) {
        AssertInfo(cid < file_infos_.size(), "cid out of range");
        memory_size += file_infos_[cid].memory_size;
    }
    if (use_mmap_) {
        return {{0, memory_size}, {memory_size * 2, memory_size}, {}};
    }
    return {{memory_size, 0}, {memory_size, 0}, {}};
}

const std::string&
ChunkTranslator::key() const {
    return key_;
}

std::vector<
    std::pair<milvus::cachinglayer::cid_t, std::unique_ptr<milvus::Chunk>>>
ChunkTranslator::get_cells(
    milvus::OpContext* ctx,
    const std::vector<milvus::cachinglayer::cid_t>& cids) {
    return folly::coro::blockingWait(get_cells_async(ctx, cids));
}

folly::coro::Task<std::vector<
    std::pair<milvus::cachinglayer::cid_t, std::unique_ptr<milvus::Chunk>>>>
ChunkTranslator::get_cells_async(
    milvus::OpContext* ctx,
    const std::vector<milvus::cachinglayer::cid_t>& cids) {
    storage::LoadContext operation(
        ctx,
        load_priority_,
        co_await folly::coro::co_current_cancellation_token);
    ctx = &operation.ctx;
    const auto runtime_priority = *ctx->runtime_load_priority;
    const auto priority = ToIOLoadPriority(runtime_priority);
    CheckCancellation(
        ctx, segment_id_, field_id_, "ChunkTranslator::get_cells()");
    std::vector<
        std::pair<milvus::cachinglayer::cid_t, std::unique_ptr<milvus::Chunk>>>
        cells;
    cells.reserve(cids.size());
    for (const auto cid : cids) {
        AssertInfo(cid < file_infos_.size(), "cid out of range");
    }
    auto rcm = storage::RemoteChunkManagerSingleton::GetInstance()
                   .GetRemoteChunkManager();
    auto worker = storage::BindLoadWorker(PriorityForLoad(runtime_priority),
                                          runtime_priority);
    // Consume in CID order and bound completed but unconverted codecs as
    // well as outstanding reads. Keep the original fan-out for background I/O.
    const auto readers = runtime_priority == LoadSchedulingPriority::Urgent
                             ? storage::GetQueryReadWorkerLimit()
                             : 0;
    const auto initial = readers ? std::min(readers, cids.size()) : cids.size();
    std::vector<folly::SemiFuture<std::unique_ptr<storage::DataCodec>>> futures;
    futures.reserve(cids.size());
    auto submit = [&] {
        const auto cid = cids[futures.size()];
        futures.emplace_back(
            folly::via(worker.copy(),
                       [manager = rcm.get(),
                        file = file_infos_[cid].file_path,
                        token = ctx->cancellation_token] {
                           return storage::DownloadAndDeserialize(
                               manager, false, std::nullopt, file, token);
                       })
                .semi());
    };
    std::exception_ptr first_error;
    try {
        while (futures.size() < initial) {
            if (ctx->cancellation_token.isCancellationRequested()) {
                CheckCancellation(ctx,
                                  segment_id_,
                                  field_id_,
                                  "ChunkTranslator::get_cells()");
            }
            submit();
        }
    } catch (...) {
        first_error = std::current_exception();
    }
    for (size_t i = 0; i < futures.size(); ++i) {
        try {
            // Cancellation cannot abandon reads borrowing the chunk manager.
            auto codec = co_await folly::coro::co_withCancellation(
                folly::CancellationToken{}, std::move(futures[i]));
            if (first_error) {
                continue;
            }
            CheckCancellation(
                ctx, segment_id_, field_id_, "ChunkTranslator::get_cells()");
            if (futures.size() < cids.size()) {
                submit();
            }
            const auto cid = cids[i];
            auto reader = codec->GetReader();
            auto arrays = read_single_column_batches(reader->reader);
            std::unique_ptr<milvus::Chunk> chunk;
            if (!use_mmap_) {
                chunk = create_chunk(field_meta_, arrays);
            } else {
                const auto filepath =
                    std::filesystem::path(mmap_dir_path_) /
                    fmt::format(
                        "seg_{}_fid_{}_{}", segment_id_, field_id_, cid);
                std::filesystem::create_directories(
                    std::filesystem::path(mmap_dir_path_));
                LOG_INFO("segment {} mmaping field {} chunk {} to path {}",
                         segment_id_,
                         field_id_,
                         cid,
                         filepath.string());
                chunk = create_chunk(field_meta_,
                                     arrays,
                                     mmap_populate_,
                                     filepath.string(),
                                     priority);
            }
            cells.emplace_back(cid, std::move(chunk));
        } catch (...) {
            if (!first_error) {
                first_error = std::current_exception();
            }
        }
    }
    if (first_error) {
        std::rethrow_exception(first_error);
    }
    CheckCancellation(
        ctx, segment_id_, field_id_, "ChunkTranslator::get_cells()");
    co_return cells;
}

}  // namespace milvus::segcore::storagev1translator
