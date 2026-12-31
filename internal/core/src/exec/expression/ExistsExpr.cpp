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

#include "ExistsExpr.h"

#include <algorithm>

#include "bitset/bitset.h"
#include "common/Consts.h"
#include "exec/expression/ActiveRows.h"
#include "exec/expression/ExprCacheHelper.h"
#include "common/EasyAssert.h"
#include "common/Json.h"
#include "common/Tracer.h"
#include "common/ScopedTimer.h"
#include "common/Types.h"
#include "common/Vector.h"
#include "common/bson_view.h"
#include "common/type_c.h"
#include "exec/expression/EvalCtx.h"
#include "monitor/Monitor.h"
#include "opentelemetry/trace/span.h"
#include "segcore/SegmentInterface.h"
#include "segcore/SegmentSealed.h"
#include "segcore/json_stats/JsonKeyStats.h"
#include "segcore/json_stats/utils.h"

namespace milvus {
namespace exec {

void
PhyExistsFilterExpr::PrefetchJsonStatsPath(index::JsonKeyStats& stats,
                                           const std::string& pointer) const {
    stats.PrefetchExistsColumns(op_ctx_, pointer);
}

std::optional<ExprIndexRequirement>
PhyExistsFilterExpr::GetIndexRequirement() const {
    auto req = MakeIndexRequirement(RequiredReader::JsonPath);
    // EXISTS has no cast requirement. Multi-path JSON and projected exact-path
    // readers both answer Exists(Any); path matching still prevents a projected
    // reader from serving a sibling path.
    req.value_type = DataType::NONE;
    return req;
}

void
PhyExistsFilterExpr::DetermineExecPath() {
    // JsonStats is the fallback applied by EnsureExecPathDetermined() when no
    // index serves this path; see SegmentExpr::FallbackToJsonStatsIfEligible().
    auto req = GetIndexRequirement();
    const auto pointer = milvus::Json::pointer(expr_->column_.nested_path_);
    SelectAndCreateIndexReader(*req, [&]() {
        // A legacy projection bitmap excludes JSON null and empty containers.
        return json_reader_ != nullptr &&
               json_reader_->SupportsPathPredicates(pointer);
    });
}

void
PhyExistsFilterExpr::Eval(EvalCtx& context, VectorPtr& result) {
    WaitPrefetch();
    tracer::AutoSpan span(
        "PhyExistsFilterExpr::Eval", tracer::GetRootSpan(), true);
    span.SetAttribute("data_type", static_cast<int>(expr_->column_.data_type_));

    auto input = context.get_offset_input();
    SetHasOffsetInput((input != nullptr));
    auto data_type = expr_->column_.data_type_;
    if (expr_->column_.element_level_) {
        data_type = expr_->column_.element_type_;
    }
    switch (data_type) {
        case DataType::JSON: {
            span.SetAttribute("json_filter_expr_type",
                              is_json_null_ ? "is_json_null" : "exists");
            // Prefer a sparse Take when the original column is available.
            // A path index cannot reverse-lookup an entire JSON document.
            if (exec_path_ == ExprExecPath::ScalarIndex &&
                (!input || !has_data_rows_at_init_)) {
                result = EvalJsonExistsForIndex(input);
            } else if (exec_path_ == ExprExecPath::JsonStats &&
                       !has_offset_input_) {
                milvus::ScopedTimer timer(
                    "exists_json_by_stats",
                    [this](double us) { json_filter_stats_latency_us_ += us; });
                result = EvalJsonExistsForDataSegmentByStats();
            } else {
                result = EvalJsonExistsForDataSegment(context);
            }
            break;
        }
        default:
            ThrowInfo(UnexpectedError, "unsupported data type: {}", data_type);
    }
}

VectorPtr
PhyExistsFilterExpr::EvalJsonExistsForIndex(const OffsetVector* offsets) {
    const auto batch_size = GetNextRealBatchSize(offsets, false);
    if (!batch_size) {
        return nullptr;
    }

    if (cached_index_chunk_id_ != 0) {
        // Use ExprResCache for the full-segment bitset.
        const ExprCacheFlightOptions flight_options{
            op_ctx_ ? &op_ctx_->cancellation_token : nullptr};
        auto cached = ExprCacheHelper::GetOrCompute(
            IsResultCacheAllowed() ? segment_ : nullptr,
            snapshot_,
            [this]() { return CacheSignature(); },
            active_count_,
            [&]() -> ExprCacheHelper::ComputeResult {
                auto pointer =
                    milvus::Json::pointer(expr_->column_.nested_path_);
                AssertInfo(json_reader_ != nullptr,
                           "Cannot find json index with path: " + pointer);
                TargetBitmap res = is_json_null_
                                       ? json_reader_->IsJsonNull(pointer)
                                       : json_reader_->Exists(pointer);
                TargetBitmap valid(res.size(), true);
                return {std::move(res), std::move(valid)};
            },
            /*enable_cache_write=*/true,
            feature_recorder_,
            !expr_->column_.element_level_ && !selected_element_level_result_
                ? &flight_options
                : nullptr);
        cached_index_chunk_res_ = std::move(cached.result);
        cached_index_chunk_valid_res_ = std::move(cached.valid);
        cached_index_chunk_id_ = 0;
    }
    if (offsets) {
        return GatherCachedResultByOffsets(
            *cached_index_chunk_res_, *cached_index_chunk_valid_res_, *offsets);
    }
    return SliceCachedIndexResult(false);
}

VectorPtr
PhyExistsFilterExpr::EvalJsonExistsForDataSegment(EvalCtx& context) {
    auto* input = context.get_offset_input();
    const auto& bitmap_input = context.get_bitmap_input();
    milvus::ScopedTimer timer("exists_json_bruteforce", [this](double us) {
        json_filter_bruteforce_latency_us_ += us;
    });

    auto real_batch_size =
        has_offset_input_ ? input->size() : GetNextBatchSize();
    if (real_batch_size == 0) {
        return nullptr;
    }
    auto res_vec =
        std::make_shared<ColumnVector>(TargetBitmap(real_batch_size, false),
                                       TargetBitmap(real_batch_size, true));
    TargetBitmapView res(res_vec->GetRawData(), real_batch_size);
    TargetBitmapView valid_res(res_vec->GetValidRawData(), real_batch_size);

    auto pointer = milvus::Json::pointer(expr_->column_.nested_path_);
    int processed_cursor = 0;
    auto execute_sub_batch =
        [ this, &bitmap_input, &
          processed_cursor ]<FilterType filter_type = FilterType::sequential>(
            const milvus::Json* data,
            ValidityView valid_data,
            const int32_t* offsets,
            const int size,
            TargetBitmapView res,
            TargetBitmapView valid_res,
            const std::string& pointer) {
        // If data is nullptr, this chunk was skipped by SkipIndex.
        // We only need to update processed_cursor for bitmap_input indexing.
        if (data == nullptr) {
            processed_cursor += size;
            return;
        }
        ForEachActiveRow(bitmap_input, processed_cursor, size, [&](int i) {
            auto offset = i;
            if constexpr (filter_type == FilterType::random) {
                offset = (offsets) ? offsets[i] : i;
            }
            if (valid_data && !valid_data[offset]) {
                res[i] = false;
                return;
            }
            res[i] = is_json_null_ ? data[offset].is_null(pointer)
                                   : data[offset].exist(pointer);
        });
        processed_cursor += size;
    };

    int64_t processed_size;
    if (has_offset_input_) {
        processed_size = ProcessDataByOffsets<Json>(execute_sub_batch,
                                                    std::nullptr_t{},
                                                    input,
                                                    res,
                                                    valid_res,
                                                    pointer);
    } else {
        processed_size = ProcessDataByScan<Json>(
            execute_sub_batch, std::nullptr_t{}, res, valid_res, pointer);
    }
    AssertInfo(processed_size == real_batch_size,
               "internal error: expr processed rows {} not equal "
               "expect batch size {}",
               processed_size,
               real_batch_size);
    return res_vec;
}

VectorPtr
PhyExistsFilterExpr::EvalJsonExistsForDataSegmentByStats() {
    auto real_batch_size = GetNextBatchSize();
    if (real_batch_size == 0) {
        return nullptr;
    }

    auto pointer = milvus::index::JsonPointer(expr_->column_.nested_path_);
    if (cached_index_chunk_id_ != 0 &&
        segment_->type() == SegmentType::Sealed &&
        !TryUseCachedIndexBitmaps(std::move(prefetched_json_stats_cache_))) {
        cached_index_chunk_id_ = 0;

        const ExprCacheFlightOptions flight_options{
            op_ctx_ ? &op_ctx_->cancellation_token : nullptr};
        auto cached = ExprCacheHelper::GetOrCompute(
            IsResultCacheAllowed() ? segment_ : nullptr,
            snapshot_,
            [this]() { return CacheSignature(); },
            active_count_,
            [&]() -> ExprCacheHelper::ComputeResult {
                auto segment =
                    static_cast<const segcore::SegmentSealed*>(segment_);
                auto field_id = expr_->column_.field_id_;
                auto index = segment->GetJsonStats(op_ctx_, field_id);
                Assert(index.get() != nullptr);

                TargetBitmap res(active_count_);
                TargetBitmapView res_view(res);

                // process shredding data
                {
                    milvus::ScopedTimer timer(
                        "exists_json_stats_shredding_data", [this](double us) {
                            json_stats_shredding_latency_us_ += us;
                        });
                    auto shredding_fields =
                        index->GetShreddingFieldsWithPrefix(pointer);
                    // Resolve scalar validity first, regardless of field name
                    // order, before touching any array columns.
                    for (const auto& field : shredding_fields) {
                        if (index->GetShreddingJsonType(field) ==
                            index::JSONType::ARRAY) {
                            continue;
                        }
                        if (res_view.all()) {
                            break;
                        }
                        index->ExecutorForUnresolvedValid(
                            op_ctx_, field, res_view);
                    }

                    // Only inspect array validity for cells that still have
                    // unresolved rows. Any valid shredded array (including [],
                    // [null], [{}]) establishes path presence without reading
                    // BSON payloads.
                    for (const auto& field : shredding_fields) {
                        if (index->GetShreddingJsonType(field) !=
                            index::JSONType::ARRAY) {
                            continue;
                        }
                        if (res_view.all()) {
                            break;
                        }
                        index->ExecutorForUnresolvedValid(
                            op_ctx_, field, res_view);
                    }
                }

                // process shared data
                if (!res_view.all()) {
                    milvus::ScopedTimer timer(
                        "exists_json_stats_shared_data", [this](double us) {
                            json_stats_shared_latency_us_ += us;
                        });
                    index->ExecuteForSharedData(
                        op_ctx_,
                        bson_index_,
                        pointer,
                        [&](BsonView bson, uint32_t row_id, uint32_t offset) {
                            // A parent can have children in both layouts. An
                            // empty shared child must not erase a shredded hit.
                            if (!bson.IsBsonValueEmpty(offset)) {
                                res_view[row_id] = true;
                            }
                        });
                }

                if (!res_view.all()) {
                    CompleteJsonStatsExistence(pointer, res);
                }
                TargetBitmap valid(active_count_, true);
                return {std::move(res), std::move(valid)};
            },
            /*enable_cache_write=*/true,
            feature_recorder_,
            !expr_->column_.element_level_ ? &flight_options : nullptr);
        cached_index_chunk_res_ = std::move(cached.result);
        cached_index_chunk_valid_res_ = std::move(cached.valid);
    }

    AssertInfo(cached_index_chunk_res_ != nullptr &&
                   cached_index_chunk_valid_res_ != nullptr,
               "json stats cached bitmaps are missing");
    if (execute_all_at_once_ && current_data_global_pos_ == 0 &&
        int64_t(cached_index_chunk_res_->size()) == active_count_ &&
        int64_t(cached_index_chunk_valid_res_->size()) == active_count_) {
        current_data_global_pos_ = active_count_;
        return ExprCacheHelper::MoveToColumn(
            std::move(cached_index_chunk_res_),
            std::move(cached_index_chunk_valid_res_));
    }
    AssertInfo(int64_t(cached_index_chunk_res_->size()) >=
                   current_data_global_pos_ + real_batch_size,
               "json stats bitmap covers {} rows, batch needs rows [{}, {})",
               cached_index_chunk_res_->size(),
               current_data_global_pos_,
               current_data_global_pos_ + real_batch_size);
    AssertInfo(
        int64_t(cached_index_chunk_valid_res_->size()) >=
            current_data_global_pos_ + real_batch_size,
        "json stats valid bitmap covers {} rows, batch needs rows [{}, {})",
        cached_index_chunk_valid_res_->size(),
        current_data_global_pos_,
        current_data_global_pos_ + real_batch_size);
    TargetBitmap result;
    TargetBitmap valid_result;
    result.append(
        *cached_index_chunk_res_, current_data_global_pos_, real_batch_size);
    valid_result.append(*cached_index_chunk_valid_res_,
                        current_data_global_pos_,
                        real_batch_size);
    MoveCursor();
    return std::make_shared<ColumnVector>(std::move(result),
                                          std::move(valid_result));
}

void
PhyExistsFilterExpr::CompleteJsonStatsExistence(const std::string& pointer,
                                                TargetBitmap& exists) {
    // Shared BSON postings skip explicit nulls and legacy shredded string
    // columns drop empty strings. Resolve remaining rows against the source
    // column before caching the full result.
    if (exists.empty()) {
        return;
    }
    const size_t total = exists.size();
    const size_t resolved = exists.count();
    const size_t unresolved = total - resolved;
    if (unresolved == 0) {
        return;
    }

    auto column = CaptureDataScanResources().first;
    AssertInfo(column != nullptr,
               "JSON path existence requires the data column");

    const auto check_cancellation = [this]() {
        if (op_ctx_ != nullptr &&
            op_ctx_->cancellation_token.isCancellationRequested()) {
            throw folly::FutureCancellation();
        }
    };

    constexpr size_t kSparseRecheckMaxDenominator = 4;  // <= 25% unresolved
    const auto batch_limit = std::max<int64_t>(raw_batch_size_, 1);

    if (resolved == 0) {
        // Completely unresolved segment: run a straight sequential raw scan
        // without whole-suffix prefetch so cancellation bounds pinned cells.
        check_cancellation();
        auto options = ColumnInterface::ScanOptions::ForData(
            0,
            DataTargetType<Json>(),
            ColumnInterface::ScanPinPolicy::CursorOwned,
            /*prefetch=*/false);
        auto cursor = column->Scan(op_ctx_, options);
        AssertInfo(cursor != nullptr,
                   "JSON path existence requires a scannable data column");
        ScanBatch batch;
        const auto total_rows = static_cast<int64_t>(total);
        int64_t pos = 0;
        while (pos < total_rows) {
            check_cancellation();
            const auto limit = std::min(batch_limit, total_rows - pos);
            AssertInfo(
                cursor->Next(limit, ScanReadMode::DataAndValidity, &batch) &&
                    batch.row_id_start == pos && batch.size > 0 &&
                    batch.size <= limit && !batch.data_skipped,
                "Incomplete JSON existence scan at row {}",
                pos);
            const auto* values = batch.values.data_as<Json>();
            for (int64_t i = 0; i < batch.size; ++i) {
                exists[pos + i] = (!batch.validity || batch.validity[i]) &&
                                  values[i].exist(pointer);
            }
            pos += batch.size;
        }
        return;
    }

    if (unresolved > total / kSparseRecheckMaxDenominator) {
        // Dense unresolved set: sequential masked scan skips already-true rows
        // and seeks past all-resolved gaps between batches.
        auto first_unresolved = exists.find_first(false);
        if (!first_unresolved.has_value()) {
            return;
        }
        check_cancellation();
        int64_t pos = static_cast<int64_t>(*first_unresolved);
        // Disable whole-suffix prefetch so Seek skips resolved cells and
        // cancellation never pins subsequent cold cells.
        auto options = ColumnInterface::ScanOptions::ForData(
            pos,
            DataTargetType<Json>(),
            ColumnInterface::ScanPinPolicy::CursorOwned,
            /*prefetch=*/false);
        auto cursor = column->Scan(op_ctx_, options);
        AssertInfo(cursor != nullptr,
                   "JSON path existence requires a scannable data column");
        ScanBatch batch;
        const auto total_rows = static_cast<int64_t>(total);
        while (pos < total_rows) {
            check_cancellation();
            const auto limit = std::min(batch_limit, total_rows - pos);
            AssertInfo(
                cursor->Next(limit, ScanReadMode::DataAndValidity, &batch) &&
                    batch.row_id_start == pos && batch.size > 0 &&
                    batch.size <= limit && !batch.data_skipped,
                "Incomplete JSON existence masked scan at row {}",
                pos);
            const auto* values = batch.values.data_as<Json>();
            for (int64_t i = 0; i < batch.size; ++i) {
                const auto row_id = pos + i;
                if (exists[row_id]) {
                    continue;
                }
                exists[row_id] = (!batch.validity || batch.validity[i]) &&
                                 values[i].exist(pointer);
            }
            pos += batch.size;
            if (pos < total_rows) {
                auto next = exists.find_next(pos - 1, false);
                if (!next.has_value()) {
                    break;
                }
                const auto next_pos = static_cast<int64_t>(*next);
                if (next_pos > pos) {
                    cursor->Seek(next_pos);
                    pos = next_pos;
                }
            }
        }
        return;
    }

    // Sparse unresolved set: batch unresolved offsets into Take.
    std::vector<int64_t> offsets;
    const auto limit = std::min(static_cast<size_t>(batch_limit), unresolved);
    offsets.reserve(limit);
    for (auto row = exists.find_first(false); row.has_value();) {
        check_cancellation();
        offsets.clear();
        while (row && offsets.size() < limit) {
            offsets.push_back(*row);
            row = exists.find_next(*row, false);
        }
        auto take = column->Take(
            op_ctx_,
            ColumnInterface::TakeOptions{ColumnInterface::OffsetView::From(
                                             offsets.data(), offsets.size()),
                                         DataTargetType<Json>(),
                                         nullptr});
        AssertInfo(take && take->Size() == offsets.size(),
                   "JSON existence requires one value per unresolved row");
        const auto values = take->Access<Json>();
        for (size_t i = 0; i < offsets.size(); ++i) {
            const auto value = values[i];
            exists[offsets[i]] = value.is_valid && value.value->exist(pointer);
        }
    }
}

}  //namespace exec
}  // namespace milvus
