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

namespace {

// Determine whether each unresolved BSON array contains a nonempty value for
// EXISTS. Resolved rows in mixed scan batches need no BSON parsing.
void
EvaluateShreddedArrayExists(const std::string_view* values,
                            ValidityView valid,
                            size_t size,
                            TargetBitmapView result,
                            TargetBitmapView /*valid_result*/,
                            TargetBitmapView resolved) {
    // The executor slices result for each scan batch; resolved spans the segment.
    const auto resolved_batch = resolved.view(result.offset(), size);
    for (size_t i = 0; i < size; ++i) {
        // Rows already matched by another descendant need no BSON parsing.
        if (resolved_batch[i] || (valid && !valid[i])) {
            result[i] = false;
            continue;
        }
        // A nonempty BSON array establishes presence. The raw check resolves
        // arrays the legacy evaluator considers empty.
        BsonView bson(reinterpret_cast<const uint8_t*>(values[i].data()),
                      values[i].size());
        auto array = bson.ParseAsArrayAtOffset(0);
        result[i] = array.has_value() && !BsonView::IsBsonValueEmpty(*array);
    }
}

}  // namespace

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
    auto res = MoveOrSliceBitmap(*cached_index_chunk_res_,
                                 *cached_index_chunk_valid_res_,
                                 current_index_chunk_pos_,
                                 *batch_size);
    current_index_chunk_pos_ += *batch_size;
    return res;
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
                    // Resolve cheap scalar validity first, regardless of field
                    // name order, before reading any array payloads.
                    for (const auto& field : shredding_fields) {
                        if (index->GetShreddingJsonType(field) ==
                            index::JSONType::ARRAY) {
                            continue;
                        }
                        if (res_view.all()) {
                            break;
                        }
                        TargetBitmap temp_valid(active_count_, true);
                        TargetBitmapView temp_valid_view(temp_valid);
                        index->ExecutorForGettingValid(
                            op_ctx_, field, temp_valid_view);
                        res_view |= temp_valid_view;
                    }

                    // Only read arrays if scalar validity left unresolved rows.
                    for (const auto& field : shredding_fields) {
                        if (index->GetShreddingJsonType(field) !=
                            index::JSONType::ARRAY) {
                            continue;
                        }
                        if (res_view.all()) {
                            break;
                        }
                        TargetBitmap array_exists(active_count_, false);
                        // Fully resolved cells need neither payload nor
                        // validity. Mixed cells still skip resolved rows in
                        // the evaluator; its validity output is unused.
                        index->ExecutorForUnresolvedShreddingData<
                            std::string_view>(op_ctx_,
                                              field,
                                              EvaluateShreddedArrayExists,
                                              TargetBitmapView(array_exists),
                                              TargetBitmapView(array_exists),
                                              res_view);
                        res_view |= TargetBitmapView(array_exists);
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
        cached_index_chunk_res_ = cached.result;
    }

    auto res = MoveOrSliceBitmap(
        *cached_index_chunk_res_, current_data_global_pos_, real_batch_size);
    MoveCursor();
    return res;
}

void
PhyExistsFilterExpr::CompleteJsonStatsExistence(const std::string& pointer,
                                                TargetBitmap& exists) {
    // Shared BSON postings skip explicit nulls and legacy shredded string
    // columns drop empty strings. Resolve remaining rows against the source
    // column before caching the full result.
    auto column = CaptureDataScanResources().first;
    AssertInfo(column != nullptr,
               "JSON path existence requires the data column");
    std::vector<int64_t> offsets;
    const auto limit =
        std::min(static_cast<size_t>(raw_batch_size_), exists.size());
    offsets.reserve(limit);
    for (auto row = exists.find_first(false); row.has_value();) {
        if (op_ctx_ != nullptr &&
            op_ctx_->cancellation_token.isCancellationRequested()) {
            throw folly::FutureCancellation();
        }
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
