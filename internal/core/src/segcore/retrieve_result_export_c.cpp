// Copyright (C) 2019-2026 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include "segcore/retrieve_result_export_c.h"

#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <arrow/c/abi.h>
#include <folly/CancellationToken.h>
#include <folly/ScopeGuard.h>

#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/CGoCatch.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/SystemProperty.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "futures/Future.h"
#include "monitor/scope_metric.h"
#include "query/PlanImpl.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/OutputFields.h"
#include "segcore/SegmentInterface.h"
#include "segcore/SegmentReadLease.h"
#include "segcore/Utils.h"
#include "segcore/arrow_field_utils.h"
#include "storage/LoadPriority.h"

using milvus::DataArray;
using milvus::FieldId;
using milvus::segcore::ArrowExportFailure;
using milvus::segcore::EmptyExtraFieldArrowType;
using milvus::segcore::FieldDataToArrow;
using milvus::segcore::MergeBase;
using milvus::segcore::MergeDataArray;
using milvus::segcore::MilvusField;
using milvus::segcore::SegmentInternalInterface;

namespace {

void
ReleaseArrowSchemaIfNeeded(ArrowSchema* schema) {
    if (schema != nullptr && schema->release != nullptr) {
        schema->release(schema);
    }
}

void
ReleaseArrowArrayIfNeeded(ArrowArray* array) {
    if (array != nullptr && array->release != nullptr) {
        array->release(array);
    }
}

// Mirrors AcquireSegmentReadLease in segment_c.cpp: growing segments are not
// gated (there is no lazy-load publish to race with), while sealed segments
// require a read lease held for the duration of the bulk_subscript calls to
// prevent torn reads during concurrent lazy-load publish.
std::shared_ptr<milvus::segcore::SegmentReadLease>
AcquireSegmentReadLease(milvus::segcore::SegmentInterface* segment,
                        const folly::CancellationToken& cancel_token) {
    if (segment->type() == SegmentType::Growing) {
        return nullptr;
    }

    auto sealed =
        dynamic_cast<milvus::segcore::ChunkedSegmentSealedImpl*>(segment);
    AssertInfo(sealed != nullptr,
               "sealed segment {} does not support request read leases",
               segment->get_segment_id());
    return sealed->AcquireReadLease(cancel_token);
}

// Groups the rows of one FillRetrieveFieldsOrdered call that belong to the
// same segment, mirroring OrderedSegmentFields in search_result_export_c.cpp.
struct RetrieveSegmentFields {
    SegmentInternalInterface* segment{nullptr};
    std::shared_ptr<milvus::segcore::SegmentReadLease> read_lease;
    std::shared_ptr<const milvus::segcore::SegmentReadSnapshot> snapshot;
    std::vector<int64_t> segment_offsets;
    std::vector<int64_t> result_positions;
    std::map<FieldId, std::unique_ptr<DataArray>> fields;
};

// Build a RecordBatch with the correctly typed but empty columns for the
// requested output fields. When field_ids_ is empty (zero columns) but
// total_rows > 0, the batch still reports total_rows rows so that callers
// see the right row count.
arrow::Result<std::shared_ptr<arrow::RecordBatch>>
BuildEmptyRetrieveBatch(milvus::query::RetrievePlan* plan, int64_t total_rows) {
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    fields.reserve(plan->field_ids_.size());
    arrays.reserve(plan->field_ids_.size());

    for (auto field_id : plan->field_ids_) {
        if (milvus::SystemProperty::Instance().IsSystem(field_id)) {
            auto arrow_type = arrow::int64();
            ARROW_ASSIGN_OR_RAISE(auto arr, arrow::MakeEmptyArray(arrow_type));
            fields.push_back(
                MilvusField(field_id.get() == 0 ? "RowID" : "Timestamp",
                            arrow_type,
                            false,
                            field_id,
                            milvus::DataType::INT64));
            arrays.push_back(std::move(arr));
            continue;
        }
        auto& field_meta = plan->schema_->operator[](field_id);
        auto name = std::string(field_meta.get_name().get());
        ARROW_ASSIGN_OR_RAISE(auto arrow_type,
                              EmptyExtraFieldArrowType(field_meta));
        ARROW_ASSIGN_OR_RAISE(auto arr, arrow::MakeEmptyArray(arrow_type));
        fields.push_back(MilvusField(name,
                                     arrow_type,
                                     field_meta.is_nullable(),
                                     field_id,
                                     field_meta.get_data_type()));
        arrays.push_back(std::move(arr));
    }

    // With zero columns there is no array length to stay consistent with,
    // so report the true row count. With columns present, each array was
    // built as MakeEmptyArray (length 0), so the batch must report 0 rows.
    int64_t num_rows = fields.empty() ? total_rows : 0;
    return arrow::RecordBatch::Make(
        arrow::schema(std::move(fields)), num_rows, std::move(arrays));
}

// Build the non-empty RecordBatch from the field data merged into
// caller-requested row order, mirroring BuildExplicitFieldsBatch in
// search_result_export_c.cpp.
arrow::Result<std::shared_ptr<arrow::RecordBatch>>
BuildRetrieveFieldsBatch(
    milvus::query::RetrievePlan* plan,
    const std::map<FieldId, std::unique_ptr<DataArray>>& ordered_fields,
    int64_t total_rows) {
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    fields.reserve(plan->field_ids_.size());
    arrays.reserve(plan->field_ids_.size());

    for (auto field_id : plan->field_ids_) {
        auto it = ordered_fields.find(field_id);
        if (it == ordered_fields.end()) {
            return arrow::Status::Invalid(
                "missing ordered field data for field id ", field_id.get());
        }
        if (milvus::SystemProperty::Instance().IsSystem(field_id)) {
            auto name = field_id.get() == 0 ? std::string("RowID")
                                            : std::string("Timestamp");
            ARROW_ASSIGN_OR_RAISE(
                auto converted,
                FieldDataToArrow(name, *it->second, total_rows));
            auto array = converted.second;
            fields.push_back(MilvusField(
                name, array->type(), false, field_id, milvus::DataType::INT64));
            arrays.push_back(std::move(array));
            continue;
        }
        auto& field_meta = plan->schema_->operator[](field_id);
        auto name = std::string(field_meta.get_name().get());
        ARROW_ASSIGN_OR_RAISE(
            auto converted,
            FieldDataToArrow(
                name, *it->second, total_rows, false, &field_meta));
        auto array = converted.second;
        fields.push_back(MilvusField(name,
                                     array->type(),
                                     field_meta.is_nullable(),
                                     field_id,
                                     field_meta.get_data_type()));
        arrays.push_back(std::move(array));
    }

    return arrow::RecordBatch::Make(
        arrow::schema(std::move(fields)), total_rows, std::move(arrays));
}

}  // namespace

CStatus
FillRetrieveFieldsOrdered(CSegmentInterface* segments,
                          int64_t num_segments,
                          CRetrievePlan c_plan,
                          const int32_t* seg_indices,
                          const int64_t* seg_offsets,
                          int64_t total_rows,
                          ArrowSchema* out_schema,
                          ArrowArray* out_array,
                          void* cancellation_source) {
    try {
        SCOPE_CGO_CALL_METRIC();
        AssertInfo(segments != nullptr, "null segments");
        AssertInfo(num_segments > 0, "num_segments must be positive");
        AssertInfo(c_plan != nullptr, "null retrieve plan");
        AssertInfo(total_rows >= 0, "total_rows must not be negative");
        AssertInfo(total_rows == 0 || seg_indices != nullptr,
                   "null seg_indices for non-empty rows");
        AssertInfo(total_rows == 0 || seg_offsets != nullptr,
                   "null seg_offsets for non-empty rows");
        AssertInfo(out_schema != nullptr, "null ArrowSchema output");
        AssertInfo(out_array != nullptr, "null ArrowArray output");
        AssertInfo(out_schema->release == nullptr,
                   "ArrowSchema output must be empty before export");
        AssertInfo(out_array->release == nullptr,
                   "ArrowArray output must be empty before export");
        auto cleanup = folly::makeGuard([&] {
            ReleaseArrowArrayIfNeeded(out_array);
            ReleaseArrowSchemaIfNeeded(out_schema);
        });

        auto cancel_token = folly::CancellationToken();
        if (cancellation_source != nullptr) {
            auto source =
                static_cast<folly::CancellationSource*>(cancellation_source);
            cancel_token = source->getToken();
        }
        milvus::futures::throwIfCancelled(cancel_token);

        auto* plan = static_cast<milvus::query::RetrievePlan*>(c_plan);

        std::shared_ptr<arrow::RecordBatch> batch;
        if (total_rows == 0 || plan->field_ids_.empty()) {
            auto empty_batch_result = BuildEmptyRetrieveBatch(plan, total_rows);
            if (!empty_batch_result.ok()) {
                return ArrowExportFailure(empty_batch_result.status());
            }
            batch = *empty_batch_result;
        } else {
            // Only segments with selected rows need output tasks.
            std::map<int32_t, RetrieveSegmentFields> segment_fields;
            for (int64_t pos = 0; pos < total_rows; ++pos) {
                auto seg_idx = seg_indices[pos];
                AssertInfo(seg_idx >= 0 && seg_idx < num_segments,
                           "segment index {} out of range [0, {})",
                           seg_idx,
                           num_segments);
                segment_fields[seg_idx].result_positions.push_back(pos);
                segment_fields[seg_idx].segment_offsets.push_back(
                    seg_offsets[pos]);
                segment_fields[seg_idx].segment =
                    static_cast<SegmentInternalInterface*>(segments[seg_idx]);
            }

            if (plan->schema_->is_no_raw_data_mode()) {
                auto estimate_missing_field_bytes =
                    [](const milvus::FieldMeta& fm) {
                        const auto data_type = fm.get_data_type();
                        if (milvus::IsVectorDataType(data_type)) {
                            // Missing nullable vector rows carry validity only.
                            return static_cast<int64_t>(sizeof(bool));
                        }
                        if (!milvus::IsVariableDataType(data_type)) {
                            return static_cast<int64_t>(fm.get_sizeof());
                        }
                        if (fm.default_value().has_value()) {
                            const auto& val = *fm.default_value();
                            if (val.has_string_data()) {
                                return static_cast<int64_t>(
                                    val.string_data().size());
                            }
                            if (val.has_bytes_data()) {
                                return static_cast<int64_t>(
                                    val.bytes_data().size());
                            }
                        }
                        return int64_t{0};
                    };

                // Keep each sealed generation pinned from its size estimate
                // through output materialization.
                const auto max_output_size =
                    milvus::segcore::SegcoreConfig::get_max_output_size();
                AssertInfo(max_output_size >= 0, "negative output byte budget");
                int64_t estimated_size = 0;
                for (auto& [segment_index, selected] : segment_fields) {
                    milvus::futures::throwIfCancelled(cancel_token);
                    selected.read_lease =
                        AcquireSegmentReadLease(selected.segment, cancel_token);
                    if (selected.read_lease) {
                        selected.snapshot =
                            selected.segment->CaptureReadSnapshot();
                    }

                    auto segment_schema =
                        selected.snapshot
                            ? selected.snapshot->get_schema_snapshot()
                            : selected.segment->get_schema_snapshot();
                    std::vector<FieldId> present_fields;
                    present_fields.reserve(plan->field_ids_.size());
                    int64_t missing_average_size = 0;
                    for (auto field_id : plan->field_ids_) {
                        if (milvus::SystemProperty::Instance().IsSystem(
                                field_id) ||
                            (segment_schema != nullptr &&
                             segment_schema->get_fields().find(field_id) !=
                                 segment_schema->get_fields().end())) {
                            present_fields.push_back(field_id);
                            continue;
                        }
                        const auto missing_bytes = estimate_missing_field_bytes(
                            (*plan->schema_)[field_id]);
                        if (!milvus::segcore::TryAddOutputSize(
                                missing_bytes, 1, missing_average_size)) {
                            ThrowInfo(
                                milvus::InvalidParameter,
                                "estimated query output size overflows the "
                                "byte budget");
                        }
                    }

                    int64_t average_size = missing_average_size;
                    if (!present_fields.empty()) {
                        const auto present_average =
                            selected.segment->get_fields_avg_size(
                                present_fields, selected.snapshot);
                        if (!milvus::segcore::TryAddOutputSize(
                                present_average, 1, average_size)) {
                            ThrowInfo(
                                milvus::InvalidParameter,
                                "estimated query output size overflows the "
                                "byte budget");
                        }
                    }
                    if (!milvus::segcore::TryAddOutputSize(
                            average_size,
                            selected.segment_offsets.size(),
                            estimated_size)) {
                        ThrowInfo(
                            milvus::InvalidParameter,
                            "estimated query output size overflows the byte "
                            "budget");
                    }
                }
                if (estimated_size > max_output_size) {
                    ThrowInfo(
                        milvus::InvalidParameter,
                        "estimated query output size {} exceeds remaining "
                        "output byte budget {}",
                        estimated_size,
                        max_output_size);
                }
            }

            auto dynamic_field_id = plan->schema_->get_dynamic_field_id();

            auto materialize_segment = [&,
                                        sequence =
                                            milvus::OpContext{}.sequence_id](
                                           RetrieveSegmentFields&
                                               materialized) {
                milvus::OpContext op_ctx(cancel_token, sequence);
                op_ctx.runtime_load_priority =
                    milvus::kUrgentRuntimeLoadPriority;
                auto local_read_lease =
                    materialized.read_lease
                        ? std::shared_ptr<milvus::segcore::SegmentReadLease>{}
                        : AcquireSegmentReadLease(materialized.segment,
                                                  cancel_token);
                auto snapshot =
                    materialized.read_lease
                        ? materialized.snapshot
                        : materialized.segment->CaptureReadSnapshot();
                auto fetch_one = [&](FieldId field_id,
                                     milvus::OpContext* field_ctx) {
                    if (milvus::SystemProperty::Instance().IsSystem(field_id)) {
                        auto system_type = milvus::SystemProperty::Instance()
                                               .GetSystemFieldType(field_id);
                        auto count = materialized.segment_offsets.size();
                        milvus::FixedVector<int64_t> output(count);
                        materialized.segment->bulk_subscript(
                            field_ctx,
                            system_type,
                            materialized.segment_offsets.data(),
                            count,
                            output.data());
                        auto data_array = std::make_unique<DataArray>();
                        data_array->set_field_id(field_id.get());
                        data_array->set_type(
                            milvus::proto::schema::DataType::Int64);
                        auto* obj =
                            data_array->mutable_scalars()->mutable_long_data();
                        auto* raw =
                            reinterpret_cast<const int64_t*>(output.data());
                        obj->mutable_data()->Add(raw, raw + count);
                        return data_array;
                    }
                    auto& field_meta = plan->schema_->operator[](field_id);
                    const std::vector<std::string>* dynamic_field_names =
                        (dynamic_field_id.has_value() &&
                         dynamic_field_id.value() == field_id &&
                         !plan->target_dynamic_fields_.empty())
                            ? &plan->target_dynamic_fields_
                            : nullptr;
                    return milvus::segcore::BulkSubscriptWithSnapshot(
                        materialized.segment,
                        snapshot,
                        field_ctx,
                        field_id,
                        field_meta,
                        materialized.segment_offsets.data(),
                        materialized.segment_offsets.size(),
                        dynamic_field_names);
                };
                auto fetched_fields = milvus::segcore::FetchOutputFields(
                    plan->field_ids_,
                    materialized.segment->get_segment_id(),
                    &op_ctx,
                    fetch_one);
                for (auto& fetched : fetched_fields) {
                    materialized.fields[fetched.field_id] =
                        std::move(fetched.field_data);
                }
            };
            milvus::segcore::MaterializeOutputSegments(
                segment_fields, cancel_token, materialize_segment);

            // Build result_pairs for MergeDataArray.
            std::vector<MergeBase> result_pairs(total_rows);
            for (auto& [segment_index, materialized] : segment_fields) {
                for (size_t row_idx = 0;
                     row_idx < materialized.result_positions.size();
                     ++row_idx) {
                    auto position = materialized.result_positions[row_idx];
                    result_pairs[position] = {&materialized.fields, row_idx};
                }
            }

            // Nullable vector materialization may compact physical vector
            // values while retaining a logical validity bitmap. Record the
            // compacted physical offset for each output row before
            // MergeDataArray scatters rows into final order.
            for (auto& [segment_index, materialized] : segment_fields) {
                for (auto field_id : plan->field_ids_) {
                    if (milvus::SystemProperty::Instance().IsSystem(field_id)) {
                        continue;
                    }
                    auto& field_meta = plan->schema_->operator[](field_id);
                    if (!field_meta.is_vector() || !field_meta.is_nullable()) {
                        continue;
                    }
                    auto it = materialized.fields.find(field_id);
                    if (it == materialized.fields.end()) {
                        continue;
                    }
                    const auto& valid_data =
                        milvus::GetFieldDataRowValidData(*it->second);
                    if (valid_data.empty()) {
                        continue;
                    }
                    int64_t valid_index = 0;
                    for (size_t row_idx = 0;
                         row_idx < materialized.result_positions.size();
                         ++row_idx) {
                        auto position = materialized.result_positions[row_idx];
                        result_pairs[position].setValidDataOffset(field_id,
                                                                  valid_index);
                        if (valid_data[row_idx]) {
                            ++valid_index;
                        }
                    }
                }
            }

            // Merge into ordered fields.
            std::map<FieldId, std::unique_ptr<DataArray>> ordered_fields;
            for (auto field_id : plan->field_ids_) {
                if (milvus::SystemProperty::Instance().IsSystem(field_id)) {
                    auto merged = std::make_unique<DataArray>();
                    merged->set_field_id(field_id.get());
                    merged->set_type(milvus::proto::schema::DataType::Int64);
                    auto* obj = merged->mutable_scalars()->mutable_long_data();
                    for (int64_t i = 0; i < total_rows; ++i) {
                        auto& base = result_pairs[i];
                        auto* da = base.get_field_data(field_id);
                        AssertInfo(da != nullptr,
                                   "missing system field {} in segment data",
                                   field_id.get());
                        auto val =
                            da->scalars().long_data().data(base.getOffset());
                        obj->add_data(val);
                    }
                    ordered_fields[field_id] = std::move(merged);
                    continue;
                }
                auto& field_meta = plan->schema_->operator[](field_id);
                ordered_fields[field_id] =
                    MergeDataArray(result_pairs, field_meta);
                if (field_meta.is_vector() && field_meta.is_nullable()) {
                    auto& da = ordered_fields[field_id];
                    auto& vecs = *da->mutable_vectors();
                    bool has_subtype =
                        vecs.has_float_vector() || vecs.has_binary_vector() ||
                        vecs.has_float16_vector() ||
                        vecs.has_bfloat16_vector() || vecs.has_int8_vector() ||
                        vecs.has_sparse_float_vector() ||
                        vecs.has_vector_array();
                    if (!has_subtype) {
                        auto dt = field_meta.get_data_type();
                        auto dim = milvus::IsSparseFloatVectorDataType(dt)
                                       ? 0
                                       : field_meta.get_dim();
                        if (dim > 0) {
                            vecs.set_dim(dim);
                        }
                        switch (dt) {
                            case milvus::DataType::VECTOR_FLOAT:
                                vecs.mutable_float_vector();
                                break;
                            case milvus::DataType::VECTOR_BINARY:
                                vecs.mutable_binary_vector();
                                break;
                            case milvus::DataType::VECTOR_FLOAT16:
                                vecs.mutable_float16_vector();
                                break;
                            case milvus::DataType::VECTOR_BFLOAT16:
                                vecs.mutable_bfloat16_vector();
                                break;
                            case milvus::DataType::VECTOR_INT8:
                                vecs.mutable_int8_vector();
                                break;
                            case milvus::DataType::VECTOR_SPARSE_U32_F32:
                                vecs.mutable_sparse_float_vector();
                                break;
                            case milvus::DataType::VECTOR_ARRAY: {
                                auto* obj = vecs.mutable_vector_array();
                                obj->set_dim(dim);
                                obj->set_element_type(
                                    milvus::proto::schema::DataType(
                                        field_meta.get_element_type()));
                                break;
                            }
                            default:
                                break;
                        }
                    }
                }
            }

            auto batch_result =
                BuildRetrieveFieldsBatch(plan, ordered_fields, total_rows);
            if (!batch_result.ok()) {
                return ArrowExportFailure(batch_result.status());
            }
            batch = *batch_result;
        }

        auto export_status =
            arrow::ExportRecordBatch(*batch, out_array, out_schema);
        if (!export_status.ok()) {
            return ArrowExportFailure(export_status);
        }
        cleanup.dismiss();
        return milvus::SuccessCStatus();
    } catch (folly::FutureCancellation& e) {
        return milvus::FailureCStatus(milvus::ErrorCode::FollyCancel, e.what());
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}
