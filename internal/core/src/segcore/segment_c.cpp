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

#include "segcore/segment_c.h"

#include <arrow/api.h>
#include <arrow/c/abi.h>
#include <arrow/c/bridge.h>

#include "common/SystemProperty.h"
#include "common/arrow_c_data_c.h"
#include "segcore/arrow_field_utils.h"
#include "segcore/default_fs.h"

#include <folly/CancellationToken.h>
#include <folly/ExceptionWrapper.h>
#include <folly/ScopeGuard.h>
#include <folly/Try.h>
#include <folly/futures/Promise.h>
#include <algorithm>
#include <cstring>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <limits>
#include <memory>
#include <numeric>
#include <type_traits>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "common/CGoCatch.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/LoadInfo.h"
#include "common/OpContext.h"
#include "common/QueryInfo.h"
#include "common/QueryResult.h"
#include "common/Tracer.h"
#include "common/Types.h"
#include "common/Utils.h"
#include "common/common_type_c.h"
#include "common/protobuf_utils.h"
#include "common/type_c.h"
#include "exec/expression/ExprCache.h"
#include "fmt/core.h"
#include "folly/CancellationToken.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/futures/Future.h"
#include "futures/Executor.h"
#include "futures/Future.h"
#include "glog/logging.h"
#include "index/Meta.h"
#include "log/Log.h"
#include "milvus-storage/ffi_internal/bridge.h"
#include "milvus-storage/filesystem/fs.h"
#include "monitor/scope_metric.h"
#include "monitor/QueryMetrics.h"
#include "nlohmann/json.hpp"
#include "opentelemetry/trace/span.h"
#include "pb/schema.pb.h"
#include "pb/segcore.pb.h"
#include "prometheus/histogram.h"
#include "query/PlanImpl.h"
#include "query/PlanNode.h"
#include "segcore/ChunkedSegmentSealedImpl.h"
#include "segcore/SegmentResourceEstimator.h"
#include "segcore/Collection.h"
#include "segcore/SegcoreConfig.h"
#include "segcore/SegmentGrowing.h"
#include "segcore/SegmentGrowingImpl.h"
#include "segcore/SegmentInterface.h"
#include "segcore/TextLobSpillover.h"
#include "segcore/SegmentSealed.h"
#include "segcore/Types.h"
#include "storage/FileManager.h"
#include "storage/ThreadPools.h"
#include "storage/Types.h"
#include "storage/loon_ffi/property_singleton.h"

// milvus-storage headers for FlushGrowingSegmentData
#include "milvus-storage/segment/segment_writer.h"
#include "milvus-storage/transaction/transaction.h"
#include "milvus-storage/common/arrow_util.h"
#include "milvus-storage/common/layout.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/common/constants.h"
#include "milvus-storage/common/config.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/properties.h"

// Arrow headers for FlushGrowingSegmentData
#include <arrow/array.h>
#include <arrow/buffer.h>
#include <arrow/builder.h>
#include <arrow/record_batch.h>
#include <arrow/type.h>

//////////////////////////////    common interfaces    //////////////////////////////

/**
 * @brief Create a segment from a collection.
 * @param col The collection to create the segment from.
 * @param seg_type The type of segment to create.
 * @param segment_id The ID of the segment to create.
 * @param is_sorted_by_pk Whether the data in the sealed segment is sorted by primary key.
 * @return A unique pointer to a SegmentInterface object.
 */
std::unique_ptr<milvus::segcore::SegmentInterface>
CreateSegment(milvus::segcore::Collection* col,
              SegmentType seg_type,
              int64_t segment_id,
              bool is_sorted_by_pk) {
    auto schema = col->get_schema();
    std::unique_ptr<milvus::segcore::SegmentInterface> segment;
    switch (seg_type) {
        case Growing: {
            auto seg = milvus::segcore::CreateGrowingSegment(
                schema,
                col->get_index_meta(),
                segment_id,
                milvus::segcore::SegcoreConfig::default_config());
            segment = std::move(seg);
            break;
        }
        case Sealed:
        case Indexing: {
            auto scope = milvus::segcore::LoadScope::FromLegacySchema(*schema);
            segment =
                std::make_unique<milvus::segcore::ChunkedSegmentSealedImpl>(
                    col->GetSealedFieldLayout(scope),
                    col->get_index_meta(),
                    milvus::segcore::SegcoreConfig::default_config(),
                    segment_id,
                    is_sorted_by_pk);
        } break;

        default:
            ThrowInfo(
                milvus::UnexpectedError, "invalid segment type: {}", seg_type);
    }
    return segment;
}

CStatus
NewSegment(CCollection collection,
           SegmentType seg_type,
           int64_t segment_id,
           CSegmentInterface* newSegment,
           bool is_sorted_by_pk) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto col = static_cast<milvus::segcore::Collection*>(collection);

        auto segment =
            CreateSegment(col, seg_type, segment_id, is_sorted_by_pk);

        *newSegment = segment.release();
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
NewSegmentWithLoadInfo(CCollection collection,
                       SegmentType seg_type,
                       int64_t segment_id,
                       CSegmentInterface* newSegment,
                       bool is_sorted_by_pk,
                       const uint8_t* load_info_blob,
                       const int64_t load_info_length) {
    SCOPE_CGO_CALL_METRIC();

    try {
        AssertInfo(load_info_blob, "load info is null");
        milvus::proto::segcore::SegmentLoadInfo load_info;
        auto suc = load_info.ParseFromArray(load_info_blob, load_info_length);
        AssertInfo(suc, "unmarshal load info failed");

        auto col = static_cast<milvus::segcore::Collection*>(collection);

        auto segment =
            CreateSegment(col, seg_type, segment_id, is_sorted_by_pk);
        segment->SetLoadInfo(std::move(load_info));
        *newSegment = segment.release();
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

static std::shared_ptr<milvus_storage::api::ColumnGroups>
ImportLoadColumnGroups(const void* manifest) {
    if (manifest == nullptr) {
        return nullptr;
    }
    auto groups = std::make_shared<milvus_storage::api::ColumnGroups>();
    auto status = milvus_storage::column_groups_import(
        &static_cast<const LoonManifest*>(manifest)->column_groups,
        groups.get());
    if (!status.ok()) {
        const auto error = milvus_storage::ToSegcoreError(status);
        ThrowInfo(error.get_error_code(),
                  "Failed to import segment load column groups: {}",
                  error.what());
    }
    return groups;
}

CStatus
NewSealedSegmentWithCollection(CCollection collection,
                               int64_t segment_id,
                               CSegmentInterface* output,
                               bool sorted,
                               const uint8_t* load_blob,
                               int64_t load_length,
                               const int64_t* load_fields,
                               int64_t field_count) {
    return NewSealedSegmentWithManifest(collection,
                                        segment_id,
                                        output,
                                        sorted,
                                        load_blob,
                                        load_length,
                                        load_fields,
                                        field_count,
                                        nullptr);
}

CStatus
NewSealedSegmentWithManifest(CCollection collection,
                             int64_t segment_id,
                             CSegmentInterface* output,
                             bool sorted,
                             const uint8_t* load_blob,
                             int64_t load_length,
                             const int64_t* load_fields,
                             int64_t field_count,
                             const void* manifest) {
    SCOPE_CGO_CALL_METRIC();
    try {
        auto* col = static_cast<milvus::segcore::Collection*>(collection);
        auto schema = col->get_schema();
        std::vector<int64_t> fields;
        if (field_count > 0) {
            fields.assign(load_fields, load_fields + field_count);
        }
        milvus::proto::segcore::SegmentLoadInfo info;
        AssertInfo(info.ParseFromArray(load_blob, load_length),
                   "unmarshal load info failed");
        std::vector<int64_t> hints(info.field_hints().begin(),
                                   info.field_hints().end());
        auto segment =
            std::make_unique<milvus::segcore::ChunkedSegmentSealedImpl>(
                col->GetSealedFieldLayout(
                    milvus::segcore::LoadScope(fields, hints)),
                col->get_index_meta(),
                milvus::segcore::SegcoreConfig::default_config(),
                segment_id,
                sorted);
        segment->SetLoadInfo(std::move(info), ImportLoadColumnGroups(manifest));
        *output = segment.release();
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

milvus::SchemaPtr
ParseReopenSchema(const void* schema_blob,
                  const int64_t schema_length,
                  const uint64_t schema_version) {
    AssertInfo(schema_blob != nullptr, "schema is null");
    AssertInfo(schema_length > 0, "schema length must be positive");

    milvus::proto::schema::CollectionSchema collection_schema;
    auto suc = collection_schema.ParseFromArray(schema_blob, schema_length);
    AssertInfo(suc, "parse schema proto failed");
    auto schema = milvus::Schema::ParseFrom(collection_schema);
    schema->set_schema_version(schema_version);
    return schema;
}

milvus::SchemaPtr
ParseFlushSchema(const void* schema_blob, const int64_t schema_length) {
    AssertInfo(schema_blob != nullptr, "flush schema is null");
    AssertInfo(schema_length > 0, "flush schema length must be positive");

    milvus::proto::schema::CollectionSchema collection_schema;
    auto suc = collection_schema.ParseFromArray(schema_blob, schema_length);
    AssertInfo(suc, "parse flush schema proto failed");
    return milvus::Schema::ParseFrom(collection_schema);
}

CFuture*
AsyncPrepareSegmentLoadPlan(CSegmentInterface c_segment,
                            const uint8_t* load_blob,
                            int64_t load_length,
                            const void* schema_blob,
                            int64_t schema_length,
                            uint64_t schema_version,
                            const void* manifest) {
    using Plan = milvus::segcore::ChunkedSegmentSealedImpl::PreparedLoadPlan;
    std::exception_ptr error;
    std::optional<milvus::proto::segcore::SegmentLoadInfo> info;
    milvus::segcore::SealedFieldLayoutPtr fields;
    std::shared_ptr<milvus_storage::api::ColumnGroups> column_groups;
    try {
        if (load_blob != nullptr) {
            info.emplace();
            AssertInfo(info->ParseFromArray(load_blob, load_length),
                       "unmarshal load plan info failed");
            auto schema =
                ParseReopenSchema(schema_blob, schema_length, schema_version);
            fields = std::make_shared<const milvus::segcore::SealedFieldLayout>(
                schema, milvus::segcore::LoadScope::FromLegacySchema(*schema));
            column_groups = ImportLoadColumnGroups(manifest);
        }
    } catch (...) {
        error = std::current_exception();
    }
    auto future = milvus::futures::Future<Plan>::async(
        milvus::futures::getLoadCPUExecutor(),
        milvus::futures::ExecutePriority::NORMAL,
        [c_segment,
         info = std::move(info),
         fields = std::move(fields),
         column_groups = std::move(column_groups),
         error](folly::CancellationToken token) -> Plan* {
            if (error) {
                std::rethrow_exception(error);
            }
            auto* segment =
                dynamic_cast<milvus::segcore::ChunkedSegmentSealedImpl*>(
                    static_cast<milvus::segcore::SegmentInterface*>(c_segment));
            AssertInfo(segment != nullptr, "load plan requires sealed segment");
            milvus::OpContext ctx(token);
            return segment
                ->PrepareLoadPlan(
                    &ctx, info ? &*info : nullptr, fields, column_groups)
                .release();
        },
        milvus::futures::PoolType::kLoad);
    return static_cast<CFuture*>(static_cast<void*>(
        static_cast<milvus::futures::IFuture*>(future.release())));
}

CStatus
EstimatePreparedSegmentLoad(CSegmentLoadPlan handle,
                            const uint8_t* request,
                            uint64_t length,
                            CSegmentLoadEstimate* output) {
    try {
        AssertInfo(handle && output, "load plan or estimate output is null");
        *output = {};
        AssertInfo(
            request != nullptr && length <= std::numeric_limits<int>::max(),
            "invalid load plan estimate protobuf length");
        milvus::proto::cgo::BatchLoadResourceRequest input;
        AssertInfo(input.ParseFromArray(request, static_cast<int>(length)),
                   "parse load plan estimate request failed");
        const auto& plan = *static_cast<
            milvus::segcore::ChunkedSegmentSealedImpl::PreparedLoadPlan*>(
            handle);
        const auto result = milvus::segcore::EstimateLoadDiffResources(
            input, plan.load_info, plan.diff, plan.fields);
        *output = {result.max_memory_bytes(),
                   result.max_disk_bytes(),
                   result.final_memory_bytes(),
                   result.final_disk_bytes(),
                   result.timestamp_memory_bytes(),
                   result.interim_index_bytes(),
                   result.mmap_field_count()};
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CFuture*
AsyncExecuteSegmentLoadPlan(CSegmentLoadPlan handle) {
    auto* plan = static_cast<
        milvus::segcore::ChunkedSegmentSealedImpl::PreparedLoadPlan*>(handle);
    auto future = milvus::futures::Future<bool>::async(
        milvus::futures::getLoadCPUExecutor(),
        milvus::futures::ExecutePriority::NORMAL,
        [plan](folly::CancellationToken token) -> bool* {
            milvus::OpContext ctx(token);
            auto result = std::make_unique<bool>(false);
            *result = plan->owner->ExecuteLoadPlan(&ctx, *plan);
            return result.release();
        },
        milvus::futures::PoolType::kLoad);
    return static_cast<CFuture*>(static_cast<void*>(
        static_cast<milvus::futures::IFuture*>(future.release())));
}

void
ReleaseSegmentLoadPlanResult(void* result) {
    delete static_cast<bool*>(result);
}

void
ReleaseSegmentLoadPlan(CSegmentLoadPlan handle) {
    delete static_cast<
        milvus::segcore::ChunkedSegmentSealedImpl::PreparedLoadPlan*>(handle);
}

CFuture*
AsyncReopenSealedSegmentWithCollection(CTraceContext trace,
                                       CSegmentInterface c_segment,
                                       CCollection c_collection,
                                       const uint8_t* load_blob,
                                       int64_t load_length,
                                       const int64_t* load_fields,
                                       int64_t load_field_count) {
    return AsyncReopenSealedSegmentWithManifest(trace,
                                                c_segment,
                                                c_collection,
                                                load_blob,
                                                load_length,
                                                load_fields,
                                                load_field_count,
                                                nullptr);
}

CFuture*
AsyncReopenSealedSegmentWithManifest(CTraceContext trace,
                                     CSegmentInterface c_segment,
                                     CCollection c_collection,
                                     const uint8_t* load_blob,
                                     int64_t load_length,
                                     const int64_t* load_fields,
                                     int64_t load_field_count,
                                     const void* manifest) {
    try {
        auto* collection =
            static_cast<milvus::segcore::Collection*>(c_collection);
        std::vector<int64_t> fields;
        if (load_field_count > 0) {
            fields.assign(load_fields, load_fields + load_field_count);
        }
        milvus::proto::segcore::SegmentLoadInfo info;
        AssertInfo(info.ParseFromArray(load_blob, load_length),
                   "unmarshal load info failed");
        auto* segment =
            dynamic_cast<milvus::segcore::ChunkedSegmentSealedImpl*>(
                static_cast<milvus::segcore::SegmentInterface*>(c_segment));
        AssertInfo(segment != nullptr,
                   "borrowed schema reopen requires a sealed segment");
        std::shared_ptr<milvus_storage::api::ColumnGroups> column_groups;
        if (manifest != nullptr) {
            column_groups =
                segment->GetCachedColumnGroupsForManifest(info.manifest_path());
            if (column_groups == nullptr) {
                column_groups = ImportLoadColumnGroups(manifest);
            }
        }
        auto layout =
            collection->GetSealedFieldLayout(milvus::segcore::LoadScope(
                fields,
                std::vector<int64_t>(info.field_hints().begin(),
                                     info.field_hints().end())));
        // Capture the exact metadata before scheduling. The CCollection handle
        // may be released once its Go owner has joined this operation; retained
        // PublishedStates continue owning the layout independently.
        auto future = milvus::futures::Future<bool>::async(
            milvus::futures::getLoadCPUExecutor(),
            milvus::futures::ExecutePriority::NORMAL,
            [segment,
             info = std::move(info),
             layout = std::move(layout),
             column_groups = std::move(column_groups)](
                folly::CancellationToken token) -> bool* {
                milvus::OpContext ctx(token);
                segment->Reopen(&ctx, info, layout, column_groups);
                return nullptr;
            },
            milvus::futures::PoolType::kLoad);
        return static_cast<CFuture*>(static_cast<void*>(
            static_cast<milvus::futures::IFuture*>(future.release())));
    } catch (...) {
        auto error = std::current_exception();
        auto future = milvus::futures::Future<bool>::async(
            milvus::futures::getLoadCPUExecutor(),
            milvus::futures::ExecutePriority::NORMAL,
            [error](folly::CancellationToken) -> bool* {
                std::rethrow_exception(error);
            },
            milvus::futures::PoolType::kLoad);
        return static_cast<CFuture*>(static_cast<void*>(
            static_cast<milvus::futures::IFuture*>(future.release())));
    }
}

CFuture*
AsyncReopenSegment(CTraceContext c_trace,
                   CSegmentInterface c_segment,
                   const uint8_t* load_info_blob,
                   const int64_t load_info_length,
                   const void* schema_blob,
                   const int64_t schema_length,
                   const uint64_t schema_version) {
    try {
        AssertInfo(load_info_blob, "load info is null");
        milvus::proto::segcore::SegmentLoadInfo load_info;
        auto suc = load_info.ParseFromArray(load_info_blob, load_info_length);
        AssertInfo(suc, "unmarshal load info failed");
        auto schema =
            ParseReopenSchema(schema_blob, schema_length, schema_version);

        auto segment =
            static_cast<milvus::segcore::SegmentInterface*>(c_segment);

        auto future = milvus::futures::Future<bool>::async(
            milvus::futures::getLoadCPUExecutor(),
            milvus::futures::ExecutePriority::NORMAL,
            [c_trace,
             segment,
             load_info = std::move(load_info),
             schema = std::move(schema)](
                folly::CancellationToken cancel_token) -> bool* {
                milvus::OpContext op_ctx(cancel_token);
                segment->Reopen(&op_ctx, load_info, schema);
                return nullptr;
            },
            milvus::futures::PoolType::kLoad);
        return static_cast<CFuture*>(static_cast<void*>(
            static_cast<milvus::futures::IFuture*>(future.release())));
    } catch (std::exception& e) {
        // Keep the ORIGINAL error code (a typed SegcoreError, e.g. a
        // retriable storage failure from preflight, must not collapse into
        // UnexpectedError) while still prefixing the preflight context.
        auto code = milvus::UnexpectedError;
        if (auto* se = dynamic_cast<const milvus::SegcoreError*>(&e)) {
            code = se->get_error_code();
        }
        std::string error_msg = e.what();
        auto future = milvus::futures::Future<bool>::async(
            milvus::futures::getLoadCPUExecutor(),
            milvus::futures::ExecutePriority::NORMAL,
            [code, error_msg = std::move(error_msg)](
                folly::CancellationToken cancel_token) -> bool* {
                (void)cancel_token;
                ThrowInfo(
                    code, "AsyncReopenSegment preflight failed: {}", error_msg);
                return nullptr;
            },
            milvus::futures::PoolType::kLoad);
        return static_cast<CFuture*>(static_cast<void*>(
            static_cast<milvus::futures::IFuture*>(future.release())));
    } catch (...) {
        auto eptr = std::current_exception();
        auto future = milvus::futures::Future<bool>::async(
            milvus::futures::getLoadCPUExecutor(),
            milvus::futures::ExecutePriority::NORMAL,
            [eptr](folly::CancellationToken cancel_token) -> bool* {
                (void)cancel_token;
                std::rethrow_exception(eptr);
                return nullptr;
            },
            milvus::futures::PoolType::kLoad);
        return static_cast<CFuture*>(static_cast<void*>(
            static_cast<milvus::futures::IFuture*>(future.release())));
    }
}

CLoadCancellationSource
NewLoadCancellationSource() {
    return new folly::CancellationSource();
}

void
CancelLoadCancellationSource(CLoadCancellationSource source) {
    if (source) {
        static_cast<folly::CancellationSource*>(source)->requestCancellation();
    }
}

void
ReleaseLoadCancellationSource(CLoadCancellationSource source) {
    delete static_cast<folly::CancellationSource*>(source);
}

CStatus
SegmentLoad(CTraceContext c_trace,
            CSegmentInterface c_segment,
            CLoadCancellationSource source) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto segment =
            static_cast<milvus::segcore::SegmentInterface*>(c_segment);
        auto trace_ctx = milvus::tracer::TraceContext{
            c_trace.traceID, c_trace.spanID, c_trace.traceFlags};

        if (source) {
            // Create OpContext with cancellation token from source
            auto cancellation_source =
                static_cast<folly::CancellationSource*>(source);
            milvus::OpContext op_ctx(cancellation_source->getToken());
            segment->Load(trace_ctx, &op_ctx);
        } else {
            // No cancellation source
            segment->Load(trace_ctx, nullptr);
        }

        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CFuture*
AsyncSegmentLoad(CTraceContext c_trace, CSegmentInterface c_segment) {
    auto segment = static_cast<milvus::segcore::SegmentInterface*>(c_segment);

    auto future = milvus::futures::Future<bool>::async(
        milvus::futures::getLoadCPUExecutor(),
        milvus::futures::ExecutePriority::NORMAL,
        [c_trace, segment](folly::CancellationToken cancel_token) -> bool* {
            auto trace_ctx = milvus::tracer::TraceContext{
                c_trace.traceID, c_trace.spanID, c_trace.traceFlags};

            milvus::OpContext op_ctx(cancel_token);
            segment->Load(trace_ctx, &op_ctx);

            return nullptr;
        },
        milvus::futures::PoolType::kLoad);
    return static_cast<CFuture*>(static_cast<void*>(
        static_cast<milvus::futures::IFuture*>(future.release())));
}

CStatus
AdoptSealedSegmentReadState(CSegmentInterface c_segment,
                            CSegmentInterface read_segment) {
    SCOPE_CGO_CALL_METRIC();
    try {
        auto* segment =
            dynamic_cast<milvus::segcore::ChunkedSegmentSealedImpl*>(
                static_cast<milvus::segcore::SegmentInterface*>(c_segment));
        auto* read = dynamic_cast<milvus::segcore::ChunkedSegmentSealedImpl*>(
            static_cast<milvus::segcore::SegmentInterface*>(read_segment));
        AssertInfo(segment != nullptr && read != nullptr,
                   "read-state adoption requires sealed segments");
        segment->AdoptReadState(*read);
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
PinSealedSegmentReadState(CSegmentInterface c_segment,
                          CSegmentInterface* read_segment) {
    SCOPE_CGO_CALL_METRIC();
    try {
        auto* segment =
            dynamic_cast<milvus::segcore::ChunkedSegmentSealedImpl*>(
                static_cast<milvus::segcore::SegmentInterface*>(c_segment));
        AssertInfo(segment != nullptr,
                   "read-state pin requires a sealed segment");
        *read_segment = segment->PinReadState().release();
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

void
DeleteSegment(CSegmentInterface c_segment) {
    SCOPE_CGO_CALL_METRIC();

    auto s = static_cast<milvus::segcore::SegmentInterface*>(c_segment);
    delete s;
}

void
ClearSegmentData(CSegmentInterface c_segment) {
    SCOPE_CGO_CALL_METRIC();

    auto s = static_cast<milvus::segcore::SegmentSealed*>(c_segment);
    s->ClearData();
}

void
DeleteSearchResult(CSearchResult search_result) {
    SCOPE_CGO_CALL_METRIC();

    auto res = static_cast<milvus::SearchResult*>(search_result);
    delete res;
}

int64_t
GetSearchResultValidCount(CSearchResult search_result) {
    auto res = static_cast<milvus::SearchResult*>(search_result);
    if (res == nullptr) {
        return -1;
    }
    return res->valid_count_;
}

// Verifies the plan's external field references against the loaded manifest,
// after LazyCheckSchema refreshed the segment schema and manifest view.
// Optionally ignores fields that the current execution path will not access.
void
CheckExternalFieldsInLoadedManifest(
    const milvus::SchemaPtr& schema,
    milvus::segcore::SegmentInternalInterface* segment,
    const std::vector<milvus::FieldId>& fields,
    const std::vector<milvus::FieldId>& skipped_fields = {}) {
    if (!schema || !schema->is_external_collection()) {
        return;
    }

    for (auto field_id : fields) {
        if (std::find(skipped_fields.begin(), skipped_fields.end(), field_id) !=
            skipped_fields.end()) {
            continue;
        }
        if (!schema->has_field(field_id)) {
            continue;
        }

        if (!schema->IsExternalManifestStoredField(field_id)) {
            continue;
        }
        const auto& field_meta = schema->operator[](field_id);
        // External output may be served through take(), so "ready" here means
        // the loaded manifest contains the storage column. It intentionally
        // does not require field data or index accessibility.
        if (!segment->HasFieldInLoadedManifest(field_id)) {
            throw milvus::SegcoreError(
                milvus::FieldNotLoaded,
                fmt::format(
                    "external field \"{}\" is not "
                    "available in the current loaded external collection "
                    "manifest; run RefreshExternalCollection and reload the "
                    "collection before accessing this field",
                    field_meta.get_name().get()));
        }
    }
}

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

void
ValidateSegmentSchemaCompatibility(
    milvus::segcore::SegmentInterface* segment,
    const milvus::SchemaPtr& plan_schema,
    const std::vector<milvus::FieldId>& access_fields) {
    if (segment->type() == SegmentType::Growing) {
        return;
    }

    auto sealed =
        dynamic_cast<milvus::segcore::ChunkedSegmentSealedImpl*>(segment);
    AssertInfo(sealed != nullptr,
               "sealed segment {} does not support schema validation",
               segment->get_segment_id());
    sealed->ValidateSchemaCompatibility(plan_schema);
    sealed->ValidateLogicalFields(access_fields);
}

//////////////////////////////    public C API wrappers    //////////////////////////////

CFuture*  // Future<milvus::SearchResult*>
AsyncSearch(CTraceContext c_trace,
            CSegmentInterface c_segment,
            CSearchPlan c_plan,
            CPlaceholderGroup c_placeholder_group,
            uint64_t timestamp,
            int32_t consistency_level,
            uint64_t collection_ttl,
            uint64_t entity_ttl_physical_time_us,
            bool filter_only,
            bool enable_expr_cache) {
    auto segment = static_cast<milvus::segcore::SegmentInterface*>(c_segment);
    auto plan = static_cast<milvus::query::Plan*>(c_plan);
    auto phg_ptr = reinterpret_cast<const milvus::query::PlaceholderGroup*>(
        c_placeholder_group);
    auto future = milvus::futures::Future<milvus::SearchResult>::async(
        milvus::futures::getSearchCPUExecutor(),
        milvus::futures::ExecutePriority::HIGH,
        [c_trace,
         segment,
         plan,
         phg_ptr,
         timestamp,
         consistency_level,
         collection_ttl,
         entity_ttl_physical_time_us,
         filter_only,
         enable_expr_cache](folly::CancellationToken cancel_token) {
            // save trace context into search_info
            auto& trace_ctx = plan->plan_node_->search_info_.trace_ctx_;
            trace_ctx.traceID = c_trace.traceID;
            trace_ctx.spanID = c_trace.spanID;
            trace_ctx.traceFlags = c_trace.traceFlags;

            auto span = milvus::tracer::StartSpan("SegCoreSearch", &trace_ctx);
            milvus::tracer::SetRootSpan(span);
            AssertInfo(phg_ptr != nullptr && !phg_ptr->empty(),
                       "search requires non-empty placeholder group");
            const int64_t num_queries = milvus::query::GetNumOfQueries(phg_ptr);
            auto target_vector_field_id =
                plan->plan_node_->search_info_.field_id_;

            milvus::monitor::QueryStageTimer prepare_timer(
                milvus::monitor::QueryStage::SearchPrepare);
            milvus::OpContext op_ctx(cancel_token);
            op_ctx.runtime_load_priority =
                milvus::proto::common::LoadPriority::HIGH;
            segment->LazyCheckSchema(plan->schema_, &op_ctx);
            auto read_lease = AcquireSegmentReadLease(segment, cancel_token);
            ValidateSegmentSchemaCompatibility(
                segment, plan->schema_, plan->access_entries_);
            auto internal_segment =
                static_cast<milvus::segcore::SegmentInternalInterface*>(
                    segment);
            std::vector<milvus::FieldId> skipped_manifest_fields;
            if (filter_only) {
                skipped_manifest_fields.push_back(target_vector_field_id);
                for (auto field_id : plan->target_entries_) {
                    skipped_manifest_fields.push_back(field_id);
                }
            }
            CheckExternalFieldsInLoadedManifest(plan->schema_,
                                                internal_segment,
                                                plan->access_entries_,
                                                skipped_manifest_fields);
            prepare_timer.End();
            std::unique_ptr<milvus::SearchResult> search_result;
            if (!filter_only &&
                !internal_segment->FieldAccessible(target_vector_field_id)) {
                search_result = std::make_unique<milvus::SearchResult>();
                search_result->total_nq_ = num_queries;
                search_result->unity_topK_ = 0;
                search_result->total_data_cnt_ = 0;
                search_result->segment_ = internal_segment;
            } else {
                milvus::monitor::QueryStageTimer search_timer(
                    milvus::monitor::QueryStage::SearchExecute);
                search_result = segment->Search(plan,
                                                phg_ptr,
                                                timestamp,
                                                cancel_token,
                                                consistency_level,
                                                collection_ttl,
                                                entity_ttl_physical_time_us,
                                                filter_only,
                                                enable_expr_cache,
                                                span);
            }
            search_result->read_lease_ = std::move(read_lease);
            if (!filter_only &&
                !milvus::PositivelyRelated(
                    plan->plan_node_->search_info_.metric_type_)) {
                for (auto& dis : search_result->distances_) {
                    dis *= -1;
                }
            }
            span->End();
            milvus::tracer::CloseRootSpan();

            return search_result.release();
        });

    return static_cast<CFuture*>(static_cast<void*>(
        static_cast<milvus::futures::IFuture*>(future.release())));
}

void
DeleteRetrieveResult(CRetrieveResult* retrieve_result) {
    delete[] static_cast<uint8_t*>(
        const_cast<void*>(retrieve_result->proto_blob));
    delete retrieve_result;
}

/// Create a leaked CRetrieveResult from a proto.
/// Should be released by DeleteRetrieveResult.
CRetrieveResult*
CreateLeakedCRetrieveResultFromProto(
    std::unique_ptr<milvus::proto::segcore::RetrieveResults> retrieve_result) {
    for (auto& field_data : *retrieve_result->mutable_fields_data()) {
        milvus::SyncFieldDataRowValidData(&field_data);
    }
    auto size = retrieve_result->ByteSizeLong();
    std::unique_ptr<uint8_t[]> buffer(new uint8_t[size]);
    retrieve_result->SerializePartialToArray(buffer.get(), size);

    auto result = std::make_unique<CRetrieveResult>();
    result->proto_blob = buffer.release();
    result->proto_size = size;
    return result.release();
}

CFuture*  // Future<CRetrieveResult>
AsyncRetrieve(CTraceContext c_trace,
              CSegmentInterface c_segment,
              CRetrievePlan c_plan,
              uint64_t timestamp,
              int64_t limit_size,
              bool ignore_non_pk,
              int32_t consistency_level,
              uint64_t collection_ttl,
              uint64_t entity_ttl_physical_time_us) {
    auto segment = static_cast<milvus::segcore::SegmentInterface*>(c_segment);
    auto plan = static_cast<const milvus::query::RetrievePlan*>(c_plan);
    auto future = milvus::futures::Future<CRetrieveResult>::async(
        milvus::futures::getSearchCPUExecutor(),
        milvus::futures::ExecutePriority::HIGH,
        [c_trace,
         segment,
         plan,
         timestamp,
         limit_size,
         ignore_non_pk,
         consistency_level,
         collection_ttl,
         entity_ttl_physical_time_us](folly::CancellationToken cancel_token) {
            auto trace_ctx = milvus::tracer::TraceContext{
                c_trace.traceID, c_trace.spanID, c_trace.traceFlags};
            milvus::tracer::AutoSpan span("SegCoreRetrieve", &trace_ctx, true);

            milvus::OpContext op_ctx(cancel_token);
            op_ctx.runtime_load_priority =
                milvus::proto::common::LoadPriority::HIGH;
            segment->LazyCheckSchema(plan->schema_, &op_ctx);
            auto read_lease = AcquireSegmentReadLease(segment, cancel_token);
            ValidateSegmentSchemaCompatibility(
                segment, plan->schema_, plan->access_entries_);
            auto internal_segment =
                static_cast<milvus::segcore::SegmentInternalInterface*>(
                    segment);
            CheckExternalFieldsInLoadedManifest(
                plan->schema_, internal_segment, plan->access_entries_);

            auto retrieve_result =
                segment->Retrieve(&trace_ctx,
                                  plan,
                                  timestamp,
                                  limit_size,
                                  ignore_non_pk,
                                  cancel_token,
                                  consistency_level,
                                  collection_ttl,
                                  entity_ttl_physical_time_us);

            auto c_result = CreateLeakedCRetrieveResultFromProto(
                std::move(retrieve_result));
            read_lease.reset();
            return c_result;
        });
    return static_cast<CFuture*>(static_cast<void*>(
        static_cast<milvus::futures::IFuture*>(future.release())));
}

namespace {

// RowCountOfDataArray derives a column's row count from the column itself.
//
// offset_size() is NOT a safe substitute. ExecPlanNodeVisitor picks between two
// shapes on `first_column->IsBitmap()` (ExecPlanNodeVisitor.cpp, setupRetrieveResult):
// a bitmap output goes through find_first into result_offsets_, where
// offset_size() IS the row count; a COLUMNAR output populates field_data_
// directly and leaves result_offsets_ empty while the columns hold rows.
// GetResultRowCount (SegmentInterface.cpp) is the same decision for the internal
// struct -- there is no protobuf-side equivalent, which is why this exists.
//
// Today's routing only sends bitmap-shaped plans here (shouldUseArrowTransport
// excludes aggregation and ORDER BY, which are what currently produce columnar
// output), so offset_size() would in fact be correct. It is deliberately not
// trusted: the real discriminator is the pipeline's output shape, not the
// routing predicate, and if any non-bitmap plan ever reaches this export
// offset_size() would build a zero-row batch and silently drop EVERY row --
// the Arrow builders only assert when the source is SHORTER than the requested
// count, so nothing would catch it. Deriving from the column converts that
// silent data loss into a loud mismatch.
int64_t
RowCountOfDataArray(const milvus::DataArray& fd) {
    const auto& valid = milvus::GetFieldDataRowValidData(fd);
    if (!valid.empty()) {
        return static_cast<int64_t>(valid.size());
    }
    if (fd.has_scalars()) {
        const auto& sc = fd.scalars();
        if (sc.has_bool_data())
            return sc.bool_data().data_size();
        if (sc.has_int_data())
            return sc.int_data().data_size();
        if (sc.has_long_data())
            return sc.long_data().data_size();
        if (sc.has_float_data())
            return sc.float_data().data_size();
        if (sc.has_double_data())
            return sc.double_data().data_size();
        if (sc.has_string_data())
            return sc.string_data().data_size();
        if (sc.has_json_data())
            return sc.json_data().data_size();
        if (sc.has_array_data())
            return sc.array_data().data_size();
        if (sc.has_geometry_data())
            return sc.geometry_data().data_size();
        if (sc.has_timestamptz_data())
            return sc.timestamptz_data().data_size();
    }
    if (fd.has_vectors()) {
        const auto& v = fd.vectors();
        auto dim = v.dim();
        if (v.has_float_vector() && dim > 0)
            return v.float_vector().data_size() / dim;
        // dim >= 8, not dim > 0: a binary vector packs 8 dimensions per byte,
        // so each row occupies dim/8 bytes -- a divisor that would be zero,
        // not merely wrong, for dim < 8.
        if (!v.binary_vector().empty() && dim >= 8)
            return static_cast<int64_t>(v.binary_vector().size()) / (dim / 8);
        if (!v.float16_vector().empty() && dim > 0)
            return static_cast<int64_t>(v.float16_vector().size()) / (dim * 2);
        if (!v.bfloat16_vector().empty() && dim > 0)
            return static_cast<int64_t>(v.bfloat16_vector().size()) / (dim * 2);
        if (!v.int8_vector().empty() && dim > 0)
            return static_cast<int64_t>(v.int8_vector().size()) / dim;
        if (v.has_sparse_float_vector())
            return v.sparse_float_vector().contents_size();
        if (v.has_vector_array())
            return v.vector_array().data_size();
    }
    return -1;  // unknown shape
}

// Schema-level metadata key carrying the original fields_data column order.
constexpr const char* kRetrieveFieldOrderKey = "milvus.field_order";

// Schema-level metadata key listing the field ids whose source DataArray
// carried a valid_data bitmap, comma separated.
//
// Arrow cannot express the distinction on its own: an all-true bitmap and an
// absent one both arrive as NullN() == 0, and the Go reconstruction otherwise
// has to guess from schema nullability. Guessing diverges, because the ORDER
// BY pipeline allocates valid_data for every scalar column regardless of
// whether the field is nullable (ExecPlanNodeVisitor.cpp:364-374,
// "Always allocate valid_data").
//
// The divergence is not cosmetic. AppendFieldData appends a validity bit only
// for source columns that have one (schema.go:1367-1371), so merging an
// Arrow-path result with a protobuf-path result for the same column yields a
// ValidData shorter than the row count. The reachable mix is per-NODE config
// differences across the proxy reduce; there is no per-segment fallback inside
// one QueryNode, since RetrieveArrow has no fallback and the routing decision is
// made once per request.
constexpr const char* kRetrieveValidDataFieldsKey = "milvus.valid_data_fields";

// RetrieveUserColumns owns the user output columns moved out of a retrieve
// result, and is what makes it sound for the exported Arrow arrays to ALIAS
// their protobuf buffers instead of copying them.
//
// Lifetime: the holder is handed to FieldDataToArrow as the arrays' owner, so
// ExportRecordBatch's C release callback owns the RecordBatch, which owns the
// ArrayData, which owns the aliasing buffers, which own this holder. The Go
// side releasing the record unwinds the whole chain; nothing here is freed
// before then.
//
// Storage choice matters: columns is a protobuf RepeatedPtrField, whose
// elements are separately heap-allocated, so their addresses are stable. A
// std::vector<DataArray> would move its elements on growth and invalidate
// every pointer already handed to Arrow.
struct RetrieveUserColumns : milvus::segcore::ProtoStorageOwner {
    // The user columns, moved (not copied) out of the result.
    milvus::proto::segcore::RetrieveResults columns;
    // Field ids of `columns`, positionally aligned with it.
    std::vector<milvus::FieldId> ids;
    // Every column of the ORIGINAL fields_data in order, system ones included.
    std::vector<milvus::FieldId> field_order;
    // The subset of `ids` whose source DataArray carried a valid_data bitmap.
    std::vector<milvus::FieldId> valid_data_fields;
};

// JoinFieldIds renders field ids as the comma-separated list the two schema
// metadata keys carry.
std::string
JoinFieldIds(const std::vector<milvus::FieldId>& ids) {
    std::string out;
    for (const auto& id : ids) {
        if (!out.empty()) {
            out += ",";
        }
        out += std::to_string(id.get());
    }
    return out;
}

// MakeRetrieveBatch assembles the exported RecordBatch and attaches the two
// schema metadata keys the Go side reads to recover column identity.
arrow::Result<std::shared_ptr<arrow::RecordBatch>>
MakeRetrieveBatch(std::vector<std::shared_ptr<arrow::Field>> fields,
                  std::vector<std::shared_ptr<arrow::Array>> arrays,
                  const std::string& field_order,
                  const std::string& valid_data_fields,
                  int64_t total_rows) {
    auto metadata = arrow::key_value_metadata(
        {kRetrieveFieldOrderKey, kRetrieveValidDataFieldsKey},
        {field_order, valid_data_fields});
    auto schema = arrow::schema(std::move(fields), std::move(metadata));
    return arrow::RecordBatch::Make(schema, total_rows, std::move(arrays));
}

// WorthCarryingAsArrow decides whether a column travels as Arrow or stays in
// fields_data for the protobuf reduce to merge. The reduce addresses rows by
// the same selection either way, so the result is identical.
//
// This is an ALLOW-list, and deliberately keyed on the same payload oneof that
// FieldDataToArrow dispatches on -- not on fd.type(). Two reasons:
//
//   - Fail closed. There is no fallback behind this predicate: a column that is
//     carried but cannot be exported reaches NotImplemented, and RetrieveArrow
//     returns the error rather than retrying on the protobuf path. A deny-list
//     over DataType would hand `true` to every type added to the enum later --
//     Mol, Date, Time, Decimal, UUID and Struct are already in schema.proto
//     with no exporter branch -- and turn each into a failed user query.
//   - No level mismatch. fd.type() and the payload oneof are set independently,
//     so a DataType-keyed check can pass a column whose actual payload the
//     exporter has no branch for (bytes_data, geometry_wkt_data, mol_data).
//
// Keep the two lists in step: if FieldDataToArrow gains a branch, add it here.
//
// Element-level (ArrayOfVector) queries depend on this staying in step with the
// GO routing too. They work today only because vector_array is excluded below:
// the column stays in the protobuf header alongside element_indices, which the
// reduce reads from the header and re-emits via buildMergedElementIndices. The
// Arrow materializer has no ArrayOfVector case and no element-indices handling,
// so admitting vector_array here without adding both would silently drop the
// indices.
//
// Three types are excluded as POLICY even though the exporter handles them:
//
//   - array_data: exported as a protobuf blob SERIALIZED PER ROW (a
//     SerializeToString into a BinaryBuilder), so carrying it would cost that
//     serialize here plus a matching Unmarshal in Go to move bytes the
//     protobuf path already had in final form. A property of this export, not
//     of the type: a native Arrow list would remove the reason.
//   - vector_array: already exports as a native list(fixed_size_binary) with no
//     serialization, and arrowconv CAN read it back
//     (arrowListToVectorArray). The gap is narrower than it looks -- the Go
//     gathers accept only STRING/BINARY/BOOL and materializeColumn has no
//     ArrayOfVector case -- so lifting it means adding a LIST case there, not
//     writing a converter.
//   - sparse_float_vector: a byte-identity reason. The protobuf reduce sets
//     SparseFloatArray.Dim to the max over each contributing SEGMENT's
//     DECLARED dim (queryutil buildMergedVectorField), which covers every row
//     that segment retrieved; an Arrow column holds only the rows the reduce
//     kept, so compactSparseVector computes the max over the SELECTED rows.
//     Those differ whenever the selection is a strict subset. Downstream
//     AppendFieldData recomputes Dim per appended row
//     (appendSparseFloatArraySingleRow), so the difference does not survive
//     that hop -- but MergeFieldData propagates the declared value, and this
//     change holds itself to byte-identity AT THIS BOUNDARY. The deeper fix is
//     to tighten buildMergedVectorField's maxDim to SparseFloatRowDim over the
//     selected rows, which would align the two conventions; carrying a
//     per-segment dim in the metadata would instead propagate the looser one.
bool
WorthCarryingAsArrow(const milvus::DataArray& fd) {
    if (fd.has_scalars()) {
        const auto& s = fd.scalars();
        // Policy exclusion, not a capability one: FieldDataToArrow CAN export
        // array_data, but only as a per-row SerializeToString blob.
        if (s.has_array_data()) {
            return false;
        }
        return s.has_bool_data() || s.has_int_data() || s.has_long_data() ||
               s.has_timestamptz_data() || s.has_float_data() ||
               s.has_double_data() || s.has_string_data() ||
               s.has_json_data() || s.has_geometry_data();
    }
    if (fd.has_vectors()) {
        const auto& v = fd.vectors();
        // Policy exclusions, both exportable but not carried -- see above.
        if (v.has_sparse_float_vector() || v.has_vector_array()) {
            return false;
        }
        return v.has_float_vector() || v.has_binary_vector() ||
               v.has_float16_vector() || v.has_bfloat16_vector() ||
               v.has_int8_vector();
    }
    return false;
}

// PartitionRetrieveResult moves the user output columns out of `results` into a
// holder, leaving only the system columns behind in their original relative
// order.
//
// The system columns must stay in the protobuf header, for two reasons in the
// reduce (internal/util/queryutil/reduce_by_pk_op.go):
//   - a result with len(GetFieldsData()) == 0 is skipped outright, so moving
//     EVERY column out would drop the segment's rows entirely;
//   - newTimestampedResult finds the Timestamp column in fields_data by id. Its
//     error is tolerated, not fatal -- the caller falls back to timestamps=nil,
//     which makes every timestamp read 0 and silently changes how duplicate PKs
//     break ties. A silent wrong answer, not a loud failure.
//
// Moving rather than copying is what the aliasing depends on: Swap transfers
// the inner buffers, so the payload is never duplicated and its address is the
// one Arrow will point at.
std::shared_ptr<RetrieveUserColumns>
PartitionRetrieveResult(milvus::proto::segcore::RetrieveResults* results) {
    auto holder = std::make_shared<RetrieveUserColumns>();
    auto* fields_data = results->mutable_fields_data();
    milvus::proto::segcore::RetrieveResults retained;

    // Decide up front whether ANY column will stay behind, because emptying
    // fields_data entirely is a silent wrong answer rather than an error: the
    // Go reduce skips a result with no fields_data, so this segment's rows
    // would vanish while the Arrow batch still held the whole payload.
    //
    // The invariant holds today only because the proxy appends
    // common.TimeStampField to every non-aggregation retrieve's
    // output_field_ids (proxy/dql/task_query.go) -- three layers away, in
    // another process, with nothing here depending on it visibly. Keep the
    // first column in the header instead of trusting that. Degrading by one
    // carried column is invisible in the result: Go derives the Arrow set as
    // field_order minus whatever the header retained, so a retained user
    // column is simply merged by the protobuf path as usual.
    //
    // This covers two or more columns. It cannot help a result that arrives with
    // NO columns at all, and a single carryable column would still leave the
    // Arrow set empty -- both unreachable for the same proxy reason, and neither
    // is something this function can repair.
    bool any_retained = false;
    for (const auto& fd : *fields_data) {
        if (milvus::SystemProperty::Instance().IsSystem(
                milvus::FieldId(fd.field_id())) ||
            !WorthCarryingAsArrow(fd)) {
            any_retained = true;
            break;
        }
    }

    bool first = true;
    for (auto& fd : *fields_data) {
        auto field_id = milvus::FieldId(fd.field_id());
        holder->field_order.push_back(field_id);
        const bool force_retain = !any_retained && first;
        first = false;

        if (force_retain ||
            milvus::SystemProperty::Instance().IsSystem(field_id) ||
            !WorthCarryingAsArrow(fd)) {
            retained.mutable_fields_data()->Add()->Swap(&fd);
            continue;
        }
        if (!milvus::GetFieldDataRowValidData(fd).empty()) {
            holder->valid_data_fields.push_back(field_id);
        }
        holder->ids.push_back(field_id);
        holder->columns.mutable_fields_data()->Add()->Swap(&fd);
    }
    fields_data->Clear();
    for (auto& fd : *retained.mutable_fields_data()) {
        fields_data->Add()->Swap(&fd);
    }
    return holder;
}

arrow::Result<std::shared_ptr<arrow::RecordBatch>>
BuildRetrieveUserColumnBatch(const std::shared_ptr<RetrieveUserColumns>& holder,
                             const milvus::query::RetrievePlan* plan,
                             int64_t total_rows) {
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    const auto& columns = holder->columns.fields_data();
    fields.reserve(columns.size());
    arrays.reserve(columns.size());

    for (int i = 0; i < columns.size(); ++i) {
        const auto& field_data = columns.Get(i);
        auto field_id = holder->ids[i];
        auto& field_meta = plan->schema_->operator[](field_id);
        auto name = std::string(field_meta.get_name().get());
        // holder is passed as the owner, so every column whose protobuf payload
        // already has Arrow's value-buffer layout is aliased rather than
        // copied. See FieldDataToArrow's contract: the holder is kept alive by
        // the returned arrays, and its storage must not be mutated after this.
        ARROW_ASSIGN_OR_RAISE(
            auto converted,
            milvus::segcore::FieldDataToArrow(
                name, field_data, total_rows, false, holder, &field_meta));
        auto array = converted.second;
        // Plain arrow::field, NOT MilvusField: no per-field metadata.
        //
        // MilvusField attaches milvus.field_id and milvus.data_type to every
        // column, and on this path both are dead weight. milvus.data_type is
        // never read for a retrieve result -- its only reader is the search
        // path (querynodev2/tasks/arrow_import.go) -- and milvus.field_id is
        // redundant with kRetrieveFieldOrderKey below, which already carries
        // every id in order; the Arrow columns are the non-system subset in
        // that same order, so Go matches them positionally via
        // ArrowFieldsToProtoOrdered.
        //
        // This is not a micro-optimization. Profiling attributed ~44 of the
        // ~126 extra allocations per call to that metadata, because Go decodes
        // it per field and then arrow::StructOf clones each one again. It is a
        // third of the Arrow path's fixed per-column cost, and the fixed cost
        // is what decides the break-even point against protobuf.
        //
        // MilvusField is left alone: the search export depends on it.
        fields.push_back(arrow::field(
            std::move(name), array->type(), field_meta.is_nullable()));
        arrays.push_back(std::move(array));
    }

    return MakeRetrieveBatch(std::move(fields),
                             std::move(arrays),
                             JoinFieldIds(holder->field_order),
                             JoinFieldIds(holder->valid_data_fields),
                             total_rows);
}

// QueryScan transports row-sized state in Arrow. The protobuf header retains
// only scalar statistics. Fixed-width arrays alias moved protobuf storage;
// their shared owner survives the future and the C result wrapper.
struct QueryScanColumns : milvus::segcore::ProtoStorageOwner {
    std::vector<milvus::DataArray> columns;
    std::vector<std::string> names;
};

arrow::Result<std::shared_ptr<arrow::Array>>
BuildQueryElementIndices(const milvus::proto::segcore::RetrieveResults& results,
                         int64_t rows) {
    AssertInfo(results.element_indices_size() == rows,
               "candidate element list count differs from offsets");
    auto values = std::make_shared<arrow::Int32Builder>();
    arrow::ListBuilder builder(arrow::default_memory_pool(), values);
    ARROW_RETURN_NOT_OK(builder.Reserve(rows));
    int64_t count = 0;
    for (const auto& list : results.element_indices()) {
        AssertInfo(list.indices_size() > 0,
                   "candidate document has no selected elements");
        AssertInfo(
            list.indices_size() <= std::numeric_limits<int32_t>::max() - count,
            "candidate element values exceed Arrow List capacity");
        count += list.indices_size();
    }
    ARROW_RETURN_NOT_OK(values->Reserve(count));
    for (const auto& list : results.element_indices()) {
        ARROW_RETURN_NOT_OK(builder.Append());
        for (auto index : list.indices()) {
            AssertInfo(index >= 0, "negative candidate element index");
            ARROW_RETURN_NOT_OK(values->Append(index));
        }
    }
    return builder.Finish();
}

CRetrieveArrowResult*
ExportQueryScanResult(
    std::unique_ptr<milvus::proto::segcore::RetrieveResults> results,
    const milvus::query::RetrievePlan* plan,
    bool identities) {
    auto owner = std::make_shared<QueryScanColumns>();
    const int64_t rows = results->offset_size();
    owner->columns.reserve(results->fields_data_size() + 2);
    auto add = [&](const std::string& name) -> milvus::DataArray& {
        owner->names.push_back(name);
        owner->columns.emplace_back();
        return owner->columns.back();
    };
    auto& offsets = add(milvus::segcore::kSegOffsetFieldName);
    offsets.set_type(milvus::proto::schema::DataType::Int64);
    offsets.mutable_scalars()->mutable_long_data()->mutable_data()->Swap(
        results->mutable_offset());
    if (identities) {
        const auto pk = plan->schema_->get_primary_field_id();
        AssertInfo(pk.has_value(), "identity export requires a primary key");
        auto& ids = add("$id");
        const auto type = (*plan->schema_)[*pk].get_data_type();
        if (type == milvus::DataType::INT64) {
            AssertInfo(results->ids().int_id().data_size() == rows,
                       "identity PK count differs from offsets");
            ids.set_type(milvus::proto::schema::DataType::Int64);
            ids.mutable_scalars()->mutable_long_data()->Swap(
                results->mutable_ids()->mutable_int_id());
        } else {
            AssertInfo(type == milvus::DataType::VARCHAR &&
                           results->ids().str_id().data_size() == rows,
                       "invalid identity string PK layout");
            ids.set_type(milvus::proto::schema::DataType::VarChar);
            ids.mutable_scalars()->mutable_string_data()->Swap(
                results->mutable_ids()->mutable_str_id());
        }
        AssertInfo(
            results->fields_data_size() == 1 &&
                results->fields_data(0).field_id() == TimestampFieldID.get() &&
                results->fields_data(0).scalars().long_data().data_size() ==
                    rows,
            "identity timestamp column does not match offsets");
        add("$timestamp").Swap(results->mutable_fields_data(0));
    }
    results->clear_ids();
    results->clear_fields_data();
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    for (size_t i = 0; i < owner->columns.size(); ++i) {
        auto converted = milvus::segcore::FieldDataToArrow(
            owner->names[i], owner->columns[i], rows, false, owner);
        if (!converted.ok()) {
            ThrowInfo(milvus::segcore::ArrowExportErrorCode(converted.status()),
                      "failed to build QueryScan column: {}",
                      converted.status().ToString());
        }
        auto array = converted->second;
        fields.push_back(arrow::field(owner->names[i], array->type(), false));
        arrays.push_back(std::move(array));
        // Strings are copied by FieldDataToArrow, unlike fixed-width columns.
        // Do not retain the old string payload through the offset buffer owner.
        if (owner->columns[i].type() ==
            milvus::proto::schema::DataType::VarChar) {
            milvus::DataArray released;
            released.Swap(&owner->columns[i]);
        }
    }
    if (results->element_level()) {
        auto lists = BuildQueryElementIndices(*results, rows);
        if (!lists.ok()) {
            ThrowInfo(milvus::segcore::ArrowExportErrorCode(lists.status()),
                      "failed to build QueryScan element indices: {}",
                      lists.status().ToString());
        }
        arrays.push_back(std::move(lists).ValueOrDie());
        fields.push_back(
            arrow::field(milvus::segcore::kQueryElementIndicesFieldName,
                         arrow::list(arrow::int32()),
                         false));
        results->clear_element_indices();
    } else {
        AssertInfo(results->element_indices_size() == 0,
                   "document candidate result contains element indices");
    }
    auto batch = arrow::RecordBatch::Make(
        arrow::schema(std::move(fields)), rows, std::move(arrays));
    // Allocate the C structs under RAII, including allocation-failure paths.
    auto schema = std::make_unique<ArrowSchema>();
    auto array = std::make_unique<ArrowArray>();
    auto cleanup = folly::makeGuard([&] {
        MilvusGoArrowArrayRelease(array.get());
        MilvusGoArrowSchemaRelease(schema.get());
    });
    auto status = arrow::ExportRecordBatch(*batch, array.get(), schema.get());
    if (!status.ok()) {
        ThrowInfo(milvus::segcore::ArrowExportErrorCode(status),
                  "failed to export QueryScan batch: {}",
                  status.ToString());
    }
    auto out = std::make_unique<CRetrieveArrowResult>();
    out->header = CreateLeakedCRetrieveResultFromProto(std::move(results));
    out->array = array.release();
    out->schema = schema.release();
    cleanup.dismiss();
    return out.release();
}

}  // namespace

// CRetrieveArrowResult owns its header blob and both Arrow C structs through
// raw pointers, so the default `delete` in ~LeakyResult would free the struct
// and leak everything it points at -- including the RecordBatch buffers, which
// are the whole result set. Route it to the real free function.
//
// This must precede the Future<CRetrieveArrowResult> instantiation below.
namespace milvus::futures {
template <>
inline void
DestroyLeakyResult<CRetrieveArrowResult>(CRetrieveArrowResult* r) {
    DeleteRetrieveArrowResult(r);
}
}  // namespace milvus::futures

CFuture*  // Future<CRetrieveArrowResult>
AsyncRetrieveAsArrow(CTraceContext c_trace,
                     CSegmentInterface c_segment,
                     CRetrievePlan c_plan,
                     uint64_t timestamp,
                     int64_t limit_size,
                     int32_t consistency_level,
                     uint64_t collection_ttl,
                     uint64_t entity_ttl_physical_time_us) {
    auto segment = static_cast<milvus::segcore::SegmentInterface*>(c_segment);
    auto plan = static_cast<const milvus::query::RetrievePlan*>(c_plan);
    auto future = milvus::futures::Future<CRetrieveArrowResult>::async(
        milvus::futures::getSearchCPUExecutor(),
        milvus::futures::ExecutePriority::HIGH,
        [c_trace,
         segment,
         plan,
         timestamp,
         limit_size,
         consistency_level,
         collection_ttl,
         entity_ttl_physical_time_us](folly::CancellationToken cancel_token) {
            auto trace_ctx = milvus::tracer::TraceContext{
                c_trace.traceID, c_trace.spanID, c_trace.traceFlags};
            milvus::tracer::AutoSpan span(
                "SegCoreRetrieveAsArrow", &trace_ctx, true);

            milvus::OpContext op_ctx(cancel_token);
            op_ctx.runtime_load_priority =
                milvus::proto::common::LoadPriority::HIGH;
            segment->LazyCheckSchema(plan->schema_, &op_ctx);
            auto read_lease = AcquireSegmentReadLease(segment, cancel_token);
            ValidateSegmentSchemaCompatibility(
                segment, plan->schema_, plan->access_entries_);
            auto internal_segment =
                static_cast<milvus::segcore::SegmentInternalInterface*>(
                    segment);
            CheckExternalFieldsInLoadedManifest(
                plan->schema_, internal_segment, plan->access_entries_);

            // Ordinary Arrow retrieval needs user columns. Candidate mode
            // ignores this flag and returns only offsets and scalar stats.
            auto results =
                internal_segment->Retrieve(&trace_ctx,
                                           plan,
                                           timestamp,
                                           limit_size,
                                           /*ignore_non_pk=*/false,
                                           cancel_token,
                                           consistency_level,
                                           collection_ttl,
                                           entity_ttl_physical_time_us);

            if (plan->mode_ == milvus::query::RetrieveMode::Candidates) {
                return ExportQueryScanResult(std::move(results), plan, false);
            }

            // The routing precondition -- no aggregation, no
            // ignore_non_pk -- is enforced in Go by
            // shouldUseArrowTransport, with a backstop duplicate-field-id
            // check in MaterializeArrowSelection.
            //
            // It deliberately is NOT re-asserted here: Go decides the
            // routing, so a C++ copy of the same predicate could only go
            // stale against it. The backstop that matters is on the
            // consuming side, where a violation would actually corrupt
            // output, and that is where it lives.
            //
            // An AssertInfo here would also be the wrong tool: a routing
            // mistake is a caller contract violation, not data corruption,
            // and throwing on it would turn a Go-side bug into a QueryNode
            // crash.

            // Derive the row count from the columns, not from offset. See
            // RowCountOfDataArray: offset is empty on the aggregation branch
            // while the columns hold rows, and trusting it there drops every
            // row silently. Fall back to offset_size() only when there are no
            // columns to measure.
            int64_t total_rows = results->offset_size();
            bool measured = false;
            for (const auto& fd : results->fields_data()) {
                auto n = RowCountOfDataArray(fd);
                if (n < 0) {
                    continue;  // unknown shape: leave the offset-derived value
                }
                // Adopt the first measurement only when the offset-derived
                // seed told us nothing (no offsets). After that every column
                // must agree.
                //
                // `measured` is tracked separately rather than testing
                // total_rows != 0 because overloading 0 to mean both "not yet
                // measured" and "zero rows" made this one-sided:
                // {col A = 0, col B = 5} was accepted while
                // {col A = 5, col B = 0} threw. A column whose length
                // disagrees with the batch's num_rows is precisely what lets
                // materializeColumn index past that column's value buffer into
                // aliased protobuf memory, so the check has to be
                // order-independent.
                if (!measured && total_rows == 0) {
                    total_rows = n;
                    measured = true;
                    continue;
                }
                AssertInfo(n == total_rows,
                           "retrieve column {} has {} rows but the result "
                           "claims {}; the Arrow export cannot reconcile them",
                           fd.field_id(),
                           n,
                           total_rows);
                measured = true;
            }
            auto out = std::make_unique<CRetrieveArrowResult>();
            out->header = nullptr;
            out->schema = new ArrowSchema{};
            out->array = new ArrowArray{};
            auto cleanup = folly::makeGuard([&] {
                MilvusGoArrowArrayRelease(out->array);
                MilvusGoArrowSchemaRelease(out->schema);
                delete out->array;
                delete out->schema;
            });

            // Partition first, then build Arrow from the moved-out columns.
            //
            // The order is forced by the aliasing: the Arrow arrays point into
            // the user columns' protobuf buffers, so those buffers must already
            // be owned by something that outlives the export. Partitioning
            // afterwards would free them while Arrow still referenced them.
            auto user_columns = PartitionRetrieveResult(results.get());
            auto batch_result =
                BuildRetrieveUserColumnBatch(user_columns, plan, total_rows);
            // Classify at the throw site. The copy paths -- every nullable
            // column, BOOL, VARCHAR, JSON, geometry -- allocate through Arrow
            // builders that RETURN Status::OutOfMemory rather than throwing, so
            // this is the normal out-of-memory route here, and
            // MemAllocateFailed is retriable where UnexpectedError is not.
            // Status text goes through a {} placeholder, never concatenated
            // into the format string: ThrowInfo expands to
            // fmt::format(fmt::runtime(info), ...), so a '{' anywhere in
            // third-party text would raise fmt::format_error instead -- which
            // is not a SegcoreError, so Future.h's std::exception arm would
            // flatten it to UnexpectedError and destroy the retriable
            // MemAllocateFailed this call exists to carry.
            if (!batch_result.ok()) {
                ThrowInfo(milvus::segcore::ArrowExportErrorCode(
                              batch_result.status()),
                          "failed to build Arrow batch for retrieve result: {}",
                          batch_result.status().ToString());
            }
            auto export_status = arrow::ExportRecordBatch(
                **batch_result, out->array, out->schema);
            if (!export_status.ok()) {
                ThrowInfo(milvus::segcore::ArrowExportErrorCode(export_status),
                          "failed to export retrieve RecordBatch: {}",
                          export_status.ToString());
            }

            // The user columns are already out of the header: dropping them
            // is now PartitionRetrieveResult's job, above, because the aliasing
            // needs it to happen before the export rather than after.
            out->header =
                CreateLeakedCRetrieveResultFromProto(std::move(results));
            cleanup.dismiss();
            read_lease.reset();
            return out.release();
        });
    return static_cast<CFuture*>(static_cast<void*>(
        static_cast<milvus::futures::IFuture*>(future.release())));
}

void
DeleteRetrieveArrowResult(CRetrieveArrowResult* result) {
    if (result == nullptr) {
        return;
    }
    // Null-safe: importing the Arrow structs on the Go side nulls their
    // release callbacks, so these become no-ops. Releasing unconditionally
    // matters for the paths where Go errors out before importing them.
    MilvusGoArrowArrayRelease(result->array);
    MilvusGoArrowSchemaRelease(result->schema);
    delete result->array;
    delete result->schema;
    // DeleteRetrieveResult is NOT null-safe: it dereferences proto_blob.
    if (result->header != nullptr) {
        DeleteRetrieveResult(result->header);
    }
    delete result;
}

template <bool identities_only>
static CFuture*
AsyncRetrieveByOffsetsImpl(CTraceContext c_trace,
                           CSegmentInterface c_segment,
                           CRetrievePlan c_plan,
                           int64_t* offsets,
                           int64_t len,
                           bool identity_take_allowed) {
    auto segment = static_cast<milvus::segcore::SegmentInterface*>(c_segment);
    auto plan = static_cast<const milvus::query::RetrievePlan*>(c_plan);

    using Result = std::
        conditional_t<identities_only, CRetrieveArrowResult, CRetrieveResult>;
    auto future = milvus::futures::Future<Result>::async(
        milvus::futures::getSearchCPUExecutor(),
        milvus::futures::ExecutePriority::HIGH,
        [c_trace, segment, plan, offsets, len, identity_take_allowed](
            folly::CancellationToken cancel_token) {
            auto trace_ctx = milvus::tracer::TraceContext{
                c_trace.traceID, c_trace.spanID, c_trace.traceFlags};
            milvus::tracer::AutoSpan span(
                "SegCoreRetrieveByOffsets", &trace_ctx, true);

            milvus::OpContext op_ctx(cancel_token);
            op_ctx.runtime_load_priority =
                milvus::proto::common::LoadPriority::HIGH;
            segment->LazyCheckSchema(plan->schema_, &op_ctx);
            auto read_lease = AcquireSegmentReadLease(segment, cancel_token);
            ValidateSegmentSchemaCompatibility(
                segment, plan->schema_, plan->access_entries_);
            auto internal_segment =
                static_cast<milvus::segcore::SegmentInternalInterface*>(
                    segment);
            CheckExternalFieldsInLoadedManifest(
                plan->schema_, internal_segment, plan->access_entries_);

            auto retrieve_result =
                identities_only
                    ? internal_segment->RetrieveIdentitiesByOffsets(
                          &trace_ctx,
                          plan,
                          offsets,
                          len,
                          identity_take_allowed,
                          cancel_token)
                    : segment->Retrieve(
                          &trace_ctx, plan, offsets, len, cancel_token);

            if constexpr (identities_only) {
                return ExportQueryScanResult(
                    std::move(retrieve_result), plan, true);
            } else {
                return CreateLeakedCRetrieveResultFromProto(
                    std::move(retrieve_result));
            }
        });
    return static_cast<CFuture*>(static_cast<void*>(
        static_cast<milvus::futures::IFuture*>(future.release())));
}

CFuture*
AsyncRetrieveByOffsets(CTraceContext trace,
                       CSegmentInterface segment,
                       CRetrievePlan plan,
                       int64_t* offsets,
                       int64_t len) {
    return AsyncRetrieveByOffsetsImpl<false>(
        trace, segment, plan, offsets, len, false);
}

CFuture*
AsyncRetrieveIdentitiesByOffsets(CTraceContext trace,
                                 CSegmentInterface segment,
                                 CRetrievePlan plan,
                                 int64_t* offsets,
                                 int64_t len,
                                 bool take_for_output_allowed) {
    return AsyncRetrieveByOffsetsImpl<true>(
        trace, segment, plan, offsets, len, take_for_output_allowed);
}

int64_t
GetMemoryUsageInBytes(CSegmentInterface c_segment) {
    SCOPE_CGO_CALL_METRIC();

    auto segment = static_cast<milvus::segcore::SegmentInterface*>(c_segment);
    auto mem_size = segment->GetMemoryUsageInBytes();
    return mem_size;
}

int64_t
GetRowCount(CSegmentInterface c_segment) {
    SCOPE_CGO_CALL_METRIC();

    auto segment = static_cast<milvus::segcore::SegmentInterface*>(c_segment);
    auto row_count = segment->get_row_count();
    return row_count;
}

// TODO: segmentInterface implement get_deleted_count()
int64_t
GetDeletedCount(CSegmentInterface c_segment) {
    SCOPE_CGO_CALL_METRIC();

    auto segment =
        reinterpret_cast<milvus::segcore::SegmentInterface*>(c_segment);
    auto deleted_count = segment->get_deleted_count();
    return deleted_count;
}

int64_t
GetRealCount(CSegmentInterface c_segment) {
    SCOPE_CGO_CALL_METRIC();

    // not accurate, pk may exist in deleted record and not in insert record.
    // return GetRowCount(c_segment) - GetDeletedCount(c_segment);
    auto segment =
        reinterpret_cast<milvus::segcore::SegmentInterface*>(c_segment);
    return segment->get_real_count();
}

bool
HasRawData(CSegmentInterface c_segment, int64_t field_id) {
    SCOPE_CGO_CALL_METRIC();

    auto segment =
        reinterpret_cast<milvus::segcore::SegmentInterface*>(c_segment);
    try {
        return segment->HasRawData(field_id);
    } catch (const std::exception& e) {
        // Returning through a plain bool leaves no channel for an error, and
        // the impls AssertInfo-throw on a field the published schema has not
        // caught up with yet (normal schema-evolution timing, no malformed
        // data needed) as well as on not-ready indexes. "No raw data" is the
        // safe answer -- the caller just loads the field data -- and it must
        // not terminate the process.
        LOG_WARN("HasRawData({}) failed, reporting no raw data: {}",
                 field_id,
                 e.what());
        return false;
    } catch (...) {
        LOG_WARN(
            "HasRawData({}) failed with an unknown exception, reporting "
            "no raw data",
            field_id);
        return false;
    }
}

bool
HasFieldData(CSegmentInterface c_segment, int64_t field_id) {
    SCOPE_CGO_CALL_METRIC();

    auto segment =
        reinterpret_cast<milvus::segcore::SegmentInterface*>(c_segment);
    return segment->HasFieldData(milvus::FieldId(field_id));
}

//////////////////////////////    interfaces for growing segment    //////////////////////////////
CStatus
Insert(CSegmentInterface c_segment,
       int64_t reserved_offset,
       int64_t size,
       const int64_t* row_ids,
       const uint64_t* timestamps,
       const uint8_t* data_info,
       const uint64_t data_info_len) {
    SCOPE_CGO_CALL_METRIC();

    try {
        AssertInfo(data_info_len < std::numeric_limits<int>::max(),
                   "insert data length ({}) exceeds max int",
                   data_info_len);
        auto segment = static_cast<milvus::segcore::SegmentGrowing*>(c_segment);
        auto insert_record_proto =
            std::make_shared<milvus::InsertRecordProto>();
        auto suc =
            insert_record_proto->ParseFromArray(data_info, data_info_len);
        AssertInfo(suc, "failed to parse insert data from records");

        segment->Insert(reserved_offset,
                        size,
                        row_ids,
                        timestamps,
                        std::move(insert_record_proto));
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
PreInsert(CSegmentInterface c_segment, int64_t size, int64_t* offset) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto segment = static_cast<milvus::segcore::SegmentGrowing*>(c_segment);
        *offset = segment->PreInsert(size);
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
Delete(CSegmentInterface c_segment,
       int64_t size,
       const uint8_t* ids,
       const uint64_t ids_size,
       const uint64_t* timestamps) {
    SCOPE_CGO_CALL_METRIC();

    auto segment = static_cast<milvus::segcore::SegmentInterface*>(c_segment);
    try {
        // Parse inside the try: a malformed IDs blob makes AssertInfo throw a
        // SegcoreError, and it would leave this CStatus-returning function as a
        // live exception across the C ABI (Insert and LoadDeletedRecord already
        // parse inside theirs).
        auto pks = std::make_unique<milvus::proto::schema::IDs>();
        auto suc = pks->ParseFromArray(ids, ids_size);
        AssertInfo(suc, "failed to parse pks from ids");
        auto res = segment->Delete(size, pks.get(), timestamps);
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

//////////////////////////////    interfaces for sealed segment    //////////////////////////////
CStatus
LoadFieldData(CSegmentInterface c_segment,
              CLoadFieldDataInfo c_load_field_data_info) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto segment =
            reinterpret_cast<milvus::segcore::SegmentInterface*>(c_segment);
        AssertInfo(segment != nullptr, "segment conversion failed");
        auto load_info = (LoadFieldDataInfo*)c_load_field_data_info;
        segment->LoadFieldData(*load_info);
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
LoadDeletedRecord(CSegmentInterface c_segment,
                  CLoadDeletedRecordInfo deleted_record_info) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto segment_interface =
            reinterpret_cast<milvus::segcore::SegmentInterface*>(c_segment);
        AssertInfo(segment_interface != nullptr, "segment conversion failed");
        auto pks = std::make_unique<milvus::proto::schema::IDs>();
        auto suc = pks->ParseFromArray(deleted_record_info.primary_keys,
                                       deleted_record_info.primary_keys_size);
        AssertInfo(suc, "unmarshal field data string failed");
        auto load_info = LoadDeletedRecordInfo{deleted_record_info.timestamps,
                                               pks.get(),
                                               deleted_record_info.row_count};
        segment_interface->LoadDeletedRecord(load_info);
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
DropFieldData(CSegmentInterface c_segment, int64_t field_id) {
    SCOPE_CGO_CALL_METRIC();

    try {
        auto segment_interface =
            reinterpret_cast<milvus::segcore::SegmentInterface*>(c_segment);
        auto segment =
            dynamic_cast<milvus::segcore::SegmentSealed*>(segment_interface);
        AssertInfo(segment != nullptr, "segment conversion failed");
        segment->DropFieldData(milvus::FieldId(field_id));
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

void
RemoveFieldFile(CSegmentInterface c_segment, int64_t field_id) {
    SCOPE_CGO_CALL_METRIC();

    auto segment = reinterpret_cast<milvus::segcore::SegmentSealed*>(c_segment);
    segment->RemoveFieldFile(milvus::FieldId(field_id));
}

//////////////////////////////    interfaces for growing segment flush    //////////////////////////////

namespace {

// struct to hold field info for building Arrow arrays
struct FieldInfo {
    milvus::FieldId field_id;
    std::string field_name;
    milvus::DataType data_type;
    milvus::DataType element_type;
    bool is_nested_array;
    bool nullable;
    int64_t dim;  // for vector types
    const milvus::segcore::VectorBase* vec_base;
    milvus::segcore::ThreadSafeValidDataPtr valid_data;
    // For TEXT fields with spillover: reader for temp LOB file
    milvus::segcore::TextLobSpillover* text_lob_spillover = nullptr;
};

struct BM25StatsAccumulator {
    std::unordered_map<uint32_t, int32_t> rows_with_token;
    int64_t num_row = 0;
    int64_t num_token = 0;

    void
    Merge(const BM25StatsAccumulator& other) {
        for (const auto& [token, count] : other.rows_with_token) {
            rows_with_token[token] += count;
        }
        num_row += other.num_row;
        num_token += other.num_token;
    }
};

void
AppendSparseBytesToBM25Stats(const void* data,
                             size_t byte_size,
                             BM25StatsAccumulator& stats) {
    stats.num_row++;
    if (data == nullptr || byte_size == 0) {
        return;
    }
    auto bytes = static_cast<const uint8_t*>(data);
    auto element_count =
        byte_size /
        knowhere::sparse::SparseRow<milvus::SparseValueType>::element_size();
    for (size_t i = 0; i < element_count; i++) {
        uint32_t token = 0;
        float value = 0;
        std::memcpy(&token, bytes + i * 8, sizeof(token));
        std::memcpy(&value, bytes + i * 8 + 4, sizeof(value));
        stats.rows_with_token[token] += 1;
        stats.num_token += static_cast<int64_t>(value);
    }
}

std::vector<uint8_t>
SerializeBM25Stats(const BM25StatsAccumulator& stats) {
    constexpr int32_t version = 0;
    std::vector<uint8_t> out;
    out.reserve(
        sizeof(version) + sizeof(stats.num_row) + sizeof(stats.num_token) +
        stats.rows_with_token.size() * (sizeof(uint32_t) + sizeof(int32_t)));
    auto append = [&out](const void* ptr, size_t size) {
        auto bytes = static_cast<const uint8_t*>(ptr);
        out.insert(out.end(), bytes, bytes + size);
    };
    append(&version, sizeof(version));
    append(&stats.num_row, sizeof(stats.num_row));
    append(&stats.num_token, sizeof(stats.num_token));
    for (const auto& [token, row_count] : stats.rows_with_token) {
        append(&token, sizeof(token));
        append(&row_count, sizeof(row_count));
    }
    return out;
}

arrow::Result<BM25StatsAccumulator>
DeserializeBM25Stats(const uint8_t* data, int64_t size) {
    if (size < 20 || (size - 20) % 8 != 0) {
        return arrow::Status::Invalid("invalid BM25 stats blob size");
    }
    BM25StatsAccumulator stats;
    int32_t version = 0;
    std::memcpy(&version, data, sizeof(version));
    if (version != 0) {
        return arrow::Status::Invalid("unsupported BM25 stats version");
    }
    std::memcpy(&stats.num_row, data + 4, sizeof(stats.num_row));
    std::memcpy(&stats.num_token, data + 12, sizeof(stats.num_token));
    auto entries = (size - 20) / 8;
    for (int64_t i = 0; i < entries; i++) {
        uint32_t token = 0;
        int32_t count = 0;
        std::memcpy(&token, data + 20 + i * 8, sizeof(token));
        std::memcpy(&count, data + 20 + i * 8 + 4, sizeof(count));
        stats.rows_with_token[token] += count;
    }
    return stats;
}

arrow::Status
WriteRawFile(const milvus_storage::ArrowFileSystemPtr& fs,
             const std::string& path,
             const uint8_t* data,
             size_t size) {
    auto slash = path.find_last_of('/');
    if (slash != std::string::npos && slash > 0) {
        ARROW_RETURN_NOT_OK(fs->CreateDir(path.substr(0, slash), true));
    }
    ARROW_ASSIGN_OR_RAISE(auto output, fs->OpenOutputStream(path));
    if (size > 0) {
        ARROW_RETURN_NOT_OK(output->Write(data, static_cast<int64_t>(size)));
    }
    return output->Close();
}

arrow::Status
WriteRawFile(const milvus_storage::ArrowFileSystemPtr& fs,
             const std::string& path,
             const std::vector<uint8_t>& data) {
    return WriteRawFile(fs, path, data.data(), data.size());
}

arrow::Result<BM25StatsAccumulator>
ReadBM25StatsFile(const milvus_storage::ArrowFileSystemPtr& fs,
                  const std::string& path) {
    ARROW_ASSIGN_OR_RAISE(auto input, fs->OpenInputFile(path));
    ARROW_ASSIGN_OR_RAISE(auto size, input->GetSize());
    ARROW_ASSIGN_OR_RAISE(auto buffer, input->Read(size));
    return DeserializeBM25Stats(buffer->data(), buffer->size());
}

bool
IsCompoundStatsPath(const std::string& path) {
    auto slash = path.find_last_of('/');
    auto basename = slash == std::string::npos ? path : path.substr(slash + 1);
    return basename == "1";
}

arrow::Status
CollectBM25StatsFromArrowArray(const std::shared_ptr<arrow::Array>& array,
                               BM25StatsAccumulator& stats) {
    auto binary_array = std::dynamic_pointer_cast<arrow::BinaryArray>(array);
    if (!binary_array) {
        return arrow::Status::Invalid("BM25 stats expects binary array");
    }

    for (int64_t i = 0; i < binary_array->length(); i++) {
        if (binary_array->IsNull(i)) {
            stats.num_row++;
            continue;
        }
        auto row = binary_array->GetView(i);
        AppendSparseBytesToBM25Stats(row.data(), row.size(), stats);
    }
    return arrow::Status::OK();
}

// get element byte width for a data type
int64_t
GetElementByteWidth(milvus::DataType data_type, int64_t dim) {
    switch (data_type) {
        case milvus::DataType::BOOL:
        case milvus::DataType::INT8:
            return 1;
        case milvus::DataType::INT16:
            return 2;
        case milvus::DataType::INT32:
        case milvus::DataType::FLOAT:
            return 4;
        case milvus::DataType::INT64:
        case milvus::DataType::TIMESTAMPTZ:
        case milvus::DataType::DOUBLE:
            return 8;
        case milvus::DataType::VECTOR_FLOAT:
            return dim * sizeof(float);
        case milvus::DataType::VECTOR_BINARY:
            return dim / 8;
        case milvus::DataType::VECTOR_FLOAT16:
            return dim * sizeof(milvus::float16);
        case milvus::DataType::VECTOR_BFLOAT16:
            return dim * sizeof(milvus::bfloat16);
        case milvus::DataType::VECTOR_INT8:
            return dim * sizeof(milvus::int8);
        default:
            return 0;  // variable length
    }
}

bool
IsSupportedNullableVectorDataType(milvus::DataType data_type) {
    switch (data_type) {
        case milvus::DataType::VECTOR_FLOAT:
        case milvus::DataType::VECTOR_BINARY:
        case milvus::DataType::VECTOR_FLOAT16:
        case milvus::DataType::VECTOR_BFLOAT16:
        case milvus::DataType::VECTOR_INT8:
        case milvus::DataType::VECTOR_SPARSE_U32_F32:
            return true;
        default:
            return false;
    }
}

bool
IsFixedWidthVectorDataType(milvus::DataType data_type) {
    return data_type == milvus::DataType::VECTOR_FLOAT ||
           data_type == milvus::DataType::VECTOR_BINARY ||
           data_type == milvus::DataType::VECTOR_FLOAT16 ||
           data_type == milvus::DataType::VECTOR_BFLOAT16 ||
           data_type == milvus::DataType::VECTOR_INT8;
}

arrow::Result<int64_t>
GetFixedWidthVectorValueAlignment(milvus::DataType data_type) {
    switch (data_type) {
        case milvus::DataType::VECTOR_FLOAT:
            return alignof(float);
        case milvus::DataType::VECTOR_BINARY:
            return alignof(uint8_t);
        case milvus::DataType::VECTOR_FLOAT16:
            return alignof(milvus::float16);
        case milvus::DataType::VECTOR_BFLOAT16:
            return alignof(milvus::bfloat16);
        case milvus::DataType::VECTOR_INT8:
            return alignof(milvus::int8);
        default:
            return arrow::Status::Invalid(fmt::format(
                "unsupported fixed-width vector data type {}", data_type));
    }
}

bool
IsBufferAligned(const void* data, int64_t alignment) {
    if (data == nullptr || alignment <= 1) {
        return true;
    }
    return reinterpret_cast<std::uintptr_t>(data) %
               static_cast<std::uintptr_t>(alignment) ==
           0;
}

arrow::Result<std::shared_ptr<arrow::Buffer>>
WrapOrCopyArrowBuffer(const void* data, int64_t size, int64_t alignment) {
    if (size < 0) {
        return arrow::Status::Invalid("negative Arrow buffer size");
    }
    if (data == nullptr && size > 0) {
        return arrow::Status::Invalid("null Arrow buffer data");
    }
    auto raw_data = static_cast<const uint8_t*>(data);
    if (IsBufferAligned(data, alignment)) {
        return arrow::Buffer::Wrap(raw_data, size);
    }

    ARROW_ASSIGN_OR_RAISE(auto copied_buffer, arrow::AllocateBuffer(size));
    if (size > 0) {
        std::memcpy(copied_buffer->mutable_data(), raw_data, size);
    }
    return std::shared_ptr<arrow::Buffer>(std::move(copied_buffer));
}

arrow::Result<std::shared_ptr<arrow::Buffer>>
CopyArrowBuffer(const void* data, int64_t size) {
    if (size < 0) {
        return arrow::Status::Invalid("negative Arrow buffer size");
    }
    if (data == nullptr && size > 0) {
        return arrow::Status::Invalid("null Arrow buffer data");
    }
    ARROW_ASSIGN_OR_RAISE(auto copied_buffer, arrow::AllocateBuffer(size));
    if (size > 0) {
        std::memcpy(copied_buffer->mutable_data(), data, size);
    }
    return std::shared_ptr<arrow::Buffer>(std::move(copied_buffer));
}

arrow::Result<std::shared_ptr<arrow::Array>>
BuildFixedWidthVectorArrayFromBulkSubscript(
    const FieldInfo& field_info,
    const milvus::proto::schema::FieldData& data_array,
    int64_t num_rows,
    int64_t byte_width) {
    const void* data = nullptr;
    int64_t data_size = 0;
    const auto& vectors = data_array.vectors();
    switch (field_info.data_type) {
        case milvus::DataType::VECTOR_FLOAT: {
            const auto& values = vectors.float_vector().data();
            data = values.data();
            data_size = values.size() * static_cast<int64_t>(sizeof(float));
            break;
        }
        case milvus::DataType::VECTOR_BINARY:
            data = vectors.binary_vector().data();
            data_size = vectors.binary_vector().size();
            break;
        case milvus::DataType::VECTOR_FLOAT16:
            data = vectors.float16_vector().data();
            data_size = vectors.float16_vector().size();
            break;
        case milvus::DataType::VECTOR_BFLOAT16:
            data = vectors.bfloat16_vector().data();
            data_size = vectors.bfloat16_vector().size();
            break;
        case milvus::DataType::VECTOR_INT8:
            data = vectors.int8_vector().data();
            data_size = vectors.int8_vector().size();
            break;
        default:
            return arrow::Status::Invalid("not a fixed-width vector field");
    }

    const auto& valid_data = milvus::GetFieldDataRowValidData(data_array);
    bool has_valid_data = !valid_data.empty();
    int64_t valid_count =
        has_valid_data ? std::count(valid_data.begin(), valid_data.end(), true)
                       : num_rows;
    if (data_size != valid_count * byte_width) {
        return arrow::Status::Invalid(fmt::format(
            "bulk_subscript vector payload size mismatch, field={}, bytes={}, "
            "validRows={}, byteWidth={}",
            field_info.field_id.get(),
            data_size,
            valid_count,
            byte_width));
    }

    if (field_info.nullable || has_valid_data) {
        arrow::BinaryBuilder builder;
        ARROW_RETURN_NOT_OK(builder.Reserve(num_rows));
        auto bytes = static_cast<const uint8_t*>(data);
        int64_t physical = 0;
        for (int64_t i = 0; i < num_rows; i++) {
            bool is_valid = !has_valid_data || valid_data[i];
            if (!is_valid) {
                ARROW_RETURN_NOT_OK(builder.AppendNull());
                continue;
            }
            ARROW_RETURN_NOT_OK(
                builder.Append(bytes + physical * byte_width, byte_width));
            physical++;
        }
        return builder.Finish();
    }

    ARROW_ASSIGN_OR_RAISE(
        auto data_alignment,
        GetFixedWidthVectorValueAlignment(field_info.data_type));
    (void)data_alignment;
    ARROW_ASSIGN_OR_RAISE(auto data_buffer, CopyArrowBuffer(data, data_size));
    auto arrow_type =
        milvus::GetArrowDataType(field_info.data_type, field_info.dim);
    return std::make_shared<arrow::FixedSizeBinaryArray>(
        arrow_type, num_rows, data_buffer, nullptr, 0);
}

arrow::Result<std::shared_ptr<arrow::Array>>
BuildSparseVectorArrayFromBulkSubscript(
    const milvus::proto::schema::FieldData& data_array, int64_t num_rows) {
    const auto& sparse = data_array.vectors().sparse_float_vector();
    const auto& valid_data = milvus::GetFieldDataRowValidData(data_array);
    bool has_valid_data = !valid_data.empty();
    int64_t valid_count =
        has_valid_data ? std::count(valid_data.begin(), valid_data.end(), true)
                       : num_rows;
    if (sparse.contents_size() != valid_count) {
        return arrow::Status::Invalid(
            fmt::format("bulk_subscript sparse payload size mismatch, rows={}, "
                        "validRows={}, contents={}",
                        num_rows,
                        valid_count,
                        sparse.contents_size()));
    }

    arrow::BinaryBuilder builder;
    ARROW_RETURN_NOT_OK(builder.Reserve(num_rows));
    int64_t physical = 0;
    for (int64_t i = 0; i < num_rows; i++) {
        bool is_valid = !has_valid_data || valid_data[i];
        if (!is_valid) {
            ARROW_RETURN_NOT_OK(builder.AppendNull());
            continue;
        }
        const auto& row = sparse.contents(physical++);
        ARROW_RETURN_NOT_OK(builder.Append(
            reinterpret_cast<const uint8_t*>(row.data()), row.size()));
    }
    return builder.Finish();
}

arrow::Result<std::shared_ptr<arrow::Array>>
BuildVectorArrayFromSegment(
    const FieldInfo& field_info,
    const milvus::segcore::SegmentGrowingImpl& growing_segment,
    int64_t start_offset,
    int64_t num_rows,
    int64_t byte_width) {
    std::vector<int64_t> offsets(num_rows);
    for (int64_t i = 0; i < num_rows; i++) {
        offsets[i] = start_offset + i;
    }

    milvus::OpContext op_ctx;
    auto data_array = growing_segment.bulk_subscript(
        &op_ctx, field_info.field_id, offsets.data(), num_rows);
    if (field_info.data_type == milvus::DataType::VECTOR_SPARSE_U32_F32) {
        return BuildSparseVectorArrayFromBulkSubscript(*data_array, num_rows);
    }
    return BuildFixedWidthVectorArrayFromBulkSubscript(
        field_info, *data_array, num_rows, byte_width);
}

// build Arrow Array for a single chunk of fixed-size data (zero-copy when possible)
// this wraps the chunk data directly without copying
template <typename ArrayType>
arrow::Result<std::shared_ptr<arrow::Array>>
WrapChunkAsArrowArray(const void* chunk_data,
                      int64_t num_rows,
                      int64_t element_size,
                      const milvus::segcore::ThreadSafeValidDataPtr& valid_data,
                      int64_t validity_offset) {
    ARROW_ASSIGN_OR_RAISE(
        auto data_buffer,
        WrapOrCopyArrowBuffer(
            chunk_data, num_rows * element_size, element_size));

    // build validity bitmap if needed
    std::shared_ptr<arrow::Buffer> null_bitmap = nullptr;
    int64_t null_count = 0;

    if (valid_data) {
        int64_t bitmap_bytes = (num_rows + 7) / 8;
        ARROW_ASSIGN_OR_RAISE(auto bitmap_buffer,
                              arrow::AllocateBuffer(bitmap_bytes));
        uint8_t* dst = bitmap_buffer->mutable_data();
        std::memset(dst, 0, bitmap_bytes);

        for (int64_t i = 0; i < num_rows; i++) {
            bool is_valid = valid_data->is_valid(validity_offset + i);
            if (is_valid) {
                dst[i / 8] |= (1 << (i % 8));
            } else {
                null_count++;
            }
        }
        null_bitmap = std::move(bitmap_buffer);
    }

    return std::make_shared<ArrayType>(
        num_rows, data_buffer, null_bitmap, null_count);
}

// build string array for a chunk - strings need to be copied since they're not contiguous
arrow::Result<std::shared_ptr<arrow::Array>>
BuildStringArrayForChunk(
    const milvus::segcore::ConcurrentVector<std::string>* string_vec,
    int64_t start_offset,
    int64_t num_rows,
    const milvus::segcore::ThreadSafeValidDataPtr& valid_data) {
    arrow::StringBuilder builder;
    ARROW_RETURN_NOT_OK(builder.Reserve(num_rows));

    for (int64_t i = 0; i < num_rows; i++) {
        int64_t offset = start_offset + i;
        if (valid_data && !valid_data->is_valid(offset)) {
            ARROW_RETURN_NOT_OK(builder.AppendNull());
        } else {
            auto str_view = string_vec->view_element(offset);
            ARROW_RETURN_NOT_OK(
                builder.Append(str_view.data(), str_view.length()));
        }
    }

    return builder.Finish();
}

// build TEXT array for a chunk when spillover is enabled
// reads LOB references from ConcurrentVector, decodes and reads actual text from spillover
arrow::Result<std::shared_ptr<arrow::Array>>
BuildTextArrayForChunkWithSpillover(
    const milvus::segcore::ConcurrentVector<std::string>* ref_vec,
    milvus::segcore::TextLobSpillover* spillover,
    int64_t start_offset,
    int64_t num_rows,
    const milvus::segcore::ThreadSafeValidDataPtr& valid_data) {
    arrow::StringBuilder builder;
    ARROW_RETURN_NOT_OK(builder.Reserve(num_rows));

    // Collect non-null refs for batch read
    std::vector<int64_t> pending_indices;
    std::vector<std::string_view> pending_refs;
    for (int64_t i = 0; i < num_rows; i++) {
        int64_t offset = start_offset + i;
        if (valid_data && !valid_data->is_valid(offset)) {
            continue;
        }
        pending_refs.push_back(ref_vec->view_element(offset));
        pending_indices.push_back(i);
    }

    // Batch pread all refs
    auto texts = spillover->DecodeAndReadBatch(pending_refs);

    // Build arrow array
    size_t batch_idx = 0;
    for (int64_t i = 0; i < num_rows; i++) {
        if (batch_idx < pending_indices.size() &&
            pending_indices[batch_idx] == i) {
            ARROW_RETURN_NOT_OK(builder.Append(texts[batch_idx].data(),
                                               texts[batch_idx].length()));
            batch_idx++;
        } else {
            ARROW_RETURN_NOT_OK(builder.AppendNull());
        }
    }

    return builder.Finish();
}

arrow::Result<std::shared_ptr<arrow::Array>>
BuildVectorArrayForChunk(const FieldInfo& field_info,
                         int64_t start_offset,
                         int64_t num_rows) {
    auto vector_array_vec = dynamic_cast<
        const milvus::segcore::ConcurrentVector<milvus::VectorArray>*>(
        field_info.vec_base);
    if (!vector_array_vec) {
        return arrow::Status::Invalid("Expected ConcurrentVector<VectorArray>");
    }

    auto byte_width = milvus::vector_bytes_per_element(field_info.element_type,
                                                       field_info.dim);
    auto value_builder = std::make_shared<arrow::FixedSizeBinaryBuilder>(
        arrow::fixed_size_binary(byte_width));
    arrow::ListBuilder builder(arrow::default_memory_pool(), value_builder);
    ARROW_RETURN_NOT_OK(builder.Reserve(num_rows));

    // One batch conversion for the contiguous range instead of a validity
    // lock plus a logical->physical search per row: flush walks the whole
    // segment through here, and per-row lookups made that O(rows * log
    // valid). Validity and physical offsets come from one mapping snapshot;
    // for a non-mapping column this is the identity.
    std::vector<int64_t> logical_offsets(num_rows);
    std::iota(logical_offsets.begin(), logical_offsets.end(), start_offset);
    auto row_valid = std::make_unique<bool[]>(num_rows);
    std::vector<int64_t> physical_offsets;
    field_info.vec_base->get_offset_mapping().FilterValidLogicalOffsets(
        logical_offsets.data(), num_rows, row_valid.get(), physical_offsets);

    size_t next_physical = 0;
    for (int64_t i = 0; i < num_rows; i++) {
        if (!row_valid[i]) {
            if (field_info.valid_data == nullptr) {
                return arrow::Status::Invalid(
                    "valid nullable vector array row missing physical data");
            }
            ARROW_RETURN_NOT_OK(builder.AppendNull());
            continue;
        }

        const auto physical_offset = physical_offsets[next_physical++];
        const auto vector_array =
            vector_array_vec->view_physical_element(physical_offset);
        if (vector_array.get_element_type() != field_info.element_type) {
            return arrow::Status::Invalid("VECTOR_ARRAY element type mismatch");
        }
        if (vector_array.dim() != field_info.dim) {
            return arrow::Status::Invalid("VECTOR_ARRAY dim mismatch");
        }

        ARROW_RETURN_NOT_OK(builder.Append());
        ARROW_RETURN_NOT_OK(value_builder->AppendValues(
            reinterpret_cast<const uint8_t*>(vector_array.data()),
            vector_array.physical_length()));
    }

    return builder.Finish();
}

// build boolean array for a chunk - booleans need special handling
arrow::Result<std::shared_ptr<arrow::Array>>
BuildBoolArrayForChunk(
    const void* chunk_data,
    int64_t num_rows,
    const milvus::segcore::ThreadSafeValidDataPtr& valid_data,
    int64_t validity_offset) {
    const uint8_t* bool_data = static_cast<const uint8_t*>(chunk_data);
    arrow::BooleanBuilder builder;
    ARROW_RETURN_NOT_OK(builder.Reserve(num_rows));

    for (int64_t i = 0; i < num_rows; i++) {
        if (valid_data && !valid_data->is_valid(validity_offset + i)) {
            ARROW_RETURN_NOT_OK(builder.AppendNull());
        } else {
            ARROW_RETURN_NOT_OK(builder.Append(bool_data[i] != 0));
        }
    }

    return builder.Finish();
}

// build Arrow Array for a single chunk based on data type
arrow::Result<std::shared_ptr<arrow::Array>>
BuildArrayForChunk(const FieldInfo& field_info,
                   const milvus::segcore::SegmentGrowingImpl& growing_segment,
                   int64_t chunk_id,
                   int64_t offset_in_chunk,
                   int64_t num_rows,
                   int64_t global_offset) {
    int64_t element_size =
        GetElementByteWidth(field_info.data_type, field_info.dim);

    auto get_data_ptr = [&]() {
        const void* chunk_data = field_info.vec_base->get_chunk_data(chunk_id);
        return static_cast<const uint8_t*>(chunk_data) +
               offset_in_chunk * element_size;
    };

    switch (field_info.data_type) {
        case milvus::DataType::BOOL:
            return BuildBoolArrayForChunk(
                get_data_ptr(), num_rows, field_info.valid_data, global_offset);

        case milvus::DataType::INT8:
            return WrapChunkAsArrowArray<arrow::Int8Array>(
                get_data_ptr(),
                num_rows,
                1,
                field_info.valid_data,
                global_offset);

        case milvus::DataType::INT16:
            return WrapChunkAsArrowArray<arrow::Int16Array>(
                get_data_ptr(),
                num_rows,
                2,
                field_info.valid_data,
                global_offset);

        case milvus::DataType::INT32:
            return WrapChunkAsArrowArray<arrow::Int32Array>(
                get_data_ptr(),
                num_rows,
                4,
                field_info.valid_data,
                global_offset);

        case milvus::DataType::INT64:
        case milvus::DataType::TIMESTAMPTZ:
            return WrapChunkAsArrowArray<arrow::Int64Array>(
                get_data_ptr(),
                num_rows,
                8,
                field_info.valid_data,
                global_offset);

        case milvus::DataType::FLOAT:
            return WrapChunkAsArrowArray<arrow::FloatArray>(
                get_data_ptr(),
                num_rows,
                4,
                field_info.valid_data,
                global_offset);

        case milvus::DataType::DOUBLE:
            return WrapChunkAsArrowArray<arrow::DoubleArray>(
                get_data_ptr(),
                num_rows,
                8,
                field_info.valid_data,
                global_offset);

        case milvus::DataType::VARCHAR:
        case milvus::DataType::STRING: {
            auto string_vec = dynamic_cast<
                const milvus::segcore::ConcurrentVector<std::string>*>(
                field_info.vec_base);
            if (!string_vec) {
                return arrow::Status::Invalid(
                    "Expected ConcurrentVector<std::string>");
            }
            return BuildStringArrayForChunk(
                string_vec, global_offset, num_rows, field_info.valid_data);
        }

        case milvus::DataType::TEXT: {
            auto string_vec = dynamic_cast<
                const milvus::segcore::ConcurrentVector<std::string>*>(
                field_info.vec_base);
            if (!string_vec) {
                return arrow::Status::Invalid(
                    "Expected ConcurrentVector<std::string>");
            }
            // TEXT with spillover: read from LOB file
            if (field_info.text_lob_spillover) {
                return BuildTextArrayForChunkWithSpillover(
                    string_vec,
                    field_info.text_lob_spillover,
                    global_offset,
                    num_rows,
                    field_info.valid_data);
            }
            // Fallback for TEXT without spillover
            return BuildStringArrayForChunk(
                string_vec, global_offset, num_rows, field_info.valid_data);
        }

        case milvus::DataType::JSON: {
            auto json_vec = dynamic_cast<
                const milvus::segcore::ConcurrentVector<milvus::Json>*>(
                field_info.vec_base);
            if (!json_vec) {
                return arrow::Status::Invalid(
                    "Expected ConcurrentVector<Json>");
            }
            arrow::BinaryBuilder builder;
            ARROW_RETURN_NOT_OK(builder.Reserve(num_rows));
            for (int64_t i = 0; i < num_rows; i++) {
                int64_t offset = global_offset + i;
                if (field_info.valid_data &&
                    !field_info.valid_data->is_valid(offset)) {
                    ARROW_RETURN_NOT_OK(builder.AppendNull());
                } else {
                    auto sv = json_vec->view_element(offset);
                    ARROW_RETURN_NOT_OK(builder.Append(sv.data(), sv.length()));
                }
            }
            return builder.Finish();
        }

        case milvus::DataType::ARRAY: {
            if (field_info.is_nested_array) {
                auto array_vec =
                    dynamic_cast<const milvus::segcore::ConcurrentVector<
                        milvus::ArrayValue>*>(field_info.vec_base);
                if (!array_vec) {
                    return arrow::Status::Invalid(
                        "Expected ConcurrentVector<ArrayValue>");
                }
                arrow::BinaryBuilder builder;
                ARROW_RETURN_NOT_OK(builder.Reserve(num_rows));
                for (int64_t i = 0; i < num_rows; i++) {
                    const int64_t offset = global_offset + i;
                    if (field_info.valid_data &&
                        !field_info.valid_data->is_valid(offset)) {
                        ARROW_RETURN_NOT_OK(builder.AppendNull());
                    } else {
                        auto serialized = array_vec->view_element(offset)
                                              .output_data()
                                              .SerializeAsString();
                        ARROW_RETURN_NOT_OK(builder.Append(serialized.data(),
                                                           serialized.size()));
                    }
                }
                return builder.Finish();
            }
            auto array_vec = dynamic_cast<
                const milvus::segcore::ConcurrentVector<milvus::Array>*>(
                field_info.vec_base);
            if (!array_vec) {
                return arrow::Status::Invalid(
                    "Expected ConcurrentVector<Array>");
            }
            arrow::BinaryBuilder builder;
            ARROW_RETURN_NOT_OK(builder.Reserve(num_rows));
            for (int64_t i = 0; i < num_rows; i++) {
                int64_t offset = global_offset + i;
                if (field_info.valid_data &&
                    !field_info.valid_data->is_valid(offset)) {
                    ARROW_RETURN_NOT_OK(builder.AppendNull());
                } else {
                    auto array_view = array_vec->view_element(offset);
                    auto serialized =
                        array_view.output_data().SerializeAsString();
                    ARROW_RETURN_NOT_OK(
                        builder.Append(serialized.data(), serialized.size()));
                }
            }
            return builder.Finish();
        }

        case milvus::DataType::GEOMETRY: {
            auto geometry_vec = dynamic_cast<
                const milvus::segcore::ConcurrentVector<std::string>*>(
                field_info.vec_base);
            if (!geometry_vec) {
                return arrow::Status::Invalid(
                    "Expected ConcurrentVector<std::string> for GEOMETRY");
            }
            arrow::BinaryBuilder builder;
            ARROW_RETURN_NOT_OK(builder.Reserve(num_rows));
            for (int64_t i = 0; i < num_rows; i++) {
                int64_t offset = global_offset + i;
                if (field_info.valid_data &&
                    !field_info.valid_data->is_valid(offset)) {
                    ARROW_RETURN_NOT_OK(builder.AppendNull());
                } else {
                    auto wkb = geometry_vec->view_element(offset);
                    ARROW_RETURN_NOT_OK(builder.Append(wkb.data(), wkb.size()));
                }
            }
            return builder.Finish();
        }

        case milvus::DataType::VECTOR_FLOAT:
        case milvus::DataType::VECTOR_BINARY:
        case milvus::DataType::VECTOR_FLOAT16:
        case milvus::DataType::VECTOR_BFLOAT16:
        case milvus::DataType::VECTOR_INT8:
            return BuildVectorArrayFromSegment(field_info,
                                               growing_segment,
                                               global_offset,
                                               num_rows,
                                               element_size);

        case milvus::DataType::VECTOR_SPARSE_U32_F32:
            return BuildVectorArrayFromSegment(field_info,
                                               growing_segment,
                                               global_offset,
                                               num_rows,
                                               element_size);

        case milvus::DataType::VECTOR_ARRAY:
            return BuildVectorArrayForChunk(
                field_info, global_offset, num_rows);

        default:
            return arrow::Status::NotImplemented("Unsupported data type");
    }
}

}  // anonymous namespace

CStatus
GetGrowingSegmentMaterializedFieldIDs(CSegmentInterface c_segment,
                                      int64_t** field_ids,
                                      int64_t* count) {
    SCOPE_CGO_CALL_METRIC();

    try {
        if (!c_segment || !field_ids || !count) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                "invalid arguments: segment, field_ids and count must not be "
                "null");
        }
        *field_ids = nullptr;
        *count = 0;
        auto segment_interface =
            reinterpret_cast<milvus::segcore::SegmentInterface*>(c_segment);
        auto growing_segment =
            dynamic_cast<milvus::segcore::SegmentGrowingImpl*>(
                segment_interface);
        if (!growing_segment) {
            return milvus::FailureCStatus(milvus::UnexpectedError,
                                          "segment is not a growing segment");
        }
        auto ids = growing_segment->get_insert_record().get_data_field_ids();
        std::unordered_set<int64_t> seen(ids.begin(), ids.end());
        auto schema = growing_segment->get_schema_snapshot();
        for (const auto& field_id : schema->get_field_ids()) {
            auto raw_field_id = field_id.get();
            if (seen.find(raw_field_id) != seen.end()) {
                continue;
            }
            const auto& field_meta = (*schema)[field_id];
            if (milvus::IsVectorDataType(field_meta.get_data_type()) &&
                growing_segment->CanReadRawVectorFromIndex(field_id)) {
                ids.push_back(raw_field_id);
                seen.insert(raw_field_id);
            }
        }
        if (!ids.empty()) {
            auto* buf =
                static_cast<int64_t*>(malloc(sizeof(int64_t) * ids.size()));
            if (!buf) {
                return milvus::FailureCStatus(
                    milvus::UnexpectedError,
                    "failed to allocate materialized field ids");
            }
            for (size_t i = 0; i < ids.size(); i++) {
                buf[i] = ids[i];
            }
            *field_ids = buf;
            *count = static_cast<int64_t>(ids.size());
        }
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
GetGrowingSegmentPrimaryKeys(CSegmentInterface c_segment,
                             int64_t start_offset,
                             int64_t end_offset,
                             CPrimaryKeysResult* result) {
    SCOPE_CGO_CALL_METRIC();

    try {
        if (!c_segment || !result) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                "invalid arguments: segment and result must not be null");
        }
        result->pk_field_id = 0;
        result->pk_data_type = 0;
        result->int64_primary_keys = nullptr;
        result->varchar_primary_keys = nullptr;
        result->varchar_primary_key_offsets = nullptr;
        result->varchar_primary_keys_size = 0;
        result->num_primary_keys = 0;

        if (start_offset < 0 || end_offset < start_offset) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                "invalid offsets: start_offset must be >= 0 and <= end_offset");
        }
        if (start_offset == end_offset) {
            return milvus::SuccessCStatus();
        }

        auto segment_interface =
            reinterpret_cast<milvus::segcore::SegmentInterface*>(c_segment);
        auto growing_segment =
            dynamic_cast<milvus::segcore::SegmentGrowingImpl*>(
                segment_interface);
        if (!growing_segment) {
            return milvus::FailureCStatus(milvus::UnexpectedError,
                                          "segment is not a growing segment");
        }

        const auto field_id = growing_segment->get_primary_key_field_id();
        const auto pk_data_type = growing_segment->get_primary_key_data_type();

        const auto row_count = growing_segment->get_row_count();
        if (end_offset > row_count) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                fmt::format("primary key offset range [{}, {}) exceeds "
                            "growing segment {} row count {}",
                            start_offset,
                            end_offset,
                            growing_segment->get_segment_id(),
                            row_count));
        }

        const auto& insert_record = growing_segment->get_insert_record();
        if (!insert_record.is_data_exist(field_id)) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                fmt::format("primary key field {} has no field data in "
                            "growing segment {}",
                            field_id.get(),
                            growing_segment->get_segment_id()));
        }

        result->pk_field_id = field_id.get();
        result->pk_data_type = static_cast<int64_t>(pk_data_type);
        result->num_primary_keys =
            static_cast<size_t>(end_offset - start_offset);

        switch (pk_data_type) {
            case milvus::DataType::INT64: {
                auto pk_vec = insert_record.get_data<int64_t>(field_id);
                result->int64_primary_keys = static_cast<int64_t*>(
                    malloc(sizeof(int64_t) * result->num_primary_keys));
                if (!result->int64_primary_keys) {
                    return milvus::FailureCStatus(
                        milvus::UnexpectedError,
                        "failed to allocate int64 primary keys");
                }
                for (size_t i = 0; i < result->num_primary_keys; i++) {
                    result->int64_primary_keys[i] =
                        (*pk_vec)[start_offset + static_cast<int64_t>(i)];
                }
                break;
            }
            case milvus::DataType::VARCHAR:
            case milvus::DataType::STRING: {
                auto pk_vec = insert_record.get_data<std::string>(field_id);
                std::vector<std::string_view> views;
                views.reserve(result->num_primary_keys);
                size_t total_size = 0;
                for (size_t i = 0; i < result->num_primary_keys; i++) {
                    auto view = pk_vec->view_element(start_offset +
                                                     static_cast<int64_t>(i));
                    views.push_back(view);
                    total_size += view.size();
                }

                result->varchar_primary_key_offsets = static_cast<int64_t*>(
                    malloc(sizeof(int64_t) * (result->num_primary_keys + 1)));
                if (!result->varchar_primary_key_offsets) {
                    return milvus::FailureCStatus(
                        milvus::UnexpectedError,
                        "failed to allocate varchar primary key offsets");
                }
                result->varchar_primary_keys_size = total_size;
                if (total_size > 0) {
                    result->varchar_primary_keys =
                        static_cast<uint8_t*>(malloc(total_size));
                    if (!result->varchar_primary_keys) {
                        return milvus::FailureCStatus(
                            milvus::UnexpectedError,
                            "failed to allocate varchar primary keys");
                    }
                }
                AssertInfo(
                    total_size == 0 || result->varchar_primary_keys != nullptr,
                    "varchar primary key payload buffer is null");

                int64_t offset = 0;
                auto cursor = result->varchar_primary_keys;
                for (size_t i = 0; i < views.size(); i++) {
                    result->varchar_primary_key_offsets[i] = offset;
                    if (!views[i].empty()) {
                        AssertInfo(cursor != nullptr,
                                   "varchar primary key cursor is null");
                        std::memcpy(cursor, views[i].data(), views[i].size());
                        cursor += views[i].size();
                    }
                    offset += views[i].size();
                }
                result->varchar_primary_key_offsets[result->num_primary_keys] =
                    offset;
                break;
            }
            default:
                return milvus::FailureCStatus(
                    milvus::UnexpectedError,
                    fmt::format("unsupported primary key data type {} for "
                                "growing segment {}",
                                static_cast<int>(pk_data_type),
                                growing_segment->get_segment_id()));
        }
        return milvus::SuccessCStatus();
    }
    CGO_CATCH_AND_RETURN_CSTATUS
}

CStatus
FlushGrowingSegmentData(CSegmentInterface c_segment,
                        int64_t start_offset,
                        int64_t end_offset,
                        const CFlushConfig* config,
                        CFlushResult* result) {
    SCOPE_CGO_CALL_METRIC();

    try {
        // validate inputs
        if (!c_segment || !config || !result) {
            return milvus::FailureCStatus(milvus::UnexpectedError,
                                          "invalid arguments: segment, config, "
                                          "and result must not be null");
        }
        result->manifest_path = nullptr;
        result->committed_version = 0;
        result->manifest_size = -1;
        result->num_rows = 0;
        result->timestamp_from = 0;
        result->timestamp_to = 0;
        result->field_ids = nullptr;
        result->field_null_counts = nullptr;
        result->num_field_stats = 0;
        result->flushed_field_ids = nullptr;
        result->num_flushed_fields = 0;
        result->column_group_ids = nullptr;
        result->column_group_memory_sizes = nullptr;
        result->num_column_groups = 0;
        result->bm25_field_ids = nullptr;
        result->bm25_stats = nullptr;
        result->bm25_stats_sizes = nullptr;
        result->num_bm25_stats = 0;

        if (start_offset < 0 || end_offset < start_offset) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                "invalid offsets: start_offset must be >= 0 and <= end_offset");
        }
        if (config->num_bm25_fields > 0 && config->bm25_field_ids == nullptr) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                "invalid BM25 config: bm25_field_ids is null");
        }
        if (config->num_bm25_fields > 0 &&
            config->bm25_stats_log_ids == nullptr) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                "invalid BM25 config: bm25_stats_log_ids is null");
        }
        if (config->pk_stats_blob_size > 0 &&
            (config->pk_stats_blob == nullptr ||
             config->pk_stats_field_id <= 0 || config->pk_stats_log_id <= 0)) {
            return milvus::FailureCStatus(milvus::UnexpectedError,
                                          "invalid primary key stats config");
        }
        if (config->merged_pk_stats_blob_size > 0 &&
            (config->merged_pk_stats_blob == nullptr ||
             config->pk_stats_field_id <= 0)) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                "invalid merged primary key stats config");
        }
        if (config->num_allowed_fields > 0 &&
            config->allowed_field_ids == nullptr) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                "invalid allowed field config: allowed_field_ids is null");
        }
        if (config->num_column_groups > 0 &&
            (config->column_group_ids == nullptr ||
             config->column_group_field_counts == nullptr)) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                "invalid column group config: column group arrays are null");
        }
        if (config->schema_blob == nullptr || config->schema_length <= 0) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                "invalid flush schema config: schema_blob is null or "
                "schema_length is not positive");
        }

        // no data to flush
        if (start_offset == end_offset) {
            return milvus::SuccessCStatus();
        }

        auto segment_interface =
            reinterpret_cast<milvus::segcore::SegmentInterface*>(c_segment);
        auto growing_segment =
            dynamic_cast<milvus::segcore::SegmentGrowingImpl*>(
                segment_interface);
        if (!growing_segment) {
            return milvus::FailureCStatus(milvus::UnexpectedError,
                                          "segment is not a growing segment");
        }
        const auto row_count = growing_segment->get_row_count();
        if (end_offset > row_count) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                fmt::format("flush offset range [{}, {}) exceeds growing "
                            "segment {} row count {}",
                            start_offset,
                            end_offset,
                            growing_segment->get_segment_id(),
                            row_count));
        }

        // Use the schema selected by the flush task. The growing segment's
        // runtime schema may be advanced by concurrent LazyCheckSchema/Reopen.
        auto flush_schema =
            ParseFlushSchema(config->schema_blob, config->schema_length);
        const auto& schema = *flush_schema;
        auto runtime_schema = growing_segment->get_schema_snapshot();
        auto& insert_record = growing_segment->get_insert_record();

        int64_t total_rows = end_offset - start_offset;
        std::unordered_set<int64_t> bm25_field_ids;
        std::unordered_map<int64_t, int64_t> bm25_stats_log_ids;
        for (size_t i = 0; i < config->num_bm25_fields; i++) {
            bm25_field_ids.insert(config->bm25_field_ids[i]);
            bm25_stats_log_ids[config->bm25_field_ids[i]] =
                config->bm25_stats_log_ids[i];
        }
        std::unordered_set<int64_t> allowed_field_ids;
        for (size_t i = 0; i < config->num_allowed_fields; i++) {
            allowed_field_ids.insert(config->allowed_field_ids[i]);
        }
        std::unordered_map<int64_t, BM25StatsAccumulator> bm25_stats;

        // Use get_field_ids() (ordered vector) instead of get_fields() (unordered_map)
        // to ensure deterministic column order matching the reader's expected order.
        std::vector<FieldInfo> field_infos;
        std::vector<std::shared_ptr<arrow::Field>> arrow_fields;
        // Columns legally skipped below (dropped fields, non-materialized
        // function outputs); the column-group accounting loop must tolerate
        // their absence as well.
        std::unordered_set<int64_t> skipped_columns;

        for (const auto& field_id : schema.get_field_ids()) {
            if (!allowed_field_ids.empty() &&
                allowed_field_ids.find(field_id.get()) ==
                    allowed_field_ids.end()) {
                continue;
            }

            const auto& field_meta = schema[field_id];
            auto data_type = field_meta.get_data_type();

            // System fields are stored outside the regular field data map.
            const milvus::segcore::VectorBase* vec_base;
            bool can_read_from_index = false;
            if (field_id == RowFieldID) {
                vec_base = &insert_record.row_ids_;
            } else if (field_id == TimestampFieldID) {
                vec_base = &insert_record.timestamps_;
            } else {
                can_read_from_index =
                    milvus::IsVectorDataType(data_type) &&
                    growing_segment->CanReadRawVectorFromIndex(field_id);
                // HasFieldData, not is_data_exist: a column the ctor
                // allocated but replayed older-era inserts never filled is
                // not materialized either.
                if (!growing_segment->HasFieldData(field_id) &&
                    !can_read_from_index) {
                    // Legally absent: the field is gone from the segment's
                    // own schema (dropped; the flush schema is a staler
                    // snapshot), or it is a function output the segment
                    // never materializes (backfilled by bump-schema
                    // compaction). The Go layer normally trims such columns
                    // from the layout already — this is the defense for
                    // stale layouts.
                    if (!runtime_schema->has_field(field_id)) {
                        LOG_INFO(
                            "skip dropped field {} when flushing growing "
                            "segment {}",
                            field_id.get(),
                            growing_segment->get_segment_id());
                        skipped_columns.insert(field_id.get());
                        continue;
                    }
                    if (schema.is_function_output(field_id)) {
                        LOG_INFO(
                            "skip non-materialized function output field {} "
                            "when flushing growing segment {}",
                            field_id.get(),
                            growing_segment->get_segment_id());
                        skipped_columns.insert(field_id.get());
                        continue;
                    }
                    // A regular field of the segment's own schema is
                    // materialized by the ctor/Reopen by construction;
                    // reaching here is real data loss.
                    return milvus::FailureCStatus(
                        milvus::UnexpectedError,
                        fmt::format("field {} has no field data in growing "
                                    "segment {} but is present in the "
                                    "segment schema",
                                    field_id.get(),
                                    growing_segment->get_segment_id()));
                }
                vec_base = insert_record.get_data_base(field_id);
                if (!vec_base) {
                    LOG_ERROR("no data base for field {} of segment {}",
                              field_meta.get_name().get(),
                              growing_segment->get_segment_id());
                    return milvus::FailureCStatus(
                        milvus::UnexpectedError,
                        fmt::format("no data base for field {} of segment {}",
                                    field_meta.get_name().get(),
                                    growing_segment->get_segment_id()));
                }
            }

            auto dim = field_meta.is_vector() &&
                               !milvus::IsSparseFloatVectorDataType(data_type)
                           ? field_meta.get_dim()
                           : 0;
            auto arrow_type = data_type == milvus::DataType::VECTOR_ARRAY
                                  ? milvus::GetArrowDataTypeForVectorArray(
                                        field_meta.get_element_type(), dim)
                                  : milvus::GetArrowDataType(data_type, dim);
            if (field_meta.is_nullable() &&
                IsSupportedNullableVectorDataType(data_type)) {
                arrow_type = arrow::binary();
            }

            FieldInfo info;
            info.field_id = field_id;
            info.field_name = field_meta.get_name().get();
            info.data_type = data_type;
            info.element_type = field_meta.get_element_type();
            info.is_nested_array = field_meta.is_nested_array();
            info.nullable = field_meta.is_nullable();
            info.dim = dim;
            info.vec_base = vec_base;
            info.valid_data = nullptr;
            if (field_meta.is_nullable() &&
                insert_record.is_valid_data_exist(field_id)) {
                info.valid_data = insert_record.get_valid_data(field_id);
            }

            info.text_lob_spillover = nullptr;
            if (field_meta.get_data_type() == milvus::DataType::TEXT &&
                growing_segment->HasTextLobSpillover(field_id)) {
                info.text_lob_spillover =
                    growing_segment->GetTextLobSpillover(field_id);
            }
            if (bm25_field_ids.find(field_id.get()) != bm25_field_ids.end()) {
                if (field_meta.get_data_type() !=
                    milvus::DataType::VECTOR_SPARSE_U32_F32) {
                    return milvus::FailureCStatus(
                        milvus::UnexpectedError,
                        fmt::format("BM25 stats field {} is not sparse vector",
                                    field_id.get()));
                }
                bm25_stats.emplace(field_id.get(), BM25StatsAccumulator{});
            }

            field_infos.push_back(std::move(info));

            // create Arrow field with metadata
            std::vector<std::string> metadata_keys = {
                milvus_storage::ARROW_FIELD_ID_KEY};
            std::vector<std::string> metadata_values = {
                std::to_string(field_id.get())};
            if (field_meta.is_nullable() &&
                IsFixedWidthVectorDataType(data_type)) {
                metadata_keys.push_back(DIM_KEY);
                metadata_values.push_back(std::to_string(dim));
            }
            if (data_type == milvus::DataType::VECTOR_ARRAY) {
                metadata_keys.push_back(ELEMENT_TYPE_KEY_FOR_ARROW);
                metadata_values.push_back(std::to_string(
                    static_cast<int>(field_meta.get_element_type())));
                metadata_keys.push_back(DIM_KEY);
                metadata_values.push_back(std::to_string(dim));
            }
            auto metadata =
                arrow::KeyValueMetadata::Make(metadata_keys, metadata_values);
            arrow_fields.push_back(arrow::field(std::to_string(field_id.get()),
                                                arrow_type,
                                                field_meta.is_nullable(),
                                                metadata));
        }

        if (field_infos.empty()) {
            return milvus::FailureCStatus(milvus::UnexpectedError,
                                          "no fields to flush");
        }

        // Publish the authoritative flushed-column set directly from
        // field_infos; Go binlog meta must be derived from this.
        result->flushed_field_ids =
            static_cast<int64_t*>(malloc(sizeof(int64_t) * field_infos.size()));
        if (!result->flushed_field_ids) {
            return milvus::FailureCStatus(
                milvus::UnexpectedError,
                "failed to allocate flushed field ids");
        }
        result->num_flushed_fields = field_infos.size();
        for (size_t i = 0; i < field_infos.size(); i++) {
            result->flushed_field_ids[i] = field_infos[i].field_id.get();
        }

        auto arrow_schema = arrow::schema(arrow_fields);

        // build SegmentWriterConfig
        milvus_storage::segment::SegmentWriterConfig writer_config;
        writer_config.segment_path =
            config->segment_path ? config->segment_path : "";
        int64_t read_version = config->read_version;
        int retry_limit = config->retry_limit > 0 ? config->retry_limit : 1;

        // copy filesystem properties from global storage config
        auto global_properties =
            milvus::storage::LoonFFIPropertiesSingleton::GetInstance()
                .GetProperties();
        auto writer_properties =
            std::make_shared<milvus_storage::api::Properties>(
                global_properties ? *global_properties
                                  : milvus_storage::api::Properties{});
        writer_config.properties = writer_properties;

        // set required properties for ColumnGroupPolicy
        if (config->schema_based_pattern &&
            config->schema_based_pattern[0] != '\0') {
            milvus_storage::api::SetValue(
                *writer_properties,
                PROPERTY_WRITER_POLICY,
                LOON_COLUMN_GROUP_POLICY_SCHEMA_BASED);
            milvus_storage::api::SetValue(*writer_properties,
                                          PROPERTY_WRITER_SCHEMA_BASE_PATTERNS,
                                          config->schema_based_pattern);
            if (config->schema_based_formats &&
                config->schema_based_formats[0] != '\0') {
                milvus_storage::api::SetValue(
                    *writer_properties,
                    PROPERTY_WRITER_SCHEMA_BASE_FORMATS,
                    config->schema_based_formats);
            }
        } else {
            milvus_storage::api::SetValue(*writer_properties,
                                          PROPERTY_WRITER_POLICY,
                                          LOON_COLUMN_GROUP_POLICY_SINGLE);
        }
        auto writer_format =
            config->writer_format && config->writer_format[0] != '\0'
                ? std::string(config->writer_format)
                : std::string(LOON_FORMAT_PARQUET);
        milvus_storage::api::SetValue(
            *writer_properties, PROPERTY_WRITER_FORMAT, writer_format.c_str());

        // add TEXT column configs
        for (size_t i = 0; i < config->num_text_columns; i++) {
            milvus_storage::lob_column::LobColumnConfig text_config;
            text_config.field_id = config->text_field_ids[i];
            if (config->text_lob_paths && config->text_lob_paths[i]) {
                text_config.lob_base_path = config->text_lob_paths[i];
            }
            if (config->text_inline_threshold > 0) {
                text_config.inline_threshold =
                    static_cast<size_t>(config->text_inline_threshold);
            }
            if (config->text_max_lob_file_bytes > 0) {
                text_config.max_lob_file_bytes =
                    static_cast<size_t>(config->text_max_lob_file_bytes);
            }
            if (config->text_flush_threshold_bytes > 0) {
                text_config.flush_threshold_bytes =
                    static_cast<size_t>(config->text_flush_threshold_bytes);
            }
            text_config.properties = writer_config.properties;
            writer_config.lob_columns[text_config.field_id] = text_config;
        }

        // get filesystem from singleton
        auto fs = milvus::segcore::GetDefaultArrowFileSystem();
        if (!fs) {
            return milvus::FailureCStatus(milvus::UnexpectedError,
                                          "filesystem not initialized");
        }

        // create segment writer
        auto writer_result = milvus_storage::segment::SegmentWriter::Create(
            fs, arrow_schema, writer_config);
        if (!writer_result.ok()) {
            auto error = milvus_storage::ToSegcoreError(writer_result.status());
            return milvus::FailureCStatus(&error);
        }
        auto writer = std::move(writer_result).ValueOrDie();

        // iterate over chunks and write each one (zero-copy approach)
        // this avoids copying all data into a single contiguous buffer
        int64_t size_per_chunk = insert_record.row_ids_.get_size_per_chunk();
        int64_t current_offset = start_offset;
        int64_t rows_written = 0;
        std::unordered_map<int64_t, int64_t> field_uncompressed_sizes;
        std::unordered_map<int64_t, int64_t> field_null_counts;
        uint64_t timestamp_from = std::numeric_limits<uint64_t>::max();
        uint64_t timestamp_to = 0;
        bool has_timestamp = false;

        while (current_offset < end_offset) {
            int64_t chunk_id = current_offset / size_per_chunk;
            int64_t offset_in_chunk = current_offset % size_per_chunk;
            int64_t chunk_size =
                insert_record.row_ids_.get_chunk_size(chunk_id);

            // how many rows we can process from this chunk
            int64_t available_in_chunk = chunk_size - offset_in_chunk;
            int64_t remaining = end_offset - current_offset;
            int64_t batch_rows = std::min(available_in_chunk, remaining);

            if (batch_rows <= 0) {
                break;
            }

            // build arrays for each field
            std::vector<std::shared_ptr<arrow::Array>> arrays;
            arrays.reserve(field_infos.size());

            for (const auto& field_info : field_infos) {
                auto arr_result = BuildArrayForChunk(field_info,
                                                     *growing_segment,
                                                     chunk_id,
                                                     offset_in_chunk,
                                                     batch_rows,
                                                     current_offset);
                if (!arr_result.ok()) {
                    return milvus::FailureCStatus(
                        milvus::UnexpectedError,
                        arr_result.status().ToString());
                }
                auto arr = arr_result.ValueOrDie();
                auto field_id = field_info.field_id.get();
                field_uncompressed_sizes[field_id] += static_cast<int64_t>(
                    milvus_storage::GetArrowArrayMemorySize(arr));
                field_null_counts[field_id] += arr->null_count();
                if (field_info.field_id == TimestampFieldID) {
                    auto ts_array =
                        std::dynamic_pointer_cast<arrow::Int64Array>(arr);
                    if (!ts_array) {
                        return milvus::FailureCStatus(
                            milvus::UnexpectedError,
                            "timestamp field is not int64 array");
                    }
                    for (int64_t i = 0; i < ts_array->length(); i++) {
                        if (ts_array->IsNull(i)) {
                            continue;
                        }
                        auto ts = static_cast<uint64_t>(ts_array->Value(i));
                        timestamp_from = std::min(timestamp_from, ts);
                        timestamp_to = std::max(timestamp_to, ts);
                        has_timestamp = true;
                    }
                }
                arrays.push_back(arr);

                auto stats_iter = bm25_stats.find(field_info.field_id.get());
                if (stats_iter != bm25_stats.end()) {
                    auto status =
                        CollectBM25StatsFromArrowArray(arr, stats_iter->second);
                    if (!status.ok()) {
                        return milvus::FailureCStatus(milvus::UnexpectedError,
                                                      status.ToString());
                    }
                }
            }

            // create RecordBatch and write
            auto batch =
                arrow::RecordBatch::Make(arrow_schema, batch_rows, arrays);
            auto write_status = writer->Write(batch);
            if (!write_status.ok()) {
                auto error = milvus_storage::ToSegcoreError(write_status);
                return milvus::FailureCStatus(&error);
            }

            current_offset += batch_rows;
            rows_written += batch_rows;
        }

        // close writer — returns ColumnGroups + LobFiles, does NOT commit
        auto close_result = writer->Close();
        if (!close_result.ok()) {
            auto error = milvus_storage::ToSegcoreError(close_result.status());
            return milvus::FailureCStatus(&error);
        }
        auto output = std::move(close_result).ValueOrDie();
        if (rows_written > 0 && !has_timestamp) {
            return milvus::FailureCStatus(milvus::UnexpectedError,
                                          "timestamp field was not flushed");
        }
        result->timestamp_from = has_timestamp ? timestamp_from : 0;
        result->timestamp_to = has_timestamp ? timestamp_to : 0;
        if (!field_infos.empty()) {
            auto num_field_stats = field_infos.size();
            result->field_ids = static_cast<int64_t*>(
                malloc(sizeof(int64_t) * num_field_stats));
            result->field_null_counts = static_cast<int64_t*>(
                malloc(sizeof(int64_t) * num_field_stats));
            if (!result->field_ids || !result->field_null_counts) {
                return milvus::FailureCStatus(
                    milvus::UnexpectedError,
                    "failed to allocate growing flush field stats");
            }
            result->num_field_stats = num_field_stats;
            for (size_t i = 0; i < num_field_stats; i++) {
                auto field_id = field_infos[i].field_id.get();
                result->field_ids[i] = field_id;
                result->field_null_counts[i] = field_null_counts[field_id];
            }
        }
        if (config->num_column_groups > 0) {
            result->column_group_ids = static_cast<int64_t*>(
                malloc(sizeof(int64_t) * config->num_column_groups));
            result->column_group_memory_sizes = static_cast<int64_t*>(
                malloc(sizeof(int64_t) * config->num_column_groups));
            if (!result->column_group_ids ||
                !result->column_group_memory_sizes) {
                return milvus::FailureCStatus(
                    milvus::UnexpectedError,
                    "failed to allocate growing flush column group stats");
            }
            result->num_column_groups = config->num_column_groups;
            size_t field_offset = 0;
            for (size_t i = 0; i < config->num_column_groups; i++) {
                auto group_id = config->column_group_ids[i];
                int64_t group_memory_size = 0;
                auto field_count = config->column_group_field_counts[i];
                if (field_count > 0 &&
                    config->column_group_field_ids == nullptr) {
                    return milvus::FailureCStatus(
                        milvus::UnexpectedError,
                        "invalid column group config: field ids are null");
                }
                for (size_t j = 0; j < field_count; j++) {
                    auto field_id =
                        config->column_group_field_ids[field_offset + j];
                    if (skipped_columns.count(field_id) > 0) {
                        // Column intentionally not flushed; contributes no
                        // size and must not fail the accounting.
                        continue;
                    }
                    auto size_it = field_uncompressed_sizes.find(field_id);
                    if (size_it == field_uncompressed_sizes.end()) {
                        return milvus::FailureCStatus(
                            milvus::UnexpectedError,
                            fmt::format("missing memory size for field {} in "
                                        "column group {} of segment {}",
                                        field_id,
                                        group_id,
                                        growing_segment->get_segment_id()));
                    }
                    group_memory_size += size_it->second;
                }
                field_offset += field_count;
                result->column_group_ids[i] = group_id;
                result->column_group_memory_sizes[i] = group_memory_size;
            }
        }
        // commit via Transaction externally
        auto transaction_result =
            milvus_storage::api::transaction::Transaction::Open(
                fs,
                writer_config.segment_path,
                read_version,
                config->read_manifest_size,
                milvus_storage::api::transaction::OverwriteResolver,
                retry_limit);
        if (!transaction_result.ok()) {
            auto error =
                milvus_storage::ToSegcoreError(transaction_result.status());
            return milvus::FailureCStatus(&error);
        }
        auto transaction = std::move(transaction_result).ValueOrDie();

        auto manifest_result = transaction->GetManifest();
        if (!manifest_result.ok()) {
            auto error =
                milvus_storage::ToSegcoreError(manifest_result.status());
            return milvus::FailureCStatus(&error);
        }
        auto manifest = manifest_result.ValueOrDie();

        // append column groups
        transaction->AppendFiles(*output.column_groups);

        // add LOB files
        for (const auto& lob_file : output.lob_files) {
            transaction->AddLobFile(lob_file);
        }

        // add primary-key bloom filter stats generated by Go, using the same
        // manifest transaction as the flushed data files.
        if (config->pk_stats_blob_size > 0) {
            auto field_id = config->pk_stats_field_id;
            auto stat_key = fmt::format("bloom_filter.{}", field_id);
            milvus_storage::api::Statistics stat_entry;
            auto existing_it = manifest->stats().find(stat_key);
            if (existing_it != manifest->stats().end()) {
                stat_entry = existing_it->second;
            }

            auto rel_path = fmt::format(
                "_stats/bloom_filter.{}/{}", field_id, config->pk_stats_log_id);
            auto full_path =
                fmt::format("{}/{}", writer_config.segment_path, rel_path);
            auto write_status = WriteRawFile(fs,
                                             full_path,
                                             config->pk_stats_blob,
                                             config->pk_stats_blob_size);
            if (!write_status.ok()) {
                return milvus::FailureCStatus(milvus::UnexpectedError,
                                              write_status.ToString());
            }
            stat_entry.paths.push_back(full_path);

            int64_t memory_size = config->pk_stats_blob_size;
            bool wrote_compound_stats = false;
            if (config->merged_pk_stats_blob_size > 0) {
                auto merged_rel_path = fmt::format(
                    "_stats/bloom_filter.{}/{}", field_id, int64_t(1));
                auto merged_full_path = fmt::format(
                    "{}/{}", writer_config.segment_path, merged_rel_path);
                write_status = WriteRawFile(fs,
                                            merged_full_path,
                                            config->merged_pk_stats_blob,
                                            config->merged_pk_stats_blob_size);
                if (!write_status.ok()) {
                    return milvus::FailureCStatus(milvus::UnexpectedError,
                                                  write_status.ToString());
                }
                stat_entry.paths.push_back(merged_full_path);
                memory_size = config->merged_pk_stats_blob_size;
                wrote_compound_stats = true;
            }
            // The resolver loads only the compound bloom-filter file when it is
            // present, so memory_size must describe the selected files rather
            // than every historical path kept in the manifest.
            if (!wrote_compound_stats) {
                auto mem_it = stat_entry.metadata.find("memory_size");
                if (mem_it != stat_entry.metadata.end()) {
                    memory_size += std::stoll(mem_it->second);
                }
            }
            stat_entry.metadata["memory_size"] = std::to_string(memory_size);
            transaction->UpdateStat(stat_key, stat_entry);
        }

        // add BM25 stats files and register their manifest entries in the same
        // transaction as the flushed data files.
        for (const auto& [field_id, stats] : bm25_stats) {
            auto stat_key = fmt::format("bm25.{}", field_id);
            milvus_storage::api::Statistics stat_entry;
            auto existing_it = manifest->stats().find(stat_key);
            if (existing_it != manifest->stats().end()) {
                stat_entry = existing_it->second;
            }

            auto serialized = SerializeBM25Stats(stats);
            auto stats_log_id = bm25_stats_log_ids[field_id];
            auto rel_path =
                fmt::format("_stats/bm25.{}/{}", field_id, stats_log_id);
            auto full_path =
                fmt::format("{}/{}", writer_config.segment_path, rel_path);
            auto write_status = WriteRawFile(fs, full_path, serialized);
            if (!write_status.ok()) {
                auto error = milvus_storage::ToSegcoreError(write_status);
                return milvus::FailureCStatus(&error);
            }
            stat_entry.paths.push_back(full_path);

            int64_t memory_size = serialized.size();
            auto mem_it = stat_entry.metadata.find("memory_size");
            if (mem_it != stat_entry.metadata.end()) {
                try {
                    memory_size += std::stoll(mem_it->second);
                } catch (...) {
                    // Ignore malformed historical metadata and rewrite it below.
                }
            }

            if (config->write_merged_bm25_stats) {
                BM25StatsAccumulator merged_stats;
                std::vector<std::string> paths_to_merge;
                for (const auto& existing_path : stat_entry.paths) {
                    if (IsCompoundStatsPath(existing_path)) {
                        paths_to_merge = {existing_path};
                        break;
                    }
                    if (existing_path != full_path) {
                        paths_to_merge.push_back(existing_path);
                    }
                }
                for (const auto& existing_path : paths_to_merge) {
                    auto existing_result = ReadBM25StatsFile(fs, existing_path);
                    if (!existing_result.ok()) {
                        auto error = milvus_storage::ToSegcoreError(
                            existing_result.status());
                        return milvus::FailureCStatus(&error);
                    }
                    merged_stats.Merge(existing_result.ValueOrDie());
                }
                merged_stats.Merge(stats);

                auto merged_serialized = SerializeBM25Stats(merged_stats);
                auto merged_rel_path =
                    fmt::format("_stats/bm25.{}/{}", field_id, int64_t(1));
                auto merged_full_path = fmt::format(
                    "{}/{}", writer_config.segment_path, merged_rel_path);
                write_status =
                    WriteRawFile(fs, merged_full_path, merged_serialized);
                if (!write_status.ok()) {
                    auto error = milvus_storage::ToSegcoreError(write_status);
                    return milvus::FailureCStatus(&error);
                }
                stat_entry.paths.push_back(merged_full_path);
                memory_size += merged_serialized.size();
            }

            stat_entry.metadata["memory_size"] = std::to_string(memory_size);
            transaction->UpdateStat(stat_key, stat_entry);
        }

        // commit
        auto commit_result = transaction->Commit(&result->manifest_size);
        if (!commit_result.ok()) {
            auto error = milvus_storage::ToSegcoreError(commit_result.status());
            return milvus::FailureCStatus(&error);
        }
        auto committed_version = commit_result.ValueOrDie();

        // fill output
        auto manifest_path = milvus_storage::get_manifest_filepath(
            writer_config.segment_path, committed_version);
        result->manifest_path = strdup(manifest_path.c_str());
        if (!result->manifest_path) {
            return milvus::FailureCStatus(milvus::MemAllocateFailed,
                                          "failed to allocate manifest path");
        }
        result->committed_version = committed_version;
        result->num_rows = output.rows_written;
        if (!bm25_stats.empty()) {
            const auto num_stats = bm25_stats.size();
            result->bm25_field_ids =
                static_cast<int64_t*>(malloc(sizeof(int64_t) * num_stats));
            result->bm25_stats =
                static_cast<uint8_t**>(calloc(num_stats, sizeof(uint8_t*)));
            result->bm25_stats_sizes =
                static_cast<size_t*>(malloc(sizeof(size_t) * num_stats));
            if (!result->bm25_field_ids || !result->bm25_stats ||
                !result->bm25_stats_sizes) {
                return milvus::FailureCStatus(
                    milvus::MemAllocateFailed,
                    "failed to allocate growing flush BM25 stats arrays");
            }
            for (const auto& [field_id, stats] : bm25_stats) {
                auto serialized = SerializeBM25Stats(stats);
                const auto idx = result->num_bm25_stats;
                result->bm25_field_ids[idx] = field_id;
                result->bm25_stats_sizes[idx] = serialized.size();
                result->bm25_stats[idx] =
                    static_cast<uint8_t*>(malloc(serialized.size()));
                if (!serialized.empty()) {
                    if (!result->bm25_stats[idx]) {
                        return milvus::FailureCStatus(
                            milvus::MemAllocateFailed,
                            "failed to allocate growing flush BM25 stats");
                    }
                    std::memcpy(result->bm25_stats[idx],
                                serialized.data(),
                                serialized.size());
                }
                // FreeFlushResult must only visit entries whose ownership
                // has been transferred, including on serialization failure.
                ++result->num_bm25_stats;
            }
        }
        return milvus::SuccessCStatus();
    } catch (std::exception& e) {
        return milvus::FailureCStatus(&e);
    } catch (...) {
        return milvus::FailureCStatus(milvus::UnexpectedError,
                                      "unknown exception");
    }
}

void
FreeFlushResult(CFlushResult* result) {
    if (result && result->manifest_path) {
        free(result->manifest_path);
        result->manifest_path = nullptr;
    }
    if (result && result->field_ids) {
        free(result->field_ids);
        result->field_ids = nullptr;
    }
    if (result && result->field_null_counts) {
        free(result->field_null_counts);
        result->field_null_counts = nullptr;
    }
    if (result && result->flushed_field_ids) {
        free(result->flushed_field_ids);
        result->flushed_field_ids = nullptr;
    }
    if (result && result->column_group_ids) {
        free(result->column_group_ids);
        result->column_group_ids = nullptr;
    }
    if (result && result->column_group_memory_sizes) {
        free(result->column_group_memory_sizes);
        result->column_group_memory_sizes = nullptr;
    }
    if (result && result->bm25_stats) {
        for (size_t i = 0; i < result->num_bm25_stats; i++) {
            free(result->bm25_stats[i]);
        }
        free(result->bm25_stats);
        result->bm25_stats = nullptr;
    }
    if (result && result->bm25_field_ids) {
        free(result->bm25_field_ids);
        result->bm25_field_ids = nullptr;
    }
    if (result && result->bm25_stats_sizes) {
        free(result->bm25_stats_sizes);
        result->bm25_stats_sizes = nullptr;
    }
    if (result) {
        result->num_field_stats = 0;
        result->num_column_groups = 0;
        result->num_bm25_stats = 0;
    }
}

void
FreePrimaryKeysResult(CPrimaryKeysResult* result) {
    if (result && result->int64_primary_keys) {
        free(result->int64_primary_keys);
        result->int64_primary_keys = nullptr;
    }
    if (result && result->varchar_primary_keys) {
        free(result->varchar_primary_keys);
        result->varchar_primary_keys = nullptr;
    }
    if (result && result->varchar_primary_key_offsets) {
        free(result->varchar_primary_key_offsets);
        result->varchar_primary_key_offsets = nullptr;
    }
    if (result) {
        result->num_primary_keys = 0;
        result->varchar_primary_keys_size = 0;
    }
}

CStatus
SegmentSetCommitTimestamp(CSegmentInterface c_segment, uint64_t commit_ts) {
    SCOPE_CGO_CALL_METRIC();

    auto segment = static_cast<milvus::segcore::SegmentInterface*>(c_segment);
    segment->SetCommitTimestamp(commit_ts);
    return milvus::SuccessCStatus();
}
