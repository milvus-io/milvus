// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License
// at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <folly/futures/Future.h>
#include "indexbuilder/BuildSession.h"

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <limits>
#include <optional>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "common/Common.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/FieldMeta.h"
#include "common/Schema.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/ParamUtils.h"
#include "index/Utils.h"
#include "indexbuilder/BuildInputMaterializer.h"
#include "indexbuilder/VectorBuildMaterializer.h"
#include "indexbuilder/VectorDiskBuildMaterializer.h"
#include "milvus-storage/common/extend_status.h"
#include "storage/DataCodec.h"
#include "storage/MemFileManagerImpl.h"
#include "storage/Util.h"

namespace milvus::indexbuilder {
namespace {

constexpr int64_t kMissingBatchMaxRows = 64 * 1024;
constexpr size_t kMissingBatchTargetBytes = 4U << 20;

void
ValidateStructScalarRows(FieldId field_id,
                         bool field_missing,
                         int64_t decoded_rows,
                         int64_t expected_rows) {
    if (field_missing && decoded_rows == 0 && expected_rows > 0) {
        ThrowInfo(DataIsEmpty,
                  "struct sub-field {} is absent from the segment",
                  field_id.get());
    }
    if (decoded_rows != expected_rows) {
        ThrowInfo(DataFormatBroken,
                  "struct sub-field {} decoded {} of {} segment rows",
                  field_id.get(),
                  decoded_rows,
                  expected_rows);
    }
}

BuildFieldSpec
AdaptBuildField(const storage::FileManagerContext& context) {
    const auto& schema = context.fieldDataMeta.field_schema;
    BuildFieldSpec result;
    result.field_type = static_cast<DataType>(schema.data_type());
    result.element_type = static_cast<DataType>(schema.element_type());
    result.nullable = schema.nullable();
    result.element_nullable = schema.element_nullable();
    if (schema.has_default_value()) {
        result.estimated_missing_row_bytes =
            std::max<size_t>(1, schema.default_value().ByteSizeLong());
    }
    return result;
}

storage::FieldDataMeta
AdaptOptionalBuildFieldMeta(const storage::FileManagerContext& context,
                            FieldId field_id,
                            DataType field_type,
                            DataType element_type) {
    proto::schema::FieldSchema schema;
    schema.set_fieldid(field_id.get());
    schema.set_data_type(static_cast<proto::schema::DataType>(field_type));
    schema.set_element_type(static_cast<proto::schema::DataType>(element_type));
    schema.set_nullable(true);
    return {context.fieldDataMeta.collection_id,
            context.fieldDataMeta.partition_id,
            context.fieldDataMeta.segment_id,
            field_id.get(),
            std::move(schema)};
}

FieldDataPtr
CreateMissingFieldData(const storage::FileManagerContext& context,
                       int64_t rows) {
    AssertInfo(rows >= 0 && static_cast<uint64_t>(rows) <=
                                static_cast<uint64_t>(
                                    std::numeric_limits<ssize_t>::max()),
               "missing-row batch size is out of range: {}",
               rows);
    const auto& schema = context.fieldDataMeta.field_schema;
    const auto field_type = static_cast<DataType>(schema.data_type());
    const auto element_type = static_cast<DataType>(schema.element_type());
    if (IsVectorDataType(field_type)) {
        AssertInfo(schema.nullable(),
                   "missing vector rows require a nullable field");
        AssertInfo(!schema.has_default_value(),
                   "vector fields cannot synthesize a default value");
        const auto dim = context.indexMeta.dim;
        AssertInfo(dim > 0 || (dim == 0 &&
                               field_type == DataType::VECTOR_SPARSE_U32_F32),
                   "missing vector rows have invalid dimension {}",
                   dim);
        auto batch = storage::CreateFieldData(field_type,
                                              element_type,
                                              /*nullable=*/true,
                                              dim,
                                              /*total_num_rows=*/0);
        AssertInfo(batch != nullptr,
                   "failed to allocate missing-vector field-data batch");
        if (rows != 0) {
            std::vector<uint8_t> validity((static_cast<size_t>(rows) + 7) / 8,
                                          0);
            batch->FillFieldData(
                nullptr, validity.data(), static_cast<ssize_t>(rows), 0);
        }
        return batch;
    }

    if (field_type == DataType::TEXT) {
        AssertInfo(schema.nullable(),
                   "missing TEXT rows require a nullable field");
        AssertInfo(!schema.has_default_value(),
                   "missing TEXT rows cannot synthesize a default value");
        auto batch = storage::CreateFieldData(field_type,
                                              element_type,
                                              /*nullable=*/true,
                                              /*dim=*/1,
                                              rows);
        AssertInfo(batch != nullptr,
                   "failed to allocate missing-TEXT field-data batch");
        auto nulls = arrow::MakeArrayOfNull(arrow::utf8(), rows);
        if (!nulls.ok()) {
            auto error = milvus_storage::ToSegcoreError(nulls.status());
            ThrowInfo(error.get_error_code(),
                      "failed to allocate missing TEXT rows: {}",
                      error.what());
        }
        batch->FillFieldData(std::move(nulls).ValueUnsafe());
        return batch;
    }

    std::optional<DefaultValueType> default_value;
    if (schema.has_default_value()) {
        default_value = schema.default_value();
    }

    // Build the batch directly from the default value.
    // A nested ARRAY needs its TypeSchema, or the batch comes back as the flat
    // FieldData<Array> shape while the rest of the build feeds
    // FieldData<ArrayValue>. Mirrors FieldMeta::is_nested_array().
    std::optional<proto::schema::TypeSchema> array_type;
    if (field_type == DataType::ARRAY && schema.has_type_schema() &&
        schema.type_schema().has_array_element() &&
        schema.type_schema().array_element().has_array_element()) {
        array_type = schema.type_schema();
    }
    auto batch =
        storage::CreateFieldDataFromDefaultValue(field_type,
                                                 /*nullable=*/true,
                                                 static_cast<int64_t>(rows),
                                                 default_value,
                                                 std::move(array_type));
    AssertInfo(batch != nullptr,
               "failed to allocate missing-row field-data batch");
    return batch;
}

bool
CompatibleType(DataType left, DataType right) {
    return left == right ||
           (IsStringDataType(left) && IsStringDataType(right)) ||
           ((left == DataType::INT64 || left == DataType::TIMESTAMPTZ) &&
            (right == DataType::INT64 || right == DataType::TIMESTAMPTZ));
}

struct JsonProjectionShape {
    DataType value_type{DataType::NONE};
    bool is_array{false};
};

JsonProjectionShape
ParseJsonProjectionShape(const index::BuildParams& params) {
    if (!params.contains(JSON_CAST_TYPE) ||
        !params.at(JSON_CAST_TYPE).is_string()) {
        ThrowInfo(DataTypeInvalid,
                  "JSON index build requires string parameter {}",
                  JSON_CAST_TYPE);
    }
    const auto cast = params.at(JSON_CAST_TYPE).get<std::string>();
    if (cast == "JSON") {
        ThrowInfo(Unsupported, "JSON cast JSON has no physical index");
    }
    if (cast == "BOOL") {
        return {.value_type = DataType::BOOL};
    }
    if (cast == "DOUBLE") {
        return {.value_type = DataType::DOUBLE};
    }
    if (cast == "VARCHAR") {
        return {.value_type = DataType::VARCHAR};
    }
    if (cast == "ARRAY_BOOL") {
        return {.value_type = DataType::BOOL, .is_array = true};
    }
    if (cast == "ARRAY_DOUBLE") {
        return {.value_type = DataType::DOUBLE, .is_array = true};
    }
    if (cast == "ARRAY_VARCHAR") {
        return {.value_type = DataType::VARCHAR, .is_array = true};
    }
    ThrowInfo(DataTypeInvalid, "unsupported JSON cast type {}", cast);
}

void
ValidateOrSetInt64(index::BuildParams& params,
                   std::string_view key,
                   int64_t expected) {
    if (params.contains(key) && !params.at(key).is_null()) {
        const auto actual = index::ParseInt64Param(
            params.at(key), key, "normalized build parameter");
        if (actual != expected) {
            ThrowInfo(UnexpectedError,
                      "normalized build parameter {}={} conflicts with {}",
                      key,
                      actual,
                      expected);
        }
    }
    params[std::string(key)] = expected;
}

void
ValidateOrSetBool(index::BuildParams& params,
                  std::string_view key,
                  bool expected) {
    if (params.contains(key) && !params.at(key).is_null()) {
        const auto actual = index::GetValueFromConfigOrFallback<bool>(
            params, std::string(key), false);
        if (actual != expected) {
            ThrowInfo(UnexpectedError,
                      "normalized build parameter {} conflicts with field "
                      "schema",
                      key);
        }
    }
    params[std::string(key)] = expected;
}

void
ValidateOrSetString(index::BuildParams& params,
                    std::string_view key,
                    const std::string& expected) {
    if (params.contains(key) && !params.at(key).is_null()) {
        if (!params.at(key).is_string() ||
            params.at(key).get<std::string>() != expected) {
            ThrowInfo(UnexpectedError,
                      "normalized build parameter {} conflicts with request",
                      key);
        }
    }
    params[std::string(key)] = expected;
}

void
ValidateExistingString(const index::BuildParams& params,
                       std::string_view key,
                       const std::string& expected) {
    if (!params.contains(key)) {
        return;
    }
    if (!params.at(key).is_string() ||
        params.at(key).get<std::string>() != expected) {
        ThrowInfo(UnexpectedError,
                  "normalized build parameter {} conflicts with request",
                  key);
    }
}

void
NormalizeJsonPath(index::BuildParams& params, const std::string& canonical) {
    ValidateExistingString(params, JSON_PATH, canonical);
    ValidateExistingString(params, "nested_path", canonical);
    params.erase("nested_path");
    params[JSON_PATH] = canonical;
}

int64_t
MissingBatchRows(size_t estimated_row_bytes, int64_t remaining) {
    estimated_row_bytes = std::max<size_t>(1, estimated_row_bytes);
    const auto bytes_limited =
        std::max<size_t>(1, kMissingBatchTargetBytes / estimated_row_bytes);
    const auto bounded = std::min<size_t>(
        static_cast<size_t>(kMissingBatchMaxRows), bytes_limited);
    return std::min<int64_t>(remaining, static_cast<int64_t>(bounded));
}

struct VectorSideInputPlan {
    FieldId field_id;
    DataType field_type{DataType::NONE};
    DataType element_type{DataType::NONE};
    std::vector<std::string> v1_files;
    storage::FieldDataMeta field_meta;
};

storage::VisitOutcome
VisitBuildField(
    const BuildSource& build_source,
    const std::vector<std::string>* v1_files_override,
    bool empty_v1_is_missing,
    FieldId field_id,
    DataType field_type,
    DataType element_type,
    int64_t dim,
    const storage::FieldDataMeta& field_meta,
    const storage::FileManagerContext& context,
    const storage::FieldDataVisitor& visitor,
    int64_t read_batch_bytes,
    const std::optional<proto::schema::TypeSchema>& array_type = std::nullopt) {
    if (read_batch_bytes <= 0) {
        read_batch_bytes = DEFAULT_FIELD_MAX_MEMORY_LIMIT;
    }
    return std::visit(
        [&](const auto& source) -> storage::VisitOutcome {
            using Source = std::decay_t<decltype(source)>;
            if constexpr (std::is_same_v<Source, V1BinlogBuildSource>) {
                auto files = v1_files_override == nullptr ? source.files
                                                          : *v1_files_override;
                if (files.empty()) {
                    return empty_v1_is_missing
                               ? storage::VisitOutcome::FieldMissing
                               : storage::VisitOutcome::Exhausted;
                }
                storage::SortBinlogPaths(files);

                const auto slice_size = FILE_SLICE_SIZE.load();
                AssertInfo(slice_size > 0,
                           "index-build file slice size must be positive");
                const auto parallel_degree =
                    std::max<int64_t>(1, read_batch_bytes / slice_size);
                for (size_t begin = 0; begin < files.size();) {
                    const auto remaining = files.size() - begin;
                    const auto count = std::min<size_t>(
                        remaining, static_cast<size_t>(parallel_degree));
                    std::vector<std::string> batch_files(
                        files.begin() + static_cast<ptrdiff_t>(begin),
                        files.begin() + static_cast<ptrdiff_t>(begin + count));
                    auto futures =
                        storage::GetObjectData(context.chunkManagerPtr.get(),
                                               batch_files,
                                               ThreadPoolPriority::HIGH,
                                               true,
                                               array_type);
                    std::exception_ptr first_failure;
                    bool stopped = false;
                    for (auto& future : futures) {
                        try {
                            auto codec = std::move(future).get();
                            AssertInfo(codec != nullptr,
                                       "binlog decoder returned null codec");
                            if (!first_failure && !stopped) {
                                stopped = visitor(codec->GetFieldData()) ==
                                          storage::VisitControl::Stop;
                            }
                        } catch (...) {
                            if (!first_failure) {
                                first_failure = std::current_exception();
                            }
                        }
                    }
                    if (first_failure) {
                        std::rethrow_exception(first_failure);
                    }
                    if (stopped) {
                        return storage::VisitOutcome::Stopped;
                    }
                    begin += count;
                }
                return storage::VisitOutcome::Exhausted;
            } else if constexpr (std::is_same_v<Source, StorageV2BuildSource>) {
                if (source.files.empty()) {
                    return storage::VisitOutcome::FieldMissing;
                }
                return storage::detail::VisitFieldDataFromStorageV2Paged(
                    source.files,
                    field_id.get(),
                    field_type,
                    element_type,
                    dim,
                    context.fs,
                    visitor,
                    /*max_rows=*/0,
                    /*offset=*/0,
                    read_batch_bytes,
                    array_type);
            } else if constexpr (std::is_same_v<Source, ManifestBuildSource>) {
                std::optional<storage::StorageColumnMapping> mapping;
                const auto mapping_it =
                    context.storage_column_mappings.find(field_id.get());
                if (mapping_it != context.storage_column_mappings.end()) {
                    mapping = mapping_it->second;
                }
                const bool external_column =
                    mapping.has_value()
                        ? mapping->is_external_column
                        : !field_meta.field_schema.external_field().empty();
                if (field_type == DataType::TEXT && !external_column) {
                    // A Milvus-written TEXT column stores LOB-encoded cells
                    // that only the LOB-aware reader turns back into text.
                    return storage::VisitTextFieldDataFromManifest(
                        source.manifest_path,
                        context.loon_ffi_properties,
                        field_meta,
                        visitor);
                }
                return storage::VisitFieldDataFromManifest(
                    source.manifest_path,
                    context.loon_ffi_properties,
                    field_meta,
                    field_type,
                    dim,
                    element_type,
                    std::move(mapping),
                    visitor,
                    read_batch_bytes,
                    array_type);
            }
        },
        build_source);
}

std::optional<VectorSideInputPlan>
PrepareVectorSideInputPlan(const BuildRequest& request,
                           const BuildFieldSpec& field_spec,
                           const storage::FileManagerContext& context,
                           const index::BuilderInputSpec& input_spec) {
    if (input_spec.side_inputs.empty()) {
        return std::nullopt;
    }
    if (field_spec.field_type == DataType::VECTOR_ARRAY) {
        ThrowInfo(Unsupported,
                  "VECTOR_ARRAY optional scalar input is unsupported");
    }
    AssertInfo(IsVectorDataType(field_spec.field_type),
               "non-vector builder declared vector optional scalar input");
    if (input_spec.side_inputs.size() != 1) {
        ThrowInfo(Unsupported,
                  "vector index build supports exactly one optional scalar "
                  "field");
    }

    const auto configured =
        index::GetValueFromConfig<OptFieldT>(request.params, VEC_OPT_FIELDS);
    AssertInfo(configured.has_value(),
               "vector builder declared side input without optional field "
               "metadata");
    if (configured->size() != 1) {
        ThrowInfo(Unsupported,
                  "vector index build supports exactly one optional scalar "
                  "field");
    }

    const auto field_id = input_spec.side_inputs.front();
    const auto it = configured->find(field_id.get());
    AssertInfo(it != configured->end(),
               "vector builder side-input field {} is absent from metadata",
               field_id.get());
    const auto& [field_name, field_type, element_type, files] = it->second;
    static_cast<void>(field_name);
    if (!IsSupportedVectorScalarInfoType(field_type) ||
        element_type != DataType::NONE) {
        ThrowInfo(Unsupported,
                  "optional scalar field {} has unsupported type {} and "
                  "element type {}",
                  field_id.get(),
                  field_type,
                  element_type);
    }

    return VectorSideInputPlan{
        .field_id = field_id,
        .field_type = field_type,
        .element_type = element_type,
        .v1_files = files,
        .field_meta = AdaptOptionalBuildFieldMeta(
            context, field_id, field_type, element_type)};
}

VectorScalarInfo
MaterializeVectorScalarInfo(const VectorSideInputPlan& plan,
                            const BuildRequest& request,
                            const storage::FileManagerContext& context,
                            const VectorPrimaryLayout& layout,
                            const milvus::OpContext& op_context) {
    constexpr auto kMaxPhysicalRows =
        static_cast<uint64_t>(std::numeric_limits<uint32_t>::max()) + 1;
    if (static_cast<uint64_t>(layout.PhysicalRows()) > kMaxPhysicalRows) {
        ThrowInfo(Unsupported,
                  "vector scalar-info physical row count {} exceeds uint32 "
                  "coordinate capacity",
                  layout.PhysicalRows());
    }

    VectorScalarInfoAccumulator accumulator(
        plan.field_id, plan.field_type, layout);
    const auto outcome = VisitBuildField(
        request.source,
        &plan.v1_files,
        /*empty_v1_is_missing=*/true,
        plan.field_id,
        plan.field_type,
        plan.element_type,
        /*dim=*/1,
        plan.field_meta,
        context,
        [&](FieldDataPtr batch) {
            if (op_context.cancellation_token.isCancellationRequested()) {
                ThrowInfo(FollyCancel,
                          "index build cancelled, build_id={}",
                          op_context.build_id);
            }
            accumulator.Add(batch);
            return storage::VisitControl::Continue;
        },
        request.read_batch_bytes);
    switch (outcome) {
        case storage::VisitOutcome::FieldMissing: {
            // Legacy V1 returned before inserting the field key when no paths
            // existed. V2/V3 inserted the requested key with no categories
            // after their field lookup returned no batches.
            if (std::holds_alternative<V1BinlogBuildSource>(request.source)) {
                return {};
            }
            VectorScalarInfo result;
            result.emplace(plan.field_id.get(),
                           std::vector<std::vector<uint32_t>>{});
            return result;
        }
        case storage::VisitOutcome::Exhausted:
            return std::move(accumulator).Finish();
        case storage::VisitOutcome::Stopped:
            ThrowInfo(UnexpectedError,
                      "always-continue optional scalar visitor stopped early");
    }
    ThrowInfo(UnexpectedError,
              "unexpected visit outcome: {}",
              static_cast<int>(outcome));
}

}  // namespace

BuildProduct
BuildProduct::FromArtifact(storage::ArtifactPtr artifact) {
    AssertInfo(artifact != nullptr, "index build produced a null artifact");
    return BuildProduct(Kind::Artifact, std::move(artifact));
}

BuildProduct
BuildProduct::SkippedEmpty() {
    return BuildProduct(Kind::SkippedEmpty, nullptr);
}

const storage::Artifact&
BuildProduct::GetArtifact() const {
    AssertInfo(kind_ == Kind::Artifact && artifact_ != nullptr,
               "skipped-empty build product has no artifact");
    return *artifact_;
}

BuildSession::BuildSession(BuildRequest request,
                           storage::FileManagerContext file_manager_context)
    : req_(std::move(request)),
      file_manager_context_(std::move(file_manager_context)),
      field_spec_(AdaptBuildField(file_manager_context_)) {
    build_context_.build_id = file_manager_context_.indexMeta.build_id;
    build_context_.cancellation_token = cancel_source_.getToken();
    NormalizeAndValidateRequest();
}

BuildSession::~BuildSession() = default;

void
BuildSession::Cancel() noexcept {
    cancel_source_.requestCancellation();
}

void
BuildSession::CheckCancellation() const {
    if (build_context_.cancellation_token.isCancellationRequested()) {
        ThrowInfo(FollyCancel,
                  "index build cancelled, build_id={}",
                  build_context_.build_id);
    }
}

void
BuildSession::BuildFromSource() {
    LoadData();
    Build();
}

void
BuildSession::LoadData() {
    AssertInfo(state_ == State::Ready,
               "index-build session cannot load input more than once");
    state_ = State::Failed;
    CheckCancellation();
    materializer_ = Materialize();
    CheckCancellation();
    state_ = State::Loaded;
}

void
BuildSession::LoadTextData(arrow::RecordBatchReader& reader) {
    AssertInfo(state_ == State::Ready && req_.family == index::families::kText,
               "Arrow input requires a new text index build session");
    AssertInfo(field_spec_.field_type == DataType::VARCHAR ||
                   field_spec_.field_type == DataType::STRING,
               "sorted input requires a scalar string field");
    state_ = State::Failed;
    materializer_ = MaterializeSortedText(reader,
                                          field_spec_.field_type,
                                          field_spec_.nullable,
                                          req_.expected_rows,
                                          req_.params);
    ValidateInputSpec(materializer_->InputSpec());
    state_ = State::Loaded;
}

void
BuildSession::Build() {
    AssertInfo(state_ == State::Loaded,
               "index-build session requires prepared input");
    try {
        CheckCancellation();
        if (materializer_) {
            product_.emplace(
                BuildProduct::FromArtifact(std::move(*materializer_).Build()));
        } else {
            product_.emplace(BuildProduct::SkippedEmpty());
        }
        CheckCancellation();
        materializer_.reset();
        state_ =
            product_->IsSkippedEmpty() ? State::SkippedEmpty : State::Artifact;
    } catch (const folly::FutureCancellation&) {
        materializer_.reset();
        product_.reset();
        state_ = State::Failed;
        ThrowInfo(FollyCancel,
                  "index build cancelled, build_id={}",
                  build_context_.build_id);
    } catch (const SegcoreError& error) {
        materializer_.reset();
        state_ = State::Failed;
        if (error.get_error_code() != DataIsEmpty) {
            product_.reset();
            throw;
        }
        product_.emplace(BuildProduct::SkippedEmpty());
        state_ = State::SkippedEmpty;
    } catch (...) {
        materializer_.reset();
        product_.reset();
        state_ = State::Failed;
        throw;
    }
}

bool
BuildSession::TryReserveBuild() {
    AssertInfo(state_ == State::Loaded, "index input is not prepared");
    CheckCancellation();
    return !materializer_ || materializer_->TryReserveBuild();
}

void
BuildSession::NormalizeAndValidateRequest() {
    AssertInfo(file_manager_context_.Valid(),
               "index-build session requires a valid FileManagerContext");
    AssertInfo(req_.params.is_object(),
               "normalized index-build parameters must be an object");
    AssertInfo(req_.expected_rows >= 0,
               "index-build expected row count must be non-negative");
    AssertInfo(
        req_.field_id.get() == file_manager_context_.fieldDataMeta.field_id,
        "index-build field {} conflicts with FileManagerContext field "
        "{}",
        req_.field_id.get(),
        file_manager_context_.fieldDataMeta.field_id);
    AssertInfo(!req_.staging_parent.empty(),
               "index-build staging parent is not configured");

    if (req_.output.generation == storage::Generation::V3) {
        AssertInfo(!req_.output.packed_file_name.empty(),
                   "V3 index-build output requires a packed file name");
    } else {
        AssertInfo(req_.output.generation == storage::Generation::V1V2,
                   "unknown index-build output generation");
        AssertInfo(req_.output.packed_file_name.empty(),
                   "V1/V2 index-build output cannot use a packed file name");
    }

    const auto field_type = field_spec_.field_type;
    const auto element_type = field_spec_.element_type;
    AssertInfo(field_type != DataType::NONE,
               "index-build field schema has no data type");

    std::optional<JsonProjectionShape> json_projection;
    if (field_type == DataType::JSON) {
        NormalizeJsonPath(req_.params, req_.json_path);
        json_projection = ParseJsonProjectionShape(req_.params);
        if (req_.value_type != json_projection->value_type) {
            ThrowInfo(DataTypeInvalid,
                      "JSON build value type {} conflicts with its cast",
                      static_cast<int>(req_.value_type));
        }
    } else {
        AssertInfo(req_.json_path.empty(),
                   "non-JSON index build has an unexpected JSON path");
    }

    if (IsVectorDataType(field_type)) {
        AssertInfo(req_.output.generation == storage::Generation::V1V2,
                   "vector indexes have no V3 persisted format");
        AssertInfo(req_.family == index::families::kVectorMem ||
                       req_.family == index::families::kVectorDisk,
                   "vector build resolved to non-vector family {}",
                   req_.family);
        if (field_type == DataType::VECTOR_ARRAY) {
            AssertInfo(element_type != DataType::NONE &&
                           IsVectorDataType(element_type) &&
                           element_type != DataType::VECTOR_SPARSE_U32_F32 &&
                           element_type != DataType::VECTOR_ARRAY,
                       "VECTOR_ARRAY has invalid element type {}",
                       element_type);
            AssertInfo(req_.value_type == element_type,
                       "VECTOR_ARRAY build value type {} conflicts with "
                       "element type {}",
                       req_.value_type,
                       element_type);
        } else {
            AssertInfo(element_type == DataType::NONE,
                       "ordinary vector field has unexpected element type {}",
                       element_type);
            AssertInfo(req_.value_type == field_type,
                       "vector build value type {} conflicts with field type "
                       "{}",
                       req_.value_type,
                       field_type);
        }
    } else if (field_type == DataType::ARRAY) {
        AssertInfo(element_type != DataType::NONE,
                   "ARRAY index-build field schema has no element type");
        AssertInfo(CompatibleType(req_.value_type, element_type),
                   "ARRAY index-build value type {} conflicts with schema "
                   "element type {}",
                   static_cast<int>(req_.value_type),
                   static_cast<int>(element_type));
    } else if (field_type != DataType::JSON) {
        AssertInfo(CompatibleType(req_.value_type, field_type),
                   "index-build value type {} conflicts with schema field "
                   "type {}",
                   static_cast<int>(req_.value_type),
                   static_cast<int>(field_type));
    }

    ValidateOrSetInt64(req_.params, index::FIELD_ID, req_.field_id.get());
    ValidateOrSetString(req_.params, "local_dir", req_.staging_parent);
    ValidateOrSetInt64(
        req_.params, "field_type", static_cast<int64_t>(field_type));
    ValidateOrSetInt64(
        req_.params, "value_type", static_cast<int64_t>(req_.value_type));
    if (json_projection.has_value()) {
        const bool inner_nullable =
            json_projection->is_array ? field_spec_.nullable : true;
        req_.params["nullable"] = inner_nullable;
        ValidateOrSetInt64(
            req_.params, "element_type", static_cast<int64_t>(DataType::NONE));
        ValidateOrSetInt64(req_.params,
                           "array_element_type",
                           static_cast<int64_t>(DataType::NONE));
    } else {
        ValidateOrSetBool(req_.params, "nullable", field_spec_.nullable);
    }
    if (field_type == DataType::ARRAY) {
        ValidateOrSetInt64(req_.params,
                           "array_element_type",
                           static_cast<int64_t>(element_type));
        if (req_.params.contains("element_type") &&
            !req_.params.at("element_type").is_null()) {
            ValidateOrSetInt64(req_.params,
                               "element_type",
                               static_cast<int64_t>(element_type));
        }
        if (field_spec_.element_nullable &&
            !IsStructSubField(
                file_manager_context_.fieldDataMeta.field_schema.name())) {
            ThrowInfo(Unsupported,
                      "cannot index top-level element-nullable ARRAY field {}",
                      req_.field_id.get());
        }
        // Match the sealed loader: element nullability is owned by the field
        // schema and must not be overridden by user index_params.
        req_.params[index::ELEMENT_NULLABLE] = field_spec_.element_nullable;
    } else if (field_type == DataType::VECTOR_ARRAY) {
        ValidateOrSetInt64(
            req_.params, "element_type", static_cast<int64_t>(element_type));
        ValidateOrSetInt64(req_.params,
                           "array_element_type",
                           static_cast<int64_t>(element_type));
    }

    std::visit(
        [&](const auto& source) {
            using Source = std::decay_t<decltype(source)>;
            if constexpr (std::is_same_v<Source, StorageV2BuildSource>) {
                if (!source.files.empty()) {
                    AssertInfo(file_manager_context_.fs != nullptr,
                               "storage-v2 index build has no Arrow file "
                               "system");
                    for (const auto& group : source.files) {
                        AssertInfo(!group.empty(),
                                   "storage-v2 index build contains an empty "
                                   "column group");
                    }
                }
            } else if constexpr (std::is_same_v<Source, ManifestBuildSource>) {
                AssertInfo(!source.manifest_path.empty(),
                           "manifest index build has an empty manifest path");
                AssertInfo(file_manager_context_.loon_ffi_properties != nullptr,
                           "manifest index build has no storage properties");
            }
        },
        req_.source);
}

void
BuildSession::ValidateInputSpec(const index::BuilderInputSpec& spec) const {
    if (!spec.side_inputs.empty() &&
        !IsVectorDataType(field_spec_.field_type)) {
        ThrowInfo(UnexpectedError,
                  "non-vector builder declared unsupported side input");
    }
}

std::unique_ptr<BuildInputMaterializer>
BuildSession::Materialize() {
    try {
        const auto add_missing_rows = [&](auto& materializer,
                                          int64_t missing_rows) {
            AssertInfo(missing_rows >= 0,
                       "index-build missing row count {} is negative",
                       missing_rows);
            if (missing_rows > 0 && !field_spec_.nullable &&
                !file_manager_context_.fieldDataMeta.field_schema
                     .has_default_value()) {
                ThrowInfo(DataFormatBroken,
                          "index-build source is missing {} rows for "
                          "non-nullable field "
                          "{} without a default value",
                          missing_rows,
                          req_.field_id.get());
            }
            while (missing_rows > 0) {
                CheckCancellation();
                const auto batch_rows = MissingBatchRows(
                    field_spec_.estimated_missing_row_bytes, missing_rows);
                materializer.Add(
                    CreateMissingFieldData(file_manager_context_, batch_rows));
                missing_rows -= batch_rows;
            }
        };

        const bool is_struct_text =
            req_.family == index::families::kText &&
            field_spec_.field_type == DataType::ARRAY &&
            IsStructSubField(
                file_manager_context_.fieldDataMeta.field_schema.name());

        const bool is_element_nullable_struct_scalar =
            req_.family != index::families::kText &&
            field_spec_.field_type == DataType::ARRAY &&
            field_spec_.element_nullable &&
            IsStructSubField(
                file_manager_context_.fieldDataMeta.field_schema.name());

        // Native-list ARRAY<T> with element_nullable stores element validity in
        // Arrow's value validity bitmap. Text and scalar index builds need the
        // typed list decoder so null elements reach the materializer along
        // with their element coordinates.
        std::optional<proto::schema::TypeSchema> array_type;
        if (field_spec_.field_type == DataType::ARRAY &&
            field_spec_.element_nullable) {
            array_type = FieldMeta::ParseFrom(
                             file_manager_context_.fieldDataMeta.field_schema)
                             .get_array_type_schema();
        }

        // Visits the primary field, hands each batch to consume, and returns
        // the number of rows decoded. A batch that would take the count past
        // row_limit is rejected before consume sees it.
        const auto visit_primary = [&](const char* label,
                                       int64_t row_limit,
                                       const auto& consume,
                                       const auto& on_missing) {
            int64_t decoded_rows = 0;
            const auto consume_batch = [&](FieldDataPtr batch) {
                CheckCancellation();
                AssertInfo(batch != nullptr,
                           "{} source produced a null field-data batch",
                           label);
                const auto rows = batch->Length();
                if (rows > static_cast<size_t>(row_limit - decoded_rows)) {
                    ThrowInfo(DataFormatBroken,
                              "{} source decoded more than {} rows",
                              label,
                              row_limit);
                }
                decoded_rows += static_cast<int64_t>(rows);
                consume(std::move(batch));
                return storage::VisitControl::Continue;
            };
            const auto outcome =
                VisitBuildField(req_.source,
                                nullptr,
                                false,
                                req_.field_id,
                                field_spec_.field_type,
                                field_spec_.element_type,
                                file_manager_context_.indexMeta.dim,
                                file_manager_context_.fieldDataMeta,
                                file_manager_context_,
                                consume_batch,
                                req_.read_batch_bytes,
                                array_type);
            AssertInfo(outcome != storage::VisitOutcome::Stopped,
                       "always-continue {} visitor stopped early",
                       label);
            const auto& field =
                file_manager_context_.fieldDataMeta.field_schema;
            const auto* v1 = std::get_if<V1BinlogBuildSource>(&req_.source);
            const bool field_missing =
                outcome == storage::VisitOutcome::FieldMissing ||
                (v1 != nullptr && v1->files.empty());
            if (is_element_nullable_struct_scalar) {
                ValidateStructScalarRows(req_.field_id,
                                         field_missing,
                                         decoded_rows,
                                         req_.expected_rows);
            }
            if (is_struct_text && field_missing && decoded_rows == 0 &&
                file_manager_context_.struct_text_source.has_value()) {
                const auto& source = *file_manager_context_.struct_text_source;
                AssertInfo(!(source.sibling_field_schema.has_value() &&
                             !source.candidate_sibling_schemas.empty()),
                           "struct text source cannot set both explicit "
                           "sibling and candidate siblings");
                const auto field_meta = FieldMeta::ParseFrom(field);
                std::optional<proto::schema::FieldSchema> resolved_sibling;
                if (source.sibling_field_schema.has_value()) {
                    resolved_sibling = source.sibling_field_schema;
                } else if (const auto* manifest =
                               std::get_if<ManifestBuildSource>(&req_.source)) {
                    resolved_sibling = storage::SelectPresentManifestField(
                        manifest->manifest_path,
                        file_manager_context_.loon_ffi_properties,
                        source.candidate_sibling_schemas,
                        file_manager_context_.storage_column_mappings);
                } else {
                    AssertInfo(source.candidate_sibling_schemas.empty(),
                               "candidate struct text siblings require a "
                               "manifest source");
                }
                if (resolved_sibling.has_value()) {
                    const auto& sibling_schema = *resolved_sibling;
                    const auto sibling_meta =
                        FieldMeta::ParseFrom(sibling_schema);
                    AssertInfo(GetStructNameForArrayField(sibling_meta) ==
                                       GetStructNameForArrayField(field_meta) &&
                                   sibling_schema.fieldid() != field.fieldid(),
                               "struct text shape source is not a different "
                               "child of the same struct");
                    auto sibling_field = file_manager_context_.fieldDataMeta;
                    sibling_field.field_id = sibling_schema.fieldid();
                    sibling_field.field_schema = sibling_schema;
                    std::optional<proto::schema::TypeSchema> sibling_array_type;
                    if (sibling_meta.get_data_type() == DataType::ARRAY &&
                        sibling_meta.is_native_list_array()) {
                        sibling_array_type =
                            sibling_meta.get_array_type_schema();
                    }
                    const auto sibling_outcome = VisitBuildField(
                        req_.source,
                        &source.sibling_insert_files,
                        true,
                        sibling_meta.get_id(),
                        sibling_meta.get_data_type(),
                        sibling_meta.get_element_type(),
                        IsVectorDataType(sibling_meta.get_data_type())
                            ? sibling_meta.get_dim()
                            : 1,
                        sibling_field,
                        file_manager_context_,
                        [&](FieldDataPtr batch) {
                            CheckCancellation();
                            AssertInfo(batch != nullptr,
                                       "{} sibling source produced a null "
                                       "field-data batch",
                                       label);
                            const auto rows = batch->Length();
                            if (rows >
                                static_cast<size_t>(row_limit - decoded_rows)) {
                                ThrowInfo(DataFormatBroken,
                                          "{} source decoded more than {} rows",
                                          label,
                                          row_limit);
                            }
                            const auto elements =
                                storage::CountMissingStructTextElements(
                                    field_meta, batch);
                            decoded_rows += static_cast<int64_t>(rows);
                            on_missing(static_cast<int64_t>(rows),
                                       static_cast<size_t>(elements));
                            return storage::VisitControl::Continue;
                        },
                        req_.read_batch_bytes,
                        sibling_array_type);
                    if (sibling_outcome != storage::VisitOutcome::Exhausted) {
                        ThrowInfo(
                            DataFormatBroken,
                            "struct text shape source field {} is missing",
                            sibling_schema.fieldid());
                    }
                } else {
                    decoded_rows += row_limit;
                    on_missing(row_limit, 0);
                }
            }
            // A short struct child cannot reveal where its missing rows
            // belong or how many sibling elements those rows contain.
            // Prefix padding would silently change document coordinates.
            if (is_struct_text && decoded_rows != req_.expected_rows) {
                ThrowInfo(DataFormatBroken,
                          "struct text field {} decoded {} of {} segment "
                          "rows; missing row positions are unknown",
                          req_.field_id.get(),
                          decoded_rows,
                          req_.expected_rows);
            }
            return decoded_rows;
        };

        // Feeds the primary field into *materializer. A source holds only the
        // rows written with the field; the absent leading prefix is
        // expected_rows minus the rows actually decoded, never request
        // metadata, and must reach the materializer before any source row.
        // make_materializer returns a fresh, unfed materializer.
        const auto materialize_primary = [&](auto& materializer,
                                             const auto& make_materializer,
                                             const char* label) {
            const auto add = [&](FieldDataPtr batch) {
                materializer->Add(batch);
            };
            const auto noop_missing = [](int64_t, size_t) {};
            if (is_struct_text) {
                // Struct sub-field text builds stream directly into the text
                // builder without retaining column batches, and never
                // prefix-pad partial columns.
                visit_primary(label,
                              req_.expected_rows,
                              add,
                              [&](int64_t rows, size_t null_docs) {
                                  materializer->AddMissingStructRows(rows,
                                                                     null_docs);
                              });
                return;
            }
            if (is_element_nullable_struct_scalar) {
                // Element-nullable struct scalar sub-fields never prefix-pad
                // partial columns (ValidateStructScalarRows enforces either an
                // absent column or expected_rows), so stream batches directly
                // into the materializer.
                visit_primary(label, req_.expected_rows, add, noop_missing);
                return;
            }
            if (std::holds_alternative<V1BinlogBuildSource>(req_.source) ||
                req_.family == index::families::kVectorDisk ||
                req_.family == index::families::kText) {
                // Stream first so text and disk-vector input never retain the whole
                // decoded column in memory. Only successful exhaustion can
                // establish a missing leading prefix: read/decode failures
                // propagate and never become synthesized rows. If complete
                // source files hold fewer rows than expected, rebuild the
                // materializer with the schema prefix before replaying them.
                const auto decoded_rows =
                    visit_primary(label, req_.expected_rows, add, noop_missing);
                if (decoded_rows == req_.expected_rows) {
                    return;
                }
                // Release the first writer and its staging directory before replay.
                materializer.reset();
                materializer = make_materializer();
                add_missing_rows(*materializer,
                                 req_.expected_rows - decoded_rows);
                const auto replayed_rows =
                    visit_primary(label, decoded_rows, add, noop_missing);
                if (replayed_rows != decoded_rows) {
                    ThrowInfo(DataFormatBroken,
                              "{} source decoded {} rows on its second read "
                              "and {} on its first",
                              label,
                              replayed_rows,
                              decoded_rows);
                }
                return;
            }
            // Column-group and manifest sources: retain the decoded batches so
            // the prefix length is known before any row is fed.
            std::vector<FieldDataPtr> batches;
            const auto decoded_rows = visit_primary(
                label,
                req_.expected_rows,
                [&](FieldDataPtr batch) {
                    batches.push_back(std::move(batch));
                },
                noop_missing);
            add_missing_rows(*materializer, req_.expected_rows - decoded_rows);
            for (auto& batch : batches) {
                CheckCancellation();
                materializer->Add(batch);
                batch.reset();
            }
        };

        const auto below_min_effective_rows = [&](size_t valid_rows) {
            return req_.min_effective_rows > 0 && field_spec_.nullable &&
                   field_spec_.field_type != DataType::VECTOR_ARRAY &&
                   valid_rows < static_cast<uint64_t>(req_.min_effective_rows);
        };
        if (req_.family == index::families::kVectorDisk) {
            const auto make_materializer = [&] {
                return std::make_unique<VectorDiskBuildMaterializer>(
                    req_.staging_parent,
                    field_spec_.field_type,
                    req_.value_type,
                    file_manager_context_.indexMeta.dim,
                    field_spec_.nullable,
                    field_spec_.element_nullable,
                    req_.expected_rows,
                    req_.family,
                    req_.params,
                    &build_context_,
                    req_.field_size);
            };
            auto materializer = make_materializer();
            const auto spec = materializer->InputSpec();
            ValidateInputSpec(spec);
            const auto vector_side_input = PrepareVectorSideInputPlan(
                req_, field_spec_, file_manager_context_, spec);

            if (!spec.use_memory || !ReadDenseInput(*materializer)) {
                materialize_primary(
                    materializer, make_materializer, "disk vector");
            }
            materializer->FinishPrimary();
            if (below_min_effective_rows(materializer->ValidParentRows())) {
                return nullptr;
            }
            if (materializer->RequiresEngineBuild() &&
                vector_side_input.has_value()) {
                auto scalar_info =
                    MaterializeVectorScalarInfo(*vector_side_input,
                                                req_,
                                                file_manager_context_,
                                                materializer->PrimaryLayout(),
                                                build_context_);
                materializer->SetScalarInfo(std::move(scalar_info));
            }
            return materializer;
        }

        if (req_.family == index::families::kVectorMem) {
            const auto make_materializer = [&] {
                return std::make_unique<VectorBuildMaterializer>(
                    field_spec_.field_type,
                    req_.value_type,
                    file_manager_context_.indexMeta.dim,
                    field_spec_.element_nullable,
                    req_.expected_rows,
                    req_.family,
                    req_.params,
                    &build_context_,
                    req_.field_size);
            };
            auto materializer = make_materializer();
            const auto spec = materializer->InputSpec();
            ValidateInputSpec(spec);
            const auto vector_side_input = PrepareVectorSideInputPlan(
                req_, field_spec_, file_manager_context_, spec);
            if (!ReadDenseInput(*materializer)) {
                materialize_primary(
                    materializer, make_materializer, "resident vector");
            }
            if (below_min_effective_rows(
                    materializer->PrimaryLayout().PhysicalRows())) {
                return nullptr;
            }
            if (vector_side_input.has_value()) {
                auto scalar_info =
                    MaterializeVectorScalarInfo(*vector_side_input,
                                                req_,
                                                file_manager_context_,
                                                materializer->PrimaryLayout(),
                                                build_context_);
                materializer->SetScalarInfo(std::move(scalar_info));
            }
            return materializer;
        }

        const auto make_materializer = [&] {
            return MakeScalarBuildInputMaterializer(field_spec_.field_type,
                                                    req_.value_type,
                                                    req_.expected_rows,
                                                    req_.family,
                                                    req_.params);
        };
        auto materializer = make_materializer();
        ValidateInputSpec(materializer->InputSpec());
        materialize_primary(materializer, make_materializer, "scalar");
        return materializer;
    } catch (const folly::FutureCancellation&) {
        ThrowInfo(FollyCancel,
                  "index build cancelled, build_id={}",
                  build_context_.build_id);
    } catch (const SegcoreError& error) {
        if (error.get_error_code() == DataIsEmpty) {
            return nullptr;
        }
        throw;
    }
}

template <typename Materializer>
bool
BuildSession::ReadDenseInput(Materializer& materializer) {
    const auto* source = std::get_if<ManifestBuildSource>(&req_.source);
    if (!source) {
        return false;
    }
    CheckCancellation();
    auto rows = storage::ReadFieldDataFromManifestInto(
        source->manifest_path,
        file_manager_context_,
        req_.expected_rows,
        [&] {
            CheckCancellation();
            return materializer.MutableInput();
        },
        build_context_.cancellation_token);
    if (!rows) {
        return false;
    }
    CheckCancellation();
    materializer.FinishInput(*rows);
    return true;
}

storage::ArtifactStats
BuildSession::Publish() const {
    AssertInfo(state_ == State::Artifact || state_ == State::SkippedEmpty,
               "index-build session has no publishable result");
    AssertInfo(product_.has_value(),
               "publishable index-build session has no build product");
    const auto& product = *product_;
    if (product.IsSkippedEmpty()) {
        return {};
    }
    if (req_.output.generation == storage::Generation::V3) {
        storage::MemFileManagerImpl manager(file_manager_context_);
        const bool is_index = req_.output.storage_namespace ==
                              storage::ArtifactStorageNamespace::Index;
        auto writer = manager.CreateIndexEntryWriterUnified(
            req_.output.packed_file_name, is_index);
        if (writer == nullptr) {
            ThrowInfo(FileCreateFailed,
                      "failed to create V3 artifact writer for {}",
                      req_.output.packed_file_name);
        }
        product.GetArtifact().Serialize(*writer);
        writer->Finish();
        const auto bytes = writer->GetTotalBytesWritten();
        AssertInfo(
            bytes <= static_cast<size_t>(std::numeric_limits<int64_t>::max()),
            "V3 artifact serialized size overflow");
        const auto size = static_cast<int64_t>(bytes);
        const auto& name = req_.output.packed_file_name;
        const auto basename = std::filesystem::path(name).filename().string();
        const auto location =
            is_index ? manager.GetRemoteIndexObjectPrefix() + "/" + basename
                     : basename;
        return storage::ArtifactStats(
            size,
            {storage::SerializedFileInfo(location, size)},
            writer->IsEncrypted());
    }
    auto sink = std::make_unique<storage::V1DiskSink>(
        file_manager_context_, req_.output.storage_namespace);
    product.GetArtifact().Serialize(*sink);
    auto stats = sink->Finish();
    sink->ReleaseLocalStaging();
    return stats;
}

}  // namespace milvus::indexbuilder
