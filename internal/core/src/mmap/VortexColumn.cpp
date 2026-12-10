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

#include "mmap/VortexColumn.h"

#include <algorithm>
#include <array>
#include <cstring>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <variant>

#include <fmt/format.h>

#include "arrow/array.h"
#include "arrow/array/array_binary.h"
#include "arrow/c/bridge.h"
#include "arrow/record_batch.h"
#include "arrow/table.h"
#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/Manager.h"
#include "cachinglayer/Utils.h"
#include "common/ChunkWriter.h"
#include "common/ColumnarArrayChunk.h"
#include "common/Common.h"
#include "common/EasyAssert.h"
#include "common/Schema.h"
#include "mmap/ChunkedColumnFilter.h"
#include "milvus-storage/filesystem/fs.h"
#include "milvus-storage/format/vortex/vortex_footer_reader.h"
#include "milvus-storage/format/vortex/vortex_translater.h"
#include "storage/Util.h"

namespace milvus {

namespace {

simdjson::padded_string
MakePaddedJson(std::string_view value) {
    simdjson::padded_string padded(value.data(), value.size());
    if (padded.data() == nullptr) {
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "failed to allocate padded vortex JSON value");
    }
    return padded;
}

[[noreturn]] void
ThrowVortexStatus(const arrow::Status& status,
                  ErrorCode fallback_code,
                  std::string_view action) {
    auto code = fallback_code;
    // TODO(local-format): Preserve the structured milvus-storage error code
    // through this boundary once the storage translator stops stringifying
    // Cell-load failures. This needs the cross-repository construction-site
    // audit; changing this fallback alone can misclassify decode IOError.
    // The Vortex bridge also uses IOError for decode failures, so the caller
    // owns the fallback classification instead of mapping IOError globally.
    if (status.IsOutOfMemory()) {
        code = ErrorCode::MemAllocateFailed;
    } else if (status.IsCancelled()) {
        code = ErrorCode::FollyCancel;
    }
    ThrowInfo(code, "{}: {}", action, status.ToString());
}

struct VortexArrowTypeCompatibility {
    bool compatible = false;
    bool direct_data_scan = false;
};

bool
IsArrowStringLikeType(arrow::Type::type type) {
    return type == arrow::Type::STRING || type == arrow::Type::BINARY ||
           type == arrow::Type::LARGE_STRING ||
           type == arrow::Type::LARGE_BINARY ||
           type == arrow::Type::STRING_VIEW || type == arrow::Type::BINARY_VIEW;
}

bool
IsArrowBinaryLikeType(arrow::Type::type type) {
    return type == arrow::Type::BINARY || type == arrow::Type::LARGE_BINARY ||
           type == arrow::Type::BINARY_VIEW;
}

bool
IsArrowVariableListType(arrow::Type::type type) {
    return type == arrow::Type::LIST || type == arrow::Type::LARGE_LIST ||
           type == arrow::Type::LIST_VIEW;
}

bool
IsArrowArrayLikeType(arrow::Type::type type) {
    return IsArrowVariableListType(type) || type == arrow::Type::BINARY ||
           type == arrow::Type::LARGE_BINARY ||
           type == arrow::Type::BINARY_VIEW;
}

const arrow::StructType*
StructValuesType(const arrow::DataType& type) {
    const auto& values = IsArrowVariableListType(type.id()) ||
                                 type.id() == arrow::Type::FIXED_SIZE_LIST
                             ? *type.field(0)->type()
                             : type;
    return dynamic_cast<const arrow::StructType*>(&values);
}

TargetType
PrimitiveTargetType(DataType data_type) {
    switch (data_type) {
        case DataType::BOOL:
            return TargetType::Bool;
        case DataType::INT8:
            return TargetType::Int8;
        case DataType::INT16:
            return TargetType::Int16;
        case DataType::INT32:
            return TargetType::Int32;
        case DataType::INT64:
        case DataType::TIMESTAMPTZ:
            return TargetType::Int64;
        case DataType::FLOAT:
            return TargetType::Float;
        case DataType::DOUBLE:
            return TargetType::Double;
        default:
            ThrowInfo(ErrorCode::Unsupported,
                      "data type {} has no primitive target type",
                      data_type);
    }
}

bool
CanReadVortexAsTargetType(const FieldMeta& field_meta, TargetType target_type) {
    if (!CanReadAsTargetType(field_meta.get_data_type(), target_type)) {
        return false;
    }
    if (field_meta.get_data_type() != DataType::ARRAY) {
        return true;
    }
    // Native-list ARRAY (nested or element-nullable) is read through
    // ArrayValueView, like ChunkedArrayColumn; legacy ARRAY through ArrayView.
    return field_meta.is_native_list_array()
               ? target_type == TargetType::ArrayValueView
               : target_type == TargetType::ArrayView;
}

// Builds the ColumnarArrayChunk the raw load path builds for a native-list
// ARRAY field, from Vortex-decoded Arrow lists. The chunk carries row,
// inner-array and leaf validity, so ArrayValueViews over it see every level.
std::shared_ptr<ColumnarArrayChunk>
MakeNativeListArrayChunk(const FieldMeta& field_meta,
                         const arrow::ArrayVector& arrays,
                         int64_t expected_rows) {
    AssertInfo(field_meta.is_native_list_array() &&
                   field_meta.get_data_type() == DataType::ARRAY,
               "vortex field {} is not a native-list ARRAY",
               field_meta.get_id().get());
    for (const auto& array : arrays) {
        if (array == nullptr || array->type_id() != arrow::Type::LIST) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "vortex native-list ARRAY field {} expected Arrow "
                      "list, got {}",
                      field_meta.get_id().get(),
                      array == nullptr ? "<null>" : array->type()->ToString());
        }
    }
    std::shared_ptr<Chunk> chunk = create_chunk(field_meta, arrays);
    auto array_chunk = std::dynamic_pointer_cast<ColumnarArrayChunk>(chunk);
    AssertInfo(array_chunk != nullptr,
               "vortex native-list ARRAY field {} must build a "
               "ColumnarArrayChunk",
               field_meta.get_id().get());
    AssertInfo(static_cast<int64_t>(array_chunk->row_count()) == expected_rows,
               "vortex native-list ARRAY field {} built {} rows, expected {}",
               field_meta.get_id().get(),
               array_chunk->row_count(),
               expected_rows);
    return array_chunk;
}

ScalarFieldProto::DataCase
ArrayProtoDataCase(DataType element_type) {
    switch (element_type) {
        case DataType::BOOL:
            return ScalarFieldProto::kBoolData;
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
            return ScalarFieldProto::kIntData;
        case DataType::INT64:
            return ScalarFieldProto::kLongData;
        case DataType::FLOAT:
            return ScalarFieldProto::kFloatData;
        case DataType::DOUBLE:
            return ScalarFieldProto::kDoubleData;
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            return ScalarFieldProto::kStringData;
        default:
            ThrowInfo(ErrorCode::UnexpectedError,
                      "unsupported ARRAY element type {}",
                      element_type);
    }
}

DataType
ArrayTypeSchemaElementType(const proto::schema::TypeSchema& type) {
    AssertInfo(type.has_array_element(),
               "ARRAY type schema is missing its element");
    const auto& element = type.array_element();
    return element.has_array_element() ? DataType::ARRAY
                                       : DataType(element.leaf_type());
}

void
ValidateNestedArrayProto(const ScalarFieldProto& row,
                         const proto::schema::TypeSchema& type,
                         bool nullable,
                         FieldId field_id) {
    if (row.data_case() == ScalarFieldProto::DATA_NOT_SET) {
        if (!nullable) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "non-nullable vortex ARRAY field {} contains a null "
                      "nested row",
                      field_id.get());
        }
        return;
    }

    const auto element_type = ArrayTypeSchemaElementType(type);
    if (element_type != DataType::ARRAY) {
        const auto expected_case = ArrayProtoDataCase(element_type);
        if (row.data_case() != expected_case) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "vortex ARRAY field {} expected proto case {}, got {}",
                      field_id.get(),
                      static_cast<int>(expected_case),
                      static_cast<int>(row.data_case()));
        }
        return;
    }

    if (row.data_case() != ScalarFieldProto::kArrayData) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vortex nested ARRAY field {} expected array proto, got "
                  "case {}",
                  field_id.get(),
                  static_cast<int>(row.data_case()));
    }
    const auto& child_type = type.array_element();
    const auto expected_child_type = static_cast<proto::schema::DataType>(
        ArrayTypeSchemaElementType(child_type));
    const auto& array_data = row.array_data();
    if (array_data.element_type() != proto::schema::DataType::None &&
        array_data.element_type() != expected_child_type) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vortex nested ARRAY field {} expected child type {}, got "
                  "{}",
                  field_id.get(),
                  expected_child_type,
                  array_data.element_type());
    }
    for (const auto& child : array_data.data()) {
        ValidateNestedArrayProto(
            child, child_type, child_type.nullable(), field_id);
    }
}

void
ValidateVortexArrayProto(const ScalarFieldProto& row,
                         const FieldMeta& field_meta) {
    if (field_meta.is_nested_array()) {
        ValidateNestedArrayProto(row,
                                 field_meta.get_array_type_schema(),
                                 false,
                                 field_meta.get_id());
        return;
    }
    const auto expected_case =
        ArrayProtoDataCase(field_meta.get_element_type());
    if (row.data_case() != expected_case) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vortex ARRAY field {} expected proto case {}, got {}",
                  field_meta.get_id().get(),
                  static_cast<int>(expected_case),
                  static_cast<int>(row.data_case()));
    }
}

VortexArrowTypeCompatibility
GetVortexArrowTypeCompatibility(
    DataType data_type, const std::shared_ptr<arrow::DataType>& arrow_type) {
    if (arrow_type == nullptr) {
        return {};
    }

    switch (data_type) {
        case DataType::BOOL:
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
        case DataType::INT64:
        case DataType::FLOAT:
        case DataType::DOUBLE:
        case DataType::TIMESTAMPTZ:
            if (arrow_type->Equals(*GetArrowDataType(data_type))) {
                return {true, true};
            }
            // The existing raw materialization path normalizes Arrow
            // timestamps to Milvus TIMESTAMPTZ's int64 microsecond
            // representation. Keep that compatibility, but do not expose an
            // unnormalized timestamp buffer through the zero-copy data scan.
            if (data_type == DataType::TIMESTAMPTZ &&
                arrow_type->id() == arrow::Type::TIMESTAMP) {
                return {true, false};
            }
            return {};
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
        case DataType::JSON:
        case DataType::GEOMETRY: {
            const auto compatible = IsArrowStringLikeType(arrow_type->id());
            // Geometry string encodings are WKT. The existing materialization
            // path converts them to Milvus's WKB representation, so only
            // binary geometry can be exposed directly by Scan.
            const auto direct_data_scan =
                data_type == DataType::GEOMETRY
                    ? IsArrowBinaryLikeType(arrow_type->id())
                    : compatible;
            return {compatible, direct_data_scan};
        }
        case DataType::ARRAY:
            return {IsArrowArrayLikeType(arrow_type->id()), false};
        default:
            return {};
    }

    return {};
}

void
ValidateVortexArrowArray(FieldId field_id,
                         DataType data_type,
                         bool nullable,
                         const std::shared_ptr<arrow::Array>& array,
                         bool require_direct_data_scan) {
    if (array == nullptr) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vortex field {} returned a null Arrow array",
                  field_id.get());
    }
    const auto compatibility =
        GetVortexArrowTypeCompatibility(data_type, array->type());
    if (!compatibility.compatible ||
        (require_direct_data_scan && !compatibility.direct_data_scan)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vortex field {} type {} is incompatible with Arrow {}",
                  field_id.get(),
                  data_type,
                  array->type()->ToString());
    }
    if (!nullable && array->null_count() > 0) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "non-nullable vortex field {} returned {} null rows",
                  field_id.get(),
                  array->null_count());
    }
}

void
ResetScanBatchOutput(ColumnInterface::ScanBatch* out) {
    out->values = ColumnInterface::ValueView{};
    out->validity = {};
    out->row_ids.clear();
    out->owner.reset();
    out->row_id_start = 0;
    out->size = 0;
    out->data_skipped = false;
}

ValidityView
PackedValidityView(const TargetBitmap& bitmap) {
    return bitmap.empty()
               ? ValidityView{}
               : ValidityView::FromPacked(
                     reinterpret_cast<const uint8_t*>(bitmap.data()));
}

void
ResetRowIdPayloadOutput(ColumnInterface::ScanBatch* out) {
    ResetScanBatchOutput(out);
}

struct VortexReaderRange {
    int64_t chunk_id;
    int64_t file_row_start;
    int64_t length;
    int64_t range_start;
    int64_t range_end;
};

struct VortexRowIdScanSource {
    VortexReaderRange range;
    PinWrapper<std::shared_ptr<arrow::RecordBatchReader>> matched_reader;
    std::optional<PinWrapper<std::shared_ptr<arrow::RecordBatchReader>>>
        validity_reader;
};

using VortexCellPin = std::shared_ptr<
    cachinglayer::CellAccessor<milvus_storage::vortex::VortexCellGuard>>;

std::vector<uint64_t>
MergeCellIds(const std::vector<uint64_t>& left,
             const std::vector<uint64_t>& right) {
    std::vector<uint64_t> cell_ids;
    cell_ids.reserve(left.size() + right.size());
    cell_ids.insert(cell_ids.end(), left.begin(), left.end());
    cell_ids.insert(cell_ids.end(), right.begin(), right.end());
    std::sort(cell_ids.begin(), cell_ids.end());
    cell_ids.erase(std::unique(cell_ids.begin(), cell_ids.end()),
                   cell_ids.end());
    return cell_ids;
}

void
AppendRowIdPayloadEntry(ColumnInterface::ScanBatch* out,
                        TargetBitmap* validity,
                        bool* has_invalid,
                        int64_t row_id,
                        bool valid) {
    AssertInfo(validity != nullptr, "row id payload validity owner is null");
    AssertInfo(has_invalid != nullptr, "row id payload invalid flag is null");
    if (!out->row_ids.empty()) {
        AssertInfo(out->row_ids.back() <= row_id,
                   "row id payload is not ordered: {} before {}",
                   out->row_ids.back(),
                   row_id);
    }
    out->row_ids.emplace_back(row_id);
    validity->resize(validity->size() + 1, valid);
    *has_invalid = *has_invalid || !valid;
}

void
FinalizeRowIdPayloadOutput(ColumnInterface::ScanBatch* out,
                           std::shared_ptr<TargetBitmap> validity,
                           bool has_invalid) {
    AssertInfo(validity != nullptr, "row id payload validity owner is null");
    AssertInfo(validity->size() == out->row_ids.size(),
               "row id payload validity size {} does not match row ids size {}",
               validity->size(),
               out->row_ids.size());
    out->row_id_start = out->row_ids.empty() ? 0 : out->row_ids.front();
    out->size = static_cast<int64_t>(out->row_ids.size());
    if (out->row_ids.empty() || !has_invalid) {
        return;
    }
    out->validity = PackedValidityView(*validity);
    out->owner = std::move(validity);
}

void
FinalizeAllValidRowIdPayloadOutput(ColumnInterface::ScanBatch* out) {
    out->row_id_start = out->row_ids.empty() ? 0 : out->row_ids.front();
    out->size = static_cast<int64_t>(out->row_ids.size());
}

}  // namespace

class VortexColumn::PlannerState final {
 public:
    PlannerState(const std::shared_ptr<VortexColumnGroup>& column_group,
                 std::string_view field_name)
        : column_group_(column_group) {
        AssertInfo(column_group_ != nullptr,
                   "vortex Column planner has no ColumnGroup");
        file_boundaries_ = &column_group_->num_rows_until_chunk();
        const auto& boundaries = FileBoundaries();
        AssertInfo(boundaries.size() >= 2,
                   "vortex planner requires at least one file boundary");
        AssertInfo(boundaries.front() == 0,
                   "vortex planner first file boundary is {}, expected 0",
                   boundaries.front());
        for (size_t i = 1; i < boundaries.size(); ++i) {
            AssertInfo(
                boundaries[i] >= boundaries[i - 1],
                "vortex planner file boundaries are not monotonic at {}: "
                "{} < {}",
                i,
                boundaries[i],
                boundaries[i - 1]);
        }
        const auto& files = column_group_->files();
        file_planner_delegates_.reserve(files.size());
        for (size_t file_id = 0; file_id < files.size(); ++file_id) {
            file_planner_delegates_.emplace_back(
                column_group_->FieldPlanner(file_id, field_name));
        }
        AssertInfo(
            static_cast<int64_t>(file_planner_delegates_.size()) == NumFiles(),
            "vortex Column planner files {} do not match logical sources {}",
            file_planner_delegates_.size(),
            NumFiles());
    }

    std::pair<int64_t, int64_t>
    Locate(int64_t segment_offset) const {
        AssertInfo(segment_offset >= 0 && segment_offset < NumRows(),
                   "segment offset {} out of planner rows {}",
                   segment_offset,
                   NumRows());
        const auto& boundaries = FileBoundaries();
        if (boundaries.size() == 2) {
            return {0, segment_offset};
        }
        const auto it = std::upper_bound(
            boundaries.begin(), boundaries.end(), segment_offset);
        const auto file_id =
            static_cast<int64_t>(std::distance(boundaries.begin(), it)) - 1;
        return {file_id, segment_offset - boundaries[file_id]};
    }

    int64_t
    FileStart(int64_t file_id) const {
        AssertInfo(file_id >= 0 && file_id <= NumFiles(),
                   "vortex planner file boundary {} out of range {}",
                   file_id,
                   NumFiles());
        return FileBoundaries()[file_id];
    }

    int64_t
    FileRows(int64_t file_id) const {
        return FileStart(file_id + 1) - FileStart(file_id);
    }

    int64_t
    FileRow(int64_t file_id, int64_t offset_in_entry) const {
        return column_group_->files()[file_id].file_row_start + offset_in_entry;
    }

    int64_t
    NumFiles() const {
        return static_cast<int64_t>(FileBoundaries().size()) - 1;
    }

    int64_t
    NumRows() const {
        return FileBoundaries().back();
    }

    const std::vector<int64_t>&
    FileBoundaries() const {
        return *file_boundaries_;
    }

    std::optional<VortexReaderRange>
    NextReaderRange(int64_t* scan_pos, int64_t scan_end) const {
        AssertInfo(scan_pos != nullptr, "vortex scan position is null");
        while (*scan_pos < scan_end) {
            const auto [file_id, local_offset] = Locate(*scan_pos);
            const auto file_start = FileStart(file_id);
            const auto file_end = file_start + FileRows(file_id);
            const auto local_end =
                std::min<int64_t>(file_end, scan_end) - file_start;
            const auto length = local_end - local_offset;
            if (length == 0) {
                *scan_pos = file_end;
                continue;
            }
            AssertInfo(length > 0,
                       "invalid vortex scan file range, file {}, offset {}, "
                       "end {}",
                       file_id,
                       local_offset,
                       local_end);
            return VortexReaderRange{file_id,
                                     FileRow(file_id, local_offset),
                                     length,
                                     *scan_pos,
                                     file_start + local_end};
        }
        return std::nullopt;
    }

    const milvus_storage::vortex::VortexPlanner&
    FileDelegate(int64_t file_id) const {
        AssertInfo(
            file_id >= 0 &&
                file_id < static_cast<int64_t>(file_planner_delegates_.size()),
            "vortex planner file {} out of range {}",
            file_id,
            file_planner_delegates_.size());
        return *file_planner_delegates_[file_id];
    }

    milvus_storage::vortex::VortexPlan
    PlanRowRange(int64_t file_id,
                 uint64_t row_start,
                 uint64_t row_end,
                 const std::string& predicate) const {
        auto result = FileDelegate(file_id).PlanForRowRange(
            row_start, row_end, predicate);
        if (!result.ok()) {
            ThrowVortexStatus(
                result.status(),
                ErrorCode::UnexpectedError,
                fmt::format("failed to plan vortex file {} row range [{}, {})",
                            file_id,
                            row_start,
                            row_end));
        }
        return std::move(result).ValueOrDie();
    }

    milvus_storage::vortex::VortexPlan
    PlanOffsets(int64_t file_id, const std::vector<int64_t>& offsets) const {
        auto result = FileDelegate(file_id).PlanForOffsets(offsets);
        if (!result.ok()) {
            ThrowVortexStatus(
                result.status(),
                ErrorCode::UnexpectedError,
                fmt::format("failed to plan vortex file {} offsets", file_id));
        }
        return std::move(result).ValueOrDie();
    }

 private:
    // Keep the immutable file boundaries and shared Storage planners together.
    std::shared_ptr<VortexColumnGroup> column_group_;
    const std::vector<int64_t>* file_boundaries_{nullptr};
    std::vector<std::shared_ptr<milvus_storage::vortex::VortexPlanner>>
        file_planner_delegates_;
};

struct VortexColumn::ArrowStringViewHolder {
    PinWrapper<std::shared_ptr<arrow::RecordBatchReader>> scan;
    std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
    std::vector<simdjson::padded_string> json_values;
    TargetBitmap validity;
};

struct VortexColumn::OrderedTakeOwner {
    std::vector<std::shared_ptr<arrow::Table>> tables;

    std::vector<int8_t> int8_values;
    std::vector<int16_t> int16_values;
    std::vector<int32_t> int32_values;
    std::vector<int64_t> int64_values;
    std::vector<float> float_values;
    std::vector<double> double_values;
    FixedVector<bool> bool_values;
    TargetBitmap validity;
    TargetBitmap data_skipped;

    std::vector<std::string_view> string_views;
    std::vector<Json> json_values;
    std::vector<Array> arrays;
    std::vector<ArrayView> array_views;
    std::vector<ArrayValue> array_values;
    std::vector<ArrayValueView> array_value_views;
    std::vector<std::shared_ptr<const ColumnarArrayChunk>> native_list_chunks;
};

template <bool HasCandidateMask>
class VortexTakeResult final : public ColumnInterface::TakeResult {
    struct Selection {
        const TargetBitmapView* mask;
        std::vector<int64_t> value_indices;
        mutable std::optional<ColumnInterface::OwnedTakeData> dense;
        std::optional<ColumnInterface::OwnedTakeData> borrowed;
    };

 public:
    VortexTakeResult(ColumnInterface::ValueView values,
                     ValidityView validity,
                     ValidityView data_skipped,
                     std::shared_ptr<void> owner,
                     int64_t size,
                     DataType data_type,
                     const TargetBitmapView* candidate_mask,
                     std::vector<int64_t> value_indices)
        : values_(values),
          validity_(validity),
          data_skipped_(data_skipped),
          owner_(std::move(owner)),
          size_(size),
          data_type_(data_type) {
        if constexpr (HasCandidateMask) {
            selection_.mask = candidate_mask;
            selection_.value_indices = std::move(value_indices);
            AssertInfo(selection_.value_indices.size() == size_,
                       "vortex take mapping size does not match input {}",
                       size_);
        }
        AssertInfo(size_ >= 0, "vortex take result has invalid size {}", size_);
        AssertInfo(values_.target_type == TargetType::None ||
                       CanReadAsTargetType(data_type_, values_.target_type),
                   "vortex take type {} does not match target {}",
                   data_type_,
                   static_cast<int>(values_.target_type));
        AssertInfo(values_.target_type == TargetType::None || size_ == 0 ||
                       values_.data != nullptr ||
                       (HasCandidateMask && candidate_mask->none()),
                   "non-empty vortex take result has no values");
        AssertInfo(values_.offset >= 0,
                   "vortex take result has invalid value offset {}",
                   values_.offset);
        ValidateValueWidth();
    }

    int64_t
    Size() const override {
        return size_;
    }

    ColumnInterface::TargetType
    GetTargetType() const override {
        return values_.target_type;
    }

    DataType
    GetDataType() const override {
        return data_type_;
    }

    bool
    IsOwned() const override {
        if constexpr (HasCandidateMask) {
            // Owned compact data is not yet a dense logical result.
            return selection_.dense.has_value();
        }
        return true;
    }

    ColumnInterface::OwnedTakeData
    GetOwn() const override {
        if constexpr (HasCandidateMask) {
            if (!selection_.dense) {
                switch (values_.target_type) {
                    case TargetType::None: {
                        auto validity = std::make_shared<TargetBitmap>();
                        if (validity_) {
                            validity->resize(size_, true);
                            for (int64_t i = 0; i < size_; ++i) {
                                if ((*selection_.mask)[i]) {
                                    validity->set(i, validity_[ValueIndex(i)]);
                                }
                            }
                        }
                        selection_.dense =
                            OwnedTakeData{values_,
                                          PackedValidityView(*validity),
                                          validity,
                                          size_,
                                          {}};
                        break;
                    }
                    case TargetType::Bool:
                        selection_.dense = ExpandOwn<bool>();
                        break;
                    case TargetType::Int8:
                        selection_.dense = ExpandOwn<int8_t>();
                        break;
                    case TargetType::Int16:
                        selection_.dense = ExpandOwn<int16_t>();
                        break;
                    case TargetType::Int32:
                        selection_.dense = ExpandOwn<int32_t>();
                        break;
                    case TargetType::Int64:
                        selection_.dense = ExpandOwn<int64_t>();
                        break;
                    case TargetType::Float:
                        selection_.dense = ExpandOwn<float>();
                        break;
                    case TargetType::Double:
                        selection_.dense = ExpandOwn<double>();
                        break;
                    case TargetType::StringView:
                        selection_.dense = ExpandOwn<std::string_view>();
                        break;
                    case TargetType::Json:
                        selection_.dense = ExpandOwn<Json>();
                        break;
                    case TargetType::ArrayView:
                        selection_.dense = ExpandOwn<ArrayView>();
                        break;
                    case TargetType::ArrayValueView:
                        selection_.dense = ExpandOwn<ArrayValueView>();
                        break;
                    default:
                        ThrowInfo(ErrorCode::Unsupported,
                                  "unsupported vortex owned take target {}",
                                  static_cast<int>(values_.target_type));
                }
            }
            return *selection_.dense;
        }
        return ColumnInterface::OwnedTakeData{
            values_, validity_, owner_, size_, data_skipped_};
    }

    bool
    NextBatch(TakeBatch* batch) override {
        AssertInfo(batch != nullptr, "take batch output is null");
        *batch = {};
        if (batch_returned_ || size_ == 0) {
            return false;
        }
        if constexpr (HasCandidateMask) {
            // Expand descriptors, not payloads. GetOwn's owning JSON conversion
            // is intentionally not used for a borrowed batch.
            if (!selection_.borrowed) {
                switch (values_.target_type) {
                    case TargetType::StringView:
                        selection_.borrowed =
                            ExpandOwn<std::string_view, false>();
                        break;
                    case TargetType::Json:
                        selection_.borrowed = ExpandOwn<Json, false>();
                        break;
                    case TargetType::ArrayView:
                        selection_.borrowed = ExpandOwn<ArrayView, false>();
                        break;
                    case TargetType::ArrayValueView:
                        selection_.borrowed =
                            ExpandOwn<ArrayValueView, false>();
                        break;
                    default:
                        selection_.borrowed = GetOwn();
                        break;
                }
            }
            const auto& data = *selection_.borrowed;
            *batch = {data.values, data.validity, data.data_skipped, size_};
        } else {
            *batch = {values_, validity_, data_skipped_, size_};
        }
        batch_returned_ = true;
        return true;
    }

 protected:
    ColumnInterface::TakeItemState
    PrepareItem(int64_t index, bool read_data) const override {
        if constexpr (HasCandidateMask) {
            AssertInfo((*selection_.mask)[index],
                       "Take position {} was excluded by the candidate mask",
                       index);
        }
        index = ValueIndex(index);
        return ColumnInterface::TakeItemState{
            !validity_ || validity_[index],
            read_data && data_skipped_ && data_skipped_[index]};
    }

    const void*
    FixedValueAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return nullptr;
        }
        return static_cast<const char*>(values_.data) +
               (values_.offset + ValueIndex(index)) * values_.byte_width;
    }

    std::string_view
    StringViewAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return {};
        }
        return static_cast<const std::string_view*>(
            values_.data)[values_.offset + ValueIndex(index)];
    }

    std::string_view
    JsonViewAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return {};
        }
        const auto& value = static_cast<const Json*>(
            values_.data)[values_.offset + ValueIndex(index)];
        return value.data();
    }

    ArrayView
    ArrayAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return {};
        }
        return static_cast<const ArrayView*>(
            values_.data)[values_.offset + ValueIndex(index)];
    }

    ArrayValueView
    ArrayValueAt(int64_t index, TakeItemState& state) const override {
        if (!PrepareValue(index, state)) {
            return {};
        }
        return static_cast<const ArrayValueView*>(
            values_.data)[values_.offset + ValueIndex(index)];
    }

 private:
    int64_t
    ValueIndex(int64_t index) const {
        if constexpr (HasCandidateMask) {
            return selection_.value_indices[index];
        }
        return index;
    }

    template <typename T, bool OwnPayload = true>
    ColumnInterface::OwnedTakeData
    ExpandOwn() const {
        struct DenseOwner {
            std::shared_ptr<void> source;
            std::conditional_t<std::is_same_v<T, bool>,
                               FixedVector<bool>,
                               std::vector<T>>
                values;
            TargetBitmap validity;
            TargetBitmap skipped;
        };
        auto owner = std::make_shared<DenseOwner>();
        if constexpr (!std::is_arithmetic_v<T> &&
                      (!std::is_same_v<T, Json> || !OwnPayload)) {
            owner->source = owner_;
        }
        owner->values.resize(size_);
        if (validity_) {
            owner->validity.resize(size_, true);
        }
        owner->skipped.resize(size_, true);
        const auto* source =
            values_.data == nullptr ? nullptr : values_.template data_as<T>();
        for (int64_t i = 0; i < size_; ++i) {
            if (!(*selection_.mask)[i]) {
                continue;
            }
            const auto index = ValueIndex(i);
            const auto valid = !validity_ || validity_[index];
            const auto skipped = data_skipped_ && data_skipped_[index];
            if (validity_) {
                owner->validity.set(i, valid);
            }
            owner->skipped.set(i, skipped);
            if (valid && !skipped) {
                if constexpr (std::is_same_v<T, Json> && OwnPayload) {
                    // Preserve owning Json copies from an explicit GetOwn.
                    owner->values[i] =
                        Json(MakePaddedJson(source[index].data()));
                } else if constexpr (std::is_same_v<T, Json>) {
                    owner->values[i] = Json(source[index].data());
                } else {
                    owner->values[i] = source[index];
                }
            }
        }
        auto values = values_;
        values.offset = 0;
        values.data = owner->values.data();
        return {values,
                PackedValidityView(owner->validity),
                owner,
                size_,
                PackedValidityView(owner->skipped)};
    }

    void
    ValidateValueWidth() const {
        int32_t expected = 0;
        switch (values_.target_type) {
            case TargetType::None:
                break;
            case TargetType::Bool:
                expected = sizeof(bool);
                break;
            case TargetType::Int8:
                expected = sizeof(int8_t);
                break;
            case TargetType::Int16:
                expected = sizeof(int16_t);
                break;
            case TargetType::Int32:
                expected = sizeof(int32_t);
                break;
            case TargetType::Int64:
                expected = sizeof(int64_t);
                break;
            case TargetType::Float:
                expected = sizeof(float);
                break;
            case TargetType::Double:
                expected = sizeof(double);
                break;
            case TargetType::StringView:
                expected = sizeof(std::string_view);
                break;
            case TargetType::Json:
                expected = sizeof(Json);
                break;
            case TargetType::ArrayView:
                expected = sizeof(ArrayView);
                break;
            case TargetType::ArrayValueView:
                expected = sizeof(ArrayValueView);
                break;
            default:
                ThrowInfo(ErrorCode::Unsupported,
                          "unsupported vortex take target {}",
                          static_cast<int>(values_.target_type));
        }
        AssertInfo(values_.byte_width == expected,
                   "vortex take target {} has width {}, expected {}",
                   static_cast<int>(values_.target_type),
                   values_.byte_width,
                   expected);
    }

    ColumnInterface::ValueView values_;
    ValidityView validity_;
    ValidityView data_skipped_;
    std::shared_ptr<void> owner_;
    int64_t size_;
    DataType data_type_;
    bool batch_returned_ = false;
    [[no_unique_address]] std::
        conditional_t<HasCandidateMask, Selection, std::monostate>
            selection_;
};

class VortexColumn::ArrowStringLikeColumn {
 public:
    explicit ArrowStringLikeColumn(const std::shared_ptr<arrow::Table>& table) {
        AssertInfo(table != nullptr, "vortex take table is null");
        AssertInfo(table->num_columns() == 1,
                   "vortex string-like take expects one column, got {}",
                   table->num_columns());
        Init(table->column(0)->chunks());
    }

    explicit ArrowStringLikeColumn(const std::shared_ptr<arrow::Array>& array) {
        AssertInfo(array != nullptr, "vortex string-like array is null");
        Init({array});
    }

    int64_t
    length() const {
        return prefix_.empty() ? 0 : prefix_.back();
    }

    bool
    IsValid(int64_t row) const {
        auto [array, offset] = ArrayAt(row);
        return array->IsValid(offset);
    }

    std::string_view
    ValueAt(int64_t row) const {
        auto [array, offset] = ArrayAt(row);
        if (!array->IsValid(offset)) {
            return {};
        }

        switch (array->type_id()) {
            case arrow::Type::BINARY: {
                auto typed =
                    std::static_pointer_cast<arrow::BinaryArray>(array);
                auto value = typed->GetView(offset);
                return {value.data(), static_cast<size_t>(value.size())};
            }
            case arrow::Type::STRING: {
                auto typed =
                    std::static_pointer_cast<arrow::StringArray>(array);
                auto value = typed->GetView(offset);
                return {value.data(), static_cast<size_t>(value.size())};
            }
            case arrow::Type::LARGE_BINARY: {
                auto typed =
                    std::static_pointer_cast<arrow::LargeBinaryArray>(array);
                auto value = typed->GetView(offset);
                return {value.data(), static_cast<size_t>(value.size())};
            }
            case arrow::Type::LARGE_STRING: {
                auto typed =
                    std::static_pointer_cast<arrow::LargeStringArray>(array);
                auto value = typed->GetView(offset);
                return {value.data(), static_cast<size_t>(value.size())};
            }
            case arrow::Type::BINARY_VIEW: {
                auto typed =
                    std::static_pointer_cast<arrow::BinaryViewArray>(array);
                auto value = typed->GetView(offset);
                return {value.data(), static_cast<size_t>(value.size())};
            }
            case arrow::Type::STRING_VIEW: {
                auto typed =
                    std::static_pointer_cast<arrow::StringViewArray>(array);
                auto value = typed->GetView(offset);
                return {value.data(), static_cast<size_t>(value.size())};
            }
            default:
                ThrowInfo(ErrorCode::Unsupported,
                          "VortexColumn string-like take got unsupported "
                          "Arrow type {}",
                          array->type()->ToString());
                return {};
        }
    }

 private:
    void
    Init(arrow::ArrayVector chunks) {
        chunks_ = std::move(chunks);
        prefix_.reserve(chunks_.size() + 1);
        prefix_.push_back(0);
        int64_t rows = 0;
        for (const auto& chunk : chunks_) {
            rows += chunk->length();
            prefix_.push_back(rows);
        }
    }

    std::pair<std::shared_ptr<arrow::Array>, int64_t>
    ArrayAt(int64_t row) const {
        AssertInfo(row >= 0 && row < length(),
                   "vortex string-like row {} out of range {}",
                   row,
                   length());
        auto it = std::upper_bound(prefix_.begin(), prefix_.end(), row);
        auto chunk_idx =
            static_cast<size_t>(std::distance(prefix_.begin(), it) - 1);
        return {chunks_[chunk_idx], row - prefix_[chunk_idx]};
    }

    arrow::ArrayVector chunks_;
    std::vector<int64_t> prefix_;
};

class VortexRowIdScanCursor final {
 public:
    VortexRowIdScanCursor(const VortexColumn* column,
                          int64_t start_offset,
                          int64_t length,
                          std::vector<VortexRowIdScanSource>&& sources)
        : scan_pos_(start_offset), sources_(std::move(sources)) {
        AssertInfo(start_offset >= 0 && length >= 0 &&
                       start_offset + length <=
                           static_cast<int64_t>(column->NumRows()),
                   "vortex row id scan range [{}, {}) out of rows {}",
                   start_offset,
                   start_offset + length,
                   column->NumRows());
    }

    int64_t
    Position() const {
        return scan_pos_;
    }

    bool
    NextBatch(int64_t max_rows, ColumnInterface::ScanBatch* out) {
        AssertInfo(out != nullptr, "vortex row id scan output batch is null");
        AssertInfo(max_rows > 0,
                   "vortex row id scan max rows must be positive, got {}",
                   max_rows);
        ResetRowIdPayloadOutput(out);
        std::shared_ptr<TargetBitmap> validity;
        bool has_invalid = false;
        while ((out->row_ids.empty() || HasBufferedEntries()) &&
               static_cast<int64_t>(out->row_ids.size()) < max_rows) {
            if (!EnsureActiveReader()) {
                break;
            }
            if (!reader_may_contain_invalids_) {
                if (!AppendNextMatchedEntries(out, max_rows)) {
                    CloseActiveReader();
                }
                continue;
            }
            if (validity == nullptr) {
                validity = std::make_shared<TargetBitmap>();
            }
            if (!AppendNextEntry(out, validity.get(), &has_invalid)) {
                CloseActiveReader();
                continue;
            }
        }

        if (out->row_ids.empty()) {
            return false;
        }
        if (validity == nullptr) {
            FinalizeAllValidRowIdPayloadOutput(out);
            return true;
        }
        FinalizeRowIdPayloadOutput(out, std::move(validity), has_invalid);
        return true;
    }

 private:
    bool
    HasBufferedEntries() const {
        return matched_pos_ < matched_row_ids_.size() ||
               invalid_pos_ < invalid_row_ids_.size();
    }

    bool
    EnsureActiveReader() {
        if (reader_active_) {
            return true;
        }
        if (source_index_ >= sources_.size()) {
            return false;
        }

        const auto& source = sources_[source_index_++];
        const auto& range = source.range;
        AssertInfo(range.range_start == scan_pos_,
                   "vortex row id source starts at {}, expected {}",
                   range.range_start,
                   scan_pos_);

        reader_active_ = true;
        reader_file_row_start_ = range.file_row_start;
        reader_range_start_ = range.range_start;
        reader_range_end_ = range.range_end;
        invalid_reader_next_row_id_ = reader_range_start_;
        matched_row_ids_.clear();
        invalid_row_ids_.clear();
        matched_pos_ = 0;
        invalid_pos_ = 0;
        reader_may_contain_invalids_ = source.validity_reader.has_value();
        matched_reader_ = source.matched_reader;
        invalid_reader_ = source.validity_reader;
        scan_pos_ = reader_range_end_;
        return true;
    }

    void
    CloseActiveReader() {
        reader_active_ = false;
        matched_reader_.reset();
        invalid_reader_.reset();
        matched_row_ids_.clear();
        invalid_row_ids_.clear();
        matched_pos_ = 0;
        invalid_pos_ = 0;
        reader_may_contain_invalids_ = false;
    }

    bool
    EnsureMatchedEntry() {
        while (matched_pos_ >= matched_row_ids_.size() &&
               matched_reader_.has_value()) {
            matched_row_ids_.clear();
            matched_pos_ = 0;

            std::shared_ptr<arrow::RecordBatch> batch;
            auto status = matched_reader_->get()->ReadNext(&batch);
            if (!status.ok()) {
                ThrowVortexStatus(status,
                                  ErrorCode::DataFormatBroken,
                                  "failed to read vortex row id scan batch");
            }
            if (batch == nullptr) {
                matched_reader_.reset();
                break;
            }
            FillMatchedRowIdsFromBatch(batch);
        }
        return matched_pos_ < matched_row_ids_.size();
    }

    bool
    EnsureInvalidEntry(std::optional<int64_t> row_id_limit) {
        // Keep the validity side-stream only as far ahead as needed to merge
        // the next matched row id in order.
        while (invalid_pos_ >= invalid_row_ids_.size()) {
            if (!invalid_reader_.has_value()) {
                break;
            }
            if (row_id_limit.has_value() &&
                invalid_reader_next_row_id_ > row_id_limit.value()) {
                break;
            }
            invalid_row_ids_.clear();
            invalid_pos_ = 0;

            std::shared_ptr<arrow::RecordBatch> batch;
            auto status = invalid_reader_->get()->ReadNext(&batch);
            if (!status.ok()) {
                ThrowVortexStatus(
                    status,
                    ErrorCode::DataFormatBroken,
                    "failed to read vortex row id validity batch");
            }
            if (batch == nullptr) {
                AssertInfo(invalid_reader_next_row_id_ == reader_range_end_,
                           "vortex row id validity scan ended after row {}, "
                           "expected {}",
                           invalid_reader_next_row_id_,
                           reader_range_end_);
                invalid_reader_.reset();
                break;
            }
            FillInvalidRowIdsFromBatch(batch);
        }
        return invalid_pos_ < invalid_row_ids_.size();
    }

    bool
    AppendNextMatchedEntries(ColumnInterface::ScanBatch* out,
                             int64_t max_rows) {
        if (!EnsureMatchedEntry()) {
            return false;
        }

        const auto remaining = static_cast<size_t>(
            max_rows - static_cast<int64_t>(out->row_ids.size()));
        const auto rows_to_append =
            std::min(matched_row_ids_.size() - matched_pos_, remaining);
        if (!out->row_ids.empty()) {
            AssertInfo(out->row_ids.back() <= matched_row_ids_[matched_pos_],
                       "row id payload is not ordered: {} before {}",
                       out->row_ids.back(),
                       matched_row_ids_[matched_pos_]);
        }
        out->row_ids.insert(
            out->row_ids.end(),
            matched_row_ids_.begin() + static_cast<int64_t>(matched_pos_),
            matched_row_ids_.begin() +
                static_cast<int64_t>(matched_pos_ + rows_to_append));
        matched_pos_ += rows_to_append;
        return true;
    }

    bool
    AppendNextEntry(ColumnInterface::ScanBatch* out,
                    TargetBitmap* validity,
                    bool* has_invalid) {
        const auto has_matched = EnsureMatchedEntry();
        const auto has_invalid_entry =
            has_matched ? EnsureInvalidEntry(matched_row_ids_[matched_pos_])
                        : EnsureInvalidEntry(std::nullopt);
        if (!has_matched && !has_invalid_entry) {
            return false;
        }

        if (has_matched &&
            (!has_invalid_entry ||
             matched_row_ids_[matched_pos_] < invalid_row_ids_[invalid_pos_])) {
            AppendRowIdPayloadEntry(out,
                                    validity,
                                    has_invalid,
                                    matched_row_ids_[matched_pos_++],
                                    true);
            return true;
        }

        if (has_matched &&
            matched_row_ids_[matched_pos_] == invalid_row_ids_[invalid_pos_]) {
            ++matched_pos_;
        }
        AppendRowIdPayloadEntry(out,
                                validity,
                                has_invalid,
                                invalid_row_ids_[invalid_pos_++],
                                false);
        return true;
    }

    void
    FillMatchedRowIdsFromBatch(
        const std::shared_ptr<arrow::RecordBatch>& batch) {
        AssertInfo(batch != nullptr, "vortex row id scan batch is null");
        AssertInfo(batch->num_columns() == 1,
                   "vortex row id scan expects one column, got {}",
                   batch->num_columns());
        auto column = batch->column(0);
        AssertInfo(column->null_count() == 0,
                   "vortex row id scan returned nullable row id column");
        matched_row_ids_.reserve(batch->num_rows());
        if (auto uint64_column =
                std::dynamic_pointer_cast<arrow::UInt64Array>(column)) {
            for (int64_t i = 0; i < uint64_column->length(); ++i) {
                AppendMatchedRowId(uint64_column->Value(i));
            }
            return;
        }
        if (auto int64_column =
                std::dynamic_pointer_cast<arrow::Int64Array>(column)) {
            for (int64_t i = 0; i < int64_column->length(); ++i) {
                AppendMatchedRowId(int64_column->Value(i));
            }
            return;
        }
        ThrowInfo(ErrorCode::UnexpectedError,
                  "vortex row id scan expects UInt64 or Int64 column, got {}",
                  column->type()->ToString());
    }

    void
    FillInvalidRowIdsFromBatch(
        const std::shared_ptr<arrow::RecordBatch>& batch) {
        AssertInfo(batch != nullptr,
                   "vortex row id validity scan batch is null");
        AssertInfo(batch->num_columns() == 1,
                   "vortex row id validity scan expects one column, got {}",
                   batch->num_columns());
        auto array = batch->column(0);
        AssertInfo(array->length() > 0,
                   "vortex row id validity scan returned empty batch");
        AssertInfo(
            invalid_reader_next_row_id_ + array->length() <= reader_range_end_,
            "vortex row id validity scan returned too many rows");
        invalid_row_ids_.reserve(array->length());
        for (int64_t i = 0; i < array->length(); ++i) {
            if (!array->IsValid(i)) {
                invalid_row_ids_.emplace_back(invalid_reader_next_row_id_ + i);
            }
        }
        invalid_reader_next_row_id_ += array->length();
    }

    void
    AppendMatchedRowId(uint64_t file_row) {
        const auto length =
            static_cast<uint64_t>(reader_range_end_ - reader_range_start_);
        AssertInfo(file_row >= reader_file_row_start_ &&
                       file_row < reader_file_row_start_ + length,
                   "vortex row id {} outside file scan range [{}, {})",
                   file_row,
                   reader_file_row_start_,
                   reader_file_row_start_ + length);
        const auto row_id =
            reader_range_start_ +
            static_cast<int64_t>(file_row - reader_file_row_start_);
        if (!matched_row_ids_.empty()) {
            AssertInfo(matched_row_ids_.back() <= row_id,
                       "vortex row ids are not ordered: {} before {}",
                       matched_row_ids_.back(),
                       row_id);
        }
        matched_row_ids_.emplace_back(row_id);
    }

    int64_t scan_pos_;
    std::vector<VortexRowIdScanSource> sources_;
    size_t source_index_{0};
    bool reader_active_{false};
    bool reader_may_contain_invalids_{false};
    uint64_t reader_file_row_start_{0};
    int64_t reader_range_start_{0};
    int64_t reader_range_end_{0};
    std::optional<PinWrapper<std::shared_ptr<arrow::RecordBatchReader>>>
        matched_reader_;
    std::optional<PinWrapper<std::shared_ptr<arrow::RecordBatchReader>>>
        invalid_reader_;
    int64_t invalid_reader_next_row_id_{0};
    std::vector<int64_t> matched_row_ids_;
    std::vector<int64_t> invalid_row_ids_;
    size_t matched_pos_{0};
    size_t invalid_pos_{0};
};

class VortexDataBatchReader final {
 public:
    VortexDataBatchReader(
        const VortexColumn* column,
        const VortexReaderRange& range,
        ColumnInterface::ScanReadMode mode,
        ColumnInterface::TargetType target_type,
        PinWrapper<std::shared_ptr<arrow::RecordBatchReader>> reader,
        bool result_owns_pin)
        : column_(column),
          mode_(mode),
          target_type_(target_type),
          file_id_(range.chunk_id),
          row_id_start_(range.range_start),
          range_end_(range.range_end),
          reader_(std::move(reader)),
          result_owns_pin_(result_owns_pin) {
        AssertInfo(row_id_start_ >= 0 && row_id_start_ < range_end_ &&
                       range_end_ <= static_cast<int64_t>(column_->NumRows()),
                   "vortex data scan range [{}, {}) out of rows {}",
                   row_id_start_,
                   range_end_,
                   column_->NumRows());
    }

    bool
    Read(ColumnInterface::ScanBatch* out) {
        AssertInfo(out != nullptr, "vortex data scan output batch is null");
        ResetScanBatchOutput(out);
        while (true) {
            std::shared_ptr<arrow::RecordBatch> batch;
            auto status = reader_.get()->ReadNext(&batch);
            if (!status.ok()) {
                ThrowVortexStatus(status,
                                  ErrorCode::DataFormatBroken,
                                  "failed to read vortex data scan batch");
            }
            if (batch == nullptr) {
                return false;
            }
            AssertInfo(batch->num_columns() == 1,
                       "vortex data scan expects one column, got {}",
                       batch->num_columns());
            if (batch->num_rows() == 0) {
                continue;
            }
            AssertInfo(row_id_start_ + batch->num_rows() <= range_end_,
                       "vortex data scan returned rows through {}, beyond "
                       "planned end {}",
                       row_id_start_ + batch->num_rows(),
                       range_end_);
            auto array = batch->column(0);
            if (array == nullptr || array->length() != batch->num_rows()) {
                ThrowInfo(
                    ErrorCode::DataFormatBroken,
                    "vortex data scan column length does not match {} rows",
                    batch->num_rows());
            }
            FillOutput(PrepareBatchArray(array), batch->num_rows(), out);
            return true;
        }
    }

 private:
    template <typename ArrowArrayT>
    const void*
    RawPrimitiveValues(const std::shared_ptr<arrow::Array>& array) const {
        auto typed = std::dynamic_pointer_cast<ArrowArrayT>(array);
        if (typed == nullptr) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "vortex data scan field {} expected Arrow {}, got {}",
                      column_->field_id_.get(),
                      GetArrowDataType(column_->data_type_)->ToString(),
                      array == nullptr ? "<null>" : array->type()->ToString());
        }
        return typed->raw_values();
    }

    struct BatchOwner {
        std::optional<PinWrapper<std::shared_ptr<arrow::RecordBatchReader>>>
            reader;
        std::shared_ptr<arrow::Array> array;
        FixedVector<bool> bool_values;
        std::vector<std::string_view> string_views;
        std::vector<Json> json_values;
        std::vector<Array> arrays;
        std::vector<ArrayView> array_views;
        std::vector<ArrayValue> array_values;
        std::vector<ArrayValueView> array_value_views;
        std::shared_ptr<const ColumnarArrayChunk> native_list_chunk;
    };

    bool
    IsStringLikeScan() const {
        return target_type_ == ColumnInterface::TargetType::StringView ||
               target_type_ == ColumnInterface::TargetType::Json;
    }

    bool
    IsArrayScan() const {
        return target_type_ == ColumnInterface::TargetType::ArrayView ||
               target_type_ == ColumnInterface::TargetType::ArrayValueView;
    }

    std::shared_ptr<arrow::Array>
    PrepareBatchArray(const std::shared_ptr<arrow::Array>& array) const {
        column_->ValidateSourceArray(array);
        if (mode_ == ColumnInterface::ScanReadMode::ValidityOnly) {
            return array;
        }
        if (column_->SupportsDirectDataScan(file_id_)) {
            ValidateVortexArrowArray(column_->field_id_,
                                     column_->data_type_,
                                     column_->IsNullable(),
                                     array,
                                     true);
            return array;
        }

        auto normalized = storage::NormalizeExternalArrow(
            array, column_->field_meta_, true, column_->StructParentName());
        AssertInfo(
            normalized != nullptr && normalized->length() == array->length(),
            "vortex data scan normalization changed row count from {} "
            "to {}",
            array->length(),
            normalized == nullptr ? -1 : normalized->length());
        ValidateVortexArrowArray(column_->field_id_,
                                 column_->data_type_,
                                 column_->IsNullable(),
                                 normalized,
                                 !IsArrayScan());
        return normalized;
    }

    void
    FillDataPointer(const std::shared_ptr<arrow::Array>& array,
                    const std::shared_ptr<BatchOwner>& owner,
                    ColumnInterface::ScanBatch* out) const {
        AssertInfo(IsFixedWidthTargetType(target_type_),
                   "vortex primitive scan target {} is not fixed-width",
                   static_cast<int>(target_type_));
        out->values.target_type = target_type_;
        switch (column_->data_type_) {
            case DataType::INT8:
                out->values.data = RawPrimitiveValues<arrow::Int8Array>(array);
                out->values.byte_width = sizeof(int8_t);
                break;
            case DataType::INT16:
                out->values.data = RawPrimitiveValues<arrow::Int16Array>(array);
                out->values.byte_width = sizeof(int16_t);
                break;
            case DataType::INT32:
                out->values.data = RawPrimitiveValues<arrow::Int32Array>(array);
                out->values.byte_width = sizeof(int32_t);
                break;
            case DataType::INT64:
            case DataType::TIMESTAMPTZ:
                out->values.data = RawPrimitiveValues<arrow::Int64Array>(array);
                out->values.byte_width = sizeof(int64_t);
                break;
            case DataType::FLOAT:
                out->values.data = RawPrimitiveValues<arrow::FloatArray>(array);
                out->values.byte_width = sizeof(float);
                break;
            case DataType::DOUBLE:
                out->values.data =
                    RawPrimitiveValues<arrow::DoubleArray>(array);
                out->values.byte_width = sizeof(double);
                break;
            case DataType::BOOL: {
                auto typed =
                    std::dynamic_pointer_cast<arrow::BooleanArray>(array);
                if (typed == nullptr) {
                    ThrowInfo(
                        ErrorCode::DataFormatBroken,
                        "vortex data scan field {} expected Arrow bool, got {}",
                        column_->field_id_.get(),
                        array == nullptr ? "<null>"
                                         : array->type()->ToString());
                }
                owner->bool_values.resize(array->length());
                for (int64_t i = 0; i < array->length(); ++i) {
                    owner->bool_values[i] = typed->Value(i);
                }
                out->values.data = owner->bool_values.data();
                out->values.byte_width = sizeof(bool);
                break;
            }
            default:
                ThrowInfo(ErrorCode::Unsupported,
                          "unsupported vortex data scan type {}",
                          column_->data_type_);
        }
    }

    void
    FillValidityPointer(const std::shared_ptr<arrow::Array>& array,
                        ColumnInterface::ScanBatch* out) const {
        if (!column_->IsNullable() || array->null_count() == 0) {
            return;
        }
        const auto* bitmap = array->null_bitmap_data();
        AssertInfo(bitmap != nullptr,
                   "nullable vortex array with nulls has no validity bitmap");
        out->validity =
            ValidityView::FromPacked(bitmap).Subview(array->offset());
    }

    void
    FillStringLikeOutput(const std::shared_ptr<arrow::Array>& array,
                         const std::shared_ptr<BatchOwner>& owner,
                         ColumnInterface::ScanBatch* out) const {
        VortexColumn::ArrowStringLikeColumn string_column(array);
        auto views = column_->BuildStringViewsFromArrow(
            string_column, std::make_pair(0, out->size));

        out->values.offset = 0;

        if (target_type_ == ColumnInterface::TargetType::StringView) {
            owner->string_views = std::move(views);
            out->values.target_type = ColumnInterface::TargetType::StringView;
            out->values.data = owner->string_views.data();
            out->values.byte_width = sizeof(std::string_view);
        } else {
            owner->json_values.reserve(views.size());
            for (int64_t i = 0; i < static_cast<int64_t>(views.size()); ++i) {
                const auto value = views[i];
                if (column_->IsNullable() && !string_column.IsValid(i)) {
                    owner->json_values.emplace_back();
                } else {
                    owner->json_values.emplace_back(MakePaddedJson(value));
                }
            }
            out->values.target_type = ColumnInterface::TargetType::Json;
            out->values.data = owner->json_values.data();
            out->values.byte_width = sizeof(Json);
        }

        FillValidityPointer(array, out);
    }

    void
    FillNativeListArrayOutput(const std::shared_ptr<arrow::Array>& array,
                              const std::shared_ptr<BatchOwner>& owner,
                              ColumnInterface::ScanBatch* out) const {
        AssertInfo(target_type_ == ColumnInterface::TargetType::ArrayValueView,
                   "vortex native-list ARRAY scan field {} requires "
                   "ArrayValueView",
                   column_->field_id_.get());
        auto rows =
            array->length() == out->size ? array : array->Slice(0, out->size);
        owner->native_list_chunk =
            MakeNativeListArrayChunk(column_->field_meta_, {rows}, out->size);
        auto views = owner->native_list_chunk->Views();
        owner->array_value_views = std::move(views.first);
        out->values.target_type = ColumnInterface::TargetType::ArrayValueView;
        out->values.data = owner->array_value_views.data();
        out->values.byte_width = sizeof(ArrayValueView);
        out->values.offset = 0;
        FillValidityPointer(array, out);
    }

    void
    FillArrayOutput(const std::shared_ptr<arrow::Array>& array,
                    const std::shared_ptr<BatchOwner>& owner,
                    ColumnInterface::ScanBatch* out) const {
        if (column_->field_meta_.is_native_list_array()) {
            FillNativeListArrayOutput(array, owner, out);
            return;
        }
        // TODO(local-format): legacy ARRAY Scan normalizes native List and
        // Milvus-written Binary to the same protobuf-per-row representation.
        AssertInfo(array->type_id() == arrow::Type::BINARY,
                   "vortex array scan field {} expected normalized Arrow "
                   "binary, got {}",
                   column_->field_id_.get(),
                   array->type()->ToString());
        VortexColumn::ArrowStringLikeColumn serialized(array);
        const auto validity =
            column_->field_meta_.is_nullable() && array->null_count() > 0
                ? ValidityView::FromPacked(array->null_bitmap_data())
                      .Subview(array->offset())
                : ValidityView{};
        auto views = column_->BuildStringViewsFromArrow(
            serialized, std::make_pair(0, out->size));

        if (target_type_ == ColumnInterface::TargetType::ArrayValueView) {
            owner->array_values.resize(out->size);
            owner->array_value_views.resize(out->size);
            for (int64_t i = 0; i < out->size; ++i) {
                if (validity && !validity[i]) {
                    continue;
                }
                ScalarFieldProto proto;
                const auto& value = views[i];
                if (!proto.ParseFromArray(value.data(),
                                          static_cast<int>(value.size()))) {
                    ThrowInfo(
                        ErrorCode::DataFormatBroken,
                        "failed to parse vortex recursive array scan row {}",
                        out->row_id_start + i);
                }
                ValidateVortexArrayProto(proto, column_->field_meta_);
                owner->array_values[i] = ArrayValue(
                    proto, column_->field_meta_.get_array_type_schema());
                owner->array_value_views[i] = owner->array_values[i].View();
            }
            out->values.target_type =
                ColumnInterface::TargetType::ArrayValueView;
            out->values.data = owner->array_value_views.data();
            out->values.byte_width = sizeof(ArrayValueView);
        } else {
            owner->arrays.reserve(out->size);
            for (int64_t i = 0; i < out->size; ++i) {
                const auto valid = !validity || validity[i];
                if (!valid) {
                    owner->arrays.emplace_back();
                    continue;
                }
                ScalarFieldProto proto;
                const auto& value = views[i];
                if (!proto.ParseFromArray(value.data(),
                                          static_cast<int>(value.size()))) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "failed to parse vortex array scan row {}",
                              out->row_id_start + i);
                }
                ValidateVortexArrayProto(proto, column_->field_meta_);
                owner->arrays.emplace_back(
                    proto, column_->field_meta_.is_element_nullable());
            }

            owner->array_views.resize(out->size);
            for (int64_t i = 0; i < out->size; ++i) {
                if (validity && !validity[i]) {
                    continue;
                }
                auto& value = owner->arrays[i];
                owner->array_views[i] =
                    ArrayView(const_cast<char*>(value.data()),
                              value.length(),
                              value.byte_size(),
                              value.get_element_type(),
                              value.get_offsets_data(),
                              value.get_element_valid_data(),
                              value.is_element_nullable(),
                              value.has_invalid_element());
            }

            out->values.target_type = ColumnInterface::TargetType::ArrayView;
            out->values.data = owner->array_views.data();
            out->values.byte_width = sizeof(ArrayView);
        }
        out->values.offset = 0;

        FillValidityPointer(array, out);
    }

    void
    FillOutput(const std::shared_ptr<arrow::Array>& array,
               int64_t rows_to_return,
               ColumnInterface::ScanBatch* out) const {
        AssertInfo(array != nullptr,
                   "vortex data scan batch has no prepared Arrow array");
        auto owner = std::make_shared<BatchOwner>();
        if (result_owns_pin_) {
            owner->reader = reader_;
        }
        owner->array = array;
        out->row_id_start = row_id_start_;
        out->size = rows_to_return;
        if (mode_ == ColumnInterface::ScanReadMode::ValidityOnly) {
            FillValidityPointer(array, out);
        } else if (IsStringLikeScan()) {
            FillStringLikeOutput(array, owner, out);
        } else if (IsArrayScan()) {
            FillArrayOutput(array, owner, out);
        } else {
            FillDataPointer(array, owner, out);
            out->values.offset = 0;
            FillValidityPointer(array, out);
        }
        out->owner = std::move(owner);
    }

    const VortexColumn* column_;
    ColumnInterface::ScanReadMode mode_;
    ColumnInterface::TargetType target_type_;
    int64_t file_id_;
    int64_t row_id_start_;
    int64_t range_end_;
    PinWrapper<std::shared_ptr<arrow::RecordBatchReader>> reader_;
    bool result_owns_pin_;
};

class VortexScanCursor final : public ColumnInterface::ScanCursor {
 public:
    VortexScanCursor(const VortexColumn* column,
                     milvus::OpContext* op_ctx,
                     const ColumnInterface::ScanOptions& options)
        : column_(column),
          op_ctx_(op_ctx),
          output_(options.output),
          pin_policy_(options.pin_policy),
          filter_(options.filter),
          scan_pos_(options.start_offset) {
        AssertInfo(column_ != nullptr, "vortex scan column is null");
        // TODO(local-format): Vortex intentionally leaves options.prefetch
        // unused in the initial integration. Add it only for scan paths whose
        // previous behavior or benchmarks justify widening the pin window.
        AssertInfo(scan_pos_ >= 0 &&
                       scan_pos_ <= static_cast<int64_t>(column_->NumRows()),
                   "vortex scan start {} out of rows {}",
                   scan_pos_,
                   column_->NumRows());
        if (output_ == ColumnInterface::ScanOutput::Data) {
            AssertInfo(
                options.predicate == ColumnInterface::ScanPredicate::None,
                "vortex data scan does not accept a predicate");
            AssertInfo(
                options.target_type == ColumnInterface::TargetType::None ||
                    CanReadVortexAsTargetType(column_->field_meta_,
                                              options.target_type),
                "vortex scan target {} does not match column type {}",
                static_cast<int>(options.target_type),
                column_->data_type_);
            target_type_ = options.target_type;
            AssertInfo(
                filter_ == nullptr || filter_->Source() ==
                                          detail::ColumnFilter::MetricsSource::
                                              PreloadedStatistics,
                "vortex scan only supports filters backed by "
                "preloaded statistics");
        } else {
            AssertInfo(filter_ == nullptr,
                       "vortex row id scan does not accept a data filter");
            predicate_ = column_->BuildVortexPredicate(options);
            if (!predicate_.has_value()) {
                ThrowInfo(ErrorCode::Unsupported,
                          "unsupported vortex row id scan predicate for field "
                          "{} type {}",
                          column_->field_id_.get(),
                          static_cast<int>(column_->data_type_));
            }
        }
        if (pin_policy_ == ColumnInterface::ScanPinPolicy::AllCells) {
            const auto& planner = column_->Planner();
            all_cell_pins_.resize(planner.NumFiles());
            for (int64_t file_id = 0; file_id < planner.NumFiles(); ++file_id) {
                const auto rows = planner.FileRows(file_id);
                if (rows == 0) {
                    continue;
                }
                const auto start = planner.FileRow(file_id, 0);
                const auto plan =
                    column_->PlanRowRange(file_id, start, start + rows);
                all_cell_pins_[file_id] =
                    column_->PinPlanCells(op_ctx_, file_id, plan.cell_ids);
            }
        }
    }

    int64_t
    Position() const override {
        return scan_pos_;
    }

    void
    Seek(int64_t position) override {
        AssertInfo(position >= scan_pos_,
                   "vortex scan cannot seek backward from {} to {}",
                   scan_pos_,
                   position);
        AssertInfo(position <= static_cast<int64_t>(column_->NumRows()),
                   "vortex scan seek {} out of rows {}",
                   position,
                   column_->NumRows());
        if (position == scan_pos_) {
            return;
        }
        scan_pos_ = position;
        ResetCursorPin();
    }

    bool
    Next(int64_t length,
         ColumnInterface::ScanReadMode read_mode,
         ColumnInterface::ScanBatch* out) override {
        AssertInfo(out != nullptr, "vortex scan output batch is null");
        ResetScanBatchOutput(out);
        AssertInfo(
            length >= 0, "vortex scan length {} must be non-negative", length);
        if (length == 0 ||
            scan_pos_ == static_cast<int64_t>(column_->NumRows())) {
            ResetCursorPin();
            return false;
        }
        length = std::min(length,
                          static_cast<int64_t>(column_->NumRows()) - scan_pos_);

        const auto position = scan_pos_;
        if (output_ == ColumnInterface::ScanOutput::RowIds) {
            AssertInfo(
                read_mode == ColumnInterface::ScanReadMode::DataAndValidity,
                "vortex row id scan does not support validity-only mode");
            ReadRowIds(position, length, out);
            scan_pos_ = position + length;
            ResetCursorPin();
            return true;
        }

        AssertInfo(read_mode != ColumnInterface::ScanReadMode::ValidityOnly ||
                       column_->IsNullable(),
                   "validity-only scan requested for non-nullable column");
        return ReadData(position, length, read_mode, out);
    }

 private:
    VortexCellPin
    PinCells(int64_t chunk_id, const std::vector<uint64_t>& cell_ids) {
        if (pin_policy_ == ColumnInterface::ScanPinPolicy::AllCells) {
            return all_cell_pins_[chunk_id];
        }
        if (cursor_pin_ != nullptr && cursor_chunk_id_ == chunk_id &&
            cursor_cell_ids_ == cell_ids) {
            return cursor_pin_;
        }
        if (cursor_pin_ != nullptr) {
            ResetCursorPin();
        }
        return column_->PinPlanCells(op_ctx_, chunk_id, cell_ids);
    }

    bool
    ReadData(int64_t position,
             int64_t length,
             ColumnInterface::ScanReadMode mode,
             ColumnInterface::ScanBatch* out) {
        auto range_pos = position;
        auto range =
            column_->Planner().NextReaderRange(&range_pos, position + length);
        AssertInfo(range.has_value(),
                   "vortex data scan has no reader range at {}",
                   position);
        const auto data_skipped =
            mode == ColumnInterface::ScanReadMode::DataAndValidity &&
            filter_ != nullptr && ShouldSkipCell(range->chunk_id);
        if (data_skipped &&
            (!column_->IsNullable() || !filter_->SkippedValidityRequired())) {
            out->row_id_start = position;
            out->size = range->length;
            out->data_skipped = true;
            scan_pos_ = position + out->size;
            ResetCursorPin();
            return true;
        }

        // TODO(local-format): Bound physical Cell planning/pinning to the
        // returned Arrow batch instead of repeatedly pinning a shrinking file
        // suffix when callers request more rows than the reader returns.
        auto plan =
            column_->PlanRowRange(range->chunk_id,
                                  range->file_row_start,
                                  range->file_row_start + range->length);
        auto pin = PinCells(range->chunk_id, plan.cell_ids);
        // TODO(local-format): Vortex opens one range reader per Next() window
        // to preserve the current execution and pin lifetime. Reuse a reader
        // only after the cursor contract can guarantee it holds no decoded
        // data across windows and a benchmark shows the setup cost matters.
        auto reader = column_->OpenDataScanWithPlan(range->chunk_id, plan, pin);
        VortexDataBatchReader data_reader(
            column_,
            *range,
            data_skipped ? ColumnInterface::ScanReadMode::ValidityOnly : mode,
            target_type_,
            std::move(reader),
            pin_policy_ == ColumnInterface::ScanPinPolicy::ResultOwned);
        const auto returned = data_reader.Read(out);
        AssertInfo(returned && out->row_id_start == position && out->size > 0 &&
                       out->size <= length,
                   "invalid vortex data scan batch [{}, {}) for request "
                   "[{}, {})",
                   out->row_id_start,
                   out->row_id_start + out->size,
                   position,
                   position + length);
        out->data_skipped = data_skipped;
        scan_pos_ = position + out->size;
        RememberCursorPin(range->chunk_id, plan.cell_ids, pin);
        return true;
    }

    void
    ReadRowIds(int64_t position,
               int64_t length,
               ColumnInterface::ScanBatch* out) {
        AssertInfo(predicate_.has_value(),
                   "vortex row id scan has no predicate");
        std::vector<VortexRowIdScanSource> sources;
        auto range_pos = position;
        const auto scan_end = position + length;
        while (auto range =
                   column_->Planner().NextReaderRange(&range_pos, scan_end)) {
            const auto row_start = range->file_row_start;
            const auto row_end = row_start + range->length;
            auto matched_plan = column_->PlanRowRange(
                range->chunk_id, row_start, row_end, *predicate_);
            std::optional<milvus_storage::vortex::VortexPlan> validity_plan;
            auto cell_ids = matched_plan.cell_ids;
            if (column_->IsNullable()) {
                validity_plan =
                    column_->PlanRowRange(range->chunk_id, row_start, row_end);
                cell_ids = MergeCellIds(matched_plan.cell_ids,
                                        validity_plan->cell_ids);
            }
            auto pin =
                column_->PinPlanCells(op_ctx_, range->chunk_id, cell_ids);
            auto matched_reader = column_->OpenRowIdScanWithPlan(
                range->chunk_id, matched_plan, pin);
            std::optional<PinWrapper<std::shared_ptr<arrow::RecordBatchReader>>>
                validity_reader;
            if (validity_plan.has_value()) {
                validity_reader = column_->OpenDataScanWithPlan(
                    range->chunk_id, *validity_plan, pin);
            }
            sources.emplace_back(VortexRowIdScanSource{
                *range, std::move(matched_reader), std::move(validity_reader)});
            range_pos = range->range_end;
        }
        VortexRowIdScanCursor reader(
            column_, position, length, std::move(sources));
        auto validity = std::make_shared<TargetBitmap>();
        bool has_invalid = false;
        ColumnInterface::ScanBatch batch;
        while (reader.NextBatch(std::max<int64_t>(length, 1), &batch)) {
            for (int64_t i = 0; i < batch.size; ++i) {
                AppendRowIdPayloadEntry(out,
                                        validity.get(),
                                        &has_invalid,
                                        batch.row_ids[i],
                                        !batch.validity || batch.validity[i]);
            }
        }
        AssertInfo(reader.Position() == scan_end,
                   "vortex row id scan ended at {}, expected {}",
                   reader.Position(),
                   scan_end);
        FinalizeRowIdPayloadOutput(out, std::move(validity), has_invalid);
    }

    void
    RememberCursorPin(int64_t chunk_id,
                      const std::vector<uint64_t>& cell_ids,
                      const VortexCellPin& pin) {
        if (pin_policy_ != ColumnInterface::ScanPinPolicy::CursorOwned) {
            ResetCursorPin();
            return;
        }
        cursor_chunk_id_ = chunk_id;
        cursor_cell_ids_ = cell_ids;
        cursor_pin_ = pin;
    }

    void
    ResetCursorPin() {
        cursor_pin_.reset();
        cursor_chunk_id_ = -1;
        cursor_cell_ids_.clear();
    }

    bool
    ShouldSkipCell(int64_t cell_id) {
        AssertInfo(filter_ != nullptr,
                   "vortex scan has no filter for Cell {}",
                   cell_id);
        if (filter_cell_id_ != cell_id) {
            filter_cell_id_ = cell_id;
            filter_cell_skipped_ = filter_->CanSkipPhysicalCell(cell_id);
        }
        return filter_cell_skipped_;
    }

    const VortexColumn* column_;
    milvus::OpContext* op_ctx_;
    ColumnInterface::ScanOutput output_;
    ColumnInterface::TargetType target_type_{ColumnInterface::TargetType::None};
    ColumnInterface::ScanPinPolicy pin_policy_;
    detail::ColumnFilterPtr filter_;
    std::optional<std::string> predicate_;
    int64_t scan_pos_{0};
    std::vector<VortexCellPin> all_cell_pins_;
    VortexCellPin cursor_pin_;
    int64_t cursor_chunk_id_{-1};
    std::vector<uint64_t> cursor_cell_ids_;
    int64_t filter_cell_id_{-1};
    bool filter_cell_skipped_{false};
};

VortexColumn::VortexColumn(
    FieldId field_id,
    FieldMeta field_meta,
    std::string field_name,
    std::shared_ptr<const milvus_storage::api::Properties> properties,
    std::shared_ptr<VortexColumnGroup> column_group,
    std::optional<size_t> data_byte_size,
    bool from_struct_parent)
    : field_id_(field_id),
      field_meta_(std::move(field_meta)),
      data_type_(field_meta_.get_data_type()),
      field_name_(std::move(field_name)) {
    AssertInfo(!IsVectorDataType(data_type_),
               "vortex local_format does not support vector field {}",
               field_id_.get());
    AssertInfo(!field_name_.empty(),
               "vortex physical field name is empty for field {}",
               field_id_.get());
    AssertInfo(properties != nullptr, "vortex properties is null");
    AssertInfo(column_group != nullptr, "vortex column group is null");
    if (from_struct_parent) {
        auto path = ParseStructSubFieldPath(field_meta_.get_external_field());
        AssertInfo(
            data_type_ == DataType::ARRAY && path && path->first == field_name_,
            "missing Struct child binding for field {} in {}",
            field_id_.get(),
            field_name_);
        struct_child_ = std::move(path->second);
    }

    local_format_properties_ = MakeVortexReaderProperties(properties);
    column_group_ = std::move(column_group);
    data_byte_size_ = data_byte_size.value_or(column_group_->file_size());

    const auto& group_files = column_group_->files();
    files_.reserve(group_files.size());
    for (const auto& group_file : group_files) {
        files_.emplace_back(BuildFileState(group_file));
    }
}

VortexColumn::~VortexColumn() = default;

const VortexColumn::PlannerState&
VortexColumn::Planner() const {
    std::call_once(planner_once_, [this]() {
        planner_ = std::make_unique<PlannerState>(column_group_, field_name_);
    });
    return *planner_;
}

void
VortexColumn::ManualEvictCache() const {
    if (!IsInMultiFieldColumnGroup()) {
        column_group_->ManualEvictCache();
    }
}

void
VortexColumn::CancelWarmup() {
    if (!IsInMultiFieldColumnGroup()) {
        column_group_->CancelWarmup();
    }
}

bool
VortexColumn::IsInMultiFieldColumnGroup() const {
    return column_group_->num_fields() > 1;
}

bool
VortexColumn::IsNullable() const {
    return field_meta_.is_nullable();
}

size_t
VortexColumn::NumRows() const {
    return Planner().NumRows();
}

int64_t
VortexColumn::num_chunks() const {
    return Planner().NumFiles();
}

size_t
VortexColumn::DataByteSize() const {
    // Vortex keeps the file representation and decodes on access, so this is
    // the attributed physical file size rather than decoded memory size.
    // TODO(local-format): Add a separate per-field decoded logical-size
    // estimate when storage metadata provides one; do not change this physical
    // file-size accounting contract to serve result-size estimation.
    return data_byte_size_;
}

int64_t
VortexColumn::chunk_row_nums(int64_t chunk_id) const {
    CheckChunkId(chunk_id);
    return Planner().FileRows(chunk_id);
}

PinWrapper<const char*>
VortexColumn::DataOfChunk(milvus::OpContext* op_ctx, int chunk_id) const {
    auto chunk = MaterializeChunk(op_ctx, chunk_id);
    return PinWrapper<const char*>(chunk, chunk->Data());
}

bool
VortexColumn::IsValid(milvus::OpContext* op_ctx, size_t offset) const {
    if (!field_meta_.is_nullable()) {
        return true;
    }
    const auto segment_offset = static_cast<int64_t>(offset);
    bool valid = false;
    BulkIsValid(
        op_ctx,
        [&valid](bool is_valid, size_t) { valid = is_valid; },
        &segment_offset,
        1);
    return valid;
}

void
VortexColumn::BulkIsValid(milvus::OpContext* op_ctx,
                          std::function<void(bool, size_t)> fn,
                          const int64_t* offsets,
                          int64_t count) const {
    if (!field_meta_.is_nullable()) {
        if (offsets == nullptr) {
            const auto num_rows = Planner().NumRows();
            for (int64_t i = 0; i < num_rows; ++i) {
                fn(true, i);
            }
        } else {
            for (int64_t i = 0; i < count; ++i) {
                fn(true, i);
            }
        }
        return;
    }

    if (offsets == nullptr) {
        auto cursor =
            Scan(op_ctx,
                 ScanOptions::ForData(
                     0, TargetType::None, ScanPinPolicy::CursorOwned));
        ScanBatch batch;
        while (cursor->Next(NumRows() - cursor->Position(),
                            ScanReadMode::ValidityOnly,
                            &batch)) {
            for (int64_t i = 0; i < batch.size; ++i) {
                fn(!batch.validity || batch.validity[i],
                   batch.row_id_start + i);
            }
        }
        return;
    }

    auto [chunk_ids, offsets_in_chunk] = GetChunkIDsByOffsets(offsets, count);
    const auto& planner = Planner();
    std::unordered_map<int64_t, std::vector<int64_t>> indices_by_chunk;
    indices_by_chunk.reserve(
        std::min(chunk_ids.size(), static_cast<size_t>(num_chunks())));
    for (int64_t i = 0; i < count; ++i) {
        indices_by_chunk[chunk_ids[i]].emplace_back(i);
    }

    for (auto& [chunk_id, indices] : indices_by_chunk) {
        std::sort(
            indices.begin(), indices.end(), [&](int64_t left, int64_t right) {
                return std::tie(offsets_in_chunk[left], left) <
                       std::tie(offsets_in_chunk[right], right);
            });
        std::vector<int64_t> unique_offsets;
        std::vector<size_t> original_position_ends;
        unique_offsets.reserve(indices.size());
        original_position_ends.reserve(indices.size());
        for (size_t position = 0; position < indices.size(); ++position) {
            const auto index = indices[position];
            const auto file_row =
                planner.FileRow(chunk_id, offsets_in_chunk[index]);
            if (unique_offsets.empty() || unique_offsets.back() != file_row) {
                unique_offsets.emplace_back(file_row);
                original_position_ends.emplace_back();
            }
            original_position_ends.back() = position + 1;
        }

        auto table = TakeArrowFromFile(op_ctx, chunk_id, unique_offsets);
        AssertInfo(
            table->num_rows() == static_cast<int64_t>(unique_offsets.size()),
            "vortex validity take returned {} rows, expected {}",
            table->num_rows(),
            unique_offsets.size());
        int64_t unique_index = 0;
        for (const auto& array : table->column(0)->chunks()) {
            for (int64_t i = 0; i < array->length(); ++i) {
                const auto valid = array->IsValid(i);
                const auto position_start =
                    unique_index == 0
                        ? 0
                        : original_position_ends[unique_index - 1];
                const auto position_end = original_position_ends[unique_index];
                for (auto position = position_start; position < position_end;
                     ++position) {
                    fn(valid, indices[position]);
                }
                ++unique_index;
            }
        }
    }
}

void
VortexColumn::PrefetchChunks(milvus::OpContext* op_ctx,
                             const std::vector<int64_t>& chunk_ids) const {
    for (auto chunk_id : chunk_ids) {
        CheckChunkId(chunk_id);
        const auto start = Planner().FileRow(chunk_id, 0);
        const auto plan =
            PlanRowRange(chunk_id, start, start + Planner().FileRows(chunk_id));
        column_group_->PinCells(op_ctx, chunk_id, plan.cell_ids);
    }
}

bool
VortexColumn::CellsLoaded(const int64_t* offsets, int64_t count) const {
    if (count == 0) {
        return true;
    }
    AssertInfo(offsets != nullptr,
               "vortex cache check requires explicit row offsets");

    std::unordered_map<int64_t, std::vector<int64_t>> offsets_by_chunk;
    for (int64_t i = 0; i < count; ++i) {
        auto [chunk_id, chunk_offset] = GetChunkIDByOffset(offsets[i]);
        offsets_by_chunk[chunk_id].emplace_back(
            Planner().FileRow(chunk_id, chunk_offset));
    }

    for (auto& [chunk_id, chunk_offsets] : offsets_by_chunk) {
        std::sort(chunk_offsets.begin(), chunk_offsets.end());
        chunk_offsets.erase(
            std::unique(chunk_offsets.begin(), chunk_offsets.end()),
            chunk_offsets.end());

        auto plan = PlanOffsets(chunk_id, chunk_offsets);
        if (!column_group_->CellsLoaded(chunk_id, plan.cell_ids)) {
            return false;
        }
    }
    return true;
}

PinWrapper<SpanBase>
VortexColumn::Span(milvus::OpContext* op_ctx, int64_t chunk_id) const {
    if (!IsChunkedColumnDataType(data_type_)) {
        ThrowInfo(ErrorCode::Unsupported,
                  "VortexColumn::Span only supports fixed-width scalar "
                  "fields");
    }
    auto chunk = MaterializeChunk(op_ctx, chunk_id);
    auto span = static_cast<FixedWidthChunk*>(chunk.get())->Span();
    return PinWrapper<SpanBase>(chunk, span);
}

PinWrapper<std::pair<std::vector<std::string_view>, ValidityView>>
VortexColumn::StringViews(
    milvus::OpContext* op_ctx,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    if (!IsChunkedVariableColumnDataType(data_type_)) {
        ThrowInfo(ErrorCode::Unsupported,
                  "VortexColumn::StringViews only supports variable fields");
    }
    if (!SupportsDirectDataScan(chunk_id)) {
        auto chunk = MaterializeChunk(op_ctx, chunk_id, offset_len);
        auto views =
            static_cast<StringChunk*>(chunk.get())->StringViews(std::nullopt);
        return PinWrapper<
            std::pair<std::vector<std::string_view>, ValidityView>>(
            chunk, std::move(views));
    }
    auto [holder, views] =
        ScanStringLikeViewsFromFile(op_ctx, chunk_id, offset_len);
    return PinWrapper<std::pair<std::vector<std::string_view>, ValidityView>>(
        std::move(holder), std::move(views));
}

PinWrapper<std::pair<std::vector<ArrayView>, ValidityView>>
VortexColumn::ArrayViews(
    milvus::OpContext* op_ctx,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    if (!IsChunkedArrayColumnDataType(data_type_)) {
        ThrowInfo(ErrorCode::Unsupported,
                  "VortexColumn::ArrayViews only supports array fields");
    }
    if (field_meta_.is_native_list_array()) {
        RejectNullableArrayElements();
        ThrowInfo(ErrorCode::Unsupported,
                  "legacy ArrayViews API does not support nested ARRAY");
    }
    auto chunk = MaterializeChunk(op_ctx, chunk_id, offset_len);
    auto views = static_cast<ArrayChunk*>(chunk.get())->Views({});
    return PinWrapper<std::pair<std::vector<ArrayView>, ValidityView>>(
        chunk, std::move(views));
}

PinWrapper<std::pair<std::vector<ArrayValueView>, ValidityView>>
VortexColumn::ArrayValueViews(
    milvus::OpContext* op_ctx,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    if (!IsChunkedArrayColumnDataType(data_type_) ||
        !field_meta_.is_native_list_array()) {
        ThrowInfo(ErrorCode::Unsupported,
                  "VortexColumn::ArrayValueViews only supports native-list "
                  "ARRAY fields");
    }
    auto chunk = MaterializeChunk(op_ctx, chunk_id, offset_len);
    auto* array_chunk = dynamic_cast<ColumnarArrayChunk*>(chunk.get());
    AssertInfo(array_chunk != nullptr,
               "vortex native-list ARRAY chunk {} must use ColumnarArrayChunk",
               chunk_id);
    auto views = array_chunk->Views();
    return PinWrapper<std::pair<std::vector<ArrayValueView>, ValidityView>>(
        chunk, std::move(views));
}

PinWrapper<std::pair<std::vector<VectorArrayView>, ValidityView>>
VortexColumn::VectorArrayViews(
    milvus::OpContext*,
    int64_t,
    std::optional<std::pair<int64_t, int64_t>>) const {
    // TODO(local-format): Vortex storage supports List<FixedSizeBinary>, but
    // vector fields are outside the initial Vortex local-format scope. Add
    // VECTOR_ARRAY together with the native ARRAY representation work.
    ThrowInfo(ErrorCode::Unsupported,
              "VortexColumn does not support vector array fields");
}

PinWrapper<const size_t*>
VortexColumn::VectorArrayOffsets(milvus::OpContext*, int64_t) const {
    ThrowInfo(ErrorCode::Unsupported,
              "VortexColumn does not support vector array fields");
}

PinWrapper<std::pair<std::vector<std::string_view>, FixedVector<bool>>>
VortexColumn::StringViewsByOffsets(milvus::OpContext* op_ctx,
                                   int64_t chunk_id,
                                   const FixedVector<int32_t>& offsets) const {
    if (!IsChunkedVariableColumnDataType(data_type_)) {
        ThrowInfo(ErrorCode::Unsupported,
                  "VortexColumn::StringViewsByOffsets only supports "
                  "variable fields");
    }
    CheckChunkId(chunk_id);
    std::pair<std::vector<std::string_view>, FixedVector<bool>> views;
    views.first.resize(offsets.size());
    views.second.resize(offsets.size());
    if (offsets.empty()) {
        return PinWrapper<
            std::pair<std::vector<std::string_view>, FixedVector<bool>>>(
            std::move(views));
    }

    std::vector<int64_t> global_offsets(offsets.size());
    const auto chunk_start = Planner().FileStart(chunk_id);
    const auto chunk_rows = Planner().FileRows(chunk_id);
    for (size_t i = 0; i < offsets.size(); ++i) {
        const auto offset = offsets[i];
        AssertInfo(offset >= 0 && offset < chunk_rows,
                   "vortex chunk-local offset {} out of chunk {} rows {}",
                   offset,
                   chunk_id,
                   chunk_rows);
        global_offsets[i] = chunk_start + offset;
    }

    const auto target_type = data_type_ == DataType::JSON
                                 ? TargetType::Json
                                 : TargetType::StringView;
    auto take = Take(op_ctx,
                     TakeOptions{OffsetView::From(global_offsets.data(),
                                                  global_offsets.size()),
                                 target_type});
    AssertInfo(take != nullptr,
               "vortex string view take is unsupported for type {}",
               data_type_);
    AssertInfo(take->Size() == static_cast<int64_t>(offsets.size()),
               "vortex string view take returned {} rows, expected {}",
               take->Size(),
               offsets.size());
    if (data_type_ == DataType::JSON) {
        auto owned = take->GetOwn();
        const auto* values = owned.values.data_as<Json>();
        for (size_t i = 0; i < offsets.size(); ++i) {
            const auto valid = !owned.validity || owned.validity[i];
            if (valid) {
                views.first[i] = std::string_view(values[i]);
            }
            views.second[i] = valid;
        }
        return PinWrapper<
            std::pair<std::vector<std::string_view>, FixedVector<bool>>>(
            std::move(owned.owner), std::move(views));
    } else {
        const auto items = take->Access<std::string_view>();
        for (size_t i = 0; i < offsets.size(); ++i) {
            const auto item = items[i];
            if (item.value.has_value()) {
                views.first[i] = *item.value;
            }
            views.second[i] = item.is_valid;
        }
    }
    auto owned = take->GetOwn();
    return PinWrapper<
        std::pair<std::vector<std::string_view>, FixedVector<bool>>>(
        std::move(owned.owner), std::move(views));
}

PinWrapper<std::pair<std::vector<ArrayView>, FixedVector<bool>>>
VortexColumn::ArrayViewsByOffsets(milvus::OpContext* op_ctx,
                                  int64_t chunk_id,
                                  const FixedVector<int32_t>& offsets) const {
    if (!IsChunkedArrayColumnDataType(data_type_)) {
        ThrowInfo(ErrorCode::Unsupported,
                  "VortexColumn::ArrayViewsByOffsets only supports array "
                  "fields");
    }
    if (field_meta_.is_native_list_array()) {
        RejectNullableArrayElements();
        ThrowInfo(
            ErrorCode::Unsupported,
            "legacy ArrayViewsByOffsets API does not support nested ARRAY");
    }
    CheckChunkId(chunk_id);
    std::pair<std::vector<ArrayView>, FixedVector<bool>> views;
    views.first.resize(offsets.size());
    views.second.resize(offsets.size());
    if (offsets.empty()) {
        return PinWrapper<std::pair<std::vector<ArrayView>, FixedVector<bool>>>(
            std::move(views));
    }

    std::vector<int64_t> global_offsets(offsets.size());
    const auto chunk_start = Planner().FileStart(chunk_id);
    const auto chunk_rows = Planner().FileRows(chunk_id);
    for (size_t i = 0; i < offsets.size(); ++i) {
        const auto offset = offsets[i];
        AssertInfo(offset >= 0 && offset < chunk_rows,
                   "vortex chunk-local offset {} out of chunk {} rows {}",
                   offset,
                   chunk_id,
                   chunk_rows);
        global_offsets[i] = chunk_start + offset;
    }

    auto take = Take(op_ctx,
                     TakeOptions{OffsetView::From(global_offsets.data(),
                                                  global_offsets.size()),
                                 TargetType::ArrayView});
    AssertInfo(take != nullptr, "vortex array view take is unsupported");
    AssertInfo(take->Size() == static_cast<int64_t>(offsets.size()),
               "vortex array view take returned {} rows, expected {}",
               take->Size(),
               offsets.size());
    const auto items = take->Access<ArrayView>();
    for (size_t i = 0; i < offsets.size(); ++i) {
        const auto item = items[i];
        if (item.value.has_value()) {
            views.first[i] = *item.value;
        }
        views.second[i] = item.is_valid;
    }
    auto owned = take->GetOwn();
    return PinWrapper<std::pair<std::vector<ArrayView>, FixedVector<bool>>>(
        std::move(owned.owner), std::move(views));
}

PinWrapper<std::pair<std::vector<ArrayValueView>, FixedVector<bool>>>
VortexColumn::ArrayValueViewsByOffsets(
    milvus::OpContext* op_ctx,
    int64_t chunk_id,
    const FixedVector<int32_t>& offsets) const {
    if (!IsChunkedArrayColumnDataType(data_type_) ||
        !field_meta_.is_native_list_array()) {
        ThrowInfo(ErrorCode::Unsupported,
                  "VortexColumn::ArrayValueViewsByOffsets only supports "
                  "native-list ARRAY fields");
    }
    CheckChunkId(chunk_id);
    std::pair<std::vector<ArrayValueView>, FixedVector<bool>> views;
    views.first.resize(offsets.size());
    views.second.resize(offsets.size());
    if (offsets.empty()) {
        return PinWrapper<
            std::pair<std::vector<ArrayValueView>, FixedVector<bool>>>(
            std::move(views));
    }

    std::vector<int64_t> global_offsets(offsets.size());
    const auto chunk_start = Planner().FileStart(chunk_id);
    const auto chunk_rows = Planner().FileRows(chunk_id);
    for (size_t i = 0; i < offsets.size(); ++i) {
        const auto offset = offsets[i];
        AssertInfo(offset >= 0 && offset < chunk_rows,
                   "vortex chunk-local offset {} out of chunk {} rows {}",
                   offset,
                   chunk_id,
                   chunk_rows);
        global_offsets[i] = chunk_start + offset;
    }

    auto take = Take(op_ctx,
                     TakeOptions{OffsetView::From(global_offsets.data(),
                                                  global_offsets.size()),
                                 TargetType::ArrayValueView});
    AssertInfo(take != nullptr,
               "vortex recursive array view take is unsupported");
    AssertInfo(take->Size() == static_cast<int64_t>(offsets.size()),
               "vortex recursive array view take returned {} rows, expected "
               "{}",
               take->Size(),
               offsets.size());
    const auto items = take->Access<ArrayValueView>();
    for (size_t i = 0; i < offsets.size(); ++i) {
        const auto item = items[i];
        if (item.value.has_value()) {
            views.first[i] = *item.value;
        }
        views.second[i] = item.is_valid;
    }
    auto owned = take->GetOwn();
    return PinWrapper<
        std::pair<std::vector<ArrayValueView>, FixedVector<bool>>>(
        std::move(owned.owner), std::move(views));
}

std::pair<size_t, size_t>
VortexColumn::GetChunkIDByOffset(int64_t offset) const {
    const auto [file_id, file_offset] = Planner().Locate(offset);
    return {static_cast<size_t>(file_id), static_cast<size_t>(file_offset)};
}

std::pair<std::vector<milvus::cachinglayer::cid_t>, std::vector<int64_t>>
VortexColumn::GetChunkIDsByOffsets(const int64_t* offsets,
                                   int64_t count) const {
    AssertInfo(count >= 0, "offset count must be non-negative, got {}", count);
    AssertInfo(count == 0 || offsets != nullptr,
               "offsets are null with count {}",
               count);
    std::vector<milvus::cachinglayer::cid_t> cell_ids;
    std::vector<int64_t> cell_offsets;
    cell_ids.reserve(count);
    cell_offsets.reserve(count);
    const auto& planner = Planner();
    for (int64_t i = 0; i < count; ++i) {
        const auto [file_id, file_offset] = planner.Locate(offsets[i]);
        cell_ids.emplace_back(
            static_cast<milvus::cachinglayer::cid_t>(file_id));
        cell_offsets.emplace_back(file_offset);
    }
    return {std::move(cell_ids), std::move(cell_offsets)};
}

PinWrapper<Chunk*>
VortexColumn::GetChunk(milvus::OpContext*, int64_t) const {
    ThrowInfo(ErrorCode::Unsupported,
              "VortexColumn::GetChunk is disabled because it "
              "materializes Vortex data; use column view/bulk APIs instead");
}

std::vector<PinWrapper<Chunk*>>
VortexColumn::GetAllChunks(milvus::OpContext*) const {
    ThrowInfo(ErrorCode::Unsupported,
              "VortexColumn::GetAllChunks is disabled because it "
              "materializes Vortex data; use column view/bulk APIs instead");
}

void
VortexColumn::ApplyValidDataInChunk(milvus::OpContext* op_ctx,
                                    int64_t chunk_id,
                                    int64_t offset,
                                    int64_t size,
                                    TargetBitmapView valid_result) const {
    if (!IsNullable() || size == 0) {
        return;
    }

    CheckChunkId(chunk_id);
    const auto chunk_rows = Planner().FileRows(chunk_id);
    AssertInfo(offset >= 0 && size >= 0 && offset + size <= chunk_rows,
               "vortex valid-data range [{}, {}) out of chunk rows {}",
               offset,
               offset + size,
               chunk_rows);

    const auto global_start = Planner().FileStart(chunk_id) + offset;
    auto cursor =
        Scan(op_ctx, ScanOptions::ForData(global_start, TargetType::None));
    AssertInfo(cursor != nullptr,
               "failed to create vortex validity scan for field {} chunk {}",
               field_id_.get(),
               chunk_id);

    int64_t processed = 0;
    while (processed < size) {
        ScanBatch batch;
        const auto returned =
            cursor->Next(size - processed, ScanReadMode::ValidityOnly, &batch);
        AssertInfo(returned,
                   "vortex validity scan ended after {} of {} rows",
                   processed,
                   size);
        AssertInfo(batch.row_id_start == global_start + processed,
                   "vortex validity scan returned row {} after processing {} "
                   "rows from {}",
                   batch.row_id_start,
                   processed,
                   global_start);
        AssertInfo(batch.size > 0 && processed + batch.size <= size,
                   "vortex validity scan returned invalid batch size {}, "
                   "processed {}, expected {}",
                   batch.size,
                   processed,
                   size);
        for (int64_t i = 0; i < batch.size; ++i) {
            if (batch.validity && !batch.validity[i]) {
                valid_result[processed + i] = false;
            }
        }
        processed += batch.size;
    }
    AssertInfo(processed == size,
               "vortex validity scan returned {} rows, expected {}",
               processed,
               size);
}

int64_t
VortexColumn::GetNumRowsUntilChunk(int64_t chunk_id) const {
    return Planner().FileStart(chunk_id);
}

const std::vector<int64_t>&
VortexColumn::GetNumRowsUntilChunk() const {
    return Planner().FileBoundaries();
}

void
VortexColumn::BulkValueAt(milvus::OpContext* op_ctx,
                          std::function<void(const char*, size_t)> fn,
                          const int64_t* offsets,
                          int64_t count) {
    if (count == 0) {
        return;
    }
    const auto target_type = PrimitiveTargetType(data_type_);
    auto take = Take(
        op_ctx, TakeOptions{OffsetView::From(offsets, count), target_type});
    AssertInfo(take != nullptr,
               "vortex bulk value take is unsupported for type {}",
               data_type_);
    AssertInfo(take->Size() == count,
               "vortex bulk value take returned {} rows, expected {}",
               take->Size(),
               count);
    auto owned = take->GetOwn();
    AssertInfo(owned.values.target_type == target_type,
               "vortex bulk value expected target {}, got {}",
               static_cast<int>(target_type),
               static_cast<int>(owned.values.target_type));
    const auto* data = static_cast<const char*>(owned.values.data);
    for (int64_t i = 0; i < count; ++i) {
        fn(data + (owned.values.offset + i) * owned.values.byte_width, i);
    }
}

std::shared_ptr<arrow::Schema>
VortexColumn::MakeProjectedArrowSchema(
    const std::shared_ptr<arrow::Schema>& schema,
    const std::string& field_name) {
    AssertInfo(schema != nullptr,
               "vortex projected schema requires a non-null file schema");
    auto field = schema->GetFieldByName(field_name);
    AssertInfo(field != nullptr,
               "vortex file schema does not contain field {}",
               field_name);
    return arrow::schema({field});
}

std::optional<std::string>
VortexColumn::VortexCompareOp(proto::plan::OpType op_type) {
    switch (op_type) {
        case proto::plan::OpType::GreaterThan:
            return ">";
        case proto::plan::OpType::GreaterEqual:
            return ">=";
        case proto::plan::OpType::LessThan:
            return "<";
        case proto::plan::OpType::LessEqual:
            return "<=";
        case proto::plan::OpType::Equal:
            return "=";
        case proto::plan::OpType::NotEqual:
            return "!=";
        default:
            return std::nullopt;
    }
}

std::string
VortexColumn::QuoteSqlIdentifier(std::string_view value) {
    std::string out;
    out.reserve(value.size() + 2);
    out.push_back('"');
    for (auto ch : value) {
        if (ch == '"') {
            out.push_back('"');
        }
        out.push_back(ch);
    }
    out.push_back('"');
    return out;
}

std::string
VortexColumn::QuoteSqlStringLiteral(std::string_view value) {
    std::string out;
    out.reserve(value.size() + 2);
    out.push_back('\'');
    for (auto ch : value) {
        if (ch == '\'') {
            out.push_back('\'');
        }
        out.push_back(ch);
    }
    out.push_back('\'');
    return out;
}

std::optional<std::string>
VortexColumn::VortexLiteral(DataType data_type,
                            const proto::plan::GenericValue& value) {
    if ((data_type != DataType::STRING && data_type != DataType::VARCHAR) ||
        value.val_case() != proto::plan::GenericValue::kStringVal) {
        return std::nullopt;
    }
    return QuoteSqlStringLiteral(value.string_val());
}

std::optional<std::string>
VortexColumn::BuildVortexPredicate(const ScanOptions& options) const {
    const auto field = QuoteSqlIdentifier(field_name_);
    switch (options.predicate) {
        case ScanPredicate::Unary: {
            auto op = VortexCompareOp(options.op_type);
            auto value = VortexLiteral(data_type_, options.value);
            if (!op.has_value() || !value.has_value()) {
                return std::nullopt;
            }
            return field + " " + *op + " " + *value;
        }
        case ScanPredicate::BinaryRange: {
            auto lower = VortexLiteral(data_type_, options.lower_value);
            auto upper = VortexLiteral(data_type_, options.upper_value);
            if (!lower.has_value() || !upper.has_value()) {
                return std::nullopt;
            }
            return field + (options.lower_inclusive ? " >= " : " > ") + *lower +
                   " AND " + field +
                   (options.upper_inclusive ? " <= " : " < ") + *upper;
        }
        default:
            return std::nullopt;
    }
}

bool
VortexColumn::SupportsScanPushdown(const ScanOptions& options) const {
    switch (data_type_) {
        case DataType::STRING:
        case DataType::VARCHAR:
            break;
        default:
            return false;
    }

    return options.output == ScanOutput::RowIds &&
           options.pin_policy != ScanPinPolicy::AllCells &&
           options.predicate != ScanPredicate::None &&
           BuildVortexPredicate(options).has_value();
}

std::shared_ptr<const milvus_storage::api::Properties>
VortexColumn::MakeVortexReaderProperties(
    const std::shared_ptr<const milvus_storage::api::Properties>& properties) {
    auto reader_properties =
        std::make_shared<milvus_storage::api::Properties>(*properties);
    (*reader_properties)[PROPERTY_READER_VORTEX_SPLIT_ROW_INDICES] =
        std::string("true");
    return reader_properties;
}

std::shared_ptr<milvus_storage::vortex::VortexFormatReader>
VortexColumn::BuildFileReader(
    const VortexColumnGroup::FileState& group_file) const {
    auto projected_arrow_schema = MakeProjectedArrowSchema(
        group_file.footer_reader->file_schema(), field_name_);
    auto reader = std::make_shared<milvus_storage::vortex::VortexFormatReader>(
        group_file.sparse_fs,
        projected_arrow_schema,
        group_file.sparse_path,
        local_format_properties_,
        std::vector<std::string>{field_name_},
        group_file.footer_reader->file_size(),
        group_file.footer_reader->footer_size());
    auto status = reader->open();
    if (!status.ok()) {
        ThrowVortexStatus(
            status,
            ErrorCode::DataFormatBroken,
            fmt::format("failed to open vortex data reader for file {}",
                        group_file.path));
    }
    return reader;
}

VortexColumn::FileState
VortexColumn::BuildFileState(
    const VortexColumnGroup::FileState& group_file) const {
    FileState state;
    const auto file_schema = group_file.footer_reader->file_schema();
    if (file_schema == nullptr) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vortex file {} has no Arrow schema",
                  group_file.path);
    }
    const auto arrow_field = file_schema->GetFieldByName(field_name_);
    if (arrow_field == nullptr) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vortex file {} does not contain field {}",
                  group_file.path,
                  field_name_);
    }
    auto source_type = arrow_field->type();
    if (!struct_child_.empty()) {
        const auto* parent = StructValuesType(*source_type);
        const auto child =
            parent ? parent->GetFieldByName(struct_child_) : nullptr;
        if (!child) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "vortex file {} expected Struct {} with child {}, got {}",
                      group_file.path,
                      field_name_,
                      struct_child_,
                      arrow_field->type()->ToString());
        }
        // Raw projects either parent layout to one List of child values per row.
        source_type = arrow::list(child->type());
    }
    const auto compatibility =
        GetVortexArrowTypeCompatibility(data_type_, source_type);
    const bool is_list = IsArrowVariableListType(source_type->id());
    if (!compatibility.compatible ||
        (field_meta_.is_native_list_array() && !is_list)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vortex file {} field {} type {} is incompatible with "
                  "Arrow {}",
                  group_file.path,
                  field_id_.get(),
                  data_type_,
                  arrow_field->type()->ToString());
    }
    if (data_type_ == DataType::ARRAY && is_list) {
        auto element = source_type->field(0)->type();
        auto expected = field_meta_.get_element_type();
        if (field_meta_.is_nested_array()) {
            const auto* node =
                &field_meta_.get_array_type_schema().array_element();
            while (node->has_array_element()) {
                if (!IsArrowVariableListType(element->id())) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "vortex file {} ARRAY field {} expected a list "
                              "child, got {}",
                              group_file.path,
                              field_meta_.get_name().get(),
                              element->ToString());
                }
                element = element->field(0)->type();
                node = &node->array_element();
            }
            expected = DataType(node->leaf_type());
        }
        if (!storage::IsCompatibleArrayElementArrowType(element, expected)) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "vortex file {} field {} ({}) ARRAY element type {} is "
                      "incompatible with {}",
                      group_file.path,
                      field_id_.get(),
                      field_meta_.get_name().get(),
                      element->ToString(),
                      expected);
        }
    }
    state.direct_data_scan = compatibility.direct_data_scan;
    return state;
}

void
VortexColumn::ValidateSourceArray(
    const std::shared_ptr<arrow::Array>& array) const {
    if (struct_child_.empty()) {
        ValidateVortexArrowArray(
            field_id_, data_type_, IsNullable(), array, false);
        return;
    }
    // The footer validated the selected child. For validity-only reads the
    // parent row bitmap is already the answer; do not materialize the child.
    if (!array || !StructValuesType(*array->type()) ||
        (!IsNullable() && array->null_count() != 0)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "invalid vortex Struct source {} for field {}[{}]",
                  array ? array->type()->ToString() : "<null>",
                  field_name_,
                  struct_child_);
    }
}

bool
VortexColumn::SupportsDirectDataScan(int64_t file_id) const {
    AssertInfo(file_id >= 0 && file_id < static_cast<int64_t>(files_.size()),
               "vortex file {} out of range {}",
               file_id,
               files_.size());
    return files_[file_id].direct_data_scan;
}

std::vector<std::string_view>
VortexColumn::BuildStringViewsFromArrow(
    const ArrowStringLikeColumn& column,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    int64_t start = 0;
    int64_t length = column.length();
    if (offset_len.has_value()) {
        start = offset_len->first;
        length = offset_len->second;
        AssertInfo(
            start >= 0 && length >= 0 && start + length <= column.length(),
            "vortex string-like view range [{}, {}) out of rows {}",
            start,
            start + length,
            column.length());
    }

    std::vector<std::string_view> views;
    views.reserve(length);
    for (int64_t i = 0; i < length; ++i) {
        const auto row = start + i;
        views.emplace_back(column.ValueAt(row));
    }
    return views;
}

void
VortexColumn::CheckChunkId(int64_t chunk_id) const {
    AssertInfo(chunk_id >= 0 && chunk_id < num_chunks(),
               "vortex chunk_id {} out of range {}",
               chunk_id,
               num_chunks());
}

std::shared_ptr<
    cachinglayer::CellAccessor<milvus_storage::vortex::VortexCellGuard>>
VortexColumn::PinPlanCells(milvus::OpContext* op_ctx,
                           size_t file_index,
                           const std::vector<uint64_t>& cell_ids) const {
    return column_group_->PinCells(op_ctx, file_index, cell_ids);
}

milvus_storage::vortex::VortexPlan
VortexColumn::PlanRowRange(int64_t file_id,
                           uint64_t row_start,
                           uint64_t row_end,
                           const std::string& predicate) const {
    return Planner().PlanRowRange(file_id, row_start, row_end, predicate);
}

milvus_storage::vortex::VortexPlan
VortexColumn::PlanOffsets(int64_t file_id,
                          const std::vector<int64_t>& offsets) const {
    return Planner().PlanOffsets(file_id, offsets);
}

std::shared_ptr<Chunk>
VortexColumn::MaterializeChunk(
    milvus::OpContext* op_ctx,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    // TODO(local-format): This is a phase-1 compatibility bridge for sealed
    // consumers that still require Span/DataOfChunk/*Views. Delete it after
    // those callers move to Scan/Take and the public Column interface no
    // longer exposes Chunk-shaped access.
    CheckChunkId(chunk_id);
    const auto chunk_rows = Planner().FileRows(chunk_id);
    int64_t start = 0;
    int64_t length = chunk_rows;
    if (offset_len.has_value()) {
        start = offset_len->first;
        length = offset_len->second;
        AssertInfo(start >= 0 && length >= 0 && start + length <= chunk_rows,
                   "vortex materialize range [{}, {}) out of chunk rows {}",
                   start,
                   start + length,
                   chunk_rows);
    }

    auto scan = OpenDataScanForFile(op_ctx, chunk_id, start, length);
    auto arrays = read_single_column_batches(scan.get());
    int64_t decoded_rows = 0;
    for (const auto& array : arrays) {
        ValidateSourceArray(array);
        decoded_rows += array->length();
    }
    if (decoded_rows != length) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "vortex materialize field {} chunk {} returned {} rows, "
                  "expected {}",
                  field_id_.get(),
                  chunk_id,
                  decoded_rows,
                  length);
    }
    arrays = storage::NormalizeArrowForChunkWriter(
        arrays, field_meta_, StructParentName());
    if (data_type_ == DataType::ARRAY && field_meta_.is_native_list_array()) {
        return MakeNativeListArrayChunk(field_meta_, arrays, length);
    }
    if (data_type_ == DataType::ARRAY) {
        for (const auto& array : arrays) {
            auto binary = std::dynamic_pointer_cast<arrow::BinaryArray>(array);
            if (binary == nullptr) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "vortex ARRAY field {} normalized to unexpected "
                          "Arrow type {}",
                          field_id_.get(),
                          array->type()->ToString());
            }
            for (int64_t i = 0; i < binary->length(); ++i) {
                if (binary->IsNull(i)) {
                    continue;
                }
                const auto value = binary->GetView(i);
                ScalarFieldProto proto;
                if (!proto.ParseFromArray(value.data(),
                                          static_cast<int>(value.size()))) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "failed to parse vortex ARRAY field {} row",
                              field_id_.get());
                }
                ValidateVortexArrayProto(proto, field_meta_);
            }
        }
    }
    return create_chunk(field_meta_, arrays);
}

PinWrapper<std::shared_ptr<arrow::RecordBatchReader>>
VortexColumn::OpenDataScanForFile(milvus::OpContext* op_ctx,
                                  int64_t chunk_id,
                                  int64_t start_offset,
                                  int64_t length) const {
    CheckChunkId(chunk_id);
    const auto file_rows = Planner().FileRows(chunk_id);
    AssertInfo(
        start_offset >= 0 && length >= 0 && start_offset + length <= file_rows,
        "vortex data scan range [{}, {}) out of chunk rows {}",
        start_offset,
        start_offset + length,
        file_rows);
    const auto start = Planner().FileRow(chunk_id, start_offset);
    auto plan = PlanRowRange(chunk_id, start, start + length);
    auto pin = PinPlanCells(op_ctx, chunk_id, plan.cell_ids);
    return OpenDataScanWithPlan(chunk_id, plan, pin);
}

PinWrapper<std::shared_ptr<arrow::RecordBatchReader>>
VortexColumn::OpenDataScanWithPlan(
    int64_t chunk_id,
    const milvus_storage::vortex::VortexPlan& plan,
    const std::shared_ptr<
        cachinglayer::CellAccessor<milvus_storage::vortex::VortexCellGuard>>&
        pin) const {
    CheckChunkId(chunk_id);
    AssertInfo(pin != nullptr,
               "vortex data scan field {} chunk {} has no cell pin",
               field_id_.get(),
               chunk_id);
    auto vortex_reader = BuildFileReader(column_group_->files()[chunk_id]);
    auto stream_result = vortex_reader->read_with_plan(plan.read_plan);
    if (!stream_result.ok()) {
        ThrowVortexStatus(
            stream_result.status(),
            ErrorCode::DataFormatBroken,
            fmt::format("failed to open vortex data scan field {} chunk {}",
                        field_id_.get(),
                        chunk_id));
    }
    auto array_stream = std::move(stream_result).ValueOrDie();
    auto reader_result = arrow::ImportRecordBatchReader(&array_stream);
    if (!reader_result.ok()) {
        ThrowVortexStatus(
            reader_result.status(),
            ErrorCode::DataFormatBroken,
            fmt::format("failed to import vortex data scan field {} chunk {}",
                        field_id_.get(),
                        chunk_id));
    }
    return PinWrapper<std::shared_ptr<arrow::RecordBatchReader>>(
        pin, std::move(reader_result).ValueOrDie());
}

PinWrapper<std::shared_ptr<arrow::RecordBatchReader>>
VortexColumn::OpenRowIdScanWithPlan(
    int64_t chunk_id,
    const milvus_storage::vortex::VortexPlan& plan,
    const std::shared_ptr<
        cachinglayer::CellAccessor<milvus_storage::vortex::VortexCellGuard>>&
        pin) const {
    CheckChunkId(chunk_id);
    AssertInfo(pin != nullptr,
               "vortex row id scan field {} chunk {} has no cell pin",
               field_id_.get(),
               chunk_id);
    auto vortex_reader = BuildFileReader(column_group_->files()[chunk_id]);
    auto stream_result = vortex_reader->read_row_ids_with_plan(plan.read_plan);
    if (!stream_result.ok()) {
        ThrowVortexStatus(
            stream_result.status(),
            ErrorCode::DataFormatBroken,
            fmt::format("failed to open vortex row id scan field {} chunk {}",
                        field_id_.get(),
                        chunk_id));
    }
    auto array_stream = std::move(stream_result).ValueOrDie();
    auto reader_result = arrow::ImportRecordBatchReader(&array_stream);
    if (!reader_result.ok()) {
        ThrowVortexStatus(
            reader_result.status(),
            ErrorCode::DataFormatBroken,
            fmt::format("failed to import vortex row id scan field {} chunk {}",
                        field_id_.get(),
                        chunk_id));
    }
    return PinWrapper<std::shared_ptr<arrow::RecordBatchReader>>(
        pin, std::move(reader_result).ValueOrDie());
}

std::pair<std::shared_ptr<VortexColumn::ArrowStringViewHolder>,
          std::pair<std::vector<std::string_view>, ValidityView>>
VortexColumn::ScanStringLikeViewsFromFile(
    milvus::OpContext* op_ctx,
    int64_t chunk_id,
    std::optional<std::pair<int64_t, int64_t>> offset_len) const {
    CheckChunkId(chunk_id);
    const auto chunk_rows = Planner().FileRows(chunk_id);
    int64_t start = 0;
    int64_t length = chunk_rows;
    if (offset_len.has_value()) {
        start = offset_len->first;
        length = offset_len->second;
        AssertInfo(
            start >= 0 && length >= 0 && start + length <= chunk_rows,
            "vortex string-like scan range [{}, {}) out of chunk rows {}",
            start,
            start + length,
            chunk_rows);
    }

    auto holder = std::make_shared<ArrowStringViewHolder>();
    std::pair<std::vector<std::string_view>, ValidityView> views;
    views.first.reserve(length);
    if (length == 0) {
        return {std::move(holder), std::move(views)};
    }

    auto scan = OpenDataScanForFile(op_ctx, chunk_id, start, length);
    const auto& reader = scan.get();
    while (true) {
        std::shared_ptr<arrow::RecordBatch> batch;
        auto status = reader->ReadNext(&batch);
        if (!status.ok()) {
            ThrowVortexStatus(status,
                              ErrorCode::DataFormatBroken,
                              "failed to read vortex string-like scan batch");
        }
        if (batch == nullptr) {
            break;
        }
        AssertInfo(batch->num_columns() == 1,
                   "vortex string-like scan expects one column, got {}",
                   batch->num_columns());
        ValidateVortexArrowArray(
            field_id_, data_type_, IsNullable(), batch->column(0), false);
        ArrowStringLikeColumn column(batch->column(0));
        auto batch_views = BuildStringViewsFromArrow(column, std::nullopt);
        views.first.insert(
            views.first.end(), batch_views.begin(), batch_views.end());
        if (field_meta_.is_nullable()) {
            for (int64_t i = 0; i < column.length(); ++i) {
                holder->validity.resize(holder->validity.size() + 1,
                                        column.IsValid(i));
            }
        }
        holder->batches.emplace_back(std::move(batch));
    }
    holder->scan = std::move(scan);
    AssertInfo(static_cast<int64_t>(views.first.size()) == length,
               "vortex string-like scan returned {} rows, expected {}",
               views.first.size(),
               length);
    if (data_type_ == DataType::JSON) {
        // Legacy consumers construct borrowed Json; Arrow buffer ownership
        // alone does not guarantee SIMDJSON_PADDING after each value.
        holder->json_values.reserve(views.first.size());
        for (size_t i = 0; i < views.first.size(); ++i) {
            if (IsNullable() && !holder->validity[i]) {
                continue;
            }
            auto& view = views.first[i];
            auto& padded =
                holder->json_values.emplace_back(MakePaddedJson(view));
            view = {padded.data(), padded.size()};
        }
        holder->batches.clear();
        holder->scan = {};
    }
    if (field_meta_.is_nullable()) {
        views.second = PackedValidityView(holder->validity);
    }
    return {std::move(holder), std::move(views)};
}

std::shared_ptr<arrow::Table>
VortexColumn::TakeArrowFromFile(milvus::OpContext* op_ctx,
                                int64_t file_id,
                                const std::vector<int64_t>& file_offsets,
                                VortexCellPin pin) const {
    CheckChunkId(file_id);
    const auto& file = column_group_->files()[file_id];

    // Storage reads into owned Rust buffers before Arrow export, not sparse
    // mapping views. The Cell pin is only needed through import.
    if (pin == nullptr) {
        auto plan = PlanOffsets(file_id, file_offsets);
        pin = PinPlanCells(op_ctx, file_id, plan.cell_ids);
    }
    auto vortex_reader = BuildFileReader(file);
    auto table_result = vortex_reader->take(file_offsets);
    if (!table_result.ok()) {
        ThrowVortexStatus(table_result.status(),
                          ErrorCode::DataFormatBroken,
                          fmt::format("failed to take vortex field {} chunk {}",
                                      field_id_.get(),
                                      file_id));
    }
    auto table = std::move(table_result).ValueOrDie();
    AssertInfo(table->num_columns() == 1,
               "vortex take field {} expected one column, got {}",
               field_id_.get(),
               table->num_columns());
    for (const auto& array : table->column(0)->chunks()) {
        ValidateSourceArray(array);
    }
    return table;
}

template <typename ArrowArrayT, typename ValueT>
void
VortexColumn::CopyArrowPrimitiveValues(
    void* dst,
    const std::shared_ptr<arrow::Table>& table,
    const std::vector<int64_t>& original_positions,
    const std::vector<int64_t>& original_position_ends) const {
    AssertInfo(table != nullptr, "vortex primitive take table is null");
    AssertInfo(table->num_columns() == 1,
               "vortex primitive take expects one column, got {}",
               table->num_columns());
    auto column = table->column(0);
    AssertInfo(column != nullptr, "vortex primitive take column is null");
    AssertInfo(
        static_cast<int64_t>(original_position_ends.size()) == column->length(),
        "vortex primitive take returned {} rows, expected {}",
        column->length(),
        original_position_ends.size());

    auto output = static_cast<ValueT*>(dst);
    int64_t table_offset = 0;
    for (const auto& chunk : column->chunks()) {
        auto array = std::dynamic_pointer_cast<ArrowArrayT>(chunk);
        AssertInfo(array != nullptr,
                   "vortex primitive take field {} expected Arrow array type "
                   "for {}, got {}",
                   field_id_.get(),
                   data_type_,
                   chunk ? chunk->type()->ToString() : "<null>");
        for (int64_t i = 0; i < array->length(); ++i) {
            const auto unique_index = table_offset + i;
            const auto position_start =
                unique_index == 0 ? 0
                                  : original_position_ends[unique_index - 1];
            const auto position_end = original_position_ends[unique_index];
            const auto value = static_cast<ValueT>(array->Value(i));
            for (auto position = position_start; position < position_end;
                 ++position) {
                const auto output_index = original_positions[position];
                output[output_index] = value;
            }
        }
        table_offset += array->length();
    }
}

// ArrayValueView exposes element validity; the legacy ArrayView cannot.
void
VortexColumn::ValidateArrayViewTarget(TargetType target_type) const {
    if (target_type == TargetType::ArrayView) {
        RejectNullableArrayElements();
    }
}

void
VortexColumn::RejectNullableArrayElements() const {
    if (data_type_ == DataType::ARRAY &&
        field_meta_.has_nullable_array_element()) {
        ThrowInfo(ErrorCode::NotImplemented,
                  "expressions on element-nullable array field {} are "
                  "not supported yet",
                  field_name_);
    }
}

ColumnInterface::TakeResultPtr
VortexColumn::Take(milvus::OpContext* op_ctx, TakeOptions options) const {
    ValidateArrayViewTarget(options.target_type);
    if (options.target_type == TargetType::None) {
        options.filter.reset();
    }
    const auto& offsets = options.offsets;
    AssertInfo(offsets.size >= 0,
               "take offset count must be non-negative, got {}",
               offsets.size);
    if (offsets.size > 0) {
        AssertInfo(offsets.data != nullptr,
                   "take offsets are null with count {}",
                   offsets.size);
    }
    AssertInfo(options.candidate_mask == nullptr ||
                   options.candidate_mask->size() == offsets.size,
               "Take candidate mask size does not match offset count {}",
               offsets.size);
    if (options.candidate_mask != nullptr && options.candidate_mask->all()) {
        options.candidate_mask = nullptr;
    }
    const auto target_type = options.target_type;
    AssertInfo(options.filter == nullptr ||
                   options.filter->Source() ==
                       detail::ColumnFilter::MetricsSource::PreloadedStatistics,
               "vortex take only supports filters backed by preloaded "
               "statistics");
    AssertInfo(target_type == TargetType::None ||
                   CanReadVortexAsTargetType(field_meta_, target_type),
               "vortex take target {} does not match column type {}",
               static_cast<int>(target_type),
               data_type_);

    struct OffsetEntry {
        int64_t segment_offset;
        int64_t original_position;
    };
    struct OffsetGroup {
        int64_t file_id;
        bool validity_only;
        std::vector<int64_t> unique_offsets;
        std::vector<int64_t> original_positions;
        std::vector<int64_t> original_position_ends;
        VortexCellPin pin;
    };

    const auto value_count =
        options.candidate_mask == nullptr
            ? offsets.size
            : static_cast<int64_t>(options.candidate_mask->count());
    std::vector<int64_t> value_indices;
    if (options.candidate_mask != nullptr) {
        value_indices.resize(offsets.size);
    }
    auto owner = std::make_shared<OrderedTakeOwner>();
    if (IsNullable()) {
        owner->validity.resize(value_count, true);
    }
    const auto has_filter = options.filter != nullptr;
    if (has_filter) {
        owner->data_skipped.resize(value_count, false);
    }
    bool has_data_skipped = false;

    std::vector<OffsetEntry> entries;
    entries.reserve(value_count);
    const auto add_entries = [&]<bool HasCandidateMask>() {
        for (int64_t i = 0; i < offsets.size; ++i) {
            if constexpr (HasCandidateMask) {
                if (!(*options.candidate_mask)[i]) {
                    continue;
                }
                value_indices[i] = entries.size();
            }
            entries.emplace_back(
                OffsetEntry{offsets[i], static_cast<int64_t>(entries.size())});
        }
    };
    if (options.candidate_mask == nullptr) {
        add_entries.template operator()<false>();
    } else {
        add_entries.template operator()<true>();
    }
    std::sort(entries.begin(),
              entries.end(),
              [](const OffsetEntry& left, const OffsetEntry& right) {
                  return std::tie(left.segment_offset, left.original_position) <
                         std::tie(right.segment_offset,
                                  right.original_position);
              });

    std::vector<OffsetGroup> groups;
    const auto& planner = Planner();
    const auto& boundaries = planner.FileBoundaries();
    size_t file_id = 0;
    int64_t planned_cell_id = -1;
    bool planned_cell_skipped = false;
    for (const auto& entry : entries) {
        if (has_filter) {
            const auto cell_id = planner.Locate(entry.segment_offset).first;
            if (cell_id != planned_cell_id) {
                planned_cell_skipped =
                    options.filter->CanSkipPhysicalCell(cell_id);
                planned_cell_id = cell_id;
            }
            owner->data_skipped.set(entry.original_position,
                                    planned_cell_skipped);
            has_data_skipped = has_data_skipped || planned_cell_skipped;
        }
        while (file_id + 1 < boundaries.size() &&
               entry.segment_offset >= boundaries[file_id + 1]) {
            ++file_id;
        }
        AssertInfo(file_id + 1 < boundaries.size() &&
                       entry.segment_offset >= boundaries[file_id],
                   "vortex take offset {} is outside column rows {}",
                   entry.segment_offset,
                   NumRows());
        if (target_type == TargetType::None && !IsNullable()) {
            continue;
        }
        if (planned_cell_skipped &&
            (!IsNullable() || !options.filter->SkippedValidityRequired())) {
            continue;
        }
        if (groups.empty() ||
            groups.back().file_id != static_cast<int64_t>(file_id) ||
            groups.back().validity_only != planned_cell_skipped) {
            groups.emplace_back(OffsetGroup{static_cast<int64_t>(file_id),
                                            planned_cell_skipped,
                                            {},
                                            {},
                                            {},
                                            {}});
        }
        auto& group = groups.back();
        const auto file_row = planner.FileRow(
            file_id, entry.segment_offset - boundaries[file_id]);
        if (group.unique_offsets.empty() ||
            group.unique_offsets.back() != file_row) {
            group.unique_offsets.emplace_back(file_row);
            group.original_position_ends.emplace_back();
        }
        group.original_positions.emplace_back(entry.original_position);
        group.original_position_ends.back() = group.original_positions.size();
    }

    // TODO(local-format): Once a reader can be reused across Cells in one file,
    // pin and decode the next Cell on demand. Keep file-grouped reads as a
    // separate CurrentFile policy only if benchmarks still show a benefit.
    if (options.pin_policy == TakePinPolicy::Batch) {
        for (size_t begin = 0; begin < groups.size();) {
            const auto file_id = groups[begin].file_id;
            auto end = begin;
            std::vector<int64_t> file_offsets;
            while (end < groups.size() && groups[end].file_id == file_id) {
                const auto& offsets = groups[end].unique_offsets;
                file_offsets.insert(
                    file_offsets.end(), offsets.begin(), offsets.end());
                ++end;
            }
            auto plan = PlanOffsets(file_id, file_offsets);
            auto pin = PinPlanCells(op_ctx, file_id, plan.cell_ids);
            for (auto i = begin; i < end; ++i) {
                groups[i].pin = pin;
            }
            begin = end;
        }
    }

    auto for_each_original_position = [](const OffsetGroup& group,
                                         size_t unique_index,
                                         auto&& fn) {
        const auto position_start =
            unique_index == 0 ? 0
                              : group.original_position_ends[unique_index - 1];
        const auto position_end = group.original_position_ends[unique_index];
        for (auto position = position_start; position < position_end;
             ++position) {
            fn(group.original_positions[position]);
        }
    };

    auto normalize_table = [&](const std::shared_ptr<arrow::Table>& table) {
        std::vector<std::shared_ptr<arrow::Array>> arrays;
        arrays.reserve(table->column(0)->num_chunks());
        for (const auto& array : table->column(0)->chunks()) {
            arrays.emplace_back(storage::NormalizeExternalArrow(
                array, field_meta_, true, StructParentName()));
        }
        auto chunked = std::make_shared<arrow::ChunkedArray>(arrays);
        auto schema = arrow::schema(
            {arrow::field(field_name_, chunked->type(), IsNullable())});
        return arrow::Table::Make(schema, {std::move(chunked)});
    };

    auto copy_validity = [&](const std::shared_ptr<arrow::Table>& table,
                             const OffsetGroup& group) {
        if (!IsNullable()) {
            return;
        }
        int64_t unique_index = 0;
        for (const auto& array : table->column(0)->chunks()) {
            for (int64_t i = 0; i < array->length(); ++i) {
                const auto valid = array->IsValid(i);
                for_each_original_position(
                    group, unique_index, [&](auto original_position) {
                        owner->validity.set(original_position, valid);
                    });
                ++unique_index;
            }
        }
        AssertInfo(
            unique_index == static_cast<int64_t>(group.unique_offsets.size()),
            "vortex take validity returned {} rows, expected {}",
            unique_index,
            group.unique_offsets.size());
    };

    auto fill_primitive =
        [&]<typename ArrowArrayT, typename ValueT, typename ContainerT>(
            ContainerT& output, bool normalize) {
            output.resize(value_count);
            for (const auto& group : groups) {
                auto take = TakeArrowFromFile(
                    op_ctx, group.file_id, group.unique_offsets, group.pin);
                if (group.validity_only) {
                    copy_validity(take, group);
                    continue;
                }
                auto table = normalize && !SupportsDirectDataScan(group.file_id)
                                 ? normalize_table(take)
                                 : take;
                CopyArrowPrimitiveValues<ArrowArrayT, ValueT>(
                    output.data(),
                    table,
                    group.original_positions,
                    group.original_position_ends);
                copy_validity(table, group);
            }
        };

    ValueView values;
    values.offset = 0;

    switch (target_type == TargetType::None ? DataType::NONE : data_type_) {
        case DataType::NONE:
            for (const auto& group : groups) {
                copy_validity(
                    TakeArrowFromFile(
                        op_ctx, group.file_id, group.unique_offsets, group.pin),
                    group);
            }
            break;
        case DataType::INT8:
            fill_primitive.template operator()<arrow::Int8Array, int8_t>(
                owner->int8_values, false);
            values.data = owner->int8_values.data();
            values.byte_width = sizeof(int8_t);
            break;
        case DataType::INT16:
            fill_primitive.template operator()<arrow::Int16Array, int16_t>(
                owner->int16_values, false);
            values.data = owner->int16_values.data();
            values.byte_width = sizeof(int16_t);
            break;
        case DataType::INT32:
            fill_primitive.template operator()<arrow::Int32Array, int32_t>(
                owner->int32_values, false);
            values.data = owner->int32_values.data();
            values.byte_width = sizeof(int32_t);
            break;
        case DataType::INT64:
            fill_primitive.template operator()<arrow::Int64Array, int64_t>(
                owner->int64_values, false);
            values.data = owner->int64_values.data();
            values.byte_width = sizeof(int64_t);
            break;
        case DataType::TIMESTAMPTZ:
            fill_primitive.template operator()<arrow::Int64Array, int64_t>(
                owner->int64_values, true);
            values.data = owner->int64_values.data();
            values.byte_width = sizeof(int64_t);
            break;
        case DataType::FLOAT:
            fill_primitive.template operator()<arrow::FloatArray, float>(
                owner->float_values, false);
            values.data = owner->float_values.data();
            values.byte_width = sizeof(float);
            break;
        case DataType::DOUBLE:
            fill_primitive.template operator()<arrow::DoubleArray, double>(
                owner->double_values, false);
            values.data = owner->double_values.data();
            values.byte_width = sizeof(double);
            break;
        case DataType::BOOL:
            fill_primitive.template operator()<arrow::BooleanArray, bool>(
                owner->bool_values, false);
            values.data = owner->bool_values.data();
            values.byte_width = sizeof(bool);
            break;
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
        case DataType::JSON:
        case DataType::GEOMETRY: {
            owner->string_views.resize(value_count);
            for (const auto& group : groups) {
                auto take = TakeArrowFromFile(
                    op_ctx, group.file_id, group.unique_offsets, group.pin);
                if (group.validity_only) {
                    copy_validity(take, group);
                    continue;
                }
                auto table = !SupportsDirectDataScan(group.file_id)
                                 ? normalize_table(take)
                                 : take;
                ArrowStringLikeColumn column(table);
                auto unique_views =
                    BuildStringViewsFromArrow(column, std::nullopt);
                AssertInfo(unique_views.size() == group.unique_offsets.size(),
                           "vortex take returned {} string-like rows, "
                           "expected {}",
                           unique_views.size(),
                           group.unique_offsets.size());
                for (size_t i = 0; i < group.unique_offsets.size(); ++i) {
                    const auto valid = !IsNullable() || column.IsValid(i);
                    for_each_original_position(
                        group, i, [&](auto original_position) {
                            owner->string_views[original_position] =
                                unique_views[i];
                            if (IsNullable()) {
                                owner->validity.set(original_position, valid);
                            }
                        });
                }
                owner->tables.emplace_back(std::move(table));
            }
            if (data_type_ == DataType::JSON) {
                owner->json_values.reserve(owner->string_views.size());
                for (int64_t i = 0;
                     i < static_cast<int64_t>(owner->string_views.size());
                     ++i) {
                    const auto value = owner->string_views[i];
                    if ((has_data_skipped && owner->data_skipped[i]) ||
                        (IsNullable() && !owner->validity[i])) {
                        owner->json_values.emplace_back();
                    } else {
                        owner->json_values.emplace_back(MakePaddedJson(value));
                    }
                }
                values.target_type = TargetType::Json;
                values.data = owner->json_values.data();
                values.byte_width = sizeof(Json);
                std::vector<std::string_view>{}.swap(owner->string_views);
                owner->tables.clear();
            } else {
                values.target_type = TargetType::StringView;
                values.data = owner->string_views.data();
                values.byte_width = sizeof(std::string_view);
            }
            break;
        }
        case DataType::ARRAY: {
            if (field_meta_.is_native_list_array()) {
                // Each group's taken rows become one ColumnarArrayChunk; the
                // views point into it and the owner keeps it alive.
                owner->array_value_views.resize(offsets.size);
                for (const auto& group : groups) {
                    auto take = TakeArrowFromFile(
                        op_ctx, group.file_id, group.unique_offsets, group.pin);
                    if (group.validity_only) {
                        copy_validity(take, group);
                        continue;
                    }
                    auto table = normalize_table(take);
                    auto chunk = MakeNativeListArrayChunk(
                        field_meta_,
                        table->column(0)->chunks(),
                        static_cast<int64_t>(group.unique_offsets.size()));
                    for (size_t i = 0; i < group.unique_offsets.size(); ++i) {
                        const auto valid = chunk->is_valid(i);
                        const auto view = chunk->View(i);
                        for_each_original_position(
                            group, i, [&](auto original_position) {
                                owner->array_value_views[original_position] =
                                    view;
                                if (IsNullable()) {
                                    owner->validity.set(original_position,
                                                        valid);
                                }
                            });
                    }
                    owner->native_list_chunks.emplace_back(std::move(chunk));
                }
                values.target_type = TargetType::ArrayValueView;
                values.data = owner->array_value_views.data();
                values.byte_width = sizeof(ArrayValueView);
                break;
            }
            // TODO(local-format): legacy ARRAY Take parses the normalized
            // protobuf Binary rows.
            size_t unique_count = 0;
            for (const auto& group : groups) {
                unique_count += group.unique_offsets.size();
            }
            if (target_type == TargetType::ArrayValueView) {
                owner->array_values.reserve(unique_count);
            } else {
                owner->arrays.reserve(unique_count);
            }
            std::vector<int64_t> ordered_array_indices(value_count, -1);
            for (const auto& group : groups) {
                auto take = TakeArrowFromFile(
                    op_ctx, group.file_id, group.unique_offsets, group.pin);
                if (group.validity_only) {
                    copy_validity(take, group);
                    continue;
                }
                auto table = normalize_table(take);
                ArrowStringLikeColumn column(table);
                auto serialized =
                    BuildStringViewsFromArrow(column, std::nullopt);
                AssertInfo(serialized.size() == group.unique_offsets.size(),
                           "vortex take returned {} array rows, expected {}",
                           serialized.size(),
                           group.unique_offsets.size());
                for (size_t i = 0; i < group.unique_offsets.size(); ++i) {
                    const auto array_index = static_cast<int64_t>(
                        target_type == TargetType::ArrayValueView
                            ? owner->array_values.size()
                            : owner->arrays.size());
                    const auto valid = !IsNullable() || column.IsValid(i);
                    if (valid) {
                        ScalarFieldProto proto;
                        const auto& value = serialized[i];
                        if (!proto.ParseFromArray(
                                value.data(), static_cast<int>(value.size()))) {
                            ThrowInfo(ErrorCode::DataFormatBroken,
                                      "failed to parse vortex array take row");
                        }
                        ValidateVortexArrayProto(proto, field_meta_);
                        if (target_type == TargetType::ArrayValueView) {
                            owner->array_values.emplace_back(
                                proto, field_meta_.get_array_type_schema());
                        } else {
                            owner->arrays.emplace_back(
                                proto, field_meta_.is_element_nullable());
                        }
                    } else if (target_type == TargetType::ArrayValueView) {
                        owner->array_values.emplace_back();
                    } else {
                        owner->arrays.emplace_back();
                    }
                    for_each_original_position(
                        group, i, [&](auto original_position) {
                            ordered_array_indices[original_position] =
                                array_index;
                            if (IsNullable()) {
                                owner->validity.set(original_position, valid);
                            }
                        });
                }
            }

            if (target_type == TargetType::ArrayValueView) {
                owner->array_value_views.resize(value_count);
                for (int64_t i = 0; i < value_count; ++i) {
                    if ((has_data_skipped && owner->data_skipped[i]) ||
                        (IsNullable() && !owner->validity[i])) {
                        continue;
                    }
                    const auto array_index = ordered_array_indices[i];
                    AssertInfo(
                        array_index >= 0 &&
                            array_index < static_cast<int64_t>(
                                              owner->array_values.size()),
                        "vortex recursive array take mapping {} out of "
                        "range "
                        "{}",
                        array_index,
                        owner->array_values.size());
                    owner->array_value_views[i] =
                        owner->array_values[array_index].View();
                }
                values.target_type = TargetType::ArrayValueView;
                values.data = owner->array_value_views.data();
                values.byte_width = sizeof(ArrayValueView);
            } else {
                owner->array_views.resize(value_count);
                for (int64_t i = 0; i < value_count; ++i) {
                    if ((has_data_skipped && owner->data_skipped[i]) ||
                        (IsNullable() && !owner->validity[i])) {
                        continue;
                    }
                    const auto array_index = ordered_array_indices[i];
                    AssertInfo(array_index >= 0 &&
                                   array_index < static_cast<int64_t>(
                                                     owner->arrays.size()),
                               "vortex array take mapping {} out of range {}",
                               array_index,
                               owner->arrays.size());
                    auto& array = owner->arrays[array_index];
                    owner->array_views[i] =
                        ArrayView(const_cast<char*>(array.data()),
                                  array.length(),
                                  array.byte_size(),
                                  array.get_element_type(),
                                  array.get_offsets_data(),
                                  array.get_element_valid_data(),
                                  array.is_element_nullable(),
                                  array.has_invalid_element());
                }
                values.target_type = TargetType::ArrayView;
                values.data = owner->array_views.data();
                values.byte_width = sizeof(ArrayView);
            }
            break;
        }
        default:
            return nullptr;
    }

    if (values.target_type == TargetType::None &&
        target_type != TargetType::None) {
        AssertInfo(IsFixedWidthTargetType(target_type),
                   "vortex primitive take target {} is not fixed-width",
                   static_cast<int>(target_type));
        values.target_type = target_type;
    }
    const auto validity =
        IsNullable() ? PackedValidityView(owner->validity) : ValidityView{};
    const auto data_skipped = has_data_skipped
                                  ? PackedValidityView(owner->data_skipped)
                                  : ValidityView{};
    const auto make_result = [&]<bool HasCandidateMask>() -> TakeResultPtr {
        return std::make_unique<VortexTakeResult<HasCandidateMask>>(
            values,
            validity,
            data_skipped,
            std::move(owner),
            offsets.size,
            data_type_,
            options.candidate_mask,
            std::move(value_indices));
    };
    return options.candidate_mask == nullptr
               ? make_result.template operator()<false>()
               : make_result.template operator()<true>();
}

void
VortexColumn::BulkVectorValueAt(
    milvus::OpContext*, void*, const int64_t*, int64_t, int64_t) {
    ThrowInfo(ErrorCode::Unsupported,
              "VortexColumn does not support vector fields");
}

void
VortexColumn::BulkVectorArrayAt(milvus::OpContext*,
                                std::function<void(VectorFieldProto&&, size_t)>,
                                const int64_t*,
                                int64_t) const {
    ThrowInfo(ErrorCode::Unsupported,
              "VortexColumn does not support vector array fields");
}

void
VortexColumn::ReadArrayLengths(OpContext* ctx,
                               const ArrayLengthRows& rows,
                               const ArrayLengthConsumer& consume) const {
    AssertInfo(data_type_ == DataType::ARRAY, "expected ARRAY column");
    const bool native = field_meta_.is_native_list_array();
    const auto target =
        native ? TargetType::ArrayValueView : TargetType::ArrayView;
    std::array<int64_t, 1024> lengths;
    auto emit = [&](const ValueView& values,
                    ValidityView validity,
                    int64_t count) {
        auto fill = [&](auto* views, auto length_at) {
            for (int64_t start = 0; start < count;) {
                const auto n = std::min<int64_t>(lengths.size(), count - start);
                for (int64_t i = 0; i < n; ++i) {
                    const auto row = start + i;
                    lengths[i] = !validity || validity[row]
                                     ? int64_t(length_at(views[row]))
                                     : -1;
                }
                consume({lengths.data(), static_cast<size_t>(n)});
                start += n;
            }
        };
        if (native)
            fill(values.data_as<ArrayValueView>(),
                 [](const auto& v) { return v.size(); });
        else
            fill(values.data_as<ArrayView>(),
                 [](const auto& v) { return v.length(); });
    };
    if (const auto* range = std::get_if<RowRange>(&rows)) {
        const auto total = static_cast<int64_t>(NumRows());
        AssertInfo(range->start >= 0 && range->start <= total &&
                       range->count >= 0 &&
                       range->count <= total - range->start,
                   "invalid ARRAY length range");
        auto cursor = Scan(ctx, ScanOptions::ForData(range->start, target));
        ScanBatch batch;
        for (int64_t n = 0; n < range->count;) {
            const auto limit = std::min<int64_t>(8192, range->count - n);
            AssertInfo(
                cursor->Next(limit, ScanReadMode::DataAndValidity, &batch) &&
                    batch.row_id_start == range->start + n && batch.size > 0 &&
                    batch.size <= limit && !batch.data_skipped,
                "incomplete ARRAY length scan");
            emit(batch.values, batch.validity, batch.size);
            n += batch.size;
        }
    } else {
        const auto offsets = std::get<OffsetView>(rows);
        AssertInfo(offsets.size >= 0 && (!offsets.size || offsets.data),
                   "invalid ARRAY length offsets");
        if (!offsets.size)
            return;
        auto take = Take(ctx, {offsets, target, nullptr});
        TakeBatch batch;
        int64_t n = 0;
        while (take->NextBatch(&batch)) {
            AssertInfo(batch.size > 0 && batch.size <= offsets.size - n &&
                           !batch.data_skipped,
                       "invalid ARRAY length batch");
            emit(batch.values, batch.validity, batch.size);
            n += batch.size;
        }
        AssertInfo(n == offsets.size, "incomplete ARRAY length take");
    }
}

ColumnInterface::ScanResult
VortexColumn::Scan(milvus::OpContext* op_ctx,
                   const ScanOptions& options) const {
    AssertInfo(options.start_offset >= 0 &&
                   options.start_offset <= static_cast<int64_t>(NumRows()),
               "vortex scan start {} out of rows {}",
               options.start_offset,
               NumRows());
    if (options.output == ScanOutput::Data) {
        ValidateArrayViewTarget(options.target_type);
        // Dense data scans do not accept pushed-down predicates. Predicates
        // that must be evaluated by Milvus should use a plain data scan and
        // let the expression layer compare values from the returned batches.
        if (options.predicate != ScanPredicate::None) {
            return nullptr;
        }

        return std::make_unique<VortexScanCursor>(this, op_ctx, options);
    }

    // RowId output is only meaningful for pushed-down predicates. Without a
    // predicate there is no sparse result to return, so let callers fall back.
    if (options.predicate == ScanPredicate::None ||
        options.pin_policy == ScanPinPolicy::AllCells) {
        return nullptr;
    }
    return std::make_unique<VortexScanCursor>(this, op_ctx, options);
}

}  // namespace milvus
