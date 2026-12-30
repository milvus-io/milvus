// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "indexbuilder/BuildInputMaterializer.h"
#include "common/StructTextValues.h"

#include <cstdint>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "common/Array.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "index/Families.h"
#include "index/ParamUtils.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "index/scalar/text/TextIndexBuilder.h"
#include "indexbuilder/JsonBuildMaterializer.h"
#include "storage/StatusToErrorCode.h"
#include "common/TypesArrow.h"

namespace milvus::indexbuilder {
namespace {

bool
CompatibleArrayElementType(DataType actual, DataType expected) {
    return index::ScalarValueTypesMatch(actual, expected) ||
           (actual == DataType::INT32 &&
            (expected == DataType::INT8 || expected == DataType::INT16));
}

bool
ParseNested(const index::BuildParams& params) {
    return index::ReadNestedConfigParam(params, "build materializer")
        .value_or(false);
}

DataType
ResolveArrayElementType(const index::BuildParams& params) {
    auto current =
        index::ReadNullableDataTypeParam(params, "array_element_type");
    auto legacy = index::ReadNullableDataTypeParam(params, "element_type");
    if (current == DataType::NONE)
        current.reset();
    if (legacy == DataType::NONE)
        legacy.reset();
    AssertInfo(!current.has_value() || !legacy.has_value() ||
                   index::ScalarValueTypesMatch(*current, *legacy),
               "array_element_type conflicts with element_type");
    return current.value_or(legacy.value_or(DataType::NONE));
}

bool
IsSupportedScalarType(DataType type) {
    return type == DataType::BOOL || type == DataType::INT8 ||
           type == DataType::INT16 || type == DataType::INT32 ||
           type == DataType::INT64 || type == DataType::TIMESTAMPTZ ||
           type == DataType::FLOAT || type == DataType::DOUBLE ||
           IsStringDataType(type) || type == DataType::GEOMETRY;
}

size_t
FixedArrayElementSize(DataType type) {
    switch (type) {
        case DataType::BOOL:
            return sizeof(bool);
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
            return sizeof(int32_t);
        case DataType::INT64:
            return sizeof(int64_t);
        case DataType::FLOAT:
            return sizeof(float);
        case DataType::DOUBLE:
            return sizeof(double);
        default:
            return 0;
    }
}

void
ValidateArrayRow(const Array& array,
                 DataType expected_type,
                 size_t row,
                 bool validate_narrow_values) {
    AssertInfo(array.length() >= 0,
               "ARRAY row {} has negative element count {}",
               row,
               array.length());
    AssertInfo(
        CompatibleArrayElementType(array.get_element_type(), expected_type),
        "ARRAY row {} element type {} does not match expected {}",
        row,
        array.get_element_type(),
        expected_type);
    const auto count = static_cast<size_t>(array.length());
    if (count == 0)
        return;
    AssertInfo(array.data() != nullptr,
               "ARRAY row {} has null data for {} elements",
               row,
               count);
    if (IsVariableDataType(expected_type)) {
        const auto* offsets = array.get_offsets_data();
        AssertInfo(offsets != nullptr,
                   "ARRAY row {} has no variable-width offsets",
                   row);
        size_t previous = 0;
        for (size_t i = 0; i < count; ++i) {
            const auto offset = static_cast<size_t>(offsets[i]);
            AssertInfo(offset >= previous && offset <= array.byte_size(),
                       "ARRAY row {} has invalid offset {} at {}",
                       row,
                       offset,
                       i);
            previous = offset;
        }
    } else {
        const auto width = FixedArrayElementSize(expected_type);
        AssertInfo(width != 0 &&
                       count <= std::numeric_limits<size_t>::max() / width &&
                       array.byte_size() >= count * width,
                   "ARRAY row {} has invalid byte size {}",
                   row,
                   array.byte_size());
    }
    if (validate_narrow_values &&
        (expected_type == DataType::INT8 || expected_type == DataType::INT16)) {
        const auto min = expected_type == DataType::INT8
                             ? std::numeric_limits<int8_t>::min()
                             : std::numeric_limits<int16_t>::min();
        const auto max = expected_type == DataType::INT8
                             ? std::numeric_limits<int8_t>::max()
                             : std::numeric_limits<int16_t>::max();
        for (size_t i = 0; i < count; ++i) {
            if (!array.is_element_valid(static_cast<int>(i))) {
                continue;
            }
            const auto value =
                array.get_data_unchecked<int32_t>(static_cast<int>(i));
            AssertInfo(value >= min && value <= max,
                       "ARRAY row {} value {} at {} exceeds target range",
                       row,
                       value,
                       i);
        }
    }
}

ValidityView
BatchValidity(const FieldDataPtr& batch) {
    AssertInfo(!batch->IsNullable() || batch->Length() == 0 ||
                   batch->ValidData() != nullptr,
               "nullable scalar batch has no validity bitmap");
    return batch->IsNullable() ? ValidityView::FromPacked(batch->ValidData())
                               : ValidityView{};
}

struct ArrayBatchRows {
    size_t rows{0};
    const ArrayValue* native{nullptr};
    const Array* legacy{nullptr};
};

ArrayBatchRows
InspectArrayBatch(const FieldDataPtr& input) {
    ArrayBatchRows result;
    result.rows = input->Length();
    if (dynamic_cast<const FieldData<ArrayValue>*>(input.get()) != nullptr) {
        result.native = static_cast<const ArrayValue*>(input->Data());
        AssertInfo(result.native != nullptr || result.rows == 0,
                   "native ARRAY batch has null data for {} rows",
                   result.rows);
    } else {
        const bool is_legacy_array =
            dynamic_cast<const FieldDataImpl<Array, true>*>(input.get()) !=
            nullptr;
        AssertInfo(is_legacy_array,
                   "ARRAY batch has unexpected FieldData storage");
        result.legacy = static_cast<const Array*>(input->Data());
        AssertInfo(result.legacy != nullptr || result.rows == 0,
                   "ARRAY batch has null data for {} rows",
                   result.rows);
    }
    return result;
}

template <typename T>
class TypedMaterializerBase : public BuildInputMaterializer {
 public:
    TypedMaterializerBase(int64_t expected_rows,
                          const index::IndexFamily& family,
                          const index::BuildParams& params)
        : expected_rows_(expected_rows),
          builder_(
              index::BuilderRegistry<index::ScalarBuildInput<T>>::Instance()
                  .Create(family, params)) {
        AssertInfo(builder_ != nullptr,
                   "index family {} has no scalar builder for requested input",
                   family);
        spec_ = builder_->InputSpec();
        AssertInfo(spec_.side_inputs.empty(),
                   "scalar builder declared unsupported side input");
    }

    const index::BuilderInputSpec&
    InputSpec() const override {
        return spec_;
    }

 protected:
    void
    AddRows(size_t rows) {
        AssertInfo(!consumed_, "cannot add to consumed scalar materializer");
        AssertInfo(
            rows <= static_cast<size_t>(std::numeric_limits<int64_t>::max()) &&
                rows_seen_ <= expected_rows_ &&
                static_cast<int64_t>(rows) <= expected_rows_ - rows_seen_,
            "scalar source exceeds expected row count {}",
            expected_rows_);
        rows_seen_ += static_cast<int64_t>(rows);
    }

    storage::ArtifactPtr
    BuildBatches(std::span<const index::ScalarBuildBatch<T>> batches) {
        AssertInfo(!consumed_, "scalar materializer was already consumed");
        consumed_ = true;
        AssertInfo(rows_seen_ == expected_rows_,
                   "scalar source produced {} rows, expected {}",
                   rows_seen_,
                   expected_rows_);
        index::ScalarBuildInput<T> input{batches};
        auto builder = std::move(builder_);
        try {
            return std::move(*builder).Build(input);
        } catch (...) {
            builder.reset();
            throw;
        }
    }

 private:
    int64_t expected_rows_{0};
    int64_t rows_seen_{0};
    std::unique_ptr<index::IArtifactBuilder<index::ScalarBuildInput<T>>>
        builder_;
    index::BuilderInputSpec spec_;
    bool consumed_{false};
};

template <typename T>
class FixedMaterializer final : public TypedMaterializerBase<T> {
 public:
    FixedMaterializer(DataType source_type,
                      int64_t expected_rows,
                      const index::IndexFamily& family,
                      const index::BuildParams& params)
        : TypedMaterializerBase<T>(expected_rows, family, params),
          source_type_(source_type) {
    }

    void
    Add(const FieldDataPtr& batch) override {
        AssertInfo(batch != nullptr, "scalar source produced a null batch");
        AssertInfo(
            index::ScalarValueTypesMatch(batch->get_data_type(), source_type_),
            "scalar source type {} disagrees with {}",
            batch->get_data_type(),
            source_type_);
        const auto rows = batch->Length();
        const auto* values = static_cast<const T*>(batch->Data());
        AssertInfo(values != nullptr || rows == 0,
                   "scalar batch has null data for {} rows",
                   rows);
        static_cast<void>(BatchValidity(batch));
        this->AddRows(rows);
        owners_.push_back(batch);
    }

    storage::ArtifactPtr
        Build() &&
        override {
        std::vector<index::ScalarBuildBatch<T>> batches;
        batches.reserve(owners_.size());
        for (const auto& owner : owners_) {
            batches.push_back(
                {std::span<const T>(static_cast<const T*>(owner->Data()),
                                    owner->Length()),
                 BatchValidity(owner)});
        }
        return this->BuildBatches(batches);
    }

 private:
    DataType source_type_{DataType::NONE};
    std::vector<FieldDataPtr> owners_;
};

class StringMaterializer final
    : public TypedMaterializerBase<std::string_view> {
 public:
    struct Batch {
        FieldDataPtr owner;
        std::vector<std::string_view> views;
        ValidityView validity;
    };

    StringMaterializer(DataType source_type,
                       int64_t expected_rows,
                       const index::IndexFamily& family,
                       const index::BuildParams& params)
        : TypedMaterializerBase(expected_rows, family, params),
          source_type_(source_type) {
    }

    void
    Add(const FieldDataPtr& input) override {
        AssertInfo(input != nullptr, "string source produced a null batch");
        AssertInfo(
            index::ScalarValueTypesMatch(input->get_data_type(), source_type_),
            "string source type {} disagrees with {}",
            input->get_data_type(),
            source_type_);
        auto batch = std::make_unique<Batch>();
        batch->owner = input;
        batch->validity = BatchValidity(input);
        const auto* values = static_cast<const std::string*>(input->Data());
        AssertInfo(values != nullptr || input->Length() == 0,
                   "string batch has null row data");
        batch->views.reserve(input->Length());
        for (size_t row = 0; row < input->Length(); ++row) {
            batch->views.emplace_back(values[row]);
        }
        this->AddRows(input->Length());
        batches_.push_back(std::move(batch));
    }

    storage::ArtifactPtr
        Build() &&
        override {
        std::vector<index::ScalarBuildBatch<std::string_view>> views;
        views.reserve(batches_.size());
        for (const auto& batch : batches_) {
            views.push_back({batch->views, batch->validity});
        }
        return BuildBatches(views);
    }

 private:
    DataType source_type_{DataType::NONE};
    std::vector<std::unique_ptr<Batch>> batches_;
};

class ArrayViewMaterializer final : public TypedMaterializerBase<ArrayView> {
 public:
    struct Batch {
        FieldDataPtr owner;
        std::vector<ArrayView> views;
        ValidityView validity;
        char empty_data{0};
        uint32_t empty_offset{0};
    };

    ArrayViewMaterializer(DataType element_type,
                          int64_t expected_rows,
                          const index::IndexFamily& family,
                          const index::BuildParams& params)
        : TypedMaterializerBase(expected_rows, family, params),
          element_type_(element_type) {
    }

    void
    Add(const FieldDataPtr& input) override {
        AssertInfo(
            input != nullptr && input->get_data_type() == DataType::ARRAY,
            "ARRAY source has incompatible field data");
        if (dynamic_cast<const FieldData<ArrayValue>*>(input.get())) {
            ThrowInfo(Unsupported,
                      "ordinary ARRAY index cannot consume native list data");
        }
        const auto batch_rows = InspectArrayBatch(input);
        auto batch = std::make_unique<Batch>();
        batch->owner = input;
        batch->validity = BatchValidity(input);
        batch->views.reserve(batch_rows.rows);
        for (size_t row = 0; row < batch_rows.rows; ++row) {
            const bool valid = !batch->validity || batch->validity[row];
            const auto* array = valid ? &batch_rows.legacy[row] : nullptr;
            if (valid)
                ValidateArrayRow(*array, element_type_, row, true);
            const bool empty = !valid || array->length() == 0;
            batch->views.emplace_back(
                empty ? &batch->empty_data : const_cast<char*>(array->data()),
                empty ? 0 : array->length(),
                empty ? 0 : array->byte_size(),
                element_type_,
                empty && IsVariableDataType(element_type_)
                    ? &batch->empty_offset
                    : (empty ? nullptr : array->get_offsets_data()),
                empty ? nullptr : array->get_element_valid_data(),
                !empty && array->is_element_nullable(),
                !empty && array->has_invalid_element());
        }
        this->AddRows(batch_rows.rows);
        batches_.push_back(std::move(batch));
    }

    storage::ArtifactPtr
        Build() &&
        override {
        std::vector<index::ScalarBuildBatch<ArrayView>> views;
        views.reserve(batches_.size());
        for (const auto& batch : batches_) {
            views.push_back({batch->views, batch->validity});
        }
        return BuildBatches(views);
    }

 private:
    DataType element_type_{DataType::NONE};
    std::vector<std::unique_ptr<Batch>> batches_;
};

// Allocate only on the first null. Earlier elements and each new byte
// start valid, including a partial last byte.
class PackedElementValidity {
 public:
    void
    Append(size_t offset, bool present) {
        if (present && bytes_.empty()) {
            return;
        }
        const size_t byte = offset / 8;
        if (byte >= bytes_.size()) {
            bytes_.resize(byte + 1, 0xff);
        }
        if (!present) {
            bytes_[byte] &= ~(1u << (offset % 8));
        }
    }

    ValidityView
    View() const {
        return bytes_.empty() ? ValidityView{}
                              : ValidityView::FromPacked(bytes_.data());
    }

 private:
    std::vector<uint8_t> bytes_;
};

template <typename T>
class NestedArrayMaterializer final : public TypedMaterializerBase<T> {
 public:
    using ValueBuffer = std::conditional_t<std::is_same_v<T, bool>,
                                           FixedVector<bool>,
                                           std::vector<T>>;
    struct Batch {
        ValueBuffer values;
        PackedElementValidity valid;
    };

    NestedArrayMaterializer(DataType element_type,
                            int64_t expected_rows,
                            const index::IndexFamily& family,
                            const index::BuildParams& params)
        : TypedMaterializerBase<T>(expected_rows, family, params),
          element_type_(element_type) {
    }

    void
    Add(const FieldDataPtr& input) override {
        AssertInfo(
            input != nullptr && input->get_data_type() == DataType::ARRAY,
            "nested ARRAY source has incompatible field data");
        const auto validity = BatchValidity(input);
        auto batch = std::make_unique<Batch>();
        const auto append_element = [&](bool present, const T& val) {
            batch->valid.Append(batch->values.size(), present);
            batch->values.push_back(val);
        };
        const auto batch_rows = InspectArrayBatch(input);
        for (size_t row = 0; row < batch_rows.rows; ++row) {
            if (validity && !validity[row])
                continue;
            if (batch_rows.native != nullptr) {
                const auto& value = batch_rows.native[row];
                if (value.is_null())
                    continue;
                const auto view = value.View();
                AssertInfo(
                    CompatibleArrayElementType(view.element_type(),
                                               element_type_),
                    "ARRAY row {} element type {} does not match expected {}",
                    row,
                    view.element_type(),
                    element_type_);
                AddNestedElementCount(element_count_, view.size());
                for (size_t i = 0; i < view.size(); ++i) {
                    const bool present = view.is_valid(i);
                    append_element(
                        present, present ? view.get_data_unchecked<T>(i) : T{});
                }
            } else {
                const auto& array = batch_rows.legacy[row];
                ValidateArrayRow(
                    array, element_type_, row, !std::is_same_v<T, bool>);
                AddNestedElementCount(element_count_, array.length());
                for (int i = 0; i < array.length(); ++i) {
                    const bool present = array.is_element_valid(i);
                    if (!present) {
                        append_element(false, T{});
                    } else if constexpr (std::is_same_v<T, int8_t> ||
                                         std::is_same_v<T, int16_t>) {
                        append_element(
                            true,
                            static_cast<T>(
                                array.get_data_unchecked<int32_t>(i)));
                    } else {
                        append_element(true, array.get_data_unchecked<T>(i));
                    }
                }
            }
        }
        this->AddRows(batch_rows.rows);
        batches_.push_back(std::move(batch));
    }

    storage::ArtifactPtr
        Build() &&
        override {
        std::vector<index::ScalarBuildBatch<T>> views;
        views.reserve(batches_.size());
        for (const auto& batch : batches_) {
            views.push_back({{batch->values.data(), batch->values.size()},
                             batch->valid.View()});
        }
        return this->BuildBatches(views);
    }

 private:
    DataType element_type_{DataType::NONE};
    size_t element_count_{0};
    std::vector<std::unique_ptr<Batch>> batches_;
};

class NestedStringMaterializer final
    : public TypedMaterializerBase<std::string_view> {
 public:
    struct Batch {
        FieldDataPtr owner;
        StructTextValues documents;
    };

    NestedStringMaterializer(DataType element_type,
                             int64_t expected_rows,
                             const index::IndexFamily& family,
                             const index::BuildParams& params)
        : TypedMaterializerBase(expected_rows, family, params),
          element_type_(element_type) {
    }

    void
    Add(const FieldDataPtr& input) override {
        AssertInfo(
            input != nullptr && input->get_data_type() == DataType::ARRAY,
            "nested string ARRAY source has incompatible field data");
        const auto validity = BatchValidity(input);
        const auto batch_rows = InspectArrayBatch(input);
        auto batch = std::make_unique<Batch>();
        batch->owner = input;
        for (size_t row = 0; row < batch_rows.rows; ++row) {
            if (validity && !validity[row]) {
                continue;
            }
            if (batch_rows.native != nullptr) {
                const auto& value = batch_rows.native[row];
                if (value.is_null())
                    continue;
                const auto view = value.View();
                AddNestedElementCount(element_count_, view.size());
                batch->documents.Append(view);
            } else {
                const auto& array = batch_rows.legacy[row];
                ValidateArrayRow(array, element_type_, row, false);
                AddNestedElementCount(element_count_, array.length());
                batch->documents.Append(array);
            }
        }
        this->AddRows(batch_rows.rows);
        batches_.push_back(std::move(batch));
    }

    storage::ArtifactPtr
        Build() &&
        override {
        std::vector<index::ScalarBuildBatch<std::string_view>> views;
        views.reserve(batches_.size());
        for (const auto& batch : batches_) {
            views.push_back(
                {batch->documents.values,
                 ValidityView::FromExpanded(batch->documents.Validity())});
        }
        return BuildBatches(views);
    }

 private:
    DataType element_type_{DataType::NONE};
    size_t element_count_{0};
    std::vector<std::unique_ptr<Batch>> batches_;
};

class StreamingTextMaterializer final : public BuildInputMaterializer {
 public:
    StreamingTextMaterializer(DataType element_type,
                              DataType value_type,
                              int64_t expected_rows,
                              const index::BuildParams& params)
        : element_type_(element_type),
          source_type_(value_type),
          expected_rows_(expected_rows) {
        auto document_params = params;
        if (element_type != DataType::NONE) {
            document_params["nested"] = false;
            document_params["is_nested"] = false;
            document_params["field_type"] = static_cast<int>(value_type);
        }
        builder_ = index::CreateTextIndexBuilder(document_params);
        AssertInfo(builder_ != nullptr, "text builder must not be null");
        spec_ = builder_->InputSpec();
        AssertInfo(spec_.side_inputs.empty(),
                   "text builder declared unsupported side input");
    }

    const index::BuilderInputSpec&
    InputSpec() const override {
        return spec_;
    }

    void
    Add(const FieldDataPtr& input) override {
        AssertInfo(!consumed_,
                   "cannot add to consumed streaming text materializer");
        AssertInfo(input != nullptr, "text source produced a null batch");
        const auto rows = input->Length();
        CheckRows(rows);

        const auto validity = BatchValidity(input);
        if (element_type_ == DataType::NONE) {
            AssertInfo(index::ScalarValueTypesMatch(input->get_data_type(),
                                                    source_type_),
                       "incompatible text source type {}",
                       input->get_data_type());
            // AddBatch consumes borrowed views synchronously. No previous
            // batch has to survive until Finish.
            const auto* values = static_cast<const std::string*>(input->Data());
            AssertInfo(rows == 0 || values, "text batch has no values");
            std::vector<std::string_view> views;
            views.reserve(rows);
            for (size_t i = 0; i < rows; ++i) {
                views.emplace_back(values[i]);
            }
            AddStrings({views, validity});
            return;
        }
        AssertInfo(input->get_data_type() == DataType::ARRAY,
                   "nested string ARRAY source has incompatible field data");
        const auto batch_rows = InspectArrayBatch(input);
        documents_.Clear();
        for (size_t row = 0; row < rows; ++row) {
            if (validity && !validity[row]) {
                continue;
            }
            if (batch_rows.native != nullptr) {
                const auto& value = batch_rows.native[row];
                if (value.is_null()) {
                    continue;
                }
                documents_.Append(value.View());
            } else {
                const auto& array = batch_rows.legacy[row];
                ValidateArrayRow(array, element_type_, row, false);
                documents_.Append(array);
            }
        }
        if (!documents_.values.empty()) {
            builder_->AddBatch(
                {documents_.values,
                 ValidityView::FromExpanded(documents_.Validity())});
            document_count_ += documents_.values.size();
        }
        rows_seen_ += static_cast<int64_t>(rows);
    }

    void
    LoadSorted(arrow::RecordBatchReader& reader, bool nullable) {
        for (;;) {
            std::shared_ptr<arrow::RecordBatch> batch;
            const auto status = reader.ReadNext(&batch);
            if (!status.ok()) {
                ThrowInfo(milvus::storage::ArrowStatusToErrorCode(status),
                          "read text index input: {}",
                          status.ToString());
            }
            if (batch == nullptr) {
                break;
            }
            AssertInfo(batch->num_columns() == 1 &&
                           batch->column(0)->type_id() == arrow::Type::STRING &&
                           batch->column(0)->length() == batch->num_rows() &&
                           (nullable || batch->column(0)->null_count() == 0),
                       "invalid sorted Arrow input for text index");
            const auto& values =
                static_cast<const arrow::StringArray&>(*batch->column(0));
            CheckRows(values.length());
            if (values.length() == 0) {
                continue;
            }
            const auto valid =
                ValidityView::FromPacked(values.null_bitmap_data())
                    .Subview(values.offset());
            std::vector<std::string_view> views;
            views.reserve(values.length());
            for (int64_t i = 0; i < values.length(); ++i) {
                views.emplace_back(values.GetView(i));
            }
            AddStrings({views, valid});
        }
        // Admission must never see a partially loaded stream.
        CheckComplete();
    }

    void
    AddMissingStructRows(int64_t rows, size_t null_documents) override {
        AssertInfo(!consumed_,
                   "cannot add to consumed streaming text materializer");
        AssertInfo(rows >= 0 && rows_seen_ <= expected_rows_ &&
                       rows <= expected_rows_ - rows_seen_,
                   "scalar source exceeds expected row count {}",
                   expected_rows_);
        if (null_documents > 0) {
            builder_->AddNullDocuments(null_documents);
            document_count_ += null_documents;
        }
        rows_seen_ += rows;
    }

    storage::ArtifactPtr
        Build() &&
        override {
        AssertInfo(!consumed_,
                   "streaming text materializer was already consumed");
        consumed_ = true;
        CheckComplete();
        auto builder = std::move(builder_);
        return std::move(*builder).Finish(document_count_);
    }

 private:
    void
    CheckRows(size_t rows) const {
        AssertInfo(rows_seen_ <= expected_rows_ &&
                       rows <= static_cast<size_t>(expected_rows_ - rows_seen_),
                   "scalar source exceeds expected row count {}",
                   expected_rows_);
    }

    void
    CheckComplete() const {
        AssertInfo(rows_seen_ == expected_rows_,
                   "scalar source produced {} rows, expected {}",
                   rows_seen_,
                   expected_rows_);
    }

    void
    AddStrings(const index::ScalarBuildBatch<std::string_view>& batch) {
        builder_->AddBatch(batch);
        rows_seen_ += static_cast<int64_t>(batch.values.size());
        document_count_ += batch.values.size();
    }

    DataType element_type_{DataType::NONE};
    DataType source_type_;
    int64_t expected_rows_{0};
    int64_t rows_seen_{0};
    size_t document_count_{0};
    std::unique_ptr<index::TextIndexBuilder> builder_;
    index::BuilderInputSpec spec_;
    StructTextValues documents_;
    bool consumed_{false};
};

template <typename T>
BuildInputMaterializerPtr
MakeFixed(DataType source_type,
          int64_t expected_rows,
          const index::IndexFamily& family,
          const index::BuildParams& params) {
    return std::make_unique<FixedMaterializer<T>>(
        source_type, expected_rows, family, params);
}

template <typename T>
BuildInputMaterializerPtr
MakeNested(DataType element_type,
           int64_t expected_rows,
           const index::IndexFamily& family,
           const index::BuildParams& params) {
    return std::make_unique<NestedArrayMaterializer<T>>(
        element_type, expected_rows, family, params);
}

}  // namespace

void
AddNestedElementCount(size_t& count, size_t slots) {
    constexpr size_t limit = std::numeric_limits<int32_t>::max() - 1;
    if (slots > limit - count) {
        ThrowInfo(
            Unsupported,
            "nested scalar index supports at most {} elements, got {} + {}",
            limit,
            count,
            slots);
    }
    count += slots;
}

BuildInputMaterializerPtr
MaterializeSortedText(arrow::RecordBatchReader& reader,
                      DataType source_type,
                      bool nullable,
                      int64_t expected_rows,
                      const index::BuildParams& params) {
    auto materializer = std::make_unique<StreamingTextMaterializer>(
        DataType::NONE, source_type, expected_rows, params);
    materializer->LoadSorted(reader, nullable);
    return materializer;
}

BuildInputMaterializerPtr
MakeScalarBuildInputMaterializer(DataType source_type,
                                 DataType value_type,
                                 int64_t expected_rows,
                                 const index::IndexFamily& family,
                                 const index::BuildParams& params) {
    AssertInfo(params.is_object(), "build parameters must be an object");
    if (source_type == DataType::JSON) {
        AssertInfo(!ParseNested(params),
                   "JSON build input supports only the row coordinate domain");
        return MakeJsonBuildMaterializer(
            value_type, expected_rows, family, params);
    }

    const auto nested = ParseNested(params);
    const auto element_type = ResolveArrayElementType(params);
    if (source_type == DataType::ARRAY) {
        AssertInfo(element_type != DataType::NONE &&
                       IsSupportedScalarType(element_type) &&
                       element_type != DataType::GEOMETRY &&
                       element_type != DataType::TIMESTAMPTZ,
                   "unsupported ARRAY element type {}",
                   element_type);
        if (!nested) {
            AssertInfo(
                index::ScalarValueTypesMatch(value_type, element_type),
                "ordinary ARRAY value type {} conflicts with element type {}",
                value_type,
                element_type);
            return std::make_unique<ArrayViewMaterializer>(
                element_type, expected_rows, family, params);
        }
        AssertInfo(index::ScalarValueTypesMatch(value_type, element_type),
                   "nested ARRAY value type {} conflicts with element type {}",
                   value_type,
                   element_type);
        switch (value_type) {
            case DataType::BOOL:
                return MakeNested<bool>(
                    element_type, expected_rows, family, params);
            case DataType::INT8:
                return MakeNested<int8_t>(
                    element_type, expected_rows, family, params);
            case DataType::INT16:
                return MakeNested<int16_t>(
                    element_type, expected_rows, family, params);
            case DataType::INT32:
                return MakeNested<int32_t>(
                    element_type, expected_rows, family, params);
            case DataType::INT64:
                return MakeNested<int64_t>(
                    element_type, expected_rows, family, params);
            case DataType::FLOAT:
                return MakeNested<float>(
                    element_type, expected_rows, family, params);
            case DataType::DOUBLE:
                return MakeNested<double>(
                    element_type, expected_rows, family, params);
            case DataType::STRING:
            case DataType::VARCHAR:
            case DataType::TEXT:
                if (family == index::families::kText) {
                    return std::make_unique<StreamingTextMaterializer>(
                        element_type, value_type, expected_rows, params);
                }
                return std::make_unique<NestedStringMaterializer>(
                    element_type, expected_rows, family, params);
            default:
                ThrowInfo(Unsupported,
                          "unsupported nested ARRAY value type {}",
                          value_type);
        }
    }

    AssertInfo(!nested, "nested build input requires ARRAY field type");
    AssertInfo(IsSupportedScalarType(source_type) &&
                   index::ScalarValueTypesMatch(source_type, value_type),
               "field type {} does not match scalar value type {}",
               source_type,
               value_type);
    switch (value_type) {
        case DataType::BOOL:
            return MakeFixed<bool>(source_type, expected_rows, family, params);
        case DataType::INT8:
            return MakeFixed<int8_t>(
                source_type, expected_rows, family, params);
        case DataType::INT16:
            return MakeFixed<int16_t>(
                source_type, expected_rows, family, params);
        case DataType::INT32:
            return MakeFixed<int32_t>(
                source_type, expected_rows, family, params);
        case DataType::INT64:
            return MakeFixed<int64_t>(
                source_type, expected_rows, family, params);
        case DataType::FLOAT:
            return MakeFixed<float>(source_type, expected_rows, family, params);
        case DataType::DOUBLE:
            return MakeFixed<double>(
                source_type, expected_rows, family, params);
        case DataType::STRING:
        case DataType::VARCHAR:
        case DataType::TEXT:
            if (family == index::families::kText) {
                return std::make_unique<StreamingTextMaterializer>(
                    DataType::NONE, source_type, expected_rows, params);
            }
            [[fallthrough]];
        case DataType::GEOMETRY:
            return std::make_unique<StringMaterializer>(
                source_type, expected_rows, family, params);
        default:
            ThrowInfo(Unsupported,
                      "unsupported scalar build value type {}",
                      value_type);
    }
}

}  // namespace milvus::indexbuilder
