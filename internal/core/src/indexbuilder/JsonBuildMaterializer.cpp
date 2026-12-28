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

#include "indexbuilder/JsonBuildMaterializer.h"

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

#include "common/Array.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "common/Json.h"
#include "common/JsonCastFunction.h"
#include "common/JsonCastType.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/ParamUtils.h"
#include "index/contracts/Registry.h"
#include "index/contracts/build/ScalarBuildInput.h"
#include "index/scalar/json/JsonProjectedIndexArtifact.h"
#include "index/scalar/ngram/JsonProjectedString.h"
#include "simdjson/dom/array.h"
#include "simdjson/dom/element.h"

namespace milvus::indexbuilder {
namespace {

constexpr size_t kChunkRows = 64 * 1024;

struct ProjectionParams {
    std::string json_path;
    JsonCastType cast_type;
    JsonCastFunction cast_function;
    bool emit_legacy_non_exist_sidecar{true};
};

enum class RowPresence {
    FieldNull,
    NoValue,
    Present,
    JsonNull,
    EmptyContainer
};

struct PresenceOffsets {
    std::vector<size_t> non_exist;
    index::JsonPresentEmptyOffsets present_empty;

    void
    Record(size_t row, RowPresence presence) {
        if (presence == RowPresence::Present) {
            return;
        }
        // Preserve the legacy bitmap for old readers of both index layouts.
        non_exist.push_back(row);
        if (presence == RowPresence::JsonNull) {
            present_empty.null_values.push_back(row);
        } else if (presence == RowPresence::EmptyContainer) {
            present_empty.empty_containers.push_back(row);
        }
    }
};

std::string
ReadString(const index::BuildParams& params,
           std::string_view key,
           bool required) {
    if (!params.contains(key)) {
        AssertInfo(!required, "typed JSON build requires parameter {}", key);
        return {};
    }
    AssertInfo(params.at(key).is_string(),
               "typed JSON parameter {} must be a string",
               key);
    return params.at(key).get<std::string>();
}

DataType
RequireDataType(const index::BuildParams& params, std::string_view key) {
    AssertInfo(
        params.contains(key), "typed JSON build requires parameter {}", key);
    return index::ParseDataTypeValue(params.at(key), key);
}

ProjectionParams
ParseProjectionParams(DataType value_type,
                      const index::IndexFamily& family,
                      const index::BuildParams& params) {
    AssertInfo(params.is_object(),
               "typed JSON build parameters must be an object");
    AssertInfo(RequireDataType(params, "field_type") == DataType::JSON,
               "typed JSON build requires JSON field_type");
    const auto nested =
        index::ReadNestedConfigParam(params, "typed JSON projection");
    AssertInfo(nested.has_value() && !*nested,
               "typed JSON projection requires normalized row domain");
    for (const auto key : {std::string_view("element_type"),
                           std::string_view("array_element_type")}) {
        if (params.contains(key)) {
            AssertInfo(RequireDataType(params, key) == DataType::NONE,
                       "typed JSON outer parameter {} must be NONE",
                       key);
        }
    }

    const auto cast_name = ReadString(params, JSON_CAST_TYPE, true);
    AssertInfo(cast_name == "BOOL" || cast_name == "DOUBLE" ||
                   cast_name == "VARCHAR" || cast_name == "ARRAY_BOOL" ||
                   cast_name == "ARRAY_DOUBLE" || cast_name == "ARRAY_VARCHAR",
               "unsupported typed JSON cast type {}",
               cast_name);
    const auto cast_type = JsonCastType::FromString(cast_name);
    AssertInfo(value_type == index::JsonProjectedValueTypeForCast(cast_type) &&
                   RequireDataType(params, "value_type") == value_type,
               "typed JSON value_type disagrees with cast {}",
               cast_type);

    const auto index_type = ReadString(params, index::INDEX_TYPE, true);
    const bool scalar = cast_type.data_type() != JsonCastType::DataType::ARRAY;
    bool family_supported = false;
    if (family == index::families::kHybrid) {
        family_supported = index_type == index::HYBRID_INDEX_TYPE;
    } else if (family == index::families::kInverted) {
        family_supported = index_type == index::INVERTED_INDEX_TYPE;
    } else if (family == index::families::kSort) {
        family_supported = index_type == index::ASCENDING_SORT &&
                           index::IsJsonSortCast(cast_type);
    } else if (family == index::families::kBitmap) {
        family_supported =
            index_type == index::BITMAP_INDEX_TYPE && scalar &&
            (value_type == DataType::BOOL || value_type == DataType::VARCHAR);
    } else if (family == index::families::kNgram) {
        family_supported = index_type == index::NGRAM_INDEX_TYPE && scalar &&
                           value_type == DataType::VARCHAR;
    }
    // AdaptIndexType checks the cast element type only, so an ARRAY cast on a
    // scalar-only family reaches here from a config the Go checkers accepted
    // when it was created (the NGRAM checker had no cast check before
    // #44157). Unsupported fails the build task once instead of re-dispatching
    // it.
    if (!family_supported) {
        ThrowInfo(Unsupported,
                  "typed JSON cast {} is not supported by family {}",
                  cast_type,
                  family);
    }

    const bool has_json_path = params.contains(JSON_PATH);
    const bool has_nested_path = params.contains("nested_path");
    AssertInfo(has_json_path || has_nested_path,
               "typed JSON build requires json_path");
    const auto json_path =
        has_json_path ? ReadString(params, JSON_PATH, true) : std::string{};
    const auto nested_path = has_nested_path
                                 ? ReadString(params, "nested_path", true)
                                 : std::string{};
    AssertInfo(!has_json_path || !has_nested_path || json_path == nested_path,
               "typed JSON json_path and nested_path disagree");
    auto path = has_json_path ? json_path : nested_path;
    static_cast<void>(index::JsonProjectedIndexSpec(path, cast_type, 0));

    // An unknown or inapplicable json_cast_function is ignored, as the legacy
    // builder did: FromString maps an unknown name to kUnknown, and
    // ExtractScalar applies a function only to the scalar type it matches
    // (STRING_TO_DOUBLE on a DOUBLE cast). Array and NGRAM projections never
    // apply one. Existing indexes can carry such a function because only the
    // INVERTED checker validated the key when they were created;
    // indexparamcheck rejects these combinations for new indexes.
    return {std::move(path),
            cast_type,
            JsonCastFunction::FromString(
                ReadString(params, JSON_CAST_FUNCTION, false)),
            family != index::families::kNgram};
}

index::BuildParams
MakeInnerParams(const index::IndexFamily& family,
                JsonCastType cast_type,
                DataType value_type,
                const index::BuildParams& outer) {
    auto inner = outer;
    if (cast_type.data_type() == JsonCastType::DataType::ARRAY) {
        inner["field_type"] = static_cast<int32_t>(DataType::ARRAY);
        inner["element_type"] = static_cast<int32_t>(value_type);
        inner["array_element_type"] = static_cast<int32_t>(value_type);
    } else if (family == index::families::kHybrid) {
        inner["field_type"] = static_cast<int32_t>(value_type);
        inner["element_type"] = static_cast<int32_t>(DataType::NONE);
        inner["array_element_type"] = static_cast<int32_t>(DataType::NONE);
    }
    return inner;
}

class JsonBatch {
 public:
    explicit JsonBatch(const FieldDataPtr& batch) : owner_(batch) {
        AssertInfo(
            owner_ != nullptr && owner_->get_data_type() == DataType::JSON,
            "typed JSON source has incompatible field data");
        documents_ = static_cast<const Json*>(owner_->Data());
        AssertInfo(documents_ != nullptr || owner_->Length() == 0,
                   "JSON batch has null row data");
        validity_ = owner_->IsNullable()
                        ? ValidityView::FromPacked(owner_->ValidData())
                        : ValidityView{};
        AssertInfo(!owner_->IsNullable() || owner_->Length() == 0 || validity_,
                   "nullable JSON batch has no validity bitmap");
    }

    size_t
    Count() const {
        return owner_->Length();
    }

    bool
    IsValid(size_t row) const {
        return !validity_ || validity_[row];
    }

    const Json&
    Document(size_t row) const {
        return documents_[row];
    }

 private:
    FieldDataPtr owner_;
    const Json* documents_{nullptr};
    ValidityView validity_;
};

bool
IsLegacyEmptyValue(simdjson::dom::element value) {
    switch (value.type()) {
        case simdjson::dom::element_type::OBJECT: {
            const auto object = value.get_object().value();
            for (const auto field : object) {
                if (!IsLegacyEmptyValue(field.value)) {
                    return false;
                }
            }
            return true;
        }
        case simdjson::dom::element_type::ARRAY: {
            const auto array = value.get_array().value();
            for (const auto element : array) {
                if (!IsLegacyEmptyValue(element)) {
                    return false;
                }
            }
            return true;
        }
        default:
            return value.is_null();
    }
}

struct LocatedValue {
    RowPresence presence;
    std::optional<simdjson::dom::element> element;
};

LocatedValue
Locate(const JsonBatch& batch, size_t row, const ProjectionParams& params) {
    if (!batch.IsValid(row)) {
        return {RowPresence::FieldNull, std::nullopt};
    }
    const auto& document = batch.Document(row);
    // A valid row with empty bytes has no document, so no path exists in it.
    if (document.size() == 0) {
        return {RowPresence::NoValue, std::nullopt};
    }
    const auto root = document.dom_doc();
    if (root.error() != simdjson::SUCCESS) {
        return {RowPresence::NoValue, std::nullopt};
    }
    simdjson::dom::element element;
    if (params.json_path.empty()) {
        element = root.value_unsafe();
    } else if (std::memchr(document.data().data(), '\\', document.size()) ==
               nullptr) {
        // Without a backslash in the raw JSON bytes, no object key can be
        // escaped, so DOM at_pointer resolves the exact same member as
        // on-demand in a single traversal.
        const auto resolved = root.value_unsafe().at_pointer(params.json_path);
        if (resolved.error() != simdjson::SUCCESS) {
            return {RowPresence::NoValue, std::nullopt};
        }
        element = resolved.value_unsafe();
    } else {
        // Backslash present on a non-root path: resolve via on-demand
        // at_pointer so presence, JSON null, legacy emptiness, and value
        // extraction all come from the exact same literal-key member as raw
        // Json::exist/is_null/at (including when an escaped key and a literal
        // key coexist in the same object).
        auto ondemand = document.doc();
        if (ondemand.error() != simdjson::SUCCESS) {
            return {RowPresence::NoValue, std::nullopt};
        }
        auto resolved = ondemand.at_pointer(params.json_path);
        if (resolved.error() != simdjson::SUCCESS) {
            return {RowPresence::NoValue, std::nullopt};
        }
        auto raw_slice = resolved.value_unsafe().raw_json();
        if (raw_slice.error() != simdjson::SUCCESS) {
            return {RowPresence::NoValue, std::nullopt};
        }
        const auto raw_member = raw_slice.value_unsafe();
        const simdjson::padded_string padded_member(raw_member);
        thread_local simdjson::dom::parser member_parser;
        element = detail::ParseResolvedJsonMember(
            member_parser, raw_member, padded_member);
    }
    if (element.is_null()) {
        return {RowPresence::JsonNull, element};
    }
    if (IsLegacyEmptyValue(element)) {
        return {RowPresence::EmptyContainer, element};
    }
    return {RowPresence::Present, element};
}

template <typename T>
std::optional<T>
ExtractScalar(const simdjson::dom::element& element,
              const ProjectionParams& params) {
    if constexpr (std::is_same_v<T, double>) {
        if (params.cast_function.match<double>()) {
            switch (element.type()) {
                case simdjson::dom::element_type::DOUBLE:
                    return element.get_double().value_unsafe();
                case simdjson::dom::element_type::INT64:
                    return static_cast<double>(
                        element.get_int64().value_unsafe());
                case simdjson::dom::element_type::UINT64:
                    return static_cast<double>(
                        element.get_uint64().value_unsafe());
                case simdjson::dom::element_type::STRING: {
                    auto str = element.get_string();
                    if (str.error() != simdjson::SUCCESS) {
                        return std::nullopt;
                    }
                    return params.cast_function.cast<double, std::string>(
                        std::string(str.value_unsafe()));
                }
                default:
                    return std::nullopt;
            }
        }
    }
    auto value = element.get<T>();
    if (value.error() != simdjson::SUCCESS)
        return std::nullopt;
    return value.value_unsafe();
}

template <typename T>
class ProjectedBase : public BuildInputMaterializer {
 public:
    ProjectedBase(
        std::unique_ptr<index::IArtifactBuilder<index::ScalarBuildInput<T>>>
            builder,
        ProjectionParams params,
        int64_t expected_rows)
        : builder_(std::move(builder)),
          params_(std::move(params)),
          expected_rows_(expected_rows) {
        AssertInfo(builder_ != nullptr,
                   "typed JSON materializer has no builder");
        spec_ = builder_->InputSpec();
        AssertInfo(spec_.side_inputs.empty(),
                   "typed JSON builder declared unsupported side input");
    }

    const index::BuilderInputSpec&
    InputSpec() const override {
        return spec_;
    }

 protected:
    const ProjectionParams&
    Params() const {
        return params_;
    }

    void
    AddRows(size_t rows, const PresenceOffsets& local) {
        AssertInfo(
            rows <= static_cast<size_t>(std::numeric_limits<int64_t>::max()) &&
                row_count_ <= expected_rows_ &&
                static_cast<int64_t>(rows) <= expected_rows_ - row_count_,
            "typed JSON source exceeds expected row count {}",
            expected_rows_);
        const auto append = [&](auto& dest, const auto& offsets) {
            for (const auto offset : offsets) {
                AssertInfo(offset < rows,
                           "typed JSON local presence offset is out of range");
                dest.push_back(static_cast<size_t>(row_count_) + offset);
            }
        };
        append(offsets_.non_exist, local.non_exist);
        append(offsets_.present_empty.null_values,
               local.present_empty.null_values);
        append(offsets_.present_empty.empty_containers,
               local.present_empty.empty_containers);
        row_count_ += static_cast<int64_t>(rows);
    }

    storage::ArtifactPtr
    BuildProjected(std::span<const index::ScalarBuildBatch<T>> batches) {
        AssertInfo(row_count_ == expected_rows_,
                   "typed JSON source produced {} rows, expected {}",
                   row_count_,
                   expected_rows_);
        index::ScalarBuildInput<T> input{batches};
        auto builder = std::move(builder_);
        try {
            auto inner = std::move(*builder).Build(input);
            return std::make_unique<index::JsonProjectedIndexArtifact>(
                std::move(inner),
                params_.json_path,
                params_.cast_type,
                row_count_,
                std::move(offsets_.non_exist),
                params_.emit_legacy_non_exist_sidecar,
                std::move(offsets_.present_empty));
        } catch (...) {
            builder.reset();
            throw;
        }
    }

 private:
    std::unique_ptr<index::IArtifactBuilder<index::ScalarBuildInput<T>>>
        builder_;
    ProjectionParams params_;
    index::BuilderInputSpec spec_;
    int64_t expected_rows_{0};
    int64_t row_count_{0};
    PresenceOffsets offsets_;
};

template <typename T>
class ScalarProjectedMaterializer final : public ProjectedBase<T> {
 public:
    struct Batch {
        std::vector<T> values;
        std::unique_ptr<bool[]> validity;
        size_t size{0};
    };
    using ProjectedBase<T>::ProjectedBase;

    void
    Add(const FieldDataPtr& input) override {
        const JsonBatch source(input);
        for (size_t begin = 0; begin < source.Count(); begin += kChunkRows) {
            const auto count = std::min(kChunkRows, source.Count() - begin);
            PresenceOffsets offsets;
            auto batch = std::make_unique<Batch>();
            batch->values.resize(count);
            batch->validity =
                count == 0 ? nullptr : std::make_unique<bool[]>(count);
            batch->size = count;
            for (size_t i = 0; i < count; ++i) {
                const auto row = begin + i;
                const auto located = Locate(source, row, this->Params());
                offsets.Record(i, located.presence);
                if (located.presence != RowPresence::Present) {
                    batch->values[i] = T{};
                    batch->validity[i] = false;
                    continue;
                }
                const auto value =
                    ExtractScalar<T>(*located.element, this->Params());
                batch->values[i] = value.value_or(T{});
                batch->validity[i] = value.has_value();
            }
            this->AddRows(count, offsets);
            batches_.push_back(std::move(batch));
        }
    }

    storage::ArtifactPtr
        Build() &&
        override {
        std::vector<index::ScalarBuildBatch<T>> views;
        views.reserve(batches_.size());
        for (const auto& batch : batches_) {
            views.push_back(
                {batch->values,
                 ValidityView::FromExpanded(batch->validity.get())});
        }
        return this->BuildProjected(views);
    }

 private:
    std::vector<std::unique_ptr<Batch>> batches_;
};

template <>
class ScalarProjectedMaterializer<bool> final : public ProjectedBase<bool> {
 public:
    struct Batch {
        std::unique_ptr<bool[]> values;
        std::unique_ptr<bool[]> validity;
        size_t size{0};
    };
    using ProjectedBase<bool>::ProjectedBase;

    void
    Add(const FieldDataPtr& input) override {
        const JsonBatch source(input);
        for (size_t begin = 0; begin < source.Count(); begin += kChunkRows) {
            const auto count = std::min(kChunkRows, source.Count() - begin);
            PresenceOffsets offsets;
            auto batch = std::make_unique<Batch>();
            batch->values =
                count == 0 ? nullptr : std::make_unique<bool[]>(count);
            batch->validity =
                count == 0 ? nullptr : std::make_unique<bool[]>(count);
            batch->size = count;
            for (size_t i = 0; i < count; ++i) {
                const auto row = begin + i;
                const auto located = Locate(source, row, this->Params());
                offsets.Record(i, located.presence);
                if (located.presence != RowPresence::Present) {
                    batch->values[i] = false;
                    batch->validity[i] = false;
                    continue;
                }
                const auto value =
                    ExtractScalar<bool>(*located.element, this->Params());
                batch->values[i] = value.value_or(false);
                batch->validity[i] = value.has_value();
            }
            this->AddRows(count, offsets);
            batches_.push_back(std::move(batch));
        }
    }

    storage::ArtifactPtr
        Build() &&
        override {
        std::vector<index::ScalarBuildBatch<bool>> views;
        views.reserve(batches_.size());
        for (const auto& batch : batches_) {
            views.push_back(
                {{batch->values.get(), batch->size},
                 ValidityView::FromExpanded(batch->validity.get())});
        }
        return BuildProjected(views);
    }

 private:
    std::vector<std::unique_ptr<Batch>> batches_;
};

class StringProjectedMaterializer final
    : public ProjectedBase<std::string_view> {
 public:
    struct Batch {
        std::vector<std::string> owners;
        std::vector<std::string_view> values;
        std::unique_ptr<bool[]> validity;
    };
    using ProjectedBase<std::string_view>::ProjectedBase;

    void
    Add(const FieldDataPtr& input) override {
        const JsonBatch source(input);
        for (size_t begin = 0; begin < source.Count(); begin += kChunkRows) {
            const auto count = std::min(kChunkRows, source.Count() - begin);
            PresenceOffsets offsets;
            auto batch = std::make_unique<Batch>();
            batch->owners.resize(count);
            batch->values.resize(count);
            batch->validity =
                count == 0 ? nullptr : std::make_unique<bool[]>(count);
            for (size_t i = 0; i < count; ++i) {
                const auto row = begin + i;
                const auto located = Locate(source, row, Params());
                offsets.Record(i, located.presence);
                if (located.presence != RowPresence::Present) {
                    batch->validity[i] = false;
                    continue;
                }
                const auto value =
                    ExtractScalar<std::string_view>(*located.element, Params());
                if (value.has_value())
                    batch->owners[i].assign(*value);
                batch->validity[i] = value.has_value();
            }
            for (size_t i = 0; i < count; ++i)
                batch->values[i] = batch->owners[i];
            AddRows(count, offsets);
            batches_.push_back(std::move(batch));
        }
    }

    storage::ArtifactPtr
        Build() &&
        override {
        std::vector<index::ScalarBuildBatch<std::string_view>> views;
        views.reserve(batches_.size());
        for (const auto& batch : batches_) {
            views.push_back(
                {batch->values,
                 ValidityView::FromExpanded(batch->validity.get())});
        }
        return BuildProjected(views);
    }

 private:
    std::vector<std::unique_ptr<Batch>> batches_;
};

class NgramProjectedMaterializer final
    : public ProjectedBase<index::JsonProjectedString> {
 public:
    struct Batch {
        std::vector<std::string> owners;
        std::vector<index::JsonProjectedString> values;
    };
    using ProjectedBase<index::JsonProjectedString>::ProjectedBase;

    void
    Add(const FieldDataPtr& input) override {
        const JsonBatch source(input);
        for (size_t begin = 0; begin < source.Count(); begin += kChunkRows) {
            const auto count = std::min(kChunkRows, source.Count() - begin);
            PresenceOffsets offsets;
            auto batch = std::make_unique<Batch>();
            batch->owners.resize(count);
            batch->values.resize(count);
            std::vector<index::JsonProjectedStringState> states(count);
            for (size_t i = 0; i < count; ++i) {
                const auto row = begin + i;
                const auto located = Locate(source, row, Params());
                offsets.Record(i, located.presence);
                if (located.presence == RowPresence::FieldNull) {
                    states[i] = index::JsonProjectedStringState::FieldNull;
                } else if (located.presence != RowPresence::Present) {
                    states[i] = index::JsonProjectedStringState::NoValue;
                } else {
                    const auto value = ExtractScalar<std::string_view>(
                        *located.element, Params());
                    if (value.has_value()) {
                        batch->owners[i].assign(*value);
                        states[i] = index::JsonProjectedStringState::Value;
                    } else {
                        // Existing-but-bad-cast is not a non-exist offset.
                        states[i] = index::JsonProjectedStringState::NoValue;
                    }
                }
            }
            for (size_t i = 0; i < count; ++i) {
                batch->values[i] = {batch->owners[i], states[i]};
            }
            AddRows(count, offsets);
            batches_.push_back(std::move(batch));
        }
    }

    storage::ArtifactPtr
        Build() &&
        override {
        std::vector<index::ScalarBuildBatch<index::JsonProjectedString>> views;
        views.reserve(batches_.size());
        for (const auto& batch : batches_) views.push_back({batch->values, {}});
        return BuildProjected(views);
    }

 private:
    std::vector<std::unique_ptr<Batch>> batches_;
};

class ArrayProjectedMaterializer final : public ProjectedBase<ArrayView> {
 public:
    struct Row {
        std::vector<uint8_t> bool_values;
        std::vector<double> double_values;
        std::string string_bytes;
        std::vector<uint32_t> string_offsets;
        char empty_data{0};
        uint32_t empty_offset{0};
    };
    struct Batch {
        std::vector<Row> rows;
        std::vector<ArrayView> views;
        std::unique_ptr<bool[]> validity;
    };

    ArrayProjectedMaterializer(std::unique_ptr<index::IArtifactBuilder<
                                   index::ScalarBuildInput<ArrayView>>> builder,
                               ProjectionParams params,
                               int64_t expected_rows,
                               DataType element_type,
                               bool require_array)
        : ProjectedBase(std::move(builder), std::move(params), expected_rows),
          element_type_(element_type),
          require_array_(require_array) {
    }

    void
    Add(const FieldDataPtr& input) override {
        const JsonBatch source(input);
        for (size_t begin = 0; begin < source.Count(); begin += kChunkRows) {
            const auto count = std::min(kChunkRows, source.Count() - begin);
            PresenceOffsets offsets;
            auto batch = std::make_unique<Batch>();
            batch->rows.resize(count);
            batch->views.reserve(count);
            batch->validity =
                count == 0 ? nullptr : std::make_unique<bool[]>(count);
            for (size_t i = 0; i < count; ++i) {
                const auto row = begin + i;
                const auto located = Locate(source, row, Params());
                offsets.Record(i, located.presence);
                batch->validity[i] = located.presence != RowPresence::FieldNull;
                if (located.presence == RowPresence::Present ||
                    located.presence == RowPresence::EmptyContainer) {
                    const bool is_array =
                        ExtractArray(*located.element, batch->rows[i]);
                    if (require_array_) {
                        // CONTAINS is unknown for missing, null and non-array
                        // paths, but valid for empty/all-uncastable arrays.
                        batch->validity[i] = is_array;
                    }
                } else if (require_array_) {
                    batch->validity[i] = false;
                }
            }
            for (auto& row : batch->rows) batch->views.push_back(MakeView(row));
            AddRows(count, offsets);
            batches_.push_back(std::move(batch));
        }
    }

    storage::ArtifactPtr
        Build() &&
        override {
        std::vector<index::ScalarBuildBatch<ArrayView>> views;
        views.reserve(batches_.size());
        for (const auto& batch : batches_) {
            views.push_back(
                {batch->views,
                 ValidityView::FromExpanded(batch->validity.get())});
        }
        return BuildProjected(views);
    }

 private:
    bool
    ExtractArray(simdjson::dom::element node, Row& row) const {
        auto array = node.get_array();
        if (array.error() != simdjson::SUCCESS)
            return false;
        for (const auto element : array.value_unsafe()) {
            if (element_type_ == DataType::BOOL) {
                auto value = element.get<bool>();
                if (value.error() == simdjson::SUCCESS)
                    row.bool_values.push_back(value.value() ? 1 : 0);
            } else if (element_type_ == DataType::DOUBLE) {
                auto value = element.get<double>();
                if (value.error() == simdjson::SUCCESS)
                    row.double_values.push_back(value.value());
            } else {
                auto value = element.get<std::string_view>();
                if (value.error() != simdjson::SUCCESS)
                    continue;
                AssertInfo(row.string_bytes.size() <=
                                   std::numeric_limits<uint32_t>::max() &&
                               value.value().size() <=
                                   std::numeric_limits<uint32_t>::max() -
                                       row.string_bytes.size(),
                           "typed JSON string ARRAY exceeds uint32 domain");
                row.string_offsets.push_back(
                    static_cast<uint32_t>(row.string_bytes.size()));
                row.string_bytes.append(value.value());
            }
        }
        return true;
    }

    ArrayView
    MakeView(Row& row) const {
        if (element_type_ == DataType::BOOL) {
            AssertInfo(row.bool_values.size() <=
                           static_cast<size_t>(std::numeric_limits<int>::max()),
                       "typed JSON BOOL ARRAY exceeds int domain");
            return {row.bool_values.empty()
                        ? &row.empty_data
                        : reinterpret_cast<char*>(row.bool_values.data()),
                    static_cast<int>(row.bool_values.size()),
                    row.bool_values.size(),
                    DataType::BOOL,
                    nullptr};
        }
        if (element_type_ == DataType::DOUBLE) {
            AssertInfo(
                row.double_values.size() <=
                        static_cast<size_t>(std::numeric_limits<int>::max()) &&
                    row.double_values.size() <=
                        std::numeric_limits<size_t>::max() / sizeof(double),
                "typed JSON DOUBLE ARRAY exceeds size domain");
            return {row.double_values.empty()
                        ? &row.empty_data
                        : reinterpret_cast<char*>(row.double_values.data()),
                    static_cast<int>(row.double_values.size()),
                    row.double_values.size() * sizeof(double),
                    DataType::DOUBLE,
                    nullptr};
        }
        AssertInfo(row.string_offsets.size() <=
                       static_cast<size_t>(std::numeric_limits<int>::max()),
                   "typed JSON VARCHAR ARRAY exceeds int domain");
        return {row.string_bytes.empty() ? &row.empty_data
                                         : row.string_bytes.data(),
                static_cast<int>(row.string_offsets.size()),
                row.string_bytes.size(),
                DataType::VARCHAR,
                row.string_offsets.empty() ? &row.empty_offset
                                           : row.string_offsets.data()};
    }

    DataType element_type_{DataType::NONE};
    bool require_array_;
    std::vector<std::unique_ptr<Batch>> batches_;
};

template <typename T>
std::unique_ptr<index::IArtifactBuilder<index::ScalarBuildInput<T>>>
CreateBuilder(const index::IndexFamily& family,
              const index::BuildParams& params,
              DataType value_type) {
    auto builder =
        index::BuilderRegistry<index::ScalarBuildInput<T>>::Instance().Create(
            family, params);
    AssertInfo(builder != nullptr,
               "index family {} has no typed JSON builder for value type {}",
               family,
               value_type);
    return builder;
}

}  // namespace

namespace detail {

simdjson::dom::element
ParseResolvedJsonMember(simdjson::dom::parser& parser,
                        std::string_view raw_member,
                        const simdjson::padded_string& padded_member) {
    if (padded_member.data() == nullptr ||
        padded_member.size() != raw_member.size()) {
        ThrowInfo(ErrorCode::MemAllocateFailed,
                  "failed to allocate padded buffer for resolved json member "
                  "(size={})",
                  raw_member.size());
    }
    auto parsed = parser.parse(padded_member);
    if (parsed.error() != simdjson::SUCCESS) {
        ThrowInfo(SimdjsonParseErrorToErrorCode(parsed.error()),
                  "failed to parse resolved json member: {}",
                  simdjson::error_message(parsed.error()));
    }
    return parsed.value_unsafe();
}

}  // namespace detail

BuildInputMaterializerPtr
MakeJsonBuildMaterializer(DataType value_type,
                          int64_t expected_rows,
                          const index::IndexFamily& family,
                          const index::BuildParams& params) {
    auto projection = ParseProjectionParams(value_type, family, params);
    auto inner_params =
        MakeInnerParams(family, projection.cast_type, value_type, params);
    if (projection.cast_type.data_type() == JsonCastType::DataType::ARRAY) {
        return std::make_unique<ArrayProjectedMaterializer>(
            CreateBuilder<ArrayView>(family, inner_params, value_type),
            std::move(projection),
            expected_rows,
            value_type,
            family == index::families::kHybrid ||
                family == index::families::kSort);
    }
    if (family == index::families::kNgram) {
        return std::make_unique<NgramProjectedMaterializer>(
            CreateBuilder<index::JsonProjectedString>(
                family, inner_params, value_type),
            std::move(projection),
            expected_rows);
    }
    switch (value_type) {
        case DataType::BOOL:
            return std::make_unique<ScalarProjectedMaterializer<bool>>(
                CreateBuilder<bool>(family, inner_params, value_type),
                std::move(projection),
                expected_rows);
        case DataType::DOUBLE:
            return std::make_unique<ScalarProjectedMaterializer<double>>(
                CreateBuilder<double>(family, inner_params, value_type),
                std::move(projection),
                expected_rows);
        case DataType::VARCHAR:
            return std::make_unique<StringProjectedMaterializer>(
                CreateBuilder<std::string_view>(
                    family, inner_params, value_type),
                std::move(projection),
                expected_rows);
        default:
            ThrowInfo(DataTypeInvalid,
                      "unsupported typed JSON value type {}",
                      value_type);
    }
}

}  // namespace milvus::indexbuilder
