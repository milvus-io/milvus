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

#include "index/scalar/ngram/NgramIndexBuilder.h"
#include "index/scalar/AvocetArtifact.h"

#include <algorithm>
#include <limits>
#include <optional>
#include <type_traits>
#include <utility>

#include "index/ParamUtils.h"
#include "index/scalar/ngram/NgramIndexParams.h"
#include "common/Consts.h"
#include "common/EasyAssert.h"
#include "index/scalar/ScalarIndexUtils.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/contracts/Registry.h"
#include "index/scalar/ngram/NgramIndexArtifact.h"
#include "index/scalar/ngram/NgramTokenStream.h"
#include "storage/artifact/LocalDirectory.h"
#include "tantivy-wrapper.h"

namespace milvus::index {
namespace {

using ngram_params::ParseJsonPath;
using ngram_params::ParseString;
using ngram_params::ParseUnsigned;
using ngram_params::Upper;

void
ValidateRowDomain(const Config& params) {
    if (ReadNestedConfigParam(params, "NGRAM").value_or(false)) {
        ThrowInfo(DataTypeInvalid,
                  "NGRAM supports only the row coordinate domain");
    }
}

template <typename T>
NgramBuildParams
ParseBuildParams(const Config& params) {
    constexpr bool json_projection = std::is_same_v<T, JsonProjectedString>;
    if (!params.is_object()) {
        ThrowInfo(DataTypeInvalid, "NGRAM build parameters must be an object");
    }
    ValidateRowDomain(params);
    NgramBuildParams result;
    result.avocet_input_spill = AvocetInputSpill::Read(params);
    const auto version =
        ParseUnsigned(params, SCALAR_INDEX_ENGINE_VERSION, 2, false);
    if (version > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        ThrowInfo(DataTypeInvalid, "NGRAM scalar version is out of range");
    }
    result.scalar_version = static_cast<int64_t>(version);
    if (version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION) {
        result.avocet_options = AvocetProperties(params);
        if (ParseUnsigned(params, TANTIVY_INDEX_VERSION, 0, false) != 0) {
            ThrowInfo(DataTypeInvalid,
                      "native NGRAM conflicts with Tantivy version");
        }
        ValidateAvocetBackendOptions(params);
    } else if (params.contains(AVOCET_BUILD_MODE) ||
               params.contains("avocet_backend") ||
               params.contains(AVOCET_RESIDENT_DICTIONARY)) {
        ThrowInfo(DataTypeInvalid,
                  "Avocet backend selection requires scalar version >= {}",
                  AVOCET_MINIMUM_SCALAR_INDEX_VERSION);
    }
    // Legacy requests may carry a generic Tantivy version; NGRAM always writes v7.
    const auto field_id = ParseUnsigned(params, FIELD_ID, 0, true);
    if (field_id > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        ThrowInfo(DataTypeInvalid, "NGRAM field_id is out of range");
    }
    result.field_name = std::to_string(field_id);
    const auto field_type =
        ReadDataTypeParam(params, "field_type").value_or(DataType::VARCHAR);
    result.value_type =
        ReadDataTypeParam(params, "value_type")
            .value_or(field_type == DataType::JSON ? DataType::VARCHAR
                                                   : field_type);
    if (!IsStringDataType(result.value_type)) {
        ThrowInfo(DataTypeInvalid,
                  "NGRAM value_type must be STRING, VARCHAR, or TEXT");
    }
    const auto nested_path = ParseJsonPath(params);
    if (field_type == DataType::JSON) {
        if (!nested_path.has_value()) {
            ThrowInfo(DataTypeInvalid, "JSON NGRAM requires json_path");
        }
        const auto cast = Upper(ParseString(params, JSON_CAST_TYPE));
        if (cast != "VARCHAR") {
            ThrowInfo(DataTypeInvalid,
                      "JSON NGRAM requires VARCHAR json_cast_type");
        }
        if (!json_projection) {
            ThrowInfo(UnexpectedError,
                      "JSON NGRAM requires the tri-state projection builder");
        }
    } else if (json_projection) {
        ThrowInfo(DataTypeInvalid,
                  "tri-state NGRAM projection requires a JSON field");
    } else if (!IsStringDataType(field_type)) {
        ThrowInfo(DataTypeInvalid,
                  "NGRAM field_type must be STRING, VARCHAR, TEXT, or JSON");
    } else if (nested_path.has_value() && !nested_path->empty()) {
        ThrowInfo(DataTypeInvalid, "scalar NGRAM must not carry a JSON path");
    }

    const auto min_gram = ParseUnsigned(params, MIN_GRAM, 0, true);
    const auto max_gram = ParseUnsigned(params, MAX_GRAM, 0, true);
    if (min_gram == 0 || max_gram == 0 || min_gram > max_gram ||
        min_gram > std::numeric_limits<uintptr_t>::max() ||
        max_gram > std::numeric_limits<uintptr_t>::max()) {
        ThrowInfo(DataTypeInvalid,
                  "invalid NGRAM range min_gram={} max_gram={}",
                  min_gram,
                  max_gram);
    }
    result.min_gram = static_cast<uintptr_t>(min_gram);
    result.max_gram = static_cast<uintptr_t>(max_gram);
    result.local_dir = ParseString(params, "local_dir");
    return result;
}

void
CheckAppend(size_t current, size_t count) {
    constexpr size_t kMaxDocs = std::numeric_limits<uint32_t>::max();
    if (count > std::numeric_limits<size_t>::max() - current ||
        current > kMaxDocs || count > kMaxDocs - current) {
        ThrowInfo(DataTypeInvalid,
                  "NGRAM document count {} + {} exceeds uint32 domain",
                  current,
                  count);
    }
}

NgramBuildParams
ValidateBuildParams(NgramBuildParams params) {
    ValidateAvocetOptionsVersion(params.avocet_options, params.scalar_version);
    if (params.avocet_input_spill)
        params.avocet_input_spill->Validate(
            params.scalar_version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION,
            params.local_dir);
    AssertInfo(params.scalar_version >= 0,
               "NGRAM scalar version must be non-negative");
    AssertInfo(!params.field_name.empty(),
               "NGRAM builder requires a field identity");
    AssertInfo(IsStringDataType(params.value_type),
               "NGRAM builder requires a string value type");
    AssertInfo(params.min_gram > 0 && params.min_gram <= params.max_gram,
               "NGRAM builder has invalid gram range {}..{}",
               params.min_gram,
               params.max_gram);
    return params;
}

}  // namespace

class NgramBuilderCore {
 public:
    explicit NgramBuilderCore(NgramBuildParams params)
        : params_(ValidateBuildParams(std::move(params))) {
        if (params_.scalar_version < AVOCET_MINIMUM_SCALAR_INDEX_VERSION) {
            directory_ = CreateNgramIndexDirectory(params_.local_dir);
            engine_ = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
                params_.field_name.c_str(),
                directory_->Path().c_str(),
                params_.min_gram,
                params_.max_gram);
        }
    }

    template <typename T>
    void
    PrepareInput(const ScalarBuildInput<T>& input) {
        CheckScalarBuildCancellation(input.op_context);
        size_t total = 0;
        size_t rows = 0;
        for (const auto& batch : input.batches) {
            CheckScalarBuildCancellation(input.op_context);
            CheckAppend(rows, batch.values.size());
            rows += batch.values.size();
            size_t invalid = 0;
            if constexpr (std::is_same_v<T, JsonProjectedString>) {
                for (size_t i = 0; i < batch.values.size(); ++i) {
                    if (i % 4096 == 0)
                        CheckScalarBuildCancellation(input.op_context);
                    invalid += batch.values[i].state ==
                                       JsonProjectedStringState::FieldNull
                                   ? 1
                                   : 0;
                }
            } else if (batch.validity) {
                for (size_t i = 0; i < batch.values.size(); ++i) {
                    if (i % 4096 == 0)
                        CheckScalarBuildCancellation(input.op_context);
                    invalid += batch.validity[i] ? 0 : 1;
                }
            }
            if (invalid > null_offsets_.max_size() - total) {
                ThrowInfo(DataTypeInvalid,
                          "NGRAM null-offset count exceeds vector capacity");
            }
            total += invalid;
        }
        null_offsets_.reserve(total);
        if (params_.scalar_version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION) {
            auto spec = MakeAvocetBuildSpec(rows);
            directory_ = CreateAvocetBuildDirectory(params_.local_dir);
            if (directory_) spec.payload_directory = directory_->Path();
            if (params_.avocet_input_spill)
                params_.avocet_input_spill->ApplyTo(spec);
            native_ =
                std::make_unique<avocet::InvertedIndexBuilder<avocet::Utf8>>(
                    spec, params_.avocet_options);
        }
    }

    void
    AddBatch(const ScalarBuildBatch<std::string_view>& batch,
             milvus::OpContext* context) {
        AddRows(
            batch.values.size(),
            [&batch](size_t i) {
                return batch.validity && !batch.validity[i]
                           ? JsonProjectedStringState::FieldNull
                           : JsonProjectedStringState::Value;
            },
            [&batch](size_t i) { return batch.values[i]; },
            context);
    }

    void
    AddBatch(const ScalarBuildBatch<JsonProjectedString>& batch,
             milvus::OpContext* context) {
        AssertInfo(!batch.validity,
                   "JSON NGRAM tri-state input must not carry a separate "
                   "validity view");
        AddRows(
            batch.values.size(),
            [&batch](size_t i) { return batch.values[i].state; },
            [&batch](size_t i) { return batch.values[i].value; },
            context);
    }

    storage::ArtifactPtr
    Finish(milvus::OpContext* context) && {
        const auto avg_row_size =
            valid_rows_ == 0 ? 0 : total_bytes_ / valid_rows_;
        if (native_) {
            return std::make_unique<NgramIndexArtifact>(
                NgramIndexArtifact::NativeBuild{
                    std::move(*native_).Finish(context),
                    params_.scalar_version,
                    params_.min_gram,
                    params_.max_gram},
                std::move(null_offsets_),
                avg_row_size);
        }
        // On every failure path the writer must be destroyed before its
        // directory owner removes the files it may still reference.
        auto directory = std::move(directory_);
        auto engine = std::exchange(engine_, nullptr);
        auto null_offsets = std::move(null_offsets_);
        AssertInfo(engine != nullptr, "NGRAM builder has no writer to finish");
        engine->finish();
        engine.reset();

        return std::make_unique<NgramIndexArtifact>(
            std::move(directory), std::move(null_offsets), avg_row_size);
    }

 private:
    template <typename StateAt, typename ValueAt>
    void
    AddRows(size_t n,
            StateAt state_at,
            ValueAt value_at,
            milvus::OpContext* context) {
        CheckAppend(count_, n);

        size_t added_bytes = 0;
        size_t added_rows = 0;
        for (size_t i = 0; i < n; ++i) {
            if (i % 4096 == 0)
                CheckScalarBuildCancellation(context);
            switch (state_at(i)) {
                case JsonProjectedStringState::FieldNull:
                case JsonProjectedStringState::NoValue:
                    break;
                case JsonProjectedStringState::Value: {
                    const auto value = value_at(i);
                    if (value.size() >
                        std::numeric_limits<size_t>::max() - added_bytes) {
                        ThrowInfo(DataTypeInvalid,
                                  "NGRAM input byte count overflows");
                    }
                    added_bytes += value.size();
                    ++added_rows;
                    break;
                }
                default:
                    ThrowInfo(UnexpectedError,
                              "JSON NGRAM input has an invalid projection "
                              "state");
            }
        }
        if (added_bytes > std::numeric_limits<size_t>::max() - total_bytes_ ||
            added_rows > std::numeric_limits<size_t>::max() - valid_rows_) {
            ThrowInfo(DataTypeInvalid, "NGRAM row-size accounting overflows");
        }

        std::string owned;
        // shortcut: retain one row's gram views; use bounded occurrence batches
        // when the engine supports external builds of very large text rows.
        std::vector<std::string_view> grams;
        for (size_t i = 0; i < n; ++i) {
            if (i % 4096 == 0)
                CheckScalarBuildCancellation(context);
            const auto offset = count_ + i;
            const auto state = state_at(i);
            if (state == JsonProjectedStringState::FieldNull) {
                null_offsets_.push_back(offset);
            }
            if (native_) {
                grams.clear();
                if (state == JsonProjectedStringState::Value) {
                    NgramTokenStream stream(value_at(i),
                                            params_.min_gram,
                                            params_.max_gram,
                                            context);
                    while (const auto gram = stream.Next())
                        grams.push_back(*gram);
                }
                const uint64_t offsets[] = {0, grams.size()};
                native_->AddDocuments({grams, offsets}, context);
                continue;
            }
            if (state != JsonProjectedStringState::Value) {
                const std::string* empty = nullptr;
                engine_->add_array_data(empty, 0, static_cast<int64_t>(offset));
                continue;
            }
            AssignString(owned, value_at(i));
            engine_->add_data(&owned, 1, static_cast<int64_t>(offset));
        }
        count_ += n;
        total_bytes_ += added_bytes;
        valid_rows_ += added_rows;
    }

    NgramBuildParams params_;
    // The writer must be destroyed before its directory owner.
    std::shared_ptr<storage::LocalDirectory> directory_;
    std::shared_ptr<milvus::tantivy::TantivyIndexWrapper> engine_;
    std::unique_ptr<avocet::InvertedIndexBuilder<avocet::Utf8>> native_;
    std::vector<size_t> null_offsets_;
    size_t total_bytes_{0};
    size_t valid_rows_{0};
    size_t count_{0};
};

template <typename T>
NgramIndexBuilder<T>::NgramIndexBuilder(NgramBuildParams params)
    : core_(std::make_unique<NgramBuilderCore>(std::move(params))) {
}

template <typename T>
NgramIndexBuilder<T>::~NgramIndexBuilder() = default;

template <typename T>
storage::ArtifactPtr
NgramIndexBuilder<T>::Build(const ScalarBuildInput<T>& input) && {
    AssertInfo(core_ != nullptr, "NGRAM builder has already been consumed");
    auto core = std::move(core_);
    core->PrepareInput(input);
    for (const auto& batch : input.batches) {
        core->AddBatch(batch, input.op_context);
    }
    return std::move(*core).Finish(input.op_context);
}

namespace {

const bool kNgramBuilderRegistered = [] {
    BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance().Register(
        families::kNgram, [](const BuildParams& params) {
            return std::make_unique<NgramIndexBuilder<std::string_view>>(
                ParseBuildParams<std::string_view>(params));
        });
    BuilderRegistry<ScalarBuildInput<JsonProjectedString>>::Instance().Register(
        families::kNgram, [](const BuildParams& params) {
            return std::make_unique<NgramIndexBuilder<JsonProjectedString>>(
                ParseBuildParams<JsonProjectedString>(params));
        });
    return true;
}();

}  // namespace

template class NgramIndexBuilder<std::string_view>;
template class NgramIndexBuilder<JsonProjectedString>;

}  // namespace milvus::index
