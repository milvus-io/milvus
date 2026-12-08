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

#include "index/scalar/text/TextIndexBuilder.h"
#include "index/scalar/AvocetArtifact.h"

#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "index/ParamUtils.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/Utils.h"
#include "index/contracts/Registry.h"
#include "index/scalar/text/TextIndexArtifact.h"
#include "storage/artifact/LocalDirectory.h"
#include "nlohmann/json.hpp"
#include "tantivy-wrapper.h"
#include "tokenizer.h"

namespace milvus::index {
namespace {

void
ValidateRowDomain(const Config& params) {
    if (ReadRequiredNestedParam(params, "text builder")) {
        ThrowInfo(DataTypeInvalid,
                  "text indexes support only the row coordinate domain");
    }
}

int64_t
ParseIntegral(const Config& params,
              std::string_view key,
              int64_t fallback,
              bool required) {
    if (!params.is_object() || !params.contains(key)) {
        if (required) {
            ThrowInfo(
                DataTypeInvalid, "text builder requires parameter {}", key);
        }
        return fallback;
    }
    const auto& encoded = params.at(key);
    if (encoded.is_number_unsigned()) {
        try {
            const auto value = encoded.get<uint64_t>();
            if (value <=
                static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
                return static_cast<int64_t>(value);
            }
        } catch (const nlohmann::json::exception& error) {
            ThrowInfo(DataTypeInvalid,
                      "invalid text parameter {}: {}",
                      key,
                      error.what());
        }
        ThrowInfo(DataTypeInvalid, "text parameter {} is out of range", key);
    }
    if (encoded.is_number_integer()) {
        try {
            return encoded.get<int64_t>();
        } catch (const nlohmann::json::exception& error) {
            ThrowInfo(DataTypeInvalid,
                      "invalid text parameter {}: {}",
                      key,
                      error.what());
        }
    }
    if (encoded.is_string()) {
        try {
            const auto text = encoded.get<std::string>();
            size_t parsed = 0;
            const auto value = std::stoll(text, &parsed);
            if (parsed == text.size()) {
                return value;
            }
        } catch (const std::invalid_argument&) {
        } catch (const std::out_of_range&) {
        } catch (const nlohmann::json::exception& error) {
            ThrowInfo(DataTypeInvalid,
                      "invalid text parameter {}: {}",
                      key,
                      error.what());
        }
    }
    ThrowInfo(DataTypeInvalid, "text parameter {} must be an integer", key);
}

TextIndexBuildParams
ParseBuildParams(const Config& params) {
    if (!params.is_object()) {
        ThrowInfo(DataTypeInvalid, "text builder parameters must be an object");
    }
    ValidateRowDomain(params);

    TextIndexBuildParams result;
    result.avocet_input_spill = AvocetInputSpill::Read(params);
    const auto field_type =
        ReadDataTypeParam(params, "field_type").value_or(DataType::NONE);
    const auto value_type =
        ReadDataTypeParam(params, "value_type").value_or(DataType::NONE);
    if (field_type != DataType::NONE && value_type != DataType::NONE &&
        field_type != value_type &&
        !(IsStringDataType(field_type) && IsStringDataType(value_type))) {
        ThrowInfo(DataTypeInvalid,
                  "text field_type {} disagrees with value_type {}",
                  static_cast<int>(field_type),
                  static_cast<int>(value_type));
    }
    result.value_type = field_type != DataType::NONE ? field_type : value_type;
    if (!IsStringDataType(result.value_type)) {
        ThrowInfo(DataTypeInvalid,
                  "text builder requires STRING, VARCHAR, or TEXT value_type");
    }

    result.unique_id = ReadStringParam(params, "unique_id", {}, "text");
    result.field_name = ReadStringParam(params, "field_name", {}, "text");
    if (result.field_name.empty() && params.contains(FIELD_ID)) {
        const auto field_id = ParseIntegral(params, FIELD_ID, 0, true);
        if (field_id < 0) {
            ThrowInfo(DataTypeInvalid, "text field_id must be non-negative");
        }
        result.field_name = std::to_string(field_id);
    }
    if (result.field_name.empty()) {
        // The sealed RAM/in-place path historically uses unique_id as the
        // Tantivy schema field name and legitimately has no FIELD_ID param.
        result.field_name = result.unique_id;
    }
    if (result.unique_id.empty()) {
        result.unique_id = result.field_name;
    }

    result.analyzer_name =
        ReadStringParam(params, "analyzer_name", "milvus_tokenizer", "text");
    result.analyzer_params =
        ReadStringParam(params, "analyzer_params", "{}", "text");
    result.analyzer_extra_info =
        ReadStringParam(params, "analyzer_extra_info", {}, "text");
    result.local_dir = ReadStringParam(params, "local_dir", {}, "text");

    const auto scalar_version =
        ParseIntegral(params, SCALAR_INDEX_ENGINE_VERSION, 2, false);
    const auto configured_tantivy =
        ParseIntegral(params, TANTIVY_INDEX_VERSION, 0, false);
    if (scalar_version < 0 || configured_tantivy < 0 ||
        configured_tantivy > std::numeric_limits<uint32_t>::max()) {
        ThrowInfo(DataTypeInvalid,
                  "invalid text engine versions scalar={} tantivy={}",
                  scalar_version,
                  configured_tantivy);
    }
    result.scalar_version = scalar_version;
    if (scalar_version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION) {
        result.avocet_options = AvocetProperties(params);
        if (configured_tantivy != 0) {
            ThrowInfo(
                DataTypeInvalid,
                "Avocet scalar version {} conflicts with Tantivy version {}",
                scalar_version,
                configured_tantivy);
        }
        ValidateAvocetBackendOptions(params);
        return result;
    }
    if (params.contains(AVOCET_BUILD_MODE) ||
        params.contains("avocet_backend") ||
        params.contains(AVOCET_RESIDENT_DICTIONARY)) {
        ThrowInfo(DataTypeInvalid,
                  "Avocet backend selection requires scalar version >= {}",
                  AVOCET_MINIMUM_SCALAR_INDEX_VERSION);
    }
    result.tantivy_index_version =
        configured_tantivy != 0 ? static_cast<uint32_t>(configured_tantivy)
        : scalar_version <= 1   ? TANTIVY_INDEX_MINIMUM_VERSION
                                : TANTIVY_INDEX_LATEST_VERSION;
    return result;
}

void
NormalizeAndValidate(TextIndexBuildParams& params) {
    ValidateAvocetOptionsVersion(params.avocet_options, params.scalar_version);
    if (params.avocet_input_spill)
        params.avocet_input_spill->Validate(
            params.scalar_version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION,
            params.local_dir);
    if (params.field_name.empty()) {
        params.field_name = params.unique_id;
    }
    if (params.unique_id.empty()) {
        params.unique_id = params.field_name;
    }
    if (params.field_name.empty()) {
        ThrowInfo(DataTypeInvalid,
                  "text builder requires a field name or unique_id");
    }
    if (params.unique_id.empty()) {
        ThrowInfo(DataTypeInvalid, "text builder requires a unique_id");
    }
    if (params.analyzer_name.empty()) {
        ThrowInfo(DataTypeInvalid, "text builder requires an analyzer name");
    }
    if (!IsStringDataType(params.value_type)) {
        ThrowInfo(DataTypeInvalid,
                  "text builder requires STRING, VARCHAR, or TEXT value type");
    }
    if (params.scalar_version < 0) {
        ThrowInfo(DataTypeInvalid, "text scalar version must be non-negative");
    }
    if (params.scalar_version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION) {
        if (params.tantivy_index_version != 0) {
            ThrowInfo(DataTypeInvalid,
                      "Avocet text builder cannot use Tantivy options");
        }
        return;
    }
    if (params.tantivy_index_version == 0) {
        params.tantivy_index_version = TANTIVY_INDEX_LATEST_VERSION;
    }
    if (params.tantivy_index_version != TANTIVY_INDEX_MINIMUM_VERSION &&
        params.tantivy_index_version != TANTIVY_INDEX_LATEST_VERSION) {
        ThrowInfo(DataTypeInvalid,
                  "unsupported Tantivy text index version {}",
                  params.tantivy_index_version);
    }
    // The wrapper can create a reader directly only from a V7 writer. Sealed
    // RAM builds therefore use V7; V5 is disk-only and reopens from its files.
    if (params.local_dir.empty() &&
        params.tantivy_index_version != TANTIVY_INDEX_LATEST_VERSION) {
        ThrowInfo(DataTypeInvalid,
                  "Tantivy version 5 sealed RAM text readers are unsupported");
    }
}

void
CheckAppend(size_t current, size_t added) {
    constexpr size_t kMaxCount = std::numeric_limits<uint32_t>::max();
    if (added > std::numeric_limits<size_t>::max() - current ||
        current > kMaxCount || added > kMaxCount - current) {
        ThrowInfo(DataTypeInvalid,
                  "text document count {} + {} exceeds uint32 count domain",
                  current,
                  added);
    }
}

}  // namespace

TextIndexBuilder::TextIndexBuilder(TextIndexBuildParams params)
    : params_(std::move(params)) {
    NormalizeAndValidate(params_);
    if (params_.scalar_version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION)
        return;
    if (!params_.local_dir.empty()) {
        directory_ =
            CreateTextIndexDirectory(params_.local_dir, params_.unique_id);
    }
    const auto path =
        directory_ == nullptr ? std::string{} : directory_->Path();
    engine_ = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
        params_.field_name.c_str(),
        directory_ == nullptr,
        path.c_str(),
        params_.tantivy_index_version,
        params_.analyzer_name.c_str(),
        params_.analyzer_params.c_str(),
        params_.analyzer_extra_info.c_str(),
        milvus::tantivy::DEFAULT_NUM_THREADS,
        // Build-mode writer: the large budget is deliberate. Every
        // memory-budget flush is another Tantivy segment, background merge is
        // off, and finish() no longer merges them all, so a small budget would
        // ship the index as many small segments. The growing writer, which
        // commits on a timer anyway, uses the small growing budget instead.
        milvus::tantivy::DEFAULT_OVERALL_MEMORY_BUDGET_IN_BYTES,
        /*enable_background_merge=*/false);
}

TextIndexBuilder::~TextIndexBuilder() = default;

void
TextIndexBuilder::AddBatch(const ScalarBuildBatch<std::string_view>& batch) {
    AssertInfo(engine_ != nullptr, "text builder has no writer");
    const auto n = batch.values.size();
    CheckAppend(count_, n);

    static const std::string empty;
    std::string scratch;
    for (size_t i = 0; i < n; ++i) {
        const auto offset = count_;
        if (batch.validity && !batch.validity[i]) {
            // Empty-array documents preserve every row coordinate, including
            // trailing and all-null input.
            engine_->add_array_data(&empty, 0, static_cast<int64_t>(offset));
            null_offsets_.push_back(offset);
        } else {
            if (batch.values[i].empty()) {
                scratch.clear();
            } else {
                scratch.assign(batch.values[i].data(), batch.values[i].size());
            }
            engine_->add_data(&scratch, 1, static_cast<int64_t>(offset));
        }
        ++count_;
    }
}

void
TextIndexBuilder::AddNullDocuments(size_t count) {
    AssertInfo(engine_ != nullptr, "text builder has no writer");
    if (count == 0) {
        return;
    }
    CheckAppend(count_, count);

    static const std::string empty;
    null_offsets_.reserve(null_offsets_.size() + count);
    for (size_t i = 0; i < count; ++i) {
        const auto offset = count_;
        engine_->add_array_data(&empty, 0, static_cast<int64_t>(offset));
        null_offsets_.push_back(offset);
        ++count_;
    }
}

storage::ArtifactPtr
TextIndexBuilder::Build(const ScalarBuildInput<std::string_view>& input) && {
    if (params_.scalar_version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION) {
        size_t total = 0;
        CheckScalarBuildCancellation(input.op_context);
        for (const auto& batch : input.batches) {
            CheckScalarBuildCancellation(input.op_context);
            CheckAppend(total, batch.values.size());
            total += batch.values.size();
        }
        return std::move(*this).Build(
            TextIndexBuildSource{total,
                                 [&](const auto& consume) {
                                     for (const auto& batch : input.batches)
                                         consume(batch);
                                 },
                                 input.op_context});
    }
    AssertInfo(!std::exchange(consumed_, true), "text builder was consumed");
    for (const auto& batch : input.batches) {
        AddBatch(batch);
    }
    return std::move(*this).Finish(count_);
}

std::unique_ptr<TextIndexArtifact>
TextIndexBuilder::Finish(size_t expected_rows) && {
    AssertInfo(count_ == expected_rows,
               "text build declared {} rows but produced {}",
               expected_rows,
               count_);
    return FinishArtifact();
}

std::unique_ptr<TextIndexArtifact>
TextIndexBuilder::Build(const TextIndexBuildSource& source) && {
    AssertInfo(!std::exchange(consumed_, true), "text builder was consumed");
    AssertInfo(static_cast<bool>(source.produce),
               "text build source has no producer");
    CheckAppend(0, source.row_count);
    CheckScalarBuildCancellation(source.op_context);
    if (params_.scalar_version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION)
        return BuildNative(source);
    TextIndexBuildSource::ConsumeBatch consume = [&](const auto& batch) {
        AssertInfo(count_ <= source.row_count &&
                       batch.values.size() <= source.row_count - count_,
                   "text build source exceeded declared row count {}",
                   source.row_count);
        AddBatch(batch);
    };
    source.produce(consume);
    AssertInfo(count_ == source.row_count,
               "text build source declared {} rows but produced {}",
               source.row_count,
               count_);
    return FinishArtifact();
}

std::unique_ptr<TextIndexArtifact>
TextIndexBuilder::BuildNative(const TextIndexBuildSource& source) {
    // Empty params must also validate the extra metadata persisted for reload.
    tantivy::Tokenizer analyzer(params_.analyzer_params.empty()
                                    ? std::string("{}")
                                    : std::string(params_.analyzer_params),
                                std::string(params_.analyzer_extra_info));
    auto spec = MakeAvocetBuildSpec(source.row_count);
    spec.with_positions = true;
    const auto directory = CreateAvocetBuildDirectory(params_.local_dir);
    if (directory) spec.payload_directory = directory->Path();
    if (params_.avocet_input_spill)
        params_.avocet_input_spill->ApplyTo(spec);
    avocet::InvertedIndexBuilder<avocet::Utf8> builder(spec,
                                                   params_.avocet_options);
    std::vector<std::string> words;
    std::vector<std::string_view> terms;
    std::vector<uint32_t> positions;
    constexpr size_t kBatchRows = 1024;
    constexpr size_t kBatchTokens = 16384;
    constexpr size_t kBatchTokenBytes = 1024 * 1024;
    std::vector<uint64_t> offsets{0};
    offsets.reserve(kBatchRows + 1);
    size_t token_bytes = 0;
    // Own tokens across producer callbacks; take views only once words stops growing.
    const auto flush = [&] {
        if (offsets.size() == 1)
            return;
        terms.reserve(words.size());
        for (const auto& word : words) terms.emplace_back(word);
        builder.AddDocuments({terms, offsets, positions}, source.op_context);
        terms.clear();
        words.clear();
        positions.clear();
        offsets.resize(1);
        token_bytes = 0;
    };
    source.produce([&](const auto& batch) {
        AssertInfo(count_ <= source.row_count &&
                       batch.values.size() <= source.row_count - count_,
                   "text build source exceeded declared row count {}",
                   source.row_count);
        for (size_t row = 0; row < batch.values.size(); ++row) {
            CheckScalarBuildCancellation(source.op_context);
            if (batch.validity && !batch.validity[row]) {
                null_offsets_.push_back(count_);
            } else {
                auto stream =
                    analyzer.CreateTokenStream(std::string(batch.values[row]));
                while (stream->advance()) {
                    CheckScalarBuildCancellation(source.op_context);
                    const auto token = stream->get_token_view();
                    // Match Tantivy's MAX_TOKEN_LEN without closing position gaps.
                    constexpr size_t kMaxIndexedTokenBytes = 65530;
                    if (token.token_len > kMaxIndexedTokenBytes) {
                        continue;
                    }
                    AssertInfo(token.position <= UINT32_MAX,
                               "text analyzer position exceeds uint32 domain");
                    words.emplace_back(token.token, token.token_len);
                    token_bytes += token.token_len;
                    positions.push_back(static_cast<uint32_t>(token.position));
                }
            }
            offsets.push_back(words.size());
            ++count_;
            // Flush between complete rows; one oversized row may exceed these targets.
            if (offsets.size() > kBatchRows || words.size() >= kBatchTokens ||
                token_bytes >= kBatchTokenBytes)
                flush();
        }
    });
    flush();
    AssertInfo(count_ == source.row_count,
               "text build source declared {} rows but produced {}",
               source.row_count,
               count_);
    return std::make_unique<TextIndexArtifact>(
        TextIndexArtifact::NativeBuild{
            std::move(builder).Finish(source.op_context),
            params_.scalar_version,
            std::move(params_.analyzer_name),
            std::move(params_.analyzer_params),
            std::move(params_.analyzer_extra_info)},
        std::move(null_offsets_),
        static_cast<int64_t>(count_),
        params_.value_type);
}

std::unique_ptr<TextIndexArtifact>
TextIndexBuilder::FinishArtifact() {
    auto params = std::move(params_);
    auto directory = std::move(directory_);
    auto engine = std::exchange(engine_, nullptr);
    auto null_offsets = std::move(null_offsets_);
    const auto expected_count = std::exchange(count_, 0);
    AssertInfo(engine != nullptr, "text builder has no writer to finish");

    if (params.tantivy_index_version == TANTIVY_INDEX_LATEST_VERSION) {
        // V7 readers own an Arc<Index>. Create one before finish consumes the
        // writer, then expose the final commit/merge through reload below. For
        // a disk writer, the cloned Index keeps its mmap directory backing.
        engine->create_reader(SetBitsetSealed, directory);
    }
    engine->finish();
    if (params.tantivy_index_version == TANTIVY_INDEX_MINIMUM_VERSION) {
        // V5 cannot create a reader from a writer. RAM was rejected at the
        // parameter boundary, so reopen its finished disk files explicitly as
        // file-backed mappings.
        AssertInfo(directory != nullptr,
                   "Tantivy V5 text build requires a disk directory");
        engine = std::make_shared<milvus::tantivy::TantivyIndexWrapper>(
            directory->Path().c_str(), true, SetBitsetSealed, directory);
    }
    engine->reload();
    engine->set_analyzer_extra_info(params.analyzer_extra_info);
    engine->register_tokenizer(params.analyzer_name.c_str(),
                               params.analyzer_params.c_str());

    const auto count = static_cast<size_t>(engine->count());
    AssertInfo(count == expected_count,
               "text builder fed {} rows but Tantivy exposes {}",
               expected_count,
               count);
    const bool file_backed = directory != nullptr;
    const auto payload_bytes = file_backed ? TextIndexDirectoryBytes(*directory)
                                           : TextIndexRamPayloadBytes(*engine);
    return std::make_unique<TextIndexArtifact>(std::move(directory),
                                               std::move(engine),
                                               std::move(null_offsets),
                                               static_cast<int64_t>(count),
                                               params.value_type,
                                               file_backed,
                                               payload_bytes);
}

std::unique_ptr<TextIndexBuilder>
CreateTextIndexBuilder(const BuildParams& params) {
    return std::make_unique<TextIndexBuilder>(ParseBuildParams(params));
}

namespace {

// Self-registration; see index/contracts/Registry.cpp for static registration constraints.
const bool kTextBuilderRegistered = [] {
    BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance().Register(
        families::kText, [](const BuildParams& params) {
            return std::make_unique<TextIndexBuilder>(ParseBuildParams(params));
        });
    return true;
}();

}  // namespace

}  // namespace milvus::index
