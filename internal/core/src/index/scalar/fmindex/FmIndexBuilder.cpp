// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "index/scalar/fmindex/FmIndexBuilder.h"

#include <charconv>
#include <limits>
#include <optional>
#include <utility>
#include <vector>

#include "index/ParamUtils.h"
#include "common/EasyAssert.h"
#include "index/Families.h"
#include "index/Meta.h"
#include "index/contracts/Registry.h"
#include "index/fmindex/FMIndex.h"
#include "index/scalar/fmindex/FmIndexArtifact.h"
#include "nlohmann/json.hpp"

namespace milvus::index {
namespace {

using fmindex_params::ReadDataType;

constexpr uint32_t kDefaultSampleRate = 8;
constexpr uint32_t kMinSampleRate = 4;
constexpr uint32_t kMaxSampleRate = 256;
constexpr uint32_t kDefaultBlockBytes = 64;
constexpr uint32_t kMinBlockBytes = 8;
constexpr uint32_t kMaxBlockBytes = 128;

bool
ParseNested(const Config& params) {
    return ReadNestedConfigParam(params, "FM-index").value_or(false);
}

DataType
ParseValueType(const Config& params) {
    const auto field_type = ReadDataType(params, "field_type");
    const auto value_type = ReadDataType(params, "value_type");
    for (const auto type : {field_type, value_type}) {
        if (type.has_value() && !IsStringDataType(*type)) {
            ThrowInfo(DataTypeInvalid,
                      "FM-index requires a string value type, got {}",
                      static_cast<int>(*type));
        }
    }
    for (const auto key : {std::string_view("array_element_type"),
                           std::string_view("element_type")}) {
        const auto type = ReadDataType(params, key);
        if (type.has_value() && *type != DataType::NONE) {
            ThrowInfo(DataTypeInvalid,
                      "FM-index parameter {} must be NONE, got {}",
                      key,
                      static_cast<int>(*type));
        }
    }
    if (ParseNested(params)) {
        ThrowInfo(DataTypeInvalid, "FM-index does not support nested input");
    }
    return value_type.value_or(field_type.value_or(DataType::VARCHAR));
}

uint32_t
ParseUnsignedParam(const Config& params,
                   std::string_view key,
                   uint32_t fallback) {
    if (!params.contains(key) || params.at(key).is_null()) {
        return fallback;
    }
    const auto& value = params.at(key);
    uint64_t encoded = 0;
    if (value.is_number_unsigned()) {
        encoded = value.get<uint64_t>();
    } else if (value.is_number_integer()) {
        const auto signed_value = value.get<int64_t>();
        if (signed_value < 0) {
            ThrowInfo(InvalidParameter,
                      "{} for FMINDEX must be an unsigned integer",
                      key);
        }
        encoded = static_cast<uint64_t>(signed_value);
    } else if (value.is_string()) {
        const auto text = value.get<std::string>();
        const auto* begin = text.data();
        const auto* end = begin + text.size();
        if (begin != end && *begin == '+') {
            ++begin;
        }
        const auto [parsed_end, error] = std::from_chars(begin, end, encoded);
        if (begin == end || error != std::errc() || parsed_end != end) {
            ThrowInfo(InvalidParameter,
                      "{} for FMINDEX must be an unsigned integer",
                      key);
        }
    } else {
        ThrowInfo(InvalidParameter,
                  "{} for FMINDEX must be an unsigned integer",
                  key);
    }
    if (encoded > std::numeric_limits<uint32_t>::max()) {
        ThrowInfo(
            InvalidParameter, "{} for FMINDEX exceeds uint32 capacity", key);
    }
    return static_cast<uint32_t>(encoded);
}

std::string
ParseStringParam(const Config& params, std::string_view key) {
    if (!params.contains(key) || params.at(key).is_null()) {
        return {};
    }
    if (!params.at(key).is_string()) {
        ThrowInfo(
            DataTypeInvalid, "FM-index parameter {} must be a string", key);
    }
    return params.at(key).get<std::string>();
}

void
ValidateBuildTuning(const FmIndexBuildParams& params) {
    if (params.sa_sample_rate < kMinSampleRate ||
        params.sa_sample_rate > kMaxSampleRate) {
        ThrowInfo(InvalidParameter,
                  "fm_sa_sample_rate for FMINDEX must be in [{}, {}], got {}",
                  kMinSampleRate,
                  kMaxSampleRate,
                  params.sa_sample_rate);
    }
    if (params.block_bytes < kMinBlockBytes ||
        params.block_bytes > kMaxBlockBytes ||
        (params.block_bytes & (params.block_bytes - 1)) != 0) {
        ThrowInfo(InvalidParameter,
                  "fm_block_bytes for FMINDEX must be a power of two in [{}, "
                  "{}], got {}",
                  kMinBlockBytes,
                  kMaxBlockBytes,
                  params.block_bytes);
    }
}

FmIndexBuildParams
ParseBuildParams(const BuildParams& params) {
    FmIndexBuildParams result;
    result.sa_sample_rate =
        ParseUnsignedParam(params, FM_SA_SAMPLE_RATE, kDefaultSampleRate);
    result.block_bytes =
        ParseUnsignedParam(params, FM_BLOCK_BYTES, kDefaultBlockBytes);
    ValidateBuildTuning(result);
    result.value_type = ParseValueType(params);
    if (params.contains("nullable") && !params.at("nullable").is_null()) {
        result.nullable =
            GetValueFromConfigOrFallback<bool>(params, "nullable", false);
    }
    result.local_dir = ParseStringParam(params, "local_dir");
    return result;
}

}  // namespace

FmIndexBuilder::FmIndexBuilder(FmIndexBuildParams params)
    : params_(std::move(params)) {
    params_.sa_sample_rate = params_.sa_sample_rate == 0
                                 ? kDefaultSampleRate
                                 : params_.sa_sample_rate;
    params_.block_bytes =
        params_.block_bytes == 0 ? kDefaultBlockBytes : params_.block_bytes;
    ValidateBuildTuning(params_);
    if (!IsStringDataType(params_.value_type)) {
        ThrowInfo(DataTypeInvalid,
                  "FM-index requires a string value type, got {}",
                  static_cast<int>(params_.value_type));
    }
}

FmIndexBuilder::~FmIndexBuilder() = default;

storage::ArtifactPtr
FmIndexBuilder::Build(const ScalarBuildInput<std::string_view>& input) && {
    return GuardFmIndexLibrary(
        [&] {
            // Leave room for the trailing sentinel in the signed suffix-array length.
            constexpr size_t max_symbols =
                std::numeric_limits<int64_t>::max() - 1;
            size_t total_rows = 0;
            size_t total_content_bytes = 0;
            for (const auto& batch : input.batches) {
                const size_t batch_rows = batch.values.size();
                if (batch_rows >
                    max_symbols - total_rows - total_content_bytes) {
                    ThrowInfo(IndexBuildError,
                              "FM-index corpus exceeds int64 capacity");
                }
                const size_t first_row = total_rows;
                total_rows += batch_rows;
                for (size_t i = 0; i < batch_rows; ++i) {
                    if (batch.validity && !batch.validity[i]) {
                        if (!params_.nullable) {
                            ThrowInfo(DataFormatBroken,
                                      "non-nullable FM-index input contains a "
                                      "null row at {}",
                                      first_row + i);
                        }
                        continue;
                    }
                    const auto value = batch.values[i];
                    AssertInfo(
                        value.empty() || value.data() != nullptr,
                        "FM-index row {} has a null buffer with non-zero size",
                        first_row + i);
                    if (value.size() >
                        max_symbols - total_rows - total_content_bytes) {
                        ThrowInfo(IndexBuildError,
                                  "FM-index corpus exceeds int64 capacity");
                    }
                    total_content_bytes += value.size();
                }
            }

            std::vector<std::string_view> views;
            views.reserve(total_rows);
            null_bitmap_.resize(total_rows, false);
            for (const auto& batch : input.batches) {
                for (size_t i = 0; i < batch.values.size(); ++i) {
                    if (batch.validity && !batch.validity[i]) {
                        null_bitmap_.set(views.size());
                        views.emplace_back();
                    } else {
                        views.push_back(batch.values[i]);
                    }
                }
            }
            fmindex::FMIndex engine;
            engine.Build(views,
                         params_.sa_sample_rate,
                         /*case_insensitive=*/false,
                         /*force_wide=*/false,
                         params_.block_bytes);
            if (!engine.valid() || engine.document_count() != total_rows ||
                engine.bwt_size() - 1 != total_content_bytes + total_rows) {
                ThrowInfo(
                    IndexBuildError,
                    "FM-index engine produced inconsistent row/text counts");
            }
            std::vector<std::string_view>().swap(views);
            return std::make_unique<FmIndexArtifact>(
                std::move(engine),
                std::move(null_bitmap_),
                static_cast<int64_t>(total_rows),
                params_.value_type,
                params_.nullable,
                std::move(params_.local_dir));
        },
        ErrorCode::IndexBuildError,
        "build");
}

namespace {

const bool kFmBuilderRegistered = [] {
    BuilderRegistry<ScalarBuildInput<std::string_view>>::Instance().Register(
        families::kFmIndex, [](const BuildParams& params) {
            return std::make_unique<FmIndexBuilder>(ParseBuildParams(params));
        });
    return true;
}();

}  // namespace

}  // namespace milvus::index
