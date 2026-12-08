// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "index/scalar/AvocetBuildOptions.h"

#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "index/Meta.h"
#include "index/ParamUtils.h"

namespace milvus::index {
avocet::Properties
AvocetProperties(const nlohmann::json& params) {
    if (!params.is_object())
        ThrowInfo(InvalidParameter, "Avocet parameters require an object");
    avocet::Properties result;
    result.reserve(params.size());
    for (auto it = params.begin(); it != params.end(); ++it) {
        result.emplace(it.key(),
                       it->is_string() ? it->get<std::string>() : it->dump());
    }
    return result;
}

const avocet::Properties&
AvocetSearchOptions(const milvus::OpContext* context) {
    static const avocet::Properties empty;
    return context && context->index_search_options
               ? *context->index_search_options
               : empty;
}

void
ValidateAvocetBackendOptions(const nlohmann::json& params) {
    for (const auto key : {"avocet_backend", AVOCET_BUILD_MODE}) {
        const auto value = params.find(key);
        if (value != params.end() && !value->is_string())
            ThrowInfo(InvalidParameter,
                      "Avocet backend selection must be a string");
    }
}

void
ValidateAvocetOptionsVersion(const avocet::Properties& options,
                             int64_t scalar_version) {
    if (!options.empty() &&
        scalar_version < AVOCET_MINIMUM_SCALAR_INDEX_VERSION)
        ThrowInfo(DataTypeInvalid,
                  "Avocet build options require scalar version >= {}",
                  AVOCET_MINIMUM_SCALAR_INDEX_VERSION);
}

std::optional<AvocetInputSpill>
AvocetInputSpill::Read(const nlohmann::json& params) {
    if (!params.is_object())
        ThrowInfo(InvalidParameter, "Avocet build options require an object");
    const bool input = params.contains(AVOCET_BUILD_INPUT_BYTES);
    const bool spill = params.contains(AVOCET_BUILD_SPILL_BYTES);
    if (!input && !spill)
        return std::nullopt;
    if (!input || !spill)
        ThrowInfo(InvalidParameter,
                  "{} and {} must be supplied together",
                  AVOCET_BUILD_INPUT_BYTES,
                  AVOCET_BUILD_SPILL_BYTES);
    const auto read = [&](const char* key) {
        const auto value = TryParseInt64Value(params.at(key));
        if (!value || *value < 0)
            ThrowInfo(InvalidParameter,
                      "{} must be a non-negative int64 byte count",
                      key);
        return static_cast<uint64_t>(*value);
    };
    const auto input_bytes = read(AVOCET_BUILD_INPUT_BYTES);
    const auto spill_bytes = read(AVOCET_BUILD_SPILL_BYTES);
    if (input_bytes >= SIZE_MAX)
        ThrowInfo(InvalidParameter,
                  "Avocet input byte limit exceeds its domain");
    return AvocetInputSpill{static_cast<size_t>(input_bytes), spill_bytes};
}

void
AvocetInputSpill::Validate(bool supported,
                           std::string_view staging_parent) const {
    if (!supported)
        ThrowInfo(Unsupported,
                  "Avocet input spill requires a native Avocet builder");
    if (staging_parent.empty())
        ThrowInfo(Unsupported,
                  "Avocet input spill requires a local staging directory");
    if (max_input_bytes == SIZE_MAX || max_spill_bytes == UINT64_MAX)
        ThrowInfo(InvalidParameter,
                  "Avocet input spill requires finite byte limits");
}

void
AvocetInputSpill::ApplyTo(avocet::BuildSpec& spec) const {
    Validate(true, spec.payload_directory);
    spec.spill_input = true;
    spec.max_input_bytes = max_input_bytes;
    spec.max_spill_bytes = max_spill_bytes;
}
}  // namespace milvus::index
