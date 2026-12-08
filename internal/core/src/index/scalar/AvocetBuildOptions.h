// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <nlohmann/json_fwd.hpp>
#include "avocet/inverted_index.h"
#include "index/scalar/AvocetOptions.h"

namespace avocet {
struct BuildSpec;
}  // namespace avocet

namespace milvus::index {
// Backend-specific values are opaque here; older engines must not discard them.
void
ValidateAvocetOptionsVersion(const avocet::Properties& options,
                             int64_t scalar_version);

/** @brief Per-build limits for input staging and temporary sorted runs, in bytes.
 * Does not budget source input, adapter scratch, final dictionaries/positions or
 * output components. Both limits are explicit and finite; zero permits no bytes.
 * These options do not select a persisted format or configure loading.
 */
struct AvocetInputSpill {
    size_t max_input_bytes;
    uint64_t max_spill_bytes;

    // Missing both means disabled; reject partial pairs and non-integer values.
    static std::optional<AvocetInputSpill>
    Read(const nlohmann::json& params);

    // Check the selected engine capability and host-owned staging parent before building.
    void
    Validate(bool supported, std::string_view staging_parent) const;

    // Require an assigned payload directory and enable the engine's existing spill path.
    void
    ApplyTo(avocet::BuildSpec& spec) const;
};
}  // namespace milvus::index
