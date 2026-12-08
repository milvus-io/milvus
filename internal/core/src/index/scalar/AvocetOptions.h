// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <nlohmann/json_fwd.hpp>
#include "common/OpContext.h"

namespace milvus::index {
// Validate only the host representation; registered backends own option semantics.
void
ValidateAvocetBackendOptions(const nlohmann::json& params);

// Preserve every parameter: strings stay unchanged, other JSON values use dump().
IndexSearchOptions
AvocetProperties(const nlohmann::json& params);

// Borrow immutable request options; a missing context means empty options.
const IndexSearchOptions&
AvocetSearchOptions(const milvus::OpContext* context);
}  // namespace milvus::index
