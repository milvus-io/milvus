// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <string>
#include <unordered_map>

namespace avocet {

// Each consumer owns its option keys and validation.
// Do not put credentials or resource owners in this map.
using Properties = std::unordered_map<std::string, std::string>;

}  // namespace avocet
