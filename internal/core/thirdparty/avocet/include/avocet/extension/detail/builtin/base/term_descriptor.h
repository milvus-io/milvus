// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/builtin/base/region.h"
#include <cstdint>
#include <optional>
#include <string_view>

namespace avocet::detail {
template <typename Key>
struct KeyTermDescriptor {
    Key key;
    uint64_t document_frequency;
    uint32_t min_docid;
    uint32_t max_docid;
    Region posting;
};

using TermDescriptor = KeyTermDescriptor<int64_t>;

struct ByteTermDescriptor : KeyTermDescriptor<std::string_view> {
    std::optional<Region> positions;
};

}  // namespace avocet::detail
