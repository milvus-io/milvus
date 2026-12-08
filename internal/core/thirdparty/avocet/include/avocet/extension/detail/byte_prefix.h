// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/context.h"
#include <algorithm>
#include <string_view>

namespace avocet::detail {
// Compare unsigned byte prefixes with periodic cancellation checks; neither view is retained.
inline size_t
CommonPrefix(std::string_view a,
             std::string_view b,
             milvus::OpContext* context) {
    size_t length = 0;
    const auto limit = std::min(a.size(), b.size());
    while (length < limit && a[length] == b[length]) {
        if (length % 4096 == 0)
            CheckCancelled(context);
        ++length;
    }
    return length;
}
}  // namespace avocet::detail
