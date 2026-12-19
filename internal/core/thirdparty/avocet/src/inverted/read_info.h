// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "avocet/inverted/components.h"
#include "avocet/inverted/types.h"
#include "folly/coro/Task.h"

namespace milvus {
struct OpContext;
}

namespace avocet::inverted::detail {

// Open and inspection share the same parser, including its error classification.
InvertedIndexInfo
ReadInfo(const IndexSource& source, milvus::OpContext* context);

folly::coro::Task<InvertedIndexInfo>
ReadInfoAsync(IndexSource source, milvus::OpContext* context);

}  // namespace avocet::inverted::detail
