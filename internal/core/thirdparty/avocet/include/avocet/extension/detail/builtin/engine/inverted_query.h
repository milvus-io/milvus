// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/query_dispatch.h"

namespace avocet::detail {
// Bind once per View; the reader, context and memory must outlive the executor.
template <EngineKey Key, class Reader>
InvertedQueryExecutor<Key>
BindInvertedQuery(const Reader& reader,
                  milvus::OpContext* context,
                  std::pmr::memory_resource* memory) {
    if constexpr (requires { reader.View(); })
        return {reader.View(), context, memory};
    else
        return {reader, context, memory};
}

}  // namespace avocet::detail
