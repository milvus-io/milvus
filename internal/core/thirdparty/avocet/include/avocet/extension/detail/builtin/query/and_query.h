// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>
#include <span>
#include "avocet/extension/detail/builtin/base/term_descriptor.h"
#include <memory_resource>

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
class ByteDictionaryView;
class CachedStorage;

// Resolved nonempty terms. Singletons use Seek; comparable DFs favor streaming.
bool
DenseConjunction(std::span<const ByteTermDescriptor> terms);

// Strict AND over unique keys. Output starts zero; all scratch uses memory.
void
DirectConjunction(const ByteDictionaryView& dictionary,
                  std::span<const std::string_view> keys,
                  std::span<uint64_t> output,
                  milvus::OpContext* context,
                  std::pmr::memory_resource* memory);

// Terms are resolved and nonempty. Batch follower reads before sparse leapfrog seeks.
// Source/context/memory outlive this synchronous call; discard partial output on error.
void
CachedConjunction(CachedStorage& storage,
                  uint64_t posting_bytes,
                  std::span<const ByteTermDescriptor> terms,
                  std::span<uint64_t> output,
                  uint64_t budget,
                  milvus::OpContext* context,
                  std::pmr::memory_resource* memory);
}  // namespace avocet::detail
