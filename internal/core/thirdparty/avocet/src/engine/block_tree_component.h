// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "dictionary/blocktree/block_tree_dictionary.h"

namespace milvus {
class OutputStream;
}

namespace avocet::detail {
// Includes the eight-byte index-length trailer; both encoded sections are nonempty.
uint64_t
BlockTreeComponentSize(uint64_t block_bytes, uint64_t index_bytes);

// Stream trusted builder encodings at the current output position without rebasing
// block references. The host discards partial output on failure; inputs remain reusable.
void
WriteBlockTreeComponent(milvus::OutputStream& output,
                        std::span<const uint8_t> blocks,
                        std::span<const uint8_t> index,
                        milvus::OpContext* context = nullptr);

// Validate footer, split, topology and logical keys; borrow only dictionary bytes
// after return. The host still validates CRCs and actual posting/position extents.
BlockTreeDictionaryView
OpenBlockTreeComponent(
    std::span<const uint8_t> footer,
    std::span<const uint8_t> dictionary,
    milvus::OpContext* context = nullptr,
    std::pmr::memory_resource* scratch = std::pmr::get_default_resource());
}  // namespace avocet::detail
