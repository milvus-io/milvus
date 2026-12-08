// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/builtin/dictionary/bytes/byte_directory.h"
#include "avocet/extension/detail/builtin/dictionary/inline/inline_byte_directory.h"
#include "avocet/extension/detail/builtin/dictionary/blocktree/block_tree_directory.h"
#include "avocet/extension/detail/builtin/dictionary/fst/fst_directory.h"
#include <variant>

namespace avocet::detail {
using ByteDirectory = std::variant<ByteDirectoryView,
                                   BlockTreeDirectoryView,
                                   InlineByteDirectoryView,
                                   FstDirectoryView>;

// Parse only immutable metadata; rejects mismatched logical types before body I/O.
ByteDirectory
ReadByteDirectory(std::span<const uint8_t> metadata,
                  ByteKeyType expected_type,
                  milvus::OpContext* context);

}  // namespace avocet::detail
