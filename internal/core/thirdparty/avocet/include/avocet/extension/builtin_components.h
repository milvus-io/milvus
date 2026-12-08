// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/builtin/engine/byte_index_components.h"
#include "avocet/extension/detail/builtin/engine/numeric_index_components.h"
#include "avocet/extension/detail/builtin/dictionary/bytes/byte_block.h"
#include "avocet/extension/detail/builtin/engine/legacy_index_format.h"

// Shared codecs and metadata preparation for the existing built-in layouts.
// Views borrow bytes from Prepared*Components::pinned; retain that lease until
// all views/cursors are destroyed. Preparation validates metadata and extents,
// not payloads: readers must pin and validate dictionary/posting/position bodies.
// These are source contracts; compile backends against the matching base library.
namespace avocet::extension {
using detail::PreparedByteComponents;
using detail::PreparedNumericComponents;
using detail::PrepareByteComponents;
using detail::PrepareByteComponentsAsync;
using detail::PrepareNumericComponents;
using detail::PrepareNumericComponentsAsync;
using detail::ByteDirectory;
using detail::NumericDirectory;
using detail::ByteDirectoryView;
using detail::IndexDirectoryView;
using detail::InlineByteDirectoryView;
using detail::InlineNumericDirectoryView;
using detail::BlockTreeDirectoryView;
using detail::FstDirectoryView;
using detail::ByteBlockView;
using detail::Int64BlockView;
using detail::ByteTermDescriptor;
using detail::TermDescriptor;
using detail::NumericKeyType;
using detail::ByteKeyType;
using detail::DictionaryKind;
using detail::SupportsLegacyFormats;
}  // namespace avocet::extension
