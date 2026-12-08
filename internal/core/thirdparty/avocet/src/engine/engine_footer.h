// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/inverted_types.h"
#include "base/byte_key.h"
#include "base/numeric_key.h"
#include <array>

namespace avocet::detail {
using EngineKeyType = std::variant<NumericKeyType, ByteKeyType>;

// Independent of loading mode; the legacy DictionaryKind combines both concepts.
enum class DictionaryFormat : uint8_t {
    BoolSlots = 1,
    Flat = 2,
    SortedBlocks = 3,
    BlockTree = 4
};

struct EngineFooter {
    EngineKeyType key_type;
    ReadPolicy read_policy;
    DictionaryFormat format;
    uint64_t document_count;
    uint64_t term_count;
    uint64_t dictionary_bytes;

    // Nonzero exactly for SortedBlocks; all other formats omit dictionary_index.
    uint64_t dictionary_index_bytes;
    uint64_t posting_bytes;

    // Presence declares the capability even when the entry contains zero bytes.
    std::optional<uint64_t> position_bytes;
};

inline constexpr size_t kEngineFooterBytes = 72;

// Metadata only, fixed-width little endian. Successful bounded operations allocate no heap.
// Decode validates the footer, not source extents, CRCs or dictionary/posting contents.
// The returned value owns its fields; input bytes are borrowed only during the call.
std::array<uint8_t, kEngineFooterBytes>
EncodeEngineFooter(const EngineFooter& footer);
EngineFooter
DecodeEngineFooter(std::span<const uint8_t> bytes);
}  // namespace avocet::detail
