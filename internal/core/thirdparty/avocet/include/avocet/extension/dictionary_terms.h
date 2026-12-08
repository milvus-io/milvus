// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <cstdint>
#include <optional>
#include <string_view>

namespace avocet::extension {
// Shared term values; dictionary codecs retain their own wire representation.
struct DictionaryTermMetadata {
    uint64_t document_frequency;

    // For singletons this is encoder pointer state, not a posting to dereference.
    uint64_t doc_file_pointer;
    std::optional<uint32_t> singleton_docid;
    std::optional<uint64_t> position_file_pointer;
    bool
    operator==(const DictionaryTermMetadata&) const = default;
};

struct DictionaryDomain {
    uint64_t document_count;
    uint64_t posting_bytes;
    std::optional<uint64_t> position_bytes;
};

struct DictionaryTerm {
    std::string_view key;
    DictionaryTermMetadata metadata;
};
}  // namespace avocet::extension
