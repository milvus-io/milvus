// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>
#include "avocet/extension/detail/builtin/base/region.h"
#include "avocet/extension/detail/builtin/base/term_descriptor.h"

namespace avocet::detail {
// Copy only posting metadata; retain no key borrowed from an evictable dictionary.
struct PostingReference {
    template <class Key>
    explicit PostingReference(const KeyTermDescriptor<Key>& term)
        : document_frequency(term.document_frequency),
          min_docid(term.min_docid),
          max_docid(term.max_docid),
          posting(term.posting) {
    }

    explicit PostingReference(const ByteTermDescriptor& term)
        : PostingReference(
              static_cast<const KeyTermDescriptor<std::string_view>&>(term)) {
        if (term.positions)
            position_bytes = term.positions->length;
    }

    uint64_t document_frequency;
    uint32_t min_docid, max_docid;
    Region posting;

    // Zero means unpositioned; validated positioned terms always have payload.
    uint64_t position_bytes = 0;
};
}  // namespace avocet::detail
