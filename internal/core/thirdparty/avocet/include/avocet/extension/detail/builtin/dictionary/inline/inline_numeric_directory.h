// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <vector>
#include <span>
#include "avocet/extension/detail/builtin/base/term_descriptor.h"
#include "avocet/extension/detail/builtin/dictionary/directory_header.h"
#include "avocet/extension/detail/builtin/base/byte_codec.h"
#include "avocet/extension/detail/builtin/dictionary/inline/inline_numeric_terms.h"

namespace avocet::detail {
// Fixed 52-byte header; the embedded payload has no separate dictionary component.
uint64_t
InlineNumericDirectoryEncodedSize(std::span<const uint8_t> header);

// Encode numeric metadata with the persisted loading kind; posting offsets are component-relative.
std::vector<uint8_t>
EncodeInlineNumericDirectory(std::span<const TermDescriptor> terms,
                             uint64_t documents,
                             uint64_t posting_bytes,
                             NumericKeyType type,
                             DictionaryKind kind,
                             milvus::OpContext* context = nullptr);

/** @brief Validated inline directory borrowing the pinned metadata bytes.
 * The kind records the build-time loading mode; keys stay in their encoded widths.
 */
class InlineNumericDirectoryView {
 public:
    explicit InlineNumericDirectoryView(std::span<const uint8_t> bytes,
                                        milvus::OpContext* context = nullptr);

    NumericKeyType
    KeyType() const noexcept {
        return static_cast<NumericKeyType>(bytes_[13]);
    }

    DictionaryKind
    Kind() const noexcept {
        return static_cast<DictionaryKind>(bytes_[12]);
    }

    uint64_t
    DocumentCount() const noexcept {
        return byte_codec::Read(bytes_, 16, 8);
    }

    uint64_t
    TermCount() const noexcept {
        return terms_.TermCount();
    }

    uint64_t
    DictionaryBytes() const noexcept {
        return 0;
    }

    uint64_t
    PostingBytes() const noexcept {
        return byte_codec::Read(bytes_, 40, 8);
    }

    const InlineNumericTermsView&
    Terms() const noexcept {
        return terms_;
    }

 private:
    std::span<const uint8_t> bytes_;
    InlineNumericTermsView terms_;
};
}  // namespace avocet::detail
