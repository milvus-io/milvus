// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>
#include <optional>
#include <span>
#include "base/region.h"
#include "base/term_descriptor.h"
#include "posting/term_descriptor_codec.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "posting/posting_list.h"

namespace avocet::detail {
// Validate document/posting/position domains; the caller classifies build vs stored data.
inline void
ValidateByteTerm(const ByteTermDescriptor& term,
                 uint64_t documents,
                 uint64_t posting_bytes,
                 std::optional<uint64_t> position_bytes,
                 milvus::ErrorCode code) {
    ValidateTerm(term, documents, posting_bytes, code);
    if (term.positions.has_value() != position_bytes.has_value())
        ThrowError(code,
                   "Avocet term positions disagree with directory capability");
    if (!position_bytes)
        return;

    const auto blocks = (term.document_frequency + 255) / 256;
    const auto& positions = *term.positions;
    if (positions.offset > *position_bytes ||
        positions.length > *position_bytes - positions.offset ||
        positions.length < blocks)
        ThrowError(
            code,
            "Avocet position reference is outside its entry or too short");
    if (term.document_frequency > 1 &&
        term.posting.length <
            PostingListHeaderSize(term.document_frequency, true) + 15 * blocks)
        ThrowError(code, "Avocet positioned posting reference is too short");
}

// Read one posting descriptor and optional position reference, borrowing the key.
inline ByteTermDescriptor
ParseByteDescriptor(std::span<const uint8_t> bytes,
                    size_t& cursor,
                    std::string_view key,
                    bool with_positions) {
    using byte_codec::Read;
    ByteTermDescriptor term{ParseDescriptor(bytes, cursor, key), std::nullopt};
    if (with_positions) {
        term.positions =
            Region{Read(bytes, cursor, 8), Read(bytes, cursor + 8, 8)};
        cursor += 16;
    }
    return term;
}
}  // namespace avocet::detail
