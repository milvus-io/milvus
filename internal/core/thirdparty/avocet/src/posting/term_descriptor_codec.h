// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <vector>
#include <span>
#include "base/region.h"
#include "base/term_descriptor.h"
#include "base/error.h"
#include "base/byte_codec.h"

namespace avocet::detail {
// Shared v1 posting metadata; key bytes live in the enclosing dictionary column.
template <typename Key>
void
ValidateTerm(const KeyTermDescriptor<Key>& t,
             uint64_t documents,
             uint64_t posting_bytes,
             milvus::ErrorCode code) {
    if (documents > (uint64_t{1} << 32) || t.document_frequency == 0 ||
        t.document_frequency > documents || t.min_docid > t.max_docid ||
        t.max_docid >= documents ||
        t.document_frequency > uint64_t{t.max_docid} - t.min_docid + 1) {
        ThrowError(code, "Avocet term document domain is invalid");
    }

    // Singletons carry their docID in metadata and must not reference posting bytes.
    if (t.document_frequency == 1) {
        if (t.min_docid != t.max_docid || t.posting.offset != 0 ||
            t.posting.length != 0) {
            ThrowError(
                code,
                "Avocet singleton descriptor must contain only an inline "
                "docID");
        }
    } else if (t.posting.offset > posting_bytes ||
               t.posting.length > posting_bytes - t.posting.offset ||
               t.posting.length <
                   4 + 7 * ((t.document_frequency + 255) / 256)) {
        ThrowError(
            code, "Avocet posting reference is outside its entry or too short");
    }
}

template <typename Key>
KeyTermDescriptor<Key>
ParseDescriptor(std::span<const uint8_t> bytes, size_t& cursor, Key key) {
    const auto df = byte_codec::Read(bytes, cursor, 8);
    const auto kind = byte_codec::Read(bytes, cursor + 8, 1);
    cursor += 9;
    if (kind == 1 && df == 1) {
        const auto document =
            static_cast<uint32_t>(byte_codec::Read(bytes, cursor, 4));
        cursor += 4;
        return {key, df, document, document, {0, 0}};
    }
    if (kind != 0 || df <= 1)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet descriptor kind disagrees with DF");

    const Region posting{byte_codec::Read(bytes, cursor, 8),
                         byte_codec::Read(bytes, cursor + 8, 8)};
    const auto min =
        static_cast<uint32_t>(byte_codec::Read(bytes, cursor + 16, 4));
    const auto max =
        static_cast<uint32_t>(byte_codec::Read(bytes, cursor + 20, 4));
    cursor += 24;
    return {key, df, min, max, posting};
}

inline size_t
DescriptorBytes(uint64_t document_frequency) {
    return document_frequency == 1 ? 13 : 33;
}

template <typename Key>
void
AppendDescriptor(std::vector<uint8_t>& bytes,
                 const KeyTermDescriptor<Key>& term) {
    using byte_codec::Append;
    Append(bytes, term.document_frequency, 8);
    Append(bytes, term.document_frequency == 1 ? 1 : 0, 1);
    if (term.document_frequency == 1)
        Append(bytes, term.max_docid, 4);
    else {
        Append(bytes, term.posting.offset, 8);
        Append(bytes, term.posting.length, 8);
        Append(bytes, term.min_docid, 4);
        Append(bytes, term.max_docid, 4);
    }
}
}  // namespace avocet::detail
