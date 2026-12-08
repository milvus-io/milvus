// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "dictionary/numeric/directory_format.h"
#include "posting/term_descriptor_codec.h"
#include "base/byte_codec.h"
#include <array>
#include <bit>

namespace avocet::test {
// Independent pre-v3 block writer; no compact encoder is used to build old files.
inline std::vector<uint8_t>
LegacyNumericBlock(std::span<const detail::TermDescriptor> terms) {
    std::vector<uint8_t> bytes;
    detail::byte_codec::Append(bytes, terms.size(), 2);
    detail::byte_codec::Append(bytes, 1 + terms.size() * 8, 8);
    detail::byte_codec::Append(bytes, 0, 1);
    for (const auto& term : terms)
        detail::byte_codec::Append(bytes, std::bit_cast<uint64_t>(term.key), 8);

    for (const auto& term : terms) detail::AppendDescriptor(bytes, term);
    return bytes;
}

inline std::array<std::vector<uint8_t>, 2>
LegacyNumericComponents(std::span<const uint8_t> metadata,
                        std::span<const uint8_t> dictionary,
                        bool with_maximum) {
    auto d = detail::DecodeDirectory(metadata);
    d.compact_descriptors = false;
    d.shifted_keys = false;
    if (!with_maximum)
        d.max_key.reset();

    std::vector<uint8_t> body;
    std::array<detail::TermDescriptor, 512> terms;
    for (auto& entry : d.blocks) {
        const detail::Int64BlockView block(
            dictionary.subspan(entry.region.offset, entry.region.length),
            d.document_count,
            d.posting_bytes,
            d.key_type);
        auto cursor = block.Select({});
        size_t count = 0;
        while (auto term = cursor.Next()) terms[count++] = *term;

        const auto raw = LegacyNumericBlock(std::span(terms).first(count));
        entry.region = {body.size(), raw.size()};
        body.insert(body.end(), raw.begin(), raw.end());
    }

    d.dictionary_bytes = body.size();
    return {detail::EncodeDirectory(d), std::move(body)};
}
}  // namespace avocet::test
