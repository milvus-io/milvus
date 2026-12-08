// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "engine/block_tree_component.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "storage/component_writer.h"
#include "engine/engine_footer.h"
#include "position/document_positions.h"
#include "base/utf8.h"
#include <algorithm>
#include <array>

namespace avocet::detail {

uint64_t
BlockTreeComponentSize(uint64_t block_bytes, uint64_t index_bytes) {
    if (!block_bytes || !index_bytes)
        ThrowError(milvus::UnexpectedError,
                   "Avocet BlockTree encoded sections must be nonempty");
    if (index_bytes > UINT64_MAX - 8 ||
        block_bytes > UINT64_MAX - 8 - index_bytes)
        ThrowError(milvus::InsufficientResource,
                   "Avocet BlockTree component size exceeds uint64");
    return block_bytes + index_bytes + 8;
}

void
WriteBlockTreeComponent(milvus::OutputStream& output,
                        std::span<const uint8_t> blocks,
                        std::span<const uint8_t> index,
                        milvus::OpContext* context) {
    CheckCancelled(context);
    BlockTreeComponentSize(blocks.size(), index.size());

    std::array<uint8_t, 8> trailer;
    const uint64_t length = index.size();
    for (unsigned i = 0; i < trailer.size(); ++i)
        trailer[i] = static_cast<uint8_t>(length >> (8 * i));

    WriteBytes(output, blocks, context);
    WriteBytes(output, index, context);
    WriteBytes(output, trailer, context);
}

BlockTreeDictionaryView
OpenBlockTreeComponent(std::span<const uint8_t> footer_bytes,
                       std::span<const uint8_t> dictionary,
                       milvus::OpContext* context,
                       std::pmr::memory_resource* scratch) {
    CheckCancelled(context);
    if (!scratch)
        ThrowError(milvus::UnexpectedError,
                   "Avocet BlockTree scratch resource is null");

    const auto footer = DecodeEngineFooter(footer_bytes);
    if (footer.format != DictionaryFormat::BlockTree)
        ThrowError(milvus::Unsupported,
                   "Avocet dictionary format is not BlockTree");
    if (footer.dictionary_bytes != dictionary.size() || dictionary.size() < 8)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree component length differs from footer");
    if (footer.position_bytes && footer.term_count > *footer.position_bytes)
        ThrowError(
            milvus::DataFormatBroken,
            "Avocet BlockTree positions cannot contain all term headers");

    const auto payload = dictionary.size() - 8;
    const auto index_length = byte_codec::Read(dictionary, payload, 8);
    if (!index_length || index_length >= payload)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree index length is outside component");
    const auto blocks = dictionary.first(payload - index_length);
    const auto index = dictionary.subspan(blocks.size(), index_length);
    const BlockTreeTermIndexView terms_index(index, blocks.size(), context);

    const auto* numeric = std::get_if<NumericKeyType>(&footer.key_type);
    const bool utf8 = footer.key_type == EngineKeyType(ByteKeyType::Utf8);
    std::pmr::string key(scratch);
    const auto validate_key = [&](std::string_view prefix,
                                  std::string_view suffix) {
        if (numeric) {
            EncodedInt64 encoded;
            if (prefix.size() > encoded.size() ||
                suffix.size() != encoded.size() - prefix.size())
                ThrowError(milvus::DataFormatBroken,
                           "Avocet numeric tree key must contain eight bytes");

            const auto end =
                std::copy(prefix.begin(), prefix.end(), encoded.begin());
            std::copy(suffix.begin(), suffix.end(), end);
            if (!KeyInDomain(DecodeInt64(encoded), *numeric))
                ThrowError(
                    milvus::DataFormatBroken,
                    "Avocet numeric tree key is outside its logical type");
        } else {
            CopyBlockTreeKey(prefix, suffix, key, context);
            ValidateUtf8(key, milvus::DataFormatBroken, context);
        }
    };

    BlockTreeDictionaryView view(
        blocks,
        terms_index.Lookup("", context).BlockOffset(),
        index,
        {footer.document_count, footer.posting_bytes, footer.position_bytes},
        context,
        scratch,
        numeric || utf8
            ? folly::FunctionRef<void(std::string_view, std::string_view)>(
                  validate_key)
            : folly::FunctionRef<void(std::string_view, std::string_view)>{});
    if (view.TermCount() != footer.term_count)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree term count differs from footer");
    CheckCancelled(context);
    return view;
}
}  // namespace avocet::detail
