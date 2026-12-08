// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/byte_build_input.h"
#include "avocet/extension/posting_builder.h"
#include <array>

namespace avocet::extension {
struct TermPayloadRanges {
    ByteRange posting;
    std::optional<ByteRange> positions;
};

/** @brief Encode one grouped term with a selected 256-document posting encoder.
 * Input/key/visit are borrowed in the input's encoding pass; visit runs once.
 * The caller validates logical keys, document domain and position capability.
 * Distinct appendable payloads are borrowed exclusively; neither is sealed here.
 * Singleton postings have zero length and store their docID in dictionary metadata.
 * Reuse one builder serially across terms; it retains only fixed-size scratch.
 * Encoder must support (payload, DF, with_positions, context), AddBlock and
 * Finish -> ByteRange, with the PostingListEncoder lifetime/failure contract.
 * Position groups remain shared-format and aligned to 256-document blocks.
 * The backend owns the matching reader and persisted format identification.
 * Any failure aborts both appendable payloads and preserves the exception.
 */
template <class Input, class PostingEncoder = PostingListEncoder>
class TermPayloadBuilder {
 public:
    template <class Visit>
    TermPayloadRanges
    Append(Input& input,
           std::string_view key,
           const ByteBuildTermStats& stats,
           Visit visit,
           BuildPayload& postings,
           BuildPayload& positions,
           bool with_positions,
           milvus::OpContext* context = nullptr) {
        try {
            detail::CheckCancelled(context);
            if (&postings == &positions || stats.documents == 0)
                detail::ThrowError(
                    milvus::UnexpectedError,
                    "Avocet term payload requires distinct outputs "
                    "and nonempty input");
            const auto df = stats.documents;
            std::optional<PostingEncoder> posting;
            const auto posting_offset = postings.Size();
            if (df > 1)
                posting.emplace(postings, df, with_positions, context);
            const auto position_offset = positions.Size();
            size_t block_documents = 0, visited = 0;
            uint32_t first = 0, last = 0;

            // Keep document and position blocks in step without retaining whole-term arrays.
            const auto flush_block = [&] {
                if (block_documents == 0)
                    return;
                std::optional<uint64_t> position_length;
                if (with_positions) {
                    if constexpr (Input::kBorrowedPositions) {
                        position_length = AppendDocumentPositionGroup(
                                              positions,
                                              std::span(position_documents)
                                                  .first(block_documents),
                                              context)
                                              .length;
                    } else {
                        const auto read = [&](size_t ordinal,
                                              std::span<uint32_t> block) {
                            return input.ReadPositions(
                                key,
                                documents_for_block[ordinal],
                                block,
                                context);
                        };
                        position_length = AppendDocumentPositionGroup(
                                              positions,
                                              std::span(position_documents)
                                                  .first(block_documents),
                                              read,
                                              context)
                                              .length;
                    }
                }

                if (posting)
                    posting->AddBlock(
                        std::span(documents_for_block).first(block_documents),
                        position_length,
                        context);
                block_documents = 0;
            };

            visit([&](uint32_t document, auto positions) {
                if (visited == df)
                    detail::ThrowError(
                        milvus::UnexpectedError,
                        "Avocet term source exceeds its document count");
                if (visited++ == 0)
                    first = document;
                last = document;
                documents_for_block[block_documents++] = document;
                if (with_positions)
                    position_documents[block_documents - 1] = positions;
                if (block_documents == 256)
                    flush_block();
            });
            if (visited != df || first != stats.first_document ||
                last != stats.last_document)
                detail::ThrowError(milvus::UnexpectedError,
                                   "Avocet term source disagrees with its "
                                   "document statistics");
            flush_block();
            const auto range = posting ? posting->Finish(context)
                                       : ByteRange{posting_offset, 0};
            detail::CheckCancelled(context);
            return {range,
                    with_positions ? std::optional(ByteRange{
                                         position_offset,
                                         positions.Size() - position_offset})
                                   : std::nullopt};
        } catch (...) {
            postings.Abort();
            positions.Abort();
            throw;
        }
    }

 private:
    std::array<uint32_t, 256> documents_for_block;
    std::array<typename Input::PositionDocument, 256> position_documents;
};
}  // namespace avocet::extension
