// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "build/byte_build_input.h"
#include "base/numeric_key.h"
#include "posting/posting_list.h"

namespace avocet::detail {
// Validate the complete sorted run and retain per-term statistics in the input's
// anonymous file. Return the unique term count; subsequent encoding borrows input.
size_t
PrepareNumericBuildInput(RunByteBuildInput& input,
                         uint64_t documents,
                         NumericKeyType type,
                         milvus::OpContext* context);

// Only complete eight-byte numeric order keys are accepted from temporary runs.
int64_t
DecodeNumericBuildKey(std::string_view key);

// Encode one posting block at a time. The callback borrows its key only through
// the call and receives the posting's starting offset; singleton terms have no body.
template <class Action>
void
EncodeNumericBuildInput(RunByteBuildInput& input,
                        BuildPayload& postings,
                        milvus::OpContext* context,
                        Action action) {
    std::array<uint32_t, 256> documents;
    input.ForEachTerm(
        true,
        context,
        [&](std::string_view current,
            const ByteBuildTermStats& stats,
            auto visit) {
            const auto key = input.KeepKey(current, context);
            const auto offset = postings.Size();
            std::optional<PostingListEncoder> encoder;
            if (stats.documents > 1)
                encoder.emplace(postings, stats.documents, false, context);

            // Stream docIDs through one block buffer; singleton terms need no posting body.
            size_t count = 0;
            visit([&](uint32_t document, const auto&) {
                if (!encoder)
                    return;
                documents[count++] = document;
                if (count == documents.size()) {
                    encoder->AddBlock(documents, std::nullopt, context);
                    count = 0;
                }
            });

            if (encoder) {
                if (count)
                    encoder->AddBlock(std::span(documents).first(count),
                                      std::nullopt,
                                      context);
                encoder->Finish(context);
            }

            action(key, stats, offset);
        });

    input.EndEncoding();
    CheckCancelled(context);
}
}  // namespace avocet::detail
