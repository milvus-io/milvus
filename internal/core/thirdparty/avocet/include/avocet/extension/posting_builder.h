// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/build_payload.h"
#include "avocet/extension/byte_range.h"
#include "avocet/extension/posting.h"

namespace avocet::detail {
/** @brief Build one list from borrowed, sorted, unique 256-doc blocks.
 * Only the final block may be shorter; DF is fixed at construction. Positioned
 * lists require one positive position-group byte length per block. No input or
 * context is retained. The payload is borrowed exclusively until Finish/destruction;
 * it must outlive this encoder and must not be moved meanwhile. Blocks are appended
 * directly, then directory entries are patched. Finish returns the appended region
 * once. Failure or destruction without Finish aborts the payload. Not thread-safe.
 */
class PostingListEncoder {
 public:
    PostingListEncoder(BuildPayload& payload,
                       uint64_t document_frequency,
                       bool with_positions,
                       milvus::OpContext* context = nullptr);
    ~PostingListEncoder();
    PostingListEncoder(const PostingListEncoder&) = delete;
    PostingListEncoder&
    operator=(const PostingListEncoder&) = delete;
    void
    AddBlock(std::span<const uint32_t> documents,
             std::optional<uint64_t> position_length = std::nullopt,
             milvus::OpContext* context = nullptr);
    extension::ByteRange
    Finish(milvus::OpContext* context = nullptr);

 private:
    enum class State { Appending, Failed, Finished };
    State state_ = State::Appending;
    BuildPayload& payload_;
    const size_t start_;
    const uint64_t document_frequency_;
    const bool with_positions_;
    uint64_t documents_added_ = 0;
    uint64_t position_end_ = 0;
    int64_t previous_ = -1;
};

// Append a complete sorted list without a second encoded output buffer.
extension::ByteRange
AppendPostingList(BuildPayload& payload,
                  std::span<const uint32_t> documents,
                  std::optional<std::span<const uint64_t>>
                      position_group_lengths = std::nullopt,
                  milvus::OpContext* context = nullptr);

}  // namespace avocet::detail

namespace avocet::extension {
using detail::PostingListEncoder;
using detail::AppendPostingList;
}  // namespace avocet::extension
