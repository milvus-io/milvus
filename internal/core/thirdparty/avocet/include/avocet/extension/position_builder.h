// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/build_payload.h"
#include "avocet/extension/byte_range.h"
#include "avocet/extension/position.h"

namespace avocet::detail {
/** @brief Build one list from nondecreasing blocks of 256 positions; duplicates survive.
 * Count is fixed at construction; only the final block may be shorter. Inputs and
 * context are borrowed only during each call. Exclusively borrows a stationary
 * payload until Finish/destruction. Finish returns its region once without sealing.
 * Any failure or destruction without Finish aborts the payload. Not thread-safe.
 */
class PositionListEncoder {
 public:
    PositionListEncoder(BuildPayload& payload,
                        uint64_t count,
                        milvus::OpContext* context = nullptr);
    ~PositionListEncoder();
    PositionListEncoder(const PositionListEncoder&) = delete;
    PositionListEncoder&
    operator=(const PositionListEncoder&) = delete;
    void
    AddBlock(std::span<const uint32_t> positions,
             milvus::OpContext* context = nullptr);
    extension::ByteRange
    Finish(milvus::OpContext* context = nullptr);

 private:
    enum class State { Appending, Failed, Finished };
    State state_ = State::Appending;
    BuildPayload& payload_;
    const size_t start_;
    const uint64_t count_;
    uint64_t added_ = 0;
    uint32_t previous_ = 0;
};

/** @brief Append one position list without retaining its complete encoded bytes.
 * Borrows sorted positions and context through this call; duplicates survive.
 * Returns the appended region without sealing. Any failure aborts the payload.
 */
extension::ByteRange
AppendPositionList(BuildPayload& payload,
                   std::span<const uint32_t> positions,
                   milvus::OpContext* context = nullptr);

}  // namespace avocet::detail

namespace avocet::extension {
using detail::PositionListEncoder;
using detail::AppendPositionList;
}  // namespace avocet::extension
