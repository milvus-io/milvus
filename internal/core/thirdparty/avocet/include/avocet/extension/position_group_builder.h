// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/build_payload.h"
#include "avocet/extension/byte_range.h"
#include <folly/Function.h>

namespace avocet::detail {
/** @brief Append a position group using bounded header/block scratch.
 * Borrows 1..256 nonempty sorted position lists through this call; duplicates survive.
 * Returns the appended region without sealing. Any failure aborts the payload.
 */
extension::ByteRange
AppendDocumentPositionGroup(
    BuildPayload& payload,
    std::span<const std::span<const uint32_t>> documents,
    milvus::OpContext* context = nullptr);
/** @brief Counts needed before streaming one document's sorted positions. */
struct PositionDocumentSummary {
    uint64_t count;
    uint32_t last;
};

/** @brief Append a group from summaries and synchronous bounded reads.
 * Borrows 1..256 nonempty summaries and read through this call. For each document
 * ordinal, read fills successive blocks of at most 256 values and returns the
 * number filled; short reads and last/count disagreement fail. Duplicates survive.
 * The callback must not mutate summaries or payload. Any exception aborts the
 * payload and propagates unchanged. Returns the region without sealing.
 */
extension::ByteRange
AppendDocumentPositionGroup(
    BuildPayload& payload,
    std::span<const PositionDocumentSummary> documents,
    folly::FunctionRef<size_t(size_t, std::span<uint32_t>)> read,
    milvus::OpContext* context = nullptr);

struct ByteKeyDocument;
struct ByteKeyOffsetDocument;

// Borrow stationary sorted records through the call; only position fields are encoded.
// Same grouping, output and failure contract as the value-span overload above.
extension::ByteRange
AppendDocumentPositionGroup(
    BuildPayload& payload,
    std::span<const std::span<const ByteKeyDocument>> documents,
    milvus::OpContext* context = nullptr);
extension::ByteRange
AppendDocumentPositionGroup(
    BuildPayload& payload,
    std::span<const std::span<const ByteKeyOffsetDocument>> documents,
    milvus::OpContext* context = nullptr);

}  // namespace avocet::detail

namespace avocet::extension {
using detail::PositionDocumentSummary;
using detail::AppendDocumentPositionGroup;
}  // namespace avocet::extension
