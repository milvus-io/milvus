// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include "avocet/extension/key_filter.h"
#include "avocet/extension/byte_query_source.h"
#include <span>
#include <vector>
#include <memory_resource>

#include "avocet/bitmap.h"
#include "avocet/key.h"
#include "avocet/pattern.h"
#include "avocet/range.h"

namespace milvus {
struct OpContext;
}

namespace avocet::detail {
class ByteDictionary;
class ByteDictionaryView;
class OpenedByteIndex;
class ResidentByteIndex;

/** @brief Request-local byte/text query executor over an immutable reader.
 * Borrows reader/context/memory for its lifetime; each input/output only until execution
 * returns. One executor is serial; sharing a reader/context/resource requires their thread safety.
 */
class ByteQueryExecutor {
 public:
    ByteQueryExecutor(
        ByteQuerySource source,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    ByteQueryExecutor(
        const ByteDictionary& dictionary,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    ByteQueryExecutor(
        const ByteDictionaryView& dictionary,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    ByteQueryExecutor(
        const ResidentByteIndex& index,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());
    ByteQueryExecutor(
        const OpenedByteIndex& index,
        milvus::OpContext* context,
        std::pmr::memory_resource* memory = std::pmr::get_default_resource());

    ByteQueryExecutor(ByteQueryExecutor&&) noexcept = default;
    ByteQueryExecutor(const ByteQueryExecutor&) = delete;
    ByteQueryExecutor&
    operator=(const ByteQueryExecutor&) = delete;

    /** @brief Write, intersect or union IN matches with the output.
     * output.bit_count must equal DocumentCount. Errors invalidate output.
     * IN borrows word-aligned output when safe; other paths retain
     * ceil(DocumentCount/64) scratch words for reuse.
     */
    void
    In(std::span<const std::string_view> keys,
       BitmapView output,
       ResultMode mode);
    void
    Range(const avocet::Range<std::string_view>& range,
          BitmapView output,
          ResultMode mode);

    void
    Prefix(std::string_view prefix, BitmapView output, ResultMode mode);
    void
    Filter(Pattern pattern, BitmapView output, ResultMode mode);

    /** @brief Restrict Bytes keys by prefix and match only their UTF-8 suffix. */
    void
    Filter(PrefixedUtf8Pattern pattern, BitmapView output, ResultMode mode);
    void
    Match(std::span<const std::string_view> terms,
          uint32_t minimum_should_match,
          BitmapView output,
          ResultMode mode);
    void
    Fuzzy(std::span<const std::string_view> terms,
          uint32_t max_edit_distance,
          BitmapView output,
          ResultMode mode);

    void
    Phrase(std::span<const std::string_view> terms,
           std::span<const uint32_t> offsets,
           uint32_t slop,
           BitmapView output,
           ResultMode mode);

 private:
    // Raw internal bounds can be non-UTF-8 byte sentinels after prefix planning.
    void
    ExecuteRange(const avocet::Range<std::string_view>& range,
                 BitmapView output,
                 ResultMode mode,
                 const KeyFilter& filter = {},
                 PrefixFilter prefix_filter = {});
    ByteKeyType
    KeyType() const;
    std::span<uint64_t>
    Prepare(BitmapView output, ResultMode mode, bool use_output = false);
    ByteQuerySource dictionary_;
    milvus::OpContext* const context_;
    std::pmr::vector<uint64_t> scratch_;
};
}  // namespace avocet::detail

namespace avocet::extension {
using detail::ByteQueryExecutor;
}  // namespace avocet::extension
