// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/blocktree/block_tree_block.h"
#include "base/error.h"
#include "base/byte_codec.h"
#include "base/context.h"
#include <algorithm>
#include <array>

namespace avocet::detail {
namespace {
using byte_codec::Append;
using byte_codec::AppendVarint;
using byte_codec::ReadVarint;
using byte_codec::VarintSize;

using byte_codec::Read;

struct SuffixEntry {
    std::string_view suffix;
    std::optional<uint64_t> child;
};

SuffixEntry
ReadSuffix(std::span<const uint8_t>& bytes, uint64_t block_offset) {
    const auto token = ReadVarint(bytes);
    const auto length = token >> 1;
    if (length > UINT32_MAX || length > bytes.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree suffix is truncated or too large");

    const std::string_view suffix(reinterpret_cast<const char*>(bytes.data()),
                                  length);
    bytes = bytes.subspan(static_cast<size_t>(length));

    std::optional<uint64_t> child;
    if (token & 1) {
        const auto delta = ReadVarint(bytes);
        if (suffix.empty() || !delta || delta > block_offset)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet BlockTree child prefix or reference is invalid");
        child = block_offset - delta;
    }
    return {suffix, child};
}

// Cursors borrow immutable bytes already checked by Parse or the complete dictionary open.
SuffixEntry
ReadValidatedSuffix(std::span<const uint8_t>& bytes, uint64_t block_offset) {
    const auto token = bytes.front();

    // Continuation and child bits require the general decoder.
    if (token & 0x81u)
        return ReadSuffix(bytes, block_offset);
    const size_t length = token >> 1;
    const std::string_view suffix(
        reinterpret_cast<const char*>(bytes.data() + 1), length);
    bytes = bytes.subspan(1 + length);
    return {suffix, std::nullopt};
}

// Bound cancellation latency for rejected prefixes larger than one comparison chunk.
bool
HasLongPrefix(std::string_view key,
              std::string_view prefix,
              milvus::OpContext* context) {
    if (key.size() < prefix.size())
        return false;

    constexpr size_t chunk = size_t{1} << 16;
    while (prefix.size() > chunk) {
        CheckCancelled(context);
        if (!key.starts_with(prefix.substr(0, chunk)))
            return false;
        key.remove_prefix(chunk);
        prefix.remove_prefix(chunk);
    }

    CheckCancelled(context);
    return key.starts_with(prefix);
}

void
ValidateOrder(std::string_view previous,
              bool previous_child,
              std::string_view current,
              milvus::ErrorCode code) {
    if (previous.compare(current) >= 0 ||
        (previous_child && current.starts_with(previous)))
        ThrowError(
            code,
            "Avocet BlockTree suffixes overlap or are not strictly ordered");
}

void
AppendString(std::vector<uint8_t>& bytes,
             std::string_view value,
             milvus::OpContext* context) {
    while (!value.empty()) {
        CheckCancelled(context);
        const auto length = std::min(value.size(), size_t{1} << 20);
        bytes.insert(bytes.end(), value.begin(), value.begin() + length);
        value.remove_prefix(length);
    }
}
}  // namespace

uint64_t
BlockTreeBlockEncodedSize(std::span<const uint8_t> header) {
    if (header.size() < kBlockTreeBlockHeaderBytes)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree block header is truncated");

    const auto count = header[0] >> 1;
    if (count > kBlockTreeMaxEntries || (!count && !(header[0] & 1)) ||
        Read(header, 5, 4) < count || Read(header, 9, 2) > count * 5 ||
        Read(header, 11, 2) > count * 25)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree block count or columns are invalid");
    return kBlockTreeBlockHeaderBytes + Read(header, 1, 4) +
           Read(header, 5, 4) + Read(header, 9, 2) + Read(header, 11, 2);
}

namespace {
struct BlockPlan {
    std::array<DictionaryTermMetadata, kBlockTreeMaxEntries> terms{};
    size_t term_count = 0;
    uint64_t suffix_bytes = 0;
};

BlockPlan
DescribeBlock(std::string_view prefix,
              std::span<const BlockTreeEntry> entries,
              uint64_t block_offset,
              milvus::OpContext* context) {
    CheckCancelled(context);
    if (entries.size() > kBlockTreeMaxEntries || prefix.size() > UINT32_MAX)
        ThrowError(milvus::UnexpectedError,
                   "Avocet BlockTree block count or prefix is invalid");

    BlockPlan plan;
    for (size_t i = 0; i < entries.size(); ++i) {
        CheckCancelled(context);
        const auto& entry = entries[i];
        const auto* child = std::get_if<BlockTreeChild>(&entry.value);
        if (entry.suffix.size() > UINT32_MAX ||
            (child && (entry.suffix.empty() || child->offset >= block_offset)))
            ThrowError(milvus::UnexpectedError,
                       "Avocet BlockTree suffix or child reference is invalid");
        if (i)
            ValidateOrder(
                entries[i - 1].suffix,
                std::holds_alternative<BlockTreeChild>(entries[i - 1].value),
                entry.suffix,
                milvus::UnexpectedError);

        plan.suffix_bytes +=
            VarintSize(uint64_t{entry.suffix.size()} * 2 + bool(child)) +
            entry.suffix.size();
        if (child)
            plan.suffix_bytes += VarintSize(block_offset - child->offset);
        else
            plan.terms[plan.term_count++] =
                std::get<DictionaryTermMetadata>(entry.value);
        if (plan.suffix_bytes > UINT32_MAX)
            ThrowError(milvus::UnexpectedError,
                       "Avocet BlockTree suffix column exceeds uint32 extent");
    }
    return plan;
}
}  // namespace

uint64_t
MeasureBlockTreeBlock(std::string_view prefix,
                      std::span<const BlockTreeEntry> entries,
                      uint64_t block_offset,
                      DictionaryDomain domain,
                      milvus::OpContext* context) {
    const auto plan = DescribeBlock(prefix, entries, block_offset, context);
    const auto metadata = MeasureBlockTreeMetadata(
        std::span(plan.terms).first(plan.term_count), domain, context);
    const uint64_t size = kBlockTreeBlockHeaderBytes + uint64_t{prefix.size()} +
                          plan.suffix_bytes + metadata;
    if (size > UINT64_MAX - block_offset)
        ThrowError(milvus::UnexpectedError,
                   "Avocet BlockTree block offset overflows");
    return size;
}

std::vector<uint8_t>
EncodeBlockTreeBlock(std::string_view prefix,
                     std::span<const BlockTreeEntry> entries,
                     uint64_t block_offset,
                     DictionaryDomain domain,
                     bool last_in_floor,
                     milvus::OpContext* context) {
    CheckCancelled(context);
    if (entries.empty() && !last_in_floor)
        ThrowError(milvus::UnexpectedError,
                   "Avocet empty BlockTree block must end its floor");

    const auto plan = DescribeBlock(prefix, entries, block_offset, context);
    const auto columns = EncodeBlockTreeMetadata(
        std::span(plan.terms).first(plan.term_count), domain, context);
    const uint64_t size = uint64_t{kBlockTreeBlockHeaderBytes} + prefix.size() +
                          plan.suffix_bytes + columns.stats.size() +
                          columns.meta.size();
    if (size > UINT64_MAX - block_offset)
        ThrowError(milvus::UnexpectedError,
                   "Avocet BlockTree block offset overflows");

    std::vector<uint8_t> bytes;
    if (size > bytes.max_size())
        ThrowError(milvus::InsufficientResource,
                   "Avocet BlockTree block exceeds addressable buffer size");

    // The dictionary builder checks the configured block cap before this allocation.
    bytes.reserve(static_cast<size_t>(size));
    bytes.push_back(static_cast<uint8_t>(entries.size() * 2 + last_in_floor));
    Append(bytes, prefix.size(), 4);
    Append(bytes, plan.suffix_bytes, 4);
    Append(bytes, columns.stats.size(), 2);
    Append(bytes, columns.meta.size(), 2);
    AppendString(bytes, prefix, context);

    for (const auto& entry : entries) {
        CheckCancelled(context);
        const auto* child = std::get_if<BlockTreeChild>(&entry.value);
        AppendVarint(bytes, uint64_t{entry.suffix.size()} * 2 + bool(child));
        AppendString(bytes, entry.suffix, context);
        if (child)
            AppendVarint(bytes, block_offset - child->offset);
    }

    bytes.insert(bytes.end(), columns.stats.begin(), columns.stats.end());
    bytes.insert(bytes.end(), columns.meta.begin(), columns.meta.end());
    CheckCancelled(context);
    return bytes;
}

BlockTreeBlockView::Columns
BlockTreeBlockView::ParseHeader(std::span<const uint8_t> bytes,
                                uint64_t block_offset,
                                milvus::OpContext* context) {
    CheckCancelled(context);
    const auto size = BlockTreeBlockEncodedSize(bytes);
    if (size != bytes.size() || size > UINT64_MAX - block_offset)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree block extent is invalid");

    const auto prefix_size = static_cast<size_t>(Read(bytes, 1, 4));
    const auto suffix_size = static_cast<size_t>(Read(bytes, 5, 4));
    const auto stats_size = static_cast<size_t>(Read(bytes, 9, 2));
    const auto count = static_cast<size_t>(bytes[0] >> 1);
    const auto suffixes =
        bytes.subspan(kBlockTreeBlockHeaderBytes + prefix_size, suffix_size);
    const auto stats_offset =
        kBlockTreeBlockHeaderBytes + prefix_size + suffix_size;
    const auto stats = bytes.subspan(stats_offset, stats_size);

    return {{reinterpret_cast<const char*>(bytes.data() +
                                           kBlockTreeBlockHeaderBytes),
             prefix_size},
            suffixes,
            stats,
            bytes.subspan(stats_offset + stats_size),
            count,
            0,
            bool(bytes[0] & 1)};
}

BlockTreeBlockView::Columns
BlockTreeBlockView::Parse(std::span<const uint8_t> bytes,
                          uint64_t block_offset,
                          milvus::OpContext* context) {
    auto columns = ParseHeader(bytes, block_offset, context);
    auto remaining = columns.suffixes;
    std::string_view previous;
    bool previous_child = false;

    for (size_t i = 0; i < columns.count; ++i) {
        CheckCancelled(context);
        const auto entry = ReadSuffix(remaining, block_offset);
        if (i)
            ValidateOrder(previous,
                          previous_child,
                          entry.suffix,
                          milvus::DataFormatBroken);
        if (!entry.child)
            ++columns.term_count;
        previous = entry.suffix;
        previous_child = entry.child.has_value();
    }

    if (!remaining.empty())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree suffix column has trailing bytes");
    return columns;
}

std::pair<std::string_view, BlockTreeBlockView::Cursor>
BlockTreeBlockView::IterateValidated(std::span<const uint8_t> bytes,
                                     uint64_t block_offset,
                                     bool positions,
                                     milvus::OpContext* context) {
    const auto columns = ParseHeader(bytes, block_offset, context);

    // Entry count bounds real terms; this cursor never asks metadata for child entries or EOF.
    auto metadata = BlockTreeMetadataView::Cursor(
        columns.stats, columns.meta, columns.count, positions, context);
    return {
        columns.prefix,
        Cursor(
            columns.suffixes, columns.count, block_offset, metadata, context)};
}

BlockTreeBlockView::BlockTreeBlockView(std::span<const uint8_t> bytes,
                                       uint64_t block_offset,
                                       DictionaryDomain domain,
                                       milvus::OpContext* context)
    : BlockTreeBlockView(
          Parse(bytes, block_offset, context), block_offset, domain, context) {
}

BlockTreeBlockView::BlockTreeBlockView(Columns columns,
                                       uint64_t block_offset,
                                       DictionaryDomain domain,
                                       milvus::OpContext* context)
    : prefix_(columns.prefix),
      suffixes_(columns.suffixes),
      metadata_(
          columns.stats, columns.meta, columns.term_count, domain, context),
      count_(columns.count),
      block_offset_(block_offset),
      last_in_floor_(columns.last_in_floor) {
}

std::optional<BlockTreeBlockView::Cursor::KeyEntry>
BlockTreeBlockView::Cursor::NextKey(std::string_view rejected_prefix,
                                    uint8_t minimum_lead) {
    while (remaining_) {
        CheckCancelled(context_);
        const auto entry = ReadValidatedSuffix(suffixes_, block_offset_);
        --remaining_;
        if (!entry.child)
            ++pending_metadata_;

        if (minimum_lead &&
            (entry.suffix.empty() ||
             static_cast<uint8_t>(entry.suffix.front()) < minimum_lead))
            continue;
        if (!rejected_prefix.empty() &&
            (rejected_prefix.size() <= (size_t{1} << 16)
                 ? entry.suffix.starts_with(rejected_prefix)
                 : HasLongPrefix(entry.suffix, rejected_prefix, context_)))
            continue;

        return KeyEntry{entry.suffix, entry.child};
    }

    CheckCancelled(context_);
    return std::nullopt;
}

DictionaryTermMetadata
BlockTreeBlockView::Cursor::ReadMetadata() {
    if (!pending_metadata_)
        ThrowError(milvus::UnexpectedError,
                   "Avocet BlockTree cursor has no pending term");
    const auto term = metadata_.Advance(pending_metadata_);
    if (!term)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree term metadata is missing");
    pending_metadata_ = 0;
    return *term;
}

std::optional<BlockTreeEntry>
BlockTreeBlockView::Cursor::Next() {
    const auto entry = NextKey();
    if (!entry)
        return std::nullopt;
    if (entry->child)
        return BlockTreeEntry{entry->suffix, BlockTreeChild{*entry->child}};
    return BlockTreeEntry{entry->suffix, ReadMetadata()};
}

std::optional<BlockTreeEntry>
BlockTreeBlockView::Cursor::FindEntry(std::string_view suffix) {
    while (const auto entry = NextKey()) {
        if (entry->child && suffix.starts_with(entry->suffix))
            return BlockTreeEntry{entry->suffix, BlockTreeChild{*entry->child}};
        if (!entry->child && suffix == entry->suffix)
            return BlockTreeEntry{entry->suffix, ReadMetadata()};
        if (entry->suffix.compare(suffix) > 0)
            break;
    }
    CheckCancelled(context_);
    return std::nullopt;
}

std::optional<BlockTreeEntry>
BlockTreeBlockView::FindEntry(std::string_view full_key,
                              milvus::OpContext* context) const {
    CheckCancelled(context);
    if (!full_key.starts_with(prefix_))
        return std::nullopt;
    return Iterate(context).FindEntry(full_key.substr(prefix_.size()));
}
}  // namespace avocet::detail
