// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "engine/resident_sorted_index.h"
#include "engine/numeric_index_components.h"
#include "base/context.h"
#include "query/query_bitmap.h"
#include <algorithm>

#include "engine/int64_query.h"
#include "query/numeric_query_source_impl.h"

namespace avocet::detail {
Int64QueryExecutor::Int64QueryExecutor(const ResidentSortedIndex& index,
                                       milvus::OpContext* context,
                                       std::pmr::memory_resource* memory)
    : Int64QueryExecutor(NumericQuerySource::Bind(index), context, memory) {
}

namespace {
[[noreturn]] void
Corrupt(const char* message) {
    throw milvus::SegcoreError(milvus::DataFormatBroken, message);
}
}  // namespace

ResidentSortedIndex::ResidentSortedIndex(PreparedNumericComponents components,
                                         milvus::OpContext* context)
    : pinned_(std::move(components.pinned)),
      directory_(std::get<IndexDirectoryView>(components.directory)) {
    const auto& directory = directory_;
    global_search_ = directory.TermCount() <= kResidentGlobalSearchMaxTerms;
    uint64_t terms = 0;
    for (size_t i = 0; i < directory.BlockCount(); ++i) {
        CheckCancelled(context);
        const auto block = directory.Block(i);
        const auto count =
            directory
                .DecodeBlock(i,
                             pinned_.Bytes(
                                 {1, block.region.offset, block.region.length}))
                .TermCount();

        // Older sorted files may have short interior blocks.
        if (i + 1 < directory.BlockCount() && count != 512)
            global_search_ = false;
        terms += count;
    }
    if (terms != directory.TermCount())
        Corrupt("Avocet Resident term count disagrees with its directory");
    CheckCancelled(context);
}

template <NumericKey Key>
void
ResidentSortedIndex::Union(std::span<const Key> keys,
                           std::span<uint64_t> bitmap,
                           milvus::OpContext* context,
                           std::pmr::memory_resource*) const {
    const auto documents = DocumentCount();
    const auto words = documents / 64 + (documents % 64 != 0);
    if (bitmap.size() != words)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet posting target has the wrong size");
    CheckCancelled(context);
    const auto& directory = directory_;
    if (keys.empty() || directory.BlockCount() == 0)
        return;
    if (global_search_) {
        const auto bytes = pinned_.Bytes({1, 0, directory.DictionaryBytes()});
        const auto max_key = directory.MaxKey();
        size_t previous_block = SIZE_MAX;
        std::optional<Int64BlockView> view;
        for (const auto value : keys) {
            CheckCancelled(context);
            const auto key = ToOrderKey(value);
            if (max_key && key > *max_key)
                continue;
            const auto [ordinal, exact] =
                directory.ResidentLowerBound(bytes, key);
            if (!exact)
                continue;

            const auto block = ordinal / 512;
            if (block != previous_block) {
                const auto region = directory.Block(block).region;
                view =
                    Int64BlockView(bytes.subspan(region.offset, region.length));
                previous_block = block;
            }

            const auto term = view->DescriptorAt(ordinal % 512, key);
            if (term.document_frequency == 1)
                bitmap[term.max_docid / 64] |= uint64_t{1}
                                               << (term.max_docid % 64);
            else
                AddPosting(term, bitmap, context);
        }
        return;
    }

    // Open already validated and pinned every block; no read plan is needed.
    const auto max_key = directory.MaxKey();
    size_t previous_block = SIZE_MAX;
    std::optional<Int64BlockView> view;
    for (const auto value : keys) {
        CheckCancelled(context);
        const auto key = ToOrderKey(value);
        if (max_key && key > *max_key)
            continue;
        const auto block = directory.FindBlock(key);
        if (!block)
            continue;
        if (*block != previous_block) {
            const auto region = directory.Block(*block).region;
            view = Int64BlockView(
                pinned_.Bytes({1, region.offset, region.length}));
            previous_block = *block;
        }

        if (const auto term = view->Find(key)) {
            if (term->document_frequency == 1)
                bitmap[term->max_docid / 64] |= uint64_t{1}
                                                << (term->max_docid % 64);
            else
                AddPosting(*term, bitmap, context);
        }
    }
}

void
ResidentSortedIndex::AddPosting(const TermDescriptor& term,
                                std::span<uint64_t> bitmap,
                                milvus::OpContext* context) const {
    detail::AddPosting(
        pinned_.Bytes({2, term.posting.offset, term.posting.length}),
        term,
        bitmap,
        context);
}

void
ResidentSortedIndex::UnionRange(const avocet::Range<int64_t>& range,
                                std::span<uint64_t> bitmap,
                                milvus::OpContext* context,
                                std::pmr::memory_resource*) const {
    CheckCancelled(context);
    const auto& directory = directory_;
    const auto block_count = directory.BlockCount();
    if (block_count == 0)
        return;
    const auto max_key = directory.MaxKey();
    if (max_key && range.lower &&
        (range.lower->value > *max_key ||
         (range.lower->value == *max_key && !range.lower->inclusive)))
        return;
    if (global_search_) {
        const auto bytes = pinned_.Bytes({1, 0, directory.DictionaryBytes()});
        size_t first = 0, last = directory.TermCount();
        if (range.lower) {
            const auto [ordinal, exact] =
                directory.ResidentLowerBound(bytes, range.lower->value);
            first = ordinal + (exact && !range.lower->inclusive);
        }
        if (range.upper) {
            const auto [ordinal, exact] =
                directory.ResidentLowerBound(bytes, range.upper->value);
            last = ordinal + (exact && range.upper->inclusive);
        }

        while (first < last) {
            CheckCancelled(context);
            const auto block = first / 512;
            const auto end = std::min(last, (block + 1) * 512);
            const auto region = directory.Block(block).region;

            const Int64BlockView view(
                bytes.subspan(region.offset, region.length));
            auto terms = view.SelectOrdinals(first % 512, end - block * 512);
            if (view.TryUnionSingletons(terms, bitmap, context)) {
                first = end;
                continue;
            }
            while (auto term = terms.Next()) {
                CheckCancelled(context);
                if (term->document_frequency == 1)
                    bitmap[term->max_docid / 64] |= uint64_t{1}
                                                    << (term->max_docid % 64);
                else
                    AddPosting(*term, bitmap, context);
            }
            first = end;
        }
        return;
    }

    size_t begin =
        range.lower ? directory.FindBlock(range.lower->value).value_or(0) : 0;
    size_t end = block_count;
    if (range.upper) {
        const auto block = directory.FindBlock(range.upper->value);
        if (!block)
            return;
        end = *block + 1;
        if (!range.upper->inclusive &&
            directory.Block(*block).first_key == range.upper->value)
            end = *block;
    }

    if (begin >= end)
        return;
    const auto first = directory.Block(begin).region;
    const auto last = directory.Block(end - 1).region;
    const auto bytes = pinned_.Bytes(
        {1, first.offset, last.offset + last.length - first.offset});
    for (; begin < end; ++begin) {
        CheckCancelled(context);
        const auto region = directory.Block(begin).region;
        const Int64BlockView view(
            bytes.subspan(region.offset - first.offset, region.length));
        auto terms = view.Select(range);
        if (view.TryUnionSingletons(terms, bitmap, context))
            continue;
        while (auto term = terms.Next()) {
            CheckCancelled(context);
            if (term->document_frequency == 1)
                bitmap[term->max_docid / 64] |= uint64_t{1}
                                                << (term->max_docid % 64);
            else
                AddPosting(*term, bitmap, context);
        }
    }
}

template void
ResidentSortedIndex::Union<bool>(std::span<const bool>,
                                 std::span<uint64_t>,
                                 milvus::OpContext*,
                                 std::pmr::memory_resource*) const;
template void
ResidentSortedIndex::Union<int8_t>(std::span<const int8_t>,
                                   std::span<uint64_t>,
                                   milvus::OpContext*,
                                   std::pmr::memory_resource*) const;
template void
ResidentSortedIndex::Union<int16_t>(std::span<const int16_t>,
                                    std::span<uint64_t>,
                                    milvus::OpContext*,
                                    std::pmr::memory_resource*) const;
template void
ResidentSortedIndex::Union<int32_t>(std::span<const int32_t>,
                                    std::span<uint64_t>,
                                    milvus::OpContext*,
                                    std::pmr::memory_resource*) const;
template void
ResidentSortedIndex::Union<int64_t>(std::span<const int64_t>,
                                    std::span<uint64_t>,
                                    milvus::OpContext*,
                                    std::pmr::memory_resource*) const;
template void
ResidentSortedIndex::Union<double>(std::span<const double>,
                                   std::span<uint64_t>,
                                   milvus::OpContext*,
                                   std::pmr::memory_resource*) const;
template void
ResidentSortedIndex::Union<float>(std::span<const float>,
                                  std::span<uint64_t>,
                                  milvus::OpContext*,
                                  std::pmr::memory_resource*) const;
}  // namespace avocet::detail
