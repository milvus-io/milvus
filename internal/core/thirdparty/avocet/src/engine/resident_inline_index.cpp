// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "engine/resident_inline_index.h"
#include "engine/numeric_index_components.h"
#include "query/inline_numeric_query.h"
#include "query/query_bitmap.h"

#include "engine/int64_query.h"
#include "query/numeric_query_source_impl.h"

namespace avocet::detail {
Int64QueryExecutor::Int64QueryExecutor(const ResidentInlineIndex& index,
                                       milvus::OpContext* context,
                                       std::pmr::memory_resource* memory)
    : Int64QueryExecutor(NumericQuerySource::Bind(index), context, memory) {
}

ResidentInlineIndex::ResidentInlineIndex(PreparedNumericComponents components,
                                         milvus::OpContext* context)
    : pinned_(std::move(components.pinned)),
      directory_(std::get<InlineNumericDirectoryView>(components.directory)) {
    CheckCancelled(context);
}

void
ResidentInlineIndex::AddPosting(const TermDescriptor& term,
                                std::span<uint64_t> bitmap,
                                milvus::OpContext* context) const {
    if (term.document_frequency == 1) {
        bitmap[term.max_docid / 64] |= uint64_t{1} << (term.max_docid % 64);
        return;
    }
    detail::AddPosting(
        pinned_.Bytes({2, term.posting.offset, term.posting.length}),
        term,
        bitmap,
        context);
}

template <NumericKey Key>
void
ResidentInlineIndex::Union(std::span<const Key> keys,
                           std::span<uint64_t> bitmap,
                           milvus::OpContext* context,
                           std::pmr::memory_resource* memory) const {
    const auto documents = DocumentCount();
    const auto words = documents / 64 + (documents % 64 != 0);
    if (bitmap.size() != words)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet posting target has the wrong size");
    CheckCancelled(context);
    VisitInlineMatches(
        directory_.Terms(),
        keys,
        [&](const TermDescriptor& term) { AddPosting(term, bitmap, context); },
        context,
        memory);
}

void
ResidentInlineIndex::UnionRange(const avocet::Range<int64_t>& range,
                                std::span<uint64_t> bitmap,
                                milvus::OpContext* context,
                                std::pmr::memory_resource* memory) const {
    CheckCancelled(context);
    VisitInlineMatches(
        directory_.Terms(),
        range,
        [&](const TermDescriptor& term) { AddPosting(term, bitmap, context); },
        context,
        memory);
}

template void
ResidentInlineIndex::Union<bool>(std::span<const bool>,
                                 std::span<uint64_t>,
                                 milvus::OpContext*,
                                 std::pmr::memory_resource*) const;
template void
ResidentInlineIndex::Union<int8_t>(std::span<const int8_t>,
                                   std::span<uint64_t>,
                                   milvus::OpContext*,
                                   std::pmr::memory_resource*) const;
template void
ResidentInlineIndex::Union<int16_t>(std::span<const int16_t>,
                                    std::span<uint64_t>,
                                    milvus::OpContext*,
                                    std::pmr::memory_resource*) const;
template void
ResidentInlineIndex::Union<int32_t>(std::span<const int32_t>,
                                    std::span<uint64_t>,
                                    milvus::OpContext*,
                                    std::pmr::memory_resource*) const;
template void
ResidentInlineIndex::Union<int64_t>(std::span<const int64_t>,
                                    std::span<uint64_t>,
                                    milvus::OpContext*,
                                    std::pmr::memory_resource*) const;
template void
ResidentInlineIndex::Union<double>(std::span<const double>,
                                   std::span<uint64_t>,
                                   milvus::OpContext*,
                                   std::pmr::memory_resource*) const;
template void
ResidentInlineIndex::Union<float>(std::span<const float>,
                                  std::span<uint64_t>,
                                  milvus::OpContext*,
                                  std::pmr::memory_resource*) const;
}  // namespace avocet::detail
