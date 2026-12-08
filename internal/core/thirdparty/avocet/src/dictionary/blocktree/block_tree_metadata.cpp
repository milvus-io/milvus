// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/blocktree/block_tree_metadata.h"
#include "posting/term_descriptor_codec.h"
#include "base/error.h"
#include "base/context.h"
#include "base/byte_codec.h"
#include "position/document_positions.h"
#include "posting/posting_list.h"

namespace avocet::detail {
namespace {
using byte_codec::AppendVarint;
using byte_codec::ReadVarint;

void
ValidateDomain(size_t count, DictionaryDomain domain, milvus::ErrorCode code) {
    if (count > kBlockTreeMaxEntries ||
        domain.document_count > (uint64_t{1} << 32))
        ThrowError(code, "Avocet BlockTree metadata domain is invalid");
}

void
ValidateTerm(const DictionaryTermMetadata& term,
             DictionaryDomain domain,
             milvus::ErrorCode code) {
    if (!term.document_frequency ||
        term.document_frequency > domain.document_count ||
        (term.document_frequency == 1) != term.singleton_docid.has_value() ||
        (term.singleton_docid &&
         *term.singleton_docid >= domain.document_count))
        ThrowError(code, "Avocet BlockTree term document domain is invalid");

    if (term.doc_file_pointer > domain.posting_bytes ||
        (!term.singleton_docid &&
         term.doc_file_pointer == domain.posting_bytes) ||
        term.position_file_pointer.has_value() !=
            domain.position_bytes.has_value() ||
        (term.position_file_pointer &&
         *term.position_file_pointer >= *domain.position_bytes))
        ThrowError(code,
                   "Avocet BlockTree term pointer is outside its component");
}

uint64_t
Add(uint64_t base, uint64_t delta) {
    if (delta > UINT64_MAX - base)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet BlockTree pointer overflows");
    return base + delta;
}
}  // namespace

ByteTermDescriptor
ResolveBlockTreeTerm(std::string_view key,
                     const DictionaryTermMetadata& term,
                     uint64_t document_count,
                     std::span<const uint8_t> postings,
                     std::optional<std::span<const uint8_t>> positions,
                     milvus::OpContext* context) {
    CheckCancelled(context);
    const DictionaryDomain domain{
        document_count,
        postings.size(),
        positions ? std::optional<uint64_t>(positions->size()) : std::nullopt};
    ValidateDomain(1, domain, milvus::DataFormatBroken);
    ValidateTerm(term, domain, milvus::DataFormatBroken);

    ByteTermDescriptor result{{key, term.document_frequency, 0, 0, {0, 0}},
                              std::nullopt};
    if (term.singleton_docid) {
        result.min_docid = result.max_docid = *term.singleton_docid;
        if (positions) {
            const auto remaining = positions->subspan(
                static_cast<size_t>(*term.position_file_pointer));
            const auto length = DocumentPositionGroupSize(remaining, 1);
            result.positions = Region{*term.position_file_pointer, length};
        }
    } else {
        const auto info = InspectPostingList(
            postings.subspan(static_cast<size_t>(term.doc_file_pointer)),
            term.document_frequency,
            positions.has_value(),
            context);
        result.min_docid = info.min_docid;
        result.max_docid = info.max_docid;
        result.posting = {term.doc_file_pointer, info.bytes};
        if (positions)
            result.positions =
                Region{*term.position_file_pointer, *info.position_bytes};
    }

    avocet::detail::ValidateTerm(
        result, document_count, postings.size(), milvus::DataFormatBroken);
    if (result.positions &&
        result.positions->length > positions->size() - result.positions->offset)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet resolved positions exceed component");
    CheckCancelled(context);
    return result;
}

namespace {
void
ValidateMetadata(std::span<const DictionaryTermMetadata> terms,
                 DictionaryDomain domain,
                 milvus::OpContext* context) {
    CheckCancelled(context);
    ValidateDomain(terms.size(), domain, milvus::UnexpectedError);

    uint64_t doc_pointer = 0, position_pointer = 0;
    for (const auto& term : terms) {
        ValidateTerm(term, domain, milvus::UnexpectedError);
        if (term.doc_file_pointer < doc_pointer ||
            term.doc_file_pointer - doc_pointer > (UINT64_MAX >> 1) ||
            (term.position_file_pointer &&
             *term.position_file_pointer < position_pointer))
            ThrowError(milvus::UnexpectedError,
                       "Avocet BlockTree pointer delta is invalid");
        doc_pointer = term.doc_file_pointer;
        position_pointer = term.position_file_pointer.value_or(0);
    }
}

template <class Stats, class Meta>
void
EmitMetadata(std::span<const DictionaryTermMetadata> terms,
             milvus::OpContext* context,
             Stats write_stats,
             Meta write_meta) {
    uint64_t doc_pointer = 0, position_pointer = 0;
    std::optional<uint32_t> previous_singleton;
    size_t singletons = 0;
    for (const auto& term : terms) {
        CheckCancelled(context);
        if (term.document_frequency == 1) {
            ++singletons;
        } else {
            if (singletons)
                write_stats(((singletons - 1) << 1) | 1);
            singletons = 0;
            write_stats(term.document_frequency << 1);
        }

        // Reuse the posting pointer for adjacent singletons and encode their docID difference instead.
        if (previous_singleton && term.singleton_docid &&
            term.doc_file_pointer == doc_pointer) {
            const int64_t delta =
                int64_t{*term.singleton_docid} - *previous_singleton;
            const uint64_t zigzag =
                delta < 0 ? uint64_t(-delta) * 2 - 1 : uint64_t(delta) * 2;
            write_meta((zigzag << 1) | 1);
        } else {
            write_meta((term.doc_file_pointer - doc_pointer) << 1);
            if (term.singleton_docid)
                write_meta(*term.singleton_docid);
        }

        if (term.position_file_pointer) {
            write_meta(*term.position_file_pointer - position_pointer);
            position_pointer = *term.position_file_pointer;
        }

        doc_pointer = term.doc_file_pointer;
        previous_singleton = term.singleton_docid;
    }

    if (singletons)
        write_stats(((singletons - 1) << 1) | 1);
    CheckCancelled(context);
}
}  // namespace

size_t
MeasureBlockTreeMetadata(std::span<const DictionaryTermMetadata> terms,
                         DictionaryDomain domain,
                         milvus::OpContext* context) {
    ValidateMetadata(terms, domain, context);
    size_t bytes = 0;
    const auto count = [&](uint64_t value) {
        bytes += byte_codec::VarintSize(value);
    };
    EmitMetadata(terms, context, count, count);
    return bytes;
}

BlockTreeMetadataColumns
EncodeBlockTreeMetadata(std::span<const DictionaryTermMetadata> terms,
                        DictionaryDomain domain,
                        milvus::OpContext* context) {
    ValidateMetadata(terms, domain, context);

    BlockTreeMetadataColumns columns;
    columns.stats.reserve(terms.size() * 5);
    columns.meta.reserve(terms.size() * (domain.position_bytes ? 25 : 15));

    EmitMetadata(
        terms,
        context,
        [&](uint64_t value) { AppendVarint(columns.stats, value); },
        [&](uint64_t value) { AppendVarint(columns.meta, value); });
    return columns;
}

BlockTreeMetadataView::BlockTreeMetadataView(std::span<const uint8_t> stats,
                                             std::span<const uint8_t> meta,
                                             size_t count,
                                             DictionaryDomain domain,
                                             milvus::OpContext* context)
    : stats_(stats),
      meta_(meta),
      term_count_(count),
      positions_(domain.position_bytes.has_value()) {
    CheckCancelled(context);
    ValidateDomain(count, domain, milvus::DataFormatBroken);

    auto cursor = Iterate(context);
    while (auto term = cursor.Next())
        ValidateTerm(*term, domain, milvus::DataFormatBroken);
}

std::optional<DictionaryTermMetadata>
BlockTreeMetadataView::Cursor::Next() {
    return Advance(1);
}

std::optional<DictionaryTermMetadata>
BlockTreeMetadataView::Cursor::Advance(size_t count) {
    // Preserve delta and validation state without constructing discarded records.
    for (;;) {
        CheckCancelled(context_);
        if (!remaining_) {
            if (!stats_.empty() || !meta_.empty())
                ThrowError(milvus::DataFormatBroken,
                           "Avocet BlockTree metadata has trailing bytes");
            return std::nullopt;
        }

        // Statistics and pointer metadata are separate streams; consume one logical term from both.
        uint64_t df = 1;
        if (!singletons_) {
            const auto token = ReadVarint(stats_);
            if (token & 1) {
                const auto run_count = (token >> 1) + 1;
                if (run_count > remaining_)
                    ThrowError(
                        milvus::DataFormatBroken,
                        "Avocet BlockTree singleton run exceeds term count");
                singletons_ = static_cast<size_t>(run_count);
            } else {
                df = token >> 1;
            }
        }
        if (singletons_)
            --singletons_;

        const auto token = ReadVarint(meta_);
        std::optional<uint32_t> singleton;
        if (token & 1) {
            if (df != 1 || !previous_singleton_)
                ThrowError(milvus::DataFormatBroken,
                           "Avocet BlockTree singleton delta has no base");
            const auto zigzag = token >> 1;
            const auto magnitude = (zigzag >> 1) + (zigzag & 1);
            if (magnitude > UINT32_MAX)
                ThrowError(milvus::DataFormatBroken,
                           "Avocet BlockTree singleton delta overflows");
            const int64_t value =
                int64_t{*previous_singleton_} +
                ((zigzag & 1) ? -int64_t(magnitude) : int64_t(magnitude));
            if (value < 0 || value > UINT32_MAX)
                ThrowError(milvus::DataFormatBroken,
                           "Avocet BlockTree singleton docID overflows");
            singleton = static_cast<uint32_t>(value);
        } else {
            doc_pointer_ = Add(doc_pointer_, token >> 1);
            if (df == 1) {
                const auto value = ReadVarint(meta_);
                if (value > UINT32_MAX)
                    ThrowError(milvus::DataFormatBroken,
                               "Avocet BlockTree singleton docID overflows");
                singleton = static_cast<uint32_t>(value);
            }
        }

        std::optional<uint64_t> position;
        if (positions_)
            position = position_pointer_ =
                Add(position_pointer_, ReadVarint(meta_));

        previous_singleton_ = singleton;
        --remaining_;
        if (!--count)
            return DictionaryTermMetadata{
                df, doc_pointer_, singleton, position};
    }
}
}  // namespace avocet::detail
