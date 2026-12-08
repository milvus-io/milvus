// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "dictionary/fst/fst_dictionary.h"
#include "avocet/extension/fst_builder.h"
#include "avocet/extension/fst_dictionary_builder.h"
#include "base/error.h"
#include "base/byte_codec.h"
#include "base/context.h"

namespace avocet::extension {
using detail::ThrowError;
using detail::CheckCancelled;
namespace byte_codec = detail::byte_codec;
namespace {
using byte_codec::AppendVarint;
using byte_codec::ReadVarint;

// Validate external component bounds without inspecting posting/position bodies.
void
Validate(const DictionaryTermMetadata& term,
         DictionaryDomain domain,
         milvus::ErrorCode code) {
    if (domain.document_count > (uint64_t{1} << 32) ||
        !term.document_frequency ||
        term.document_frequency > domain.document_count ||
        (term.document_frequency == 1) != term.singleton_docid.has_value() ||
        (term.singleton_docid &&
         *term.singleton_docid >= domain.document_count))
        ThrowError(code, "Avocet FST term document domain is invalid");

    if (term.doc_file_pointer > domain.posting_bytes ||
        (!term.singleton_docid &&
         term.doc_file_pointer == domain.posting_bytes) ||
        term.position_file_pointer.has_value() !=
            domain.position_bytes.has_value() ||
        (term.position_file_pointer &&
         *term.position_file_pointer >= *domain.position_bytes))
        ThrowError(code, "Avocet FST term pointer is outside its component");
}

// Consume exactly one independently decodable record. Singleton posting state
// has no query meaning and is represented canonically as zero in this codec.
DictionaryTermMetadata
ReadTerm(std::span<const uint8_t>& bytes, DictionaryDomain domain) {
    const auto df = ReadVarint(bytes);
    const auto pointer = ReadVarint(bytes);
    DictionaryTermMetadata term{df, 0, std::nullopt, std::nullopt};
    if (df == 1) {
        if (pointer > UINT32_MAX)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet FST singleton docID overflows");
        term.singleton_docid = static_cast<uint32_t>(pointer);
    } else {
        term.doc_file_pointer = pointer;
    }

    if (domain.position_bytes)
        term.position_file_pointer = ReadVarint(bytes);
    Validate(term, domain, milvus::DataFormatBroken);
    return term;
}

// Offsets have been reconciled at open; retain a bounds check before subspan.
DictionaryTermMetadata
ReadAt(std::span<const uint8_t> metadata,
       uint64_t offset,
       DictionaryDomain domain) {
    if (offset >= metadata.size())
        ThrowError(milvus::DataFormatBroken,
                   "Avocet FST metadata offset is out of bounds");

    auto remaining = metadata.subspan(static_cast<size_t>(offset));
    return ReadTerm(remaining, domain);
}
}  // namespace

FstDictionaryData
BuildFstDictionary(std::span<const DictionaryTerm> terms,
                   DictionaryDomain domain,
                   milvus::OpContext* context) {
    BuildPayload payload;
    const auto result = AppendFstDictionary(payload, terms, domain, context);
    return {payload.TakeHeapBytes(context), result.metadata_bytes};
}

FstDictionaryRegion
AppendFstDictionary(BuildPayload& payload,
                    std::span<const DictionaryTerm> terms,
                    DictionaryDomain domain,
                    milvus::OpContext* context) {
    try {
        CheckCancelled(context);
        payload.Append({}, context);
        if (domain.document_count > (uint64_t{1} << 32))
            ThrowError(milvus::UnexpectedError,
                       "Avocet FST document domain exceeds uint32");
        const auto start = payload.Size();
        std::vector<uint8_t> metadata;
        // Batch small records without retaining the whole metadata section.
        constexpr size_t batch_size = 64 * 1024;
        metadata.reserve(terms.size() <= batch_size / 30 ? terms.size() * 30
                                                         : batch_size + 30);
        for (const auto& term : terms) {
            CheckCancelled(context);
            const auto& value = term.metadata;
            Validate(value, domain, milvus::UnexpectedError);
            AppendVarint(metadata, value.document_frequency);
            AppendVarint(metadata,
                         value.singleton_docid ? *value.singleton_docid
                                               : value.doc_file_pointer);
            if (value.position_file_pointer)
                AppendVarint(metadata, *value.position_file_pointer);
            if (metadata.size() >= batch_size) {
                payload.Append(metadata, context);
                metadata.clear();
            }
        }
        payload.Append(metadata, context);
        const auto metadata_bytes = payload.Size() - start;

        size_t ordinal = 0;
        uint64_t offset = 0;
        AppendFstMap(
            payload,
            [&]() -> std::optional<FstMapEntry> {
                if (ordinal == terms.size())
                    return std::nullopt;
                const auto& term = terms[ordinal++];
                const auto& value = term.metadata;
                const auto record_offset = offset;
                offset +=
                    byte_codec::VarintSize(value.document_frequency) +
                    byte_codec::VarintSize(value.singleton_docid
                                               ? *value.singleton_docid
                                               : value.doc_file_pointer) +
                    (value.position_file_pointer
                         ? byte_codec::VarintSize(*value.position_file_pointer)
                         : 0);
                return FstMapEntry{term.key, record_offset};
            },
            context);
        return {{start, payload.Size() - start}, metadata_bytes};
    } catch (const std::bad_alloc&) {
        payload.Abort();
        ThrowError(milvus::InsufficientResource,
                   "Avocet FST dictionary build allocation failed");
    } catch (...) {
        payload.Abort();
        throw;
    }
}

FstDictionaryView::FstDictionaryView(
    std::span<const uint8_t> bytes,
    uint64_t metadata_bytes,
    uint64_t term_count,
    DictionaryDomain domain,
    milvus::OpContext* context,
    std::pmr::memory_resource* scratch,
    folly::FunctionRef<void(std::string_view)> validate_key)
    : domain_(domain) {
    CheckCancelled(context);
    if (domain.document_count > (uint64_t{1} << 32) ||
        metadata_bytes > bytes.size() ||
        term_count > metadata_bytes / (domain.position_bytes ? 3 : 2))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet FST metadata domain/extent is invalid");

    metadata_ = bytes.first(static_cast<size_t>(metadata_bytes));
    fst_.emplace(
        bytes.subspan(static_cast<size_t>(metadata_bytes)), context, scratch);
    if (fst_->TermCount() != term_count)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet FST term count disagrees with directory");

    // FST outputs must name consecutive metadata records, not merely offsets within the component.
    auto remaining = metadata_;
    auto cursor = fst_->Select({}, context, scratch);
    uint64_t actual_count = 0;
    while (const auto entry = cursor.Next()) {
        if (actual_count == term_count ||
            entry->value != metadata_.size() - remaining.size())
            ThrowError(
                milvus::DataFormatBroken,
                "Avocet FST outputs do not cover ordered metadata records");
        (void)ReadTerm(remaining, domain_);
        if (validate_key)
            validate_key(entry->key);
        ++actual_count;
    }

    if (actual_count != term_count || !remaining.empty())
        ThrowError(
            milvus::DataFormatBroken,
            "Avocet FST metadata count/length disagrees with dictionary");
    CheckCancelled(context);
}

std::optional<DictionaryTermMetadata>
FstDictionaryView::Find(std::string_view key,
                        milvus::OpContext* context) const {
    const auto offset = fst_->Find(key, context);
    return offset ? std::optional(ReadAt(metadata_, *offset, domain_))
                  : std::nullopt;
}

FstDictionaryView::RangeCursor::RangeCursor(
    const FstDictionaryView* view,
    avocet::Range<std::string_view> range,
    milvus::OpContext* context,
    std::pmr::memory_resource* scratch)
    : view_(view), range_(range), context_(context) {
    CheckCancelled(context_);
    if (range_.lower && range_.upper) {
        const auto order = range_.lower->value.compare(range_.upper->value);
        done_ = order > 0 || (order == 0 && (!range_.lower->inclusive ||
                                             !range_.upper->inclusive));
    }

    if (!done_)
        cursor_.emplace(view_->fst_->Select(
            range_.lower ? range_.lower->value : std::string_view{},
            context_,
            scratch));
}

std::optional<DictionaryTerm>
FstDictionaryView::RangeCursor::Next(const KeyFilter& predicate) {
    CheckCancelled(context_);
    if (done_)
        return std::nullopt;

    while (const auto entry = cursor_->Next()) {
        if (range_.lower && !range_.lower->inclusive &&
            entry->key == range_.lower->value)
            continue;
        if (range_.upper) {
            const auto order = entry->key.compare(range_.upper->value);
            if (order > 0 || (order == 0 && !range_.upper->inclusive)) {
                done_ = true;
                return std::nullopt;
            }
        }

        if (predicate && !predicate(entry->key).matched)
            continue;
        CheckCancelled(context_);
        return DictionaryTerm{
            entry->key, ReadAt(view_->metadata_, entry->value, view_->domain_)};
    }

    done_ = true;
    return std::nullopt;
}

FstDictionaryView::RangeCursor
FstDictionaryView::Select(const avocet::Range<std::string_view>& range,
                          milvus::OpContext* context,
                          std::pmr::memory_resource* scratch) const {
    CheckCancelled(context);
    if (!scratch)
        ThrowError(milvus::UnexpectedError, "Avocet FST range scratch is null");
    return {this, range, context, scratch};
}
}  // namespace avocet::extension
