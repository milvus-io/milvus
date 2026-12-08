// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/fst_dictionary_builder.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include <array>

namespace avocet::examples {
struct DictionaryRegion {
    extension::ByteRange bytes;
    uint64_t metadata_bytes;
};
struct FstDictionary {
    static constexpr std::string_view id = "example.bytes.fst";
    using View = extension::FstDictionaryView;
    static DictionaryRegion
    Build(extension::BuildPayload& output,
          std::span<const extension::DictionaryTerm> terms,
          extension::DictionaryDomain domain,
          milvus::OpContext* ctx) {
        const auto result =
            extension::AppendFstDictionary(output, terms, domain, ctx);
        return {result.bytes, result.metadata_bytes};
    }
};

// Example sorted dictionary: 40-byte rows (key offset/length, DF, posting offset,
// singleton or UINT64_MAX), followed by contiguous byte-sorted keys. No heap index.
struct SortedDictionary {
    static constexpr std::string_view id = "example.bytes.sorted";

 private:
    static constexpr size_t row_bytes = 40;
    static void
    Check(milvus::OpContext* ctx) {
        if (ctx && ctx->cancellation_token.isCancellationRequested())
            throw milvus::SegcoreError(milvus::FollyCancel,
                                       "sorted dictionary cancelled");
    }
    static void
    Require(bool valid, milvus::ErrorCode code) {
        if (!valid)
            throw milvus::SegcoreError(code,
                                       "invalid sorted dictionary layout");
    }
    static uint64_t
    Read(std::span<const uint8_t> bytes) noexcept {
        uint64_t value = 0;
        for (size_t i = 0; i < 8; ++i) value |= uint64_t(bytes[i]) << (8 * i);
        return value;
    }
    static bool
    Valid(const extension::DictionaryTermMetadata& term,
          extension::DictionaryDomain domain) noexcept {
        return !domain.position_bytes && !term.position_file_pointer &&
               term.document_frequency > 0 &&
               term.document_frequency <= domain.document_count &&
               term.doc_file_pointer <= domain.posting_bytes &&
               (term.document_frequency == 1
                    ? term.singleton_docid &&
                          *term.singleton_docid < domain.document_count
                    : !term.singleton_docid &&
                          term.doc_file_pointer < domain.posting_bytes);
    }

 public:
    static DictionaryRegion
    Build(extension::BuildPayload& output,
          std::span<const extension::DictionaryTerm> terms,
          extension::DictionaryDomain domain,
          milvus::OpContext* ctx) {
        try {
            Check(ctx);
            Require(!domain.position_bytes &&
                        terms.size() <= UINT64_MAX / row_bytes,
                    milvus::UnexpectedError);
            const auto start = output.Size();
            uint64_t offset = terms.size() * row_bytes;
            std::string_view previous;
            for (size_t i = 0; i < terms.size(); ++i) {
                Check(ctx);
                const auto& term = terms[i];
                Require((i == 0 || previous < term.key) &&
                            Valid(term.metadata, domain) &&
                            term.key.size() <= UINT64_MAX - offset,
                        milvus::UnexpectedError);
                std::array<uint8_t, row_bytes> row;
                const std::array<uint64_t, 5> values{
                    offset,
                    term.key.size(),
                    term.metadata.document_frequency,
                    term.metadata.doc_file_pointer,
                    term.metadata.singleton_docid
                        ? uint64_t(*term.metadata.singleton_docid)
                        : UINT64_MAX};
                for (size_t field = 0; field < values.size(); ++field)
                    for (size_t byte = 0; byte < 8; ++byte)
                        row[field * 8 + byte] = values[field] >> (byte * 8);
                output.Append(row, ctx);
                offset += term.key.size();
                previous = term.key;
            }
            for (const auto& term : terms) {
                Check(ctx);
                output.Append(
                    {reinterpret_cast<const uint8_t*>(term.key.data()),
                     term.key.size()},
                    ctx);
            }
            return {{start, output.Size() - start}, terms.size() * row_bytes};
        } catch (...) {
            output.Abort();
            throw;
        }
    }

    class View {
     public:
        View(std::span<const uint8_t> bytes,
             uint64_t metadata_bytes,
             uint64_t terms,
             extension::DictionaryDomain domain,
             milvus::OpContext* ctx,
             std::pmr::memory_resource*)
            : bytes_(bytes), terms_(terms) {
            Check(ctx);
            Require(!domain.position_bytes &&
                        terms <= bytes.size() / row_bytes &&
                        metadata_bytes == terms * row_bytes,
                    milvus::DataFormatBroken);
            uint64_t end = metadata_bytes;
            std::string_view previous;
            for (uint64_t i = 0; i < terms; ++i) {
                Check(ctx);
                const auto row = Row(i);
                const auto offset = Read(row.first(8)),
                           size = Read(row.subspan(8, 8));
                const auto singleton = Read(row.subspan(32, 8));
                Require(
                    offset == end && size <= bytes.size() - end &&
                        (singleton == UINT64_MAX || singleton <= UINT32_MAX),
                    milvus::DataFormatBroken);
                const auto key = Key(i);
                Require(
                    (i == 0 || previous < key) && Valid(Metadata(i), domain),
                    milvus::DataFormatBroken);
                end += size;
                previous = key;
            }
            Require(end == bytes.size(), milvus::DataFormatBroken);
        }
        uint64_t
        TermCount() const noexcept {
            return terms_;
        }
        std::optional<extension::DictionaryTermMetadata>
        Find(std::string_view key, milvus::OpContext* ctx) const {
            const auto ordinal = LowerBound(key, ctx);
            if (ordinal == terms_ || Key(ordinal) != key)
                return std::nullopt;
            return Metadata(ordinal);
        }
        class Cursor {
         public:
            Cursor(const View& view,
                   Range<std::string_view> range,
                   milvus::OpContext* ctx)
                : view_(view),
                  range_(range),
                  context_(ctx),
                  next_(range.lower ? view.LowerBound(range.lower->value, ctx)
                                    : 0) {
                if (range.lower && !range.lower->inclusive &&
                    next_ < view_.terms_ &&
                    view_.Key(next_) == range.lower->value)
                    ++next_;
            }
            std::optional<extension::DictionaryTerm>
            Next(const extension::KeyFilter& filter = {}) {
                while (next_ < view_.terms_) {
                    Check(context_);
                    const auto ordinal = next_++;
                    const auto key = view_.Key(ordinal);
                    if (range_.upper && (key > range_.upper->value ||
                                         (key == range_.upper->value &&
                                          !range_.upper->inclusive))) {
                        next_ = view_.terms_;
                        return std::nullopt;
                    }
                    if (!filter || filter(key).matched)
                        return extension::DictionaryTerm{
                            key, view_.Metadata(ordinal)};
                }
                return std::nullopt;
            }

         private:
            const View& view_;
            Range<std::string_view> range_;
            milvus::OpContext* context_;
            uint64_t next_;
        };
        Cursor
        Select(const Range<std::string_view>& range,
               milvus::OpContext* ctx,
               std::pmr::memory_resource*) const {
            Check(ctx);
            return Cursor(*this, range, ctx);
        }

     private:
        std::span<const uint8_t>
        Row(uint64_t ordinal) const {
            return bytes_.subspan(ordinal * row_bytes, row_bytes);
        }
        std::string_view
        Key(uint64_t ordinal) const {
            const auto row = Row(ordinal);
            return {reinterpret_cast<const char*>(bytes_.data() +
                                                  Read(row.first(8))),
                    size_t(Read(row.subspan(8, 8)))};
        }
        extension::DictionaryTermMetadata
        Metadata(uint64_t ordinal) const {
            const auto row = Row(ordinal);
            const auto singleton = Read(row.subspan(32, 8));
            return {Read(row.subspan(16, 8)),
                    Read(row.subspan(24, 8)),
                    singleton == UINT64_MAX
                        ? std::nullopt
                        : std::optional(uint32_t(singleton)),
                    std::nullopt};
        }
        uint64_t
        LowerBound(std::string_view key, milvus::OpContext* ctx) const {
            uint64_t begin = 0, end = terms_;
            while (begin < end) {
                Check(ctx);
                const auto mid = begin + (end - begin) / 2;
                if (Key(mid) < key)
                    begin = mid + 1;
                else
                    end = mid;
            }
            return begin;
        }
        std::span<const uint8_t> bytes_;
        uint64_t terms_;
    };
};
}  // namespace avocet::examples
