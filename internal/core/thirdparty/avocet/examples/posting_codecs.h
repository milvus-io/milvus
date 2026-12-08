// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/posting_builder.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include <array>
#include <algorithm>
#include <string_view>

namespace avocet::examples {
// These policies keep an encoder, a matching cursor and a format ID together.
struct CompressedPostings {
    static constexpr std::string_view id = "avocet.postings";
    using Encoder = extension::PostingListEncoder;
    static auto
    Inspect(std::span<const uint8_t> bytes,
            uint64_t df,
            milvus::OpContext* ctx) {
        return extension::InspectPostingList(bytes, df, false, ctx);
    }
    static auto
    Cursor(std::span<const uint8_t> bytes,
           uint64_t df,
           uint32_t max_docid,
           milvus::OpContext* ctx) {
        return extension::PostingCursor(
            bytes, df, max_docid, std::nullopt, ctx);
    }
};

// Example-only alternate wire representation: consecutive little-endian uint32 docIDs.
// DF and singleton metadata stay in the independently selected dictionary.
struct RawPostings {
    static constexpr std::string_view id = "example.postings.raw32";

 private:
    static void
    Check(milvus::OpContext* ctx) {
        if (ctx && ctx->cancellation_token.isCancellationRequested())
            throw milvus::SegcoreError(milvus::FollyCancel,
                                       "raw posting operation cancelled");
    }
    static uint32_t
    Read(std::span<const uint8_t> bytes) noexcept {
        return uint32_t(bytes[0]) | (uint32_t(bytes[1]) << 8) |
               (uint32_t(bytes[2]) << 16) | (uint32_t(bytes[3]) << 24);
    }

 public:
    class Encoder {
     public:
        Encoder(extension::BuildPayload& payload,
                uint64_t df,
                bool positioned,
                milvus::OpContext* ctx)
            : payload_(payload), start_(payload.Size()), df_(df) {
            Check(ctx);
            if (positioned || !df)
                throw milvus::SegcoreError(milvus::UnexpectedError,
                                           "invalid raw posting specification");
        }
        ~Encoder() {
            if (!finished_)
                payload_.Abort();
        }
        Encoder(const Encoder&) = delete;
        Encoder&
        operator=(const Encoder&) = delete;
        void
        AddBlock(std::span<const uint32_t> docs,
                 std::optional<uint64_t> positions,
                 milvus::OpContext* ctx) {
            try {
                Check(ctx);
                if (failed_ || finished_ || positions || docs.empty() ||
                    docs.size() > 256 || docs.size() > df_ - written_ ||
                    (written_ + docs.size() < df_ && docs.size() != 256))
                    throw milvus::SegcoreError(milvus::UnexpectedError,
                                               "invalid raw posting block");
                std::array<uint8_t, 1024> bytes;
                size_t size = 0;
                for (auto doc : docs) {
                    if (int64_t(doc) <= previous_)
                        throw milvus::SegcoreError(
                            milvus::UnexpectedError,
                            "unordered raw posting input");
                    previous_ = doc;
                    for (size_t i = 0; i < 4; ++i)
                        bytes[size++] = doc >> (i * 8);
                }
                payload_.Append(std::span(bytes).first(size), ctx);
                written_ += docs.size();
            } catch (...) {
                failed_ = true;
                payload_.Abort();
                throw;
            }
        }
        extension::ByteRange
        Finish(milvus::OpContext* ctx) {
            try {
                Check(ctx);
                if (failed_ || finished_ || written_ != df_)
                    throw milvus::SegcoreError(milvus::UnexpectedError,
                                               "incomplete raw posting");
                finished_ = true;
                return {start_, payload_.Size() - start_};
            } catch (...) {
                failed_ = true;
                payload_.Abort();
                throw;
            }
        }

     private:
        extension::BuildPayload& payload_;
        size_t start_;
        uint64_t df_, written_ = 0;
        int64_t previous_ = -1;
        bool finished_ = false, failed_ = false;
    };
    static extension::PostingListInfo
    Inspect(std::span<const uint8_t> bytes,
            uint64_t df,
            milvus::OpContext* ctx) {
        Check(ctx);
        if (!df || df > bytes.size() / 4)
            throw milvus::SegcoreError(milvus::DataFormatBroken,
                                       "truncated raw posting");
        const auto first = Read(bytes.first(4));
        const auto last = Read(bytes.subspan((df - 1) * 4, 4));
        if ((df > 1 && first >= last) || (df == 1 && first != last))
            throw milvus::SegcoreError(milvus::DataFormatBroken,
                                       "invalid raw posting bounds");
        return {df * 4, first, last, std::nullopt};
    }
    class Reader {
     public:
        Reader(std::span<const uint8_t> bytes,
               uint64_t df,
               uint32_t max_docid,
               milvus::OpContext* ctx)
            : bytes_(bytes), context_(ctx) {
            const auto info = Inspect(bytes, df, ctx);
            if (info.bytes != bytes.size() || info.max_docid != max_docid)
                throw milvus::SegcoreError(milvus::DataFormatBroken,
                                           "invalid raw posting extent");
        }
        std::span<const uint32_t>
        NextBatch() {
            Check(context_);
            const auto count = std::min(size_t{256}, bytes_.size() / 4);
            for (size_t i = 0; i < count; ++i) {
                const auto doc = Read(bytes_.subspan(i * 4, 4));
                if (int64_t(doc) <= previous_)
                    throw milvus::SegcoreError(milvus::DataFormatBroken,
                                               "unordered raw posting data");
                previous_ = doc;
                docs_[i] = doc;
            }
            bytes_ = bytes_.subspan(count * 4);
            return std::span(docs_).first(count);
        }

     private:
        std::span<const uint8_t> bytes_;
        milvus::OpContext* context_;
        int64_t previous_ = -1;
        std::array<uint32_t, 256> docs_;
    };
    static auto
    Cursor(std::span<const uint8_t> bytes,
           uint64_t df,
           uint32_t max_docid,
           milvus::OpContext* ctx) {
        return Reader(bytes, df, max_docid, ctx);
    }
};
}  // namespace avocet::examples
