// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/byte_build_runs.h"
#include "avocet/extension/detail/error.h"
#include "avocet/extension/detail/context.h"
#include "avocet/extension/position_group_builder.h"
#include <algorithm>
#include <string>

namespace avocet::detail {
/** @brief One sorted term's counts; no occurrence array is retained. */
struct ByteBuildTermStats {
    size_t records = 0, documents = 0;
    uint32_t first_document = 0, last_document = 0;
    bool nonzero_position = false;

    void
    Add(uint32_t document, uint32_t position) {
        if (records == 0 || document != last_document) {
            if (records == 0)
                first_document = document;
            ++documents;
            last_document = document;
        }
        ++records;
        nonzero_position |= position != 0;
    }
};

/** @brief Borrow validated, sorted in-memory records and their stable keys through encoding. */
template <class Record, class KeyOf>
class MemoryByteBuildInput {
 public:
    static constexpr bool kValidated = true;
    static constexpr bool kBorrowedPositions = true;
    using PositionDocument = std::span<const Record>;

    MemoryByteBuildInput(std::span<const Record> records, KeyOf key_of)
        : records_(records), key_of_(key_of) {
    }

    template <class Action>
    void
    ForEachTerm(bool, milvus::OpContext* context, Action action) {
        for (size_t begin = 0; begin < records_.size();) {
            const auto key = key_of_(records_[begin]);
            size_t end = begin, documents = 0;
            while (end < records_.size() && key_of_(records_[end]) == key) {
                if (end % 4096 == 0)
                    CheckCancelled(context);
                if (end == begin ||
                    records_[end].document != records_[end - 1].document)
                    ++documents;
                ++end;
            }

            // Record term counts before exposing its documents to the encoder.
            ByteBuildTermStats stats;
            stats.records = end - begin;
            stats.documents = documents;
            stats.first_document = records_[begin].document;
            stats.last_document = records_[end - 1].document;

            action(key, stats, [&](auto visit) {
                ForEachDocument(
                    begin,
                    end,
                    context,
                    [&](uint32_t document, size_t first, size_t last) {
                        visit(document, records_.subspan(first, last - first));
                    });
            });
            begin = end;
        }
    }

    void
    RecordKey(std::string_view, const ByteBuildTermStats&, milvus::OpContext*) {
    }

    std::string_view
    PlanningKey(std::string_view key, milvus::OpContext*) {
        return key;
    }

    void
    ResetPlanningKeys() {
    }

    void
    BeginEncoding(milvus::OpContext*) {
    }

    std::string_view
    KeepKey(std::string_view key, milvus::OpContext*) {
        return key;
    }

    void
    EndEncoding() {
    }

 private:
    template <class Action>
    void
    ForEachDocument(size_t begin,
                    size_t end,
                    milvus::OpContext* context,
                    Action action) {
        for (size_t first = begin; first < end;) {
            size_t last = first;
            while (last < end &&
                   records_[last].document == records_[first].document) {
                if ((last - begin) % 4096 == 0)
                    CheckCancelled(context);
                ++last;
            }

            action(records_[first].document, first, last);
            first = last;
        }
    }

    std::span<const Record> records_;
    KeyOf key_of_;
};

/** @brief Scan a merged run without materializing occurrences; own temporary distinct keys.
 * Planning records checksummed term statistics once. Encoding counts document positions
 * at most one posting group ahead of their value cursor; unpositioned input scans once.
 * Keys/statistics are stored once in an anonymous payload. Mapped storage keeps
 * keys stable until owner destruction; Buffered storage borrows the current
 * callback's key and reads the payload in <=64KiB windows. A bounded block buffer
 * preserves keys during sorted-block planning.
 */
class RunByteBuildInput {
 public:
    enum class KeyStorage { Mapped, Buffered };
    static constexpr bool kValidated = false;
    static constexpr bool kBorrowedPositions = false;
    using PositionDocument = PositionDocumentSummary;
    RunByteBuildInput(ByteBuildRuns& runs,
                      const std::string& directory,
                      size_t block_bytes,
                      bool with_positions,
                      milvus::OpContext* context,
                      KeyStorage storage = KeyStorage::Mapped);

    template <class Action>
    void
    ForEachTerm(bool with_records, milvus::OpContext* context, Action action) {
        if (!with_records) {
            auto scan = runs_.Scan(context);
            auto value = scan.Next(context);
            std::string key;
            while (value) {
                key.assign(value->key);
                ByteBuildTermStats stats;
                do {
                    stats.Add(value->document, value->position);
                    value = scan.Next(context);
                } while (value && value->key == key);

                action(std::string_view(key), stats, [&](auto) {
                    ThrowError(
                        milvus::UnexpectedError,
                        "Avocet planning scan cannot consume occurrences");
                });
            }
            return;
        }

        // Document summaries and position values advance independently over the same run.
        auto scan = runs_.Scan(context);
        if (with_positions_)
            positions_.emplace(runs_.Scan(context));
        auto value = scan.Next(context);
        std::string key;
        while (value) {
            key.assign(value->key);
            const auto stats = ReadStats(context);
            action(std::string_view(key), stats, [&](auto visit) {
                size_t records = 0, documents = 0;
                const auto first = value->document;
                uint32_t last = first;
                do {
                    const auto document = value->document;
                    if (documents && document <= last)
                        ThrowError(milvus::DataFormatBroken,
                                   "Avocet temporary documents are not sorted");

                    PositionDocumentSummary positions{};
                    do {
                        if (positions.count && value->position < positions.last)
                            ThrowError(
                                milvus::DataFormatBroken,
                                "Avocet temporary positions are not sorted");
                        ++positions.count;
                        positions.last = value->position;
                        value = scan.Next(context);
                    } while (value && value->key == key &&
                             value->document == document);

                    records += positions.count;
                    ++documents;
                    last = document;
                    if (records > stats.records || documents > stats.documents)
                        ThrowError(milvus::DataFormatBroken,
                                   "Avocet temporary occurrences "
                                   "exceed term statistics");
                    visit(document, positions);
                } while (value && value->key == key);

                if (records != stats.records || documents != stats.documents ||
                    first != stats.first_document ||
                    last != stats.last_document)
                    ThrowError(milvus::DataFormatBroken,
                               "Avocet temporary occurrences "
                               "disagree with term statistics");
            });
        }

        if (positions_ && positions_->Next(context))
            ThrowError(milvus::DataFormatBroken,
                       "Avocet temporary positions contain trailing records");
        positions_.reset();
    }

    // Consume the same immutable run in posting/document order; no values are retained.
    size_t
    ReadPositions(std::string_view key,
                  uint32_t document,
                  std::span<uint32_t> block,
                  milvus::OpContext* context);
    void
    RecordKey(std::string_view key,
              const ByteBuildTermStats& stats,
              milvus::OpContext* context);
    std::string_view
    PlanningKey(std::string_view key, milvus::OpContext* context);

    void
    ResetPlanningKeys() {
        planning_used_ = 0;
    }

    void
    BeginEncoding(milvus::OpContext* context);

    // Mapped mode returns an owner-held key; Buffered mode returns the borrowed
    // argument, valid only through the current ForEachTerm callback.
    std::string_view
    KeepKey(std::string_view key, milvus::OpContext* context);
    void
    EndEncoding();

 private:
    // Check metadata before allowing file-provided counts to size posting directories.
    ByteBuildTermStats
    ReadStats(milvus::OpContext* context);

    // Borrow a nonempty buffered window through the next refill. Caller checks
    // offset < keys_.Size(); syscall failures preserve BuildPayload's category.
    std::span<const uint8_t>
    ReadWindow(size_t offset, milvus::OpContext* context);
    ByteBuildRuns& runs_;
    BuildPayload keys_;
    size_t block_bytes_, planning_used_ = 0, key_offset_ = 0;
    std::vector<char> planning_;
    bool with_positions_;
    KeyStorage storage_;
    std::vector<uint8_t> read_buffer_;
    size_t read_begin_ = 0, read_size_ = 0;
    std::optional<ByteBuildRunCursor> positions_;
};
}  // namespace avocet::detail

namespace avocet::extension {
using detail::ByteBuildTermStats;
using detail::MemoryByteBuildInput;
using detail::RunByteBuildInput;
}  // namespace avocet::extension
