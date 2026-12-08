// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "build/byte_build_runs.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "base/numeric_key.h"
#include "base/context.h"
#include <algorithm>
#include <array>
#include <tuple>
#include <utility>
#include <folly/hash/Checksum.h>

namespace avocet::detail {
namespace {
constexpr size_t kBufferBytes = 64 * 1024;
constexpr size_t kHeaderBytes = 32;
constexpr uint32_t kMagic = 0x31524241;  // ABR1, private temporary bytes.

using byte_codec::Read;

// Encode fixed-width little-endian fields into bounded stack headers.
void
Put(std::span<uint8_t> bytes, size_t offset, uint64_t value, unsigned width) {
    for (unsigned i = 0; i < width; ++i)
        bytes[offset + i] = uint8_t(value >> (8 * i));
}

bool
Less(const ByteKeyDocument& a, const ByteKeyDocument& b) {
    return std::tie(a.key, a.document, a.position) <
           std::tie(b.key, b.document, b.position);
}

// Subtraction avoids overflow even for a caller's UINT64_MAX budget.
void
CheckSpace(uint64_t used, uint64_t added, uint64_t limit) {
    if (used > limit || added > limit - used)
        ThrowError(milvus::InsufficientResource,
                   "Avocet temporary byte runs exceed disk budget");
}

// Validate the checksum before using file-provided lengths for allocation or navigation.
ByteRunMetadata
ReadHeader(BuildPayload& source,
           size_t offset,
           uint32_t key_limit,
           milvus::OpContext* context) {
    if (offset > source.Size() || source.Size() - offset < kHeaderBytes)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet temporary run header is truncated");

    std::array<uint8_t, kHeaderBytes> header;
    source.ReadAt(offset, header, context);
    if (Read(header, 0, 4) != kMagic ||
        Read(header, 28, 4) != ~folly::crc32c(header.data(), 28))
        ThrowError(milvus::DataFormatBroken,
                   "Avocet temporary run header checksum differs");

    const auto length = Read(header, 4, 8);
    const auto records = Read(header, 12, 8);
    const auto max_key = Read(header, 20, 4);
    if (length > source.Size() - offset - kHeaderBytes || records == 0 ||
        records > length / 12 || max_key > key_limit)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet temporary run metadata exceeds its domain");
    return {{offset + kHeaderBytes, length},
            records,
            uint32_t(max_key),
            uint32_t(Read(header, 24, 4))};
}

/** @brief Write one preplanned run, then backfill its checksummed header.
 * The enclosing store mutation aborts the payload on every exception.
 */
class RunWriter {
 public:
    RunWriter(BuildPayload& output,
              const ByteRunMetadata& planned,
              milvus::OpContext* context)
        : output_(output), planned_(planned), start_(output.Size()) {
        const std::array<uint8_t, kHeaderBytes> empty{};
        output_.Append(empty, context);
    }

    void
    Add(const ByteKeyDocument& value, milvus::OpContext* context) {
        std::array<uint8_t, 12> header;
        Put(header, 0, value.key.size(), 4);
        Put(header, 4, value.document, 4);
        Put(header, 8, value.position, 4);

        Write(header, context);
        Write({reinterpret_cast<const uint8_t*>(value.key.data()),
               value.key.size()},
              context);
        ++records_;
    }

    void
    Finish(milvus::OpContext* context) {
        Flush(context);
        if (records_ != planned_.records ||
            output_.Size() - start_ - kHeaderBytes != planned_.payload.length)
            ThrowError(milvus::UnexpectedError,
                       "Avocet temporary run size differs from plan");

        std::array<uint8_t, kHeaderBytes> header;
        Put(header, 0, kMagic, 4);
        Put(header, 4, planned_.payload.length, 8);
        Put(header, 12, records_, 8);
        Put(header, 20, planned_.max_key_bytes, 4);
        Put(header, 24, ~crc_, 4);
        Put(header, 28, ~folly::crc32c(header.data(), 28), 4);

        output_.Patch(start_, header, context);
    }

 private:
    // Batch record headers and keys without changing their byte sequence or checksum.
    void
    Flush(milvus::OpContext* context) {
        if (buffered_ == 0)
            return;

        output_.Append(std::span(buffer_).first(buffered_), context);
        crc_ = folly::crc32c(buffer_.data(), buffered_, crc_);
        buffered_ = 0;
    }

    void
    Write(std::span<const uint8_t> bytes, milvus::OpContext* context) {
        while (!bytes.empty()) {
            CheckCancelled(context);
            const auto count =
                std::min(bytes.size(), buffer_.size() - buffered_);
            std::copy_n(bytes.begin(), count, buffer_.begin() + buffered_);
            buffered_ += count;
            bytes = bytes.subspan(count);
            if (buffered_ == buffer_.size())
                Flush(context);
        }
    }

    BuildPayload& output_;
    ByteRunMetadata planned_;
    size_t start_;
    uint64_t records_ = 0;
    uint32_t crc_ = ~0u;
    std::array<uint8_t, kBufferBytes> buffer_;
    size_t buffered_ = 0;
};
}  // namespace

ByteBuildRuns::ByteBuildRuns(std::string directory,
                             uint32_t max_key_bytes,
                             size_t fan_in,
                             uint64_t disk_limit)
    : directory_(std::move(directory)),
      payload_(directory_),
      max_key_bytes_(max_key_bytes),
      fan_in_(fan_in),
      disk_limit_(disk_limit) {
    if (directory_.empty() || fan_in_ < 2 || fan_in_ > 16)
        ThrowError(
            milvus::UnexpectedError,
            "Avocet byte runs require a file directory and fan-in in [2,16]");
}

ByteBuildRuns::Batch::Batch(ByteBuildRuns& owner)
    : owner_(&owner),
      checkpoint_(owner.payload_.SaveAppendCheckpoint()),
      runs_(owner.runs_) {
    owner.batch_active_ = true;
}

ByteBuildRuns::Batch::Batch(Batch&& other) noexcept
    : owner_(std::exchange(other.owner_, nullptr)),
      checkpoint_(std::move(other.checkpoint_)),
      runs_(other.runs_) {
}

ByteBuildRuns::Batch::~Batch() {
    if (owner_) {
        owner_->payload_.RestoreAppendCheckpoint(std::move(checkpoint_));
        owner_->runs_ = runs_;
        owner_->state_ = State::Appending;
        owner_->batch_active_ = false;
    }
}

void
ByteBuildRuns::Batch::Commit(milvus::OpContext* context) {
    if (!owner_ || owner_->state_ != State::Appending)
        ThrowError(milvus::UnexpectedError, "Avocet run batch cannot commit");
    CheckCancelled(context);

    owner_->batch_active_ = false;
    owner_ = nullptr;
}

ByteBuildRuns::Batch
ByteBuildRuns::BeginBatch(milvus::OpContext* context) {
    if (state_ != State::Appending || batch_active_)
        ThrowError(milvus::UnexpectedError, "Avocet run batch cannot begin");
    CheckCancelled(context);
    return Batch(*this);
}

// Validate the entire borrowed run before writing; an enclosing batch may undo failures.
template <class Record, class KeyOf>
void
ByteBuildRuns::AppendRecords(std::span<const Record> records,
                             KeyOf key_of,
                             milvus::OpContext* context) {
    const auto position_of = [](const Record& record) -> uint32_t {
        if constexpr (std::same_as<Record, KeyDocument>)
            return 0;
        else
            return record.position;
    };
    if (state_ != State::Appending)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte runs are no longer appendable");

    try {
        CheckCancelled(context);
        if (records.empty())
            return;

        ByteRunMetadata planned{{0, 0}, records.size(), 0, 0};
        ByteKeyDocument previous{};
        bool first = true;
        for (const auto& record : records) {
            CheckCancelled(context);
            const auto key = key_of(record);
            if (key.size() > max_key_bytes_)
                ThrowError(milvus::Unsupported,
                           "Avocet temporary run key exceeds configured limit");
            const ByteKeyDocument value{
                key, record.document, position_of(record)};
            if (!first && Less(value, previous))
                ThrowError(milvus::UnexpectedError,
                           "Avocet temporary run input is not sorted");

            previous = value;
            first = false;
            CheckSpace(planned.payload.length,
                       12 + key.size(),
                       UINT64_MAX - kHeaderBytes);
            planned.payload.length += 12 + key.size();
            planned.max_key_bytes =
                std::max(planned.max_key_bytes, uint32_t(key.size()));
        }

        CheckSpace(payload_.Size(),
                   kHeaderBytes + planned.payload.length,
                   disk_limit_);

        // Rollback hides this suffix but cannot assume truncation succeeds after a disk error.
        reserved_bytes_ =
            std::max(reserved_bytes_,
                     payload_.Size() + kHeaderBytes + planned.payload.length);
        RunWriter writer(payload_, planned, context);
        for (const auto& record : records)
            writer.Add({key_of(record), record.document, position_of(record)},
                       context);
        writer.Finish(context);
        ++runs_;
    } catch (...) {
        state_ = State::Failed;
        payload_.Abort();
        throw;
    }
}

void
ByteBuildRuns::AppendSortedRun(std::span<const ByteKeyDocument> records,
                               milvus::OpContext* context) {
    AppendRecords(
        records, [](const auto& record) { return record.key; }, context);
}

void
ByteBuildRuns::AppendSortedRun(std::span<const ByteKeyOffsetDocument> records,
                               std::span<const char> arena,
                               milvus::OpContext* context) {
    AppendRecords(
        records,
        [arena](const auto& record) -> std::string_view {
            if (record.offset > arena.size() ||
                record.length > arena.size() - record.offset)
                ThrowError(
                    milvus::UnexpectedError,
                    "Avocet temporary run key exceeds its borrowed arena");
            if (record.length == 0)
                return {};
            return {arena.data() + record.offset, record.length};
        },
        context);
}

void
ByteBuildRuns::AppendSortedRun(std::span<const KeyDocument> records,
                               milvus::OpContext* context) {
    // Keep the previous key alive for sortedness validation without a second input arena.
    std::array<EncodedInt64, 2> encoded;
    size_t next = 0;
    AppendRecords(
        records,
        [&](const KeyDocument& record) -> std::string_view {
            auto& key = encoded[next];
            next ^= 1;
            key = EncodeInt64(record.key);
            return {reinterpret_cast<const char*>(key.data()), key.size()};
        },
        context);
}

void
ByteBuildRuns::Merge(milvus::OpContext* context) {
    if (state_ != State::Appending || batch_active_)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte runs cannot be merged again");

    try {
        CheckCancelled(context);
        while (runs_ > 1) {
            BuildPayload output(directory_, context);
            size_t offset = 0, output_runs = 0;
            for (size_t begin = 0; begin < runs_; begin += fan_in_) {
                const auto count = std::min(fan_in_, runs_ - begin);
                std::array<ByteRunMetadata, 16> metadata;
                ByteRunMetadata planned{{0, 0}, 0, 0, 0};
                for (size_t i = 0; i < count; ++i) {
                    metadata[i] =
                        ReadHeader(payload_, offset, max_key_bytes_, context);
                    const auto& meta = metadata[i];
                    offset = meta.payload.offset + meta.payload.length;
                    planned.payload.length += meta.payload.length;
                    planned.records += meta.records;
                    planned.max_key_bytes =
                        std::max(planned.max_key_bytes, meta.max_key_bytes);
                }

                // Both files coexist until this merge pass completes, including rolled-back extents.
                const auto input_bytes =
                    std::max<uint64_t>(payload_.Size(), reserved_bytes_);
                CheckSpace(input_bytes, output.Size(), disk_limit_);
                CheckSpace(input_bytes + output.Size(),
                           kHeaderBytes + planned.payload.length,
                           disk_limit_);

                // Keep one current record per run; the heap orders cursor indices, not copied keys.
                std::vector<ByteBuildRunCursor> cursors;
                cursors.reserve(count);
                std::array<ByteKeyDocument, 16> values;
                std::array<size_t, 16> heap;
                for (size_t i = 0; i < count; ++i) {
                    cursors.push_back(
                        ByteBuildRunCursor(payload_, metadata[i]));
                    values[i] = *cursors.back().Next(context);
                    heap[i] = i;
                }

                const auto greater = [&](size_t a, size_t b) {
                    return Less(values[b], values[a]);
                };
                size_t size = count;
                std::make_heap(heap.begin(), heap.begin() + size, greater);
                RunWriter writer(output, planned, context);
                while (size != 0) {
                    std::pop_heap(heap.begin(), heap.begin() + size, greater);
                    const auto index = heap[--size];
                    writer.Add(values[index], context);
                    if (const auto next = cursors[index].Next(context)) {
                        values[index] = *next;
                        heap[size++] = index;
                        std::push_heap(
                            heap.begin(), heap.begin() + size, greater);
                    }
                }

                writer.Finish(context);
                ++output_runs;
            }

            if (offset != payload_.Size())
                ThrowError(milvus::DataFormatBroken,
                           "Avocet temporary runs contain trailing bytes");

            // Publish the completed pass only after consuming the entire old payload.
            payload_ = std::move(output);
            reserved_bytes_ = payload_.Size();
            runs_ = output_runs;
        }

        CheckCancelled(context);
        state_ = State::Sorted;
    } catch (...) {
        state_ = State::Failed;
        payload_.Abort();
        throw;
    }
}

ByteBuildRunCursor
ByteBuildRuns::Scan(milvus::OpContext* context) {
    if (state_ != State::Sorted)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte runs have not been merged");

    try {
        payload_.ReadAt(0, {}, context);
        if (runs_ == 0)
            return ByteBuildRunCursor(payload_, {{0, 0}, 0, 0, 0});

        const auto metadata = ReadHeader(payload_, 0, max_key_bytes_, context);
        if (metadata.payload.offset + metadata.payload.length !=
            payload_.Size())
            ThrowError(milvus::DataFormatBroken,
                       "Avocet temporary sorted run has trailing bytes");
        return ByteBuildRunCursor(payload_, metadata);
    } catch (...) {
        state_ = State::Failed;
        payload_.Abort();
        throw;
    }
}

ByteBuildRunCursor::ByteBuildRunCursor(BuildPayload& input,
                                       const ByteRunMetadata& meta)
    : input_(&input),
      position_(meta.payload.offset),
      end_(meta.payload.offset + meta.payload.length),
      remaining_(meta.records),
      checksum_(meta.checksum),
      buffer_(std::min(size_t(meta.payload.length), kBufferBytes)),
      key_(meta.max_key_bytes) {
}

ByteBuildRunCursor::ByteBuildRunCursor(ByteBuildRunCursor&& other) noexcept
    : input_(std::exchange(other.input_, nullptr)),
      position_(other.position_),
      end_(other.end_),
      remaining_(other.remaining_),
      checksum_(other.checksum_),
      crc_(other.crc_),
      failed_(other.failed_),
      buffer_(std::move(other.buffer_)),
      key_(std::move(other.key_)),
      used_(other.used_),
      valid_(other.valid_) {
}

void
ByteBuildRunCursor::Fill(milvus::OpContext* context) {
    if (used_ != valid_)
        return;

    valid_ = std::min(buffer_.size(), end_ - position_);
    used_ = 0;
    input_->ReadAt(position_, std::span(buffer_).first(valid_), context);

    // Hash each immutable window once; the final record still verifies the full run.
    crc_ = folly::crc32c(buffer_.data(), valid_, crc_);
}

void
ByteBuildRunCursor::Read(std::span<uint8_t> bytes, milvus::OpContext* context) {
    if (bytes.size() > end_ - position_)
        ThrowError(milvus::DataFormatBroken,
                   "Avocet temporary run record is truncated");

    while (!bytes.empty()) {
        Fill(context);
        const auto count = std::min(bytes.size(), valid_ - used_);
        std::copy_n(buffer_.begin() + used_, count, bytes.begin());
        position_ += count;
        used_ += count;
        bytes = bytes.subspan(count);
    }
}

std::optional<ByteKeyDocument>
ByteBuildRunCursor::Next(milvus::OpContext* context) {
    if (failed_ || !input_)
        ThrowError(milvus::UnexpectedError,
                   "Avocet temporary run cursor failed or was moved");

    try {
        // A sibling cursor may have failed while this one still has buffered data.
        input_->ReadAt(0, {}, context);
        if (remaining_ == 0)
            return {};

        std::array<uint8_t, 12> header;
        Read(header, context);
        const auto length = byte_codec::Read(header, 0, 4);
        if (length > key_.size() || length > end_ - position_)
            ThrowError(milvus::DataFormatBroken,
                       "Avocet temporary run key length is invalid");

        // Borrow contiguous keys from the read window; copy only keys crossing a refill.
        std::string_view key;
        if (length != 0) {
            Fill(context);
            if (length <= valid_ - used_) {
                key = {reinterpret_cast<const char*>(buffer_.data() + used_),
                       size_t(length)};
                position_ += length;
                used_ += length;
            } else {
                Read(std::span(key_).first(length), context);
                key = {reinterpret_cast<const char*>(key_.data()),
                       size_t(length)};
            }
        }

        if (--remaining_ == 0 && (position_ != end_ || ~crc_ != checksum_))
            ThrowError(
                milvus::DataFormatBroken,
                "Avocet temporary run payload checksum or length differs");
        CheckCancelled(context);
        return ByteKeyDocument{key,
                               uint32_t(byte_codec::Read(header, 4, 4)),
                               uint32_t(byte_codec::Read(header, 8, 4))};
    } catch (...) {
        failed_ = true;
        input_->Abort();
        throw;
    }
}
}  // namespace avocet::detail
