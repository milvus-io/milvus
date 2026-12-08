// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "storage/build_payload.h"

#include <algorithm>
#include <cerrno>
#include <limits>
#include <sys/mman.h>
#include <system_error>
#include <unistd.h>
#include "base/context.h"

namespace avocet::detail {
namespace {
// Preserve resource exhaustion at its syscall source, before crossing any host boundary.
[[noreturn]] void
SystemError(milvus::ErrorCode code, const char* operation) {
    const int error = errno;
    if (error == ENOMEM || error == ENOSPC || error == EDQUOT ||
        error == EMFILE || error == ENFILE || error == EFBIG)
        code = milvus::InsufficientResource;
    else if (error == EOPNOTSUPP || error == ENOSYS)
        code = milvus::Unsupported;
    throw milvus::SegcoreError(
        code,
        fmt::format("Avocet build {} failed: {} (errno {})",
                    operation,
                    std::system_category().message(error),
                    error));
}

[[noreturn]] void
Invalid(const char* message) {
    throw milvus::SegcoreError(milvus::UnexpectedError, message);
}
}  // namespace

BuildPayload::BuildPayload(const std::string& directory,
                           milvus::OpContext* context) {
    CheckCancelled(context);
    if (directory.empty())
        return;
    if (directory.front() != '/' || directory.find('\0') != std::string::npos)
        Invalid(
            "Avocet build payload directory must be absolute and contain no "
            "NUL");

    int fd;
    do {
        CheckCancelled(context);
        fd = open(directory.c_str(), O_TMPFILE | O_RDWR | O_CLOEXEC, 0600);
    } while (fd < 0 && errno == EINTR);
    if (fd < 0)
        SystemError(milvus::FileCreateFailed, "create anonymous payload");
    file_ = folly::File(fd, true);
}

void
BuildPayload::Unmap::operator()(const uint8_t* pointer) const noexcept {
    munmap(const_cast<uint8_t*>(pointer), size);
}

BuildPayload::AppendCheckpoint
BuildPayload::SaveAppendCheckpoint() const {
    if (state_ != State::Appending || !file_)
        Invalid("Avocet append checkpoint requires an appendable file");
    return {heap_, file_size_};
}

void
BuildPayload::RestoreAppendCheckpoint(AppendCheckpoint&& checkpoint) noexcept {
    heap_ = std::move(checkpoint.tail);
    file_size_ = checkpoint.file_size;
    state_ = State::Appending;
}

void
BuildPayload::Append(std::span<const uint8_t> bytes,
                     milvus::OpContext* context) {
    if (state_ != State::Appending)
        Invalid("Avocet build payload is no longer writable");

    try {
        CheckCancelled(context);
        const size_t limit =
            file_ ? std::min(uint64_t{std::numeric_limits<off_t>::max()},
                             uint64_t{std::numeric_limits<ptrdiff_t>::max()})
                  : heap_.max_size();
        if (bytes.size() > limit - Size())
            throw milvus::SegcoreError(
                milvus::InsufficientResource,
                "Avocet build payload exceeds its address domain");

        if (file_ && !bytes.empty())
            heap_.reserve(64 * 1024);
        while (!bytes.empty()) {
            CheckCancelled(context);
            const auto available = file_ ? 64 * 1024 - heap_.size() : 64 * 1024;
            const auto count = std::min(bytes.size(), available);
            heap_.insert(heap_.end(), bytes.begin(), bytes.begin() + count);
            bytes = bytes.subspan(count);
            if (file_ && heap_.size() == 64 * 1024)
                Flush(context);
        }
        CheckCancelled(context);
    } catch (...) {
        state_ = State::Failed;
        throw;
    }
}

void
BuildPayload::WriteFile(size_t offset,
                        std::span<const uint8_t> bytes,
                        milvus::OpContext* context) {
    while (!bytes.empty()) {
        CheckCancelled(context);
        const auto count = std::min(bytes.size(), size_t{64 * 1024});
        const auto written =
            pwrite(file_.fd(), bytes.data(), count, static_cast<off_t>(offset));
        if (written < 0) {
            if (errno == EINTR)
                continue;
            SystemError(milvus::FileWriteFailed, "write payload");
        }
        if (written == 0)
            throw milvus::SegcoreError(
                milvus::FileWriteFailed,
                "Avocet build payload write made no progress");
        if (static_cast<size_t>(written) > count)
            Invalid("Avocet build payload write exceeded its request");

        offset += written;
        bytes = bytes.subspan(written);
    }
    CheckCancelled(context);
}

void
BuildPayload::ReadAt(size_t offset,
                     std::span<uint8_t> bytes,
                     milvus::OpContext* context) {
    if (state_ != State::Appending)
        Invalid("Avocet build payload is no longer readable before seal");

    try {
        CheckCancelled(context);
        if (offset > Size() || bytes.size() > Size() - offset)
            Invalid("Avocet build payload read exceeds appended bytes");

        // A read may span the flushed file prefix and the still-buffered append tail.
        while (file_ && offset < file_size_ && !bytes.empty()) {
            CheckCancelled(context);
            const auto count = std::min(
                {bytes.size(), file_size_ - offset, size_t{64 * 1024}});
            const auto read = pread(
                file_.fd(), bytes.data(), count, static_cast<off_t>(offset));
            if (read < 0) {
                if (errno == EINTR)
                    continue;
                SystemError(milvus::FileReadFailed, "read payload");
            }
            if (read == 0)
                throw milvus::SegcoreError(
                    milvus::FileReadFailed,
                    "Avocet build payload read made no progress");
            if (static_cast<size_t>(read) > count)
                Invalid("Avocet build payload read exceeded its request");

            offset += read;
            bytes = bytes.subspan(read);
        }

        while (!bytes.empty()) {
            CheckCancelled(context);
            const auto count = std::min(bytes.size(), size_t{64 * 1024});
            std::copy_n(heap_.begin() + (file_ ? offset - file_size_ : offset),
                        count,
                        bytes.begin());
            offset += count;
            bytes = bytes.subspan(count);
        }
        CheckCancelled(context);
    } catch (...) {
        state_ = State::Failed;
        throw;
    }
}

void
BuildPayload::Flush(milvus::OpContext* context) {
    WriteFile(file_size_, heap_, context);
    file_size_ += heap_.size();
    heap_.clear();
}

void
BuildPayload::Patch(size_t offset,
                    std::span<const uint8_t> bytes,
                    milvus::OpContext* context) {
    if (state_ != State::Appending)
        Invalid("Avocet build payload is no longer writable");

    try {
        CheckCancelled(context);
        if (offset > Size() || bytes.size() > Size() - offset)
            Invalid("Avocet build payload patch exceeds appended bytes");

        // Patch the persisted prefix first, then update the buffered tail without flushing it.
        if (file_ && offset < file_size_) {
            const auto count = std::min(bytes.size(), file_size_ - offset);
            WriteFile(offset, bytes.first(count), context);
            offset += count;
            bytes = bytes.subspan(count);
        }

        while (!bytes.empty()) {
            CheckCancelled(context);
            const auto count = std::min(bytes.size(), size_t{64 * 1024});
            std::copy_n(bytes.begin(),
                        count,
                        heap_.begin() + (file_ ? offset - file_size_ : offset));
            offset += count;
            bytes = bytes.subspan(count);
        }
        CheckCancelled(context);
    } catch (...) {
        state_ = State::Failed;
        throw;
    }
}

std::vector<uint8_t>
BuildPayload::TakeHeapBytes(milvus::OpContext* context) {
    if (state_ != State::Appending)
        Invalid("Avocet build payload is no longer writable");

    try {
        CheckCancelled(context);
        if (file_)
            Invalid("Avocet file payload cannot transfer heap bytes");

        state_ = State::Consumed;
        return std::move(heap_);
    } catch (...) {
        state_ = State::Failed;
        throw;
    }
}

void
BuildPayload::Seal(milvus::OpContext* context, bool compact_heap) {
    if (state_ != State::Appending)
        Invalid("Avocet build payload can only be sealed once");

    try {
        CheckCancelled(context);
        if (file_) {
            Flush(context);
            std::vector<uint8_t>().swap(heap_);
        } else if (compact_heap) {
            heap_.shrink_to_fit();
        }

        // Map only after the last flush so every borrowed byte has a stable address.
        if (file_ && file_size_ != 0) {
            const auto page = sysconf(_SC_PAGESIZE);
            if (page <= 0)
                SystemError(milvus::MmapError, "get payload page size");
            const size_t page_size = static_cast<size_t>(page);
            if (file_size_ >
                size_t{std::numeric_limits<ptrdiff_t>::max()} - (page_size - 1))
                throw milvus::SegcoreError(
                    milvus::InsufficientResource,
                    "Avocet build payload mapping size overflows");

            const auto mapped_size =
                (file_size_ + page_size - 1) / page_size * page_size;
            auto* mapped = mmap(
                nullptr, mapped_size, PROT_READ, MAP_SHARED, file_.fd(), 0);
            if (mapped == MAP_FAILED)
                SystemError(milvus::MmapError, "map payload");
            mapping_ = {static_cast<const uint8_t*>(mapped),
                        Unmap{mapped_size}};
        }

        CheckCancelled(context);
        state_ = State::Sealed;
    } catch (...) {
        state_ = State::Failed;
        throw;
    }
}

std::span<const uint8_t>
BuildPayload::Bytes() const {
    if (state_ != State::Sealed)
        Invalid("Avocet build payload has not been sealed");
    return file_ ? std::span<const uint8_t>{mapping_.get(), file_size_}
                 : std::span<const uint8_t>{heap_};
}
}  // namespace avocet::detail
