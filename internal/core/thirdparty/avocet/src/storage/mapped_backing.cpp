// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "storage/mapped_backing.h"

#include <algorithm>
#include <cerrno>
#include <limits>
#include <sys/mman.h>
#include <system_error>
#include <unistd.h>
#include "base/context.h"

namespace avocet::detail {
namespace {
[[noreturn]] void
SystemError(milvus::ErrorCode code, const char* operation) {
    const int error = errno;
    if (error == ENOMEM || error == ENOSPC || error == EDQUOT ||
        error == EMFILE || error == ENFILE || error == EFBIG) {
        code = milvus::InsufficientResource;
    } else if (error == EOPNOTSUPP || error == ENOSYS) {
        code = milvus::Unsupported;
    }
    throw milvus::SegcoreError(
        code,
        fmt::format("Avocet {} failed: {} (errno {})",
                    operation,
                    std::system_category().message(error),
                    error));
}

[[noreturn]] void
Invalid(const char* message) {
    throw milvus::SegcoreError(milvus::UnexpectedError, message);
}
}  // namespace

MappedBacking::MappedBacking(uint64_t size,
                             CacheBacking kind,
                             const std::string& directory)
    : size_(size) {
    const long page_size = sysconf(_SC_PAGESIZE);
    if (page_size <= 0)
        SystemError(milvus::MmapError, "get backing page size");
    page_size_ = static_cast<uint64_t>(page_size);
    const uint64_t limit =
        std::min(uint64_t{std::numeric_limits<off_t>::max()},
                 uint64_t{std::numeric_limits<ptrdiff_t>::max()});
    if (size > limit - (page_size_ - 1))
        Invalid("Avocet backing size exceeds the mapping domain");
    mapped_size_ = (size + page_size_ - 1) / page_size_ * page_size_;

    int fd = -1;
    switch (kind) {
        case CacheBacking::Memory:
            if (!directory.empty())
                Invalid("Avocet memory backing does not accept a directory");
            fd = memfd_create("avocet-cache", MFD_CLOEXEC);
            break;
        case CacheBacking::LocalFile:
            if (directory.empty() || directory.front() != '/' ||
                directory.find('\0') != std::string::npos)
                Invalid("Avocet local backing requires an absolute directory");
            do {
                fd = open(
                    directory.c_str(), O_TMPFILE | O_RDWR | O_CLOEXEC, 0600);
            } while (fd < 0 && errno == EINTR);
            break;
        default:
            Invalid("Avocet backing kind is invalid");
    }
    if (fd < 0)
        SystemError(milvus::FileCreateFailed, "create anonymous backing");
    file_ = folly::File(fd, true);

    int resized;
    do {
        resized = ftruncate(file_.fd(), static_cast<off_t>(mapped_size_));
    } while (resized < 0 && errno == EINTR);
    if (resized != 0)
        SystemError(milvus::FileWriteFailed, "size backing");
    if (mapped_size_ == 0)
        return;

    auto* mapped =
        mmap(nullptr, mapped_size_, PROT_READ, MAP_SHARED, file_.fd(), 0);
    if (mapped == MAP_FAILED)
        SystemError(milvus::MmapError, "map backing");
    mapping_ = static_cast<const uint8_t*>(mapped);
}

MappedBacking::~MappedBacking() {
    if (mapping_ != nullptr)
        munmap(const_cast<uint8_t*>(mapping_), mapped_size_);
}

uint64_t
MappedBacking::Size() const noexcept {
    return size_;
}

uint64_t
MappedBacking::PageSize() const noexcept {
    return page_size_;
}

void
MappedBacking::CheckRange(uint64_t offset, uint64_t length) const {
    if (offset > size_ || length > size_ - offset)
        Invalid("Avocet backing access is outside its range");
}

void
MappedBacking::WriteAt(uint64_t offset,
                       std::span<const uint8_t> bytes,
                       milvus::OpContext* context) {
    CheckRange(offset, bytes.size());

    // pwrite reports ENOSPC/ENOMEM; a write through mmap could terminate on SIGBUS.
    while (!bytes.empty()) {
        CheckCancelled(context);
        const auto requested = std::min(bytes.size(), size_t{64 * 1024});
        const auto written = pwrite(
            file_.fd(), bytes.data(), requested, static_cast<off_t>(offset));
        if (written < 0) {
            if (errno == EINTR)
                continue;
            SystemError(milvus::FileWriteFailed, "write backing");
        }
        if (written == 0)
            throw milvus::SegcoreError(milvus::FileWriteFailed,
                                       "Avocet backing write made no progress");
        if (static_cast<uint64_t>(written) > requested)
            Invalid("Avocet backing write exceeded its request");

        bytes = bytes.subspan(written);
        offset += written;
    }
    CheckCancelled(context);
}

std::span<const uint8_t>
MappedBacking::Bytes(uint64_t offset, uint64_t length) const {
    CheckRange(offset, length);
    if (length == 0)
        return {};
    return {mapping_ + offset, static_cast<size_t>(length)};
}

void
MappedBacking::Discard(uint64_t offset, uint64_t length) {
    CheckRange(offset, length);
    if (length == 0)
        return;
    if (offset % page_size_ != 0 ||
        (length % page_size_ != 0 && offset + length != size_))
        Invalid("Avocet backing discard must release complete pages");

    const auto rounded_length =
        (length + page_size_ - 1) / page_size_ * page_size_;
    int result;
    do {
        result = fallocate(file_.fd(),
                           FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE,
                           static_cast<off_t>(offset),
                           static_cast<off_t>(rounded_length));
    } while (result < 0 && errno == EINTR);
    if (result != 0)
        SystemError(milvus::FileWriteFailed, "discard backing pages");
}
}  // namespace avocet::detail
