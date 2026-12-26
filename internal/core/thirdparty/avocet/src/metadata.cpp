// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "metadata.h"

#include "capture.h"
#include "common/EasyAssert.h"

namespace avocet {
namespace internal {

[[noreturn]] void
InvalidMetadata() {
    throw milvus::SegcoreError(milvus::DataFormatBroken,
                               "Invalid Avocet load metadata");
}

const std::string&
Required(const Properties& metadata, const char* name) {
    const auto it = metadata.find(name);
    if (it == metadata.end() || it->second.empty())
        InvalidMetadata();
    return it->second;
}

IndexFamily
ReadFamily(const Properties& metadata) {
    if (Required(metadata, "avocet.family") != "inverted")
        throw milvus::SegcoreError(milvus::Unsupported,
                                   "Unsupported Avocet index family");
    return IndexFamily::Inverted;
}

}  // namespace internal

Result<IndexFamily>
GetIndexFamily(const Properties& metadata) noexcept {
    return internal::Capture([&] { return internal::ReadFamily(metadata); });
}

}  // namespace avocet
