// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <memory>

namespace milvus {
class InputStream;
}

namespace avocet::internal::storage {

// A byte range relative to its stream. Zero length denotes an empty range.
struct FileRange {
    std::shared_ptr<milvus::InputStream> input;
    uint64_t offset = 0;
    uint64_t length = 0;
};

}  // namespace avocet::internal::storage
