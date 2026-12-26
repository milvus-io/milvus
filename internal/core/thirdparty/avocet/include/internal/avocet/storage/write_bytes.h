// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <algorithm>
#include <cstdint>
#include <span>

#include "avocet/cancellation.h"
#include "filemanager/OutputStream.h"

namespace avocet::internal::storage {

// A positive short write advances the stream. Bound each request so callers
// can observe cancellation between chunks without closing the borrowed stream.
inline void
WriteBytes(milvus::OutputStream& output,
           std::span<const uint8_t> bytes,
           milvus::OpContext* context) {
    while (!bytes.empty()) {
        CheckCancelled(context);
        const auto requested = std::min(bytes.size(), size_t{64 * 1024});
        const auto written = output.Write(bytes.data(), requested);
        if (written > requested) {
            throw milvus::SegcoreError(
                milvus::UnexpectedError,
                "Avocet output stream overreported a write");
        }
        if (written == 0) {
            throw milvus::SegcoreError(milvus::FileWriteFailed,
                                       "Avocet output stream made no progress");
        }

        bytes = bytes.subspan(written);
    }
    CheckCancelled(context);
}

}  // namespace avocet::internal::storage
