// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <algorithm>
#include <exception>
#include <span>

#include "avocet/inverted/components.h"
#include "avocet/cancellation.h"
#include "filemanager/OutputStream.h"

namespace avocet::inverted {

inline void
WriteComponent(const ComponentWriter& writer,
               ComponentKind kind,
               const ComponentProducer& produce,
               milvus::OpContext* context) {
    CheckCancelled(context);
    if (!writer)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet component writer is missing");

    size_t calls = 0;
    std::exception_ptr failure;
    writer(kComponentNames.at(static_cast<size_t>(kind)),
           [&](milvus::OutputStream& output) {
               if (++calls != 1)
                   throw milvus::SegcoreError(
                       milvus::UnexpectedError,
                       "Avocet component producer invoked twice");

               try {
                   produce(output);
               } catch (...) {
                   failure = std::current_exception();
                   throw;
               }
           });

    // A host callback must not turn failed serialization into a completed entry.
    if (failure)
        std::rethrow_exception(failure);
    if (calls != 1)
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet component producer must run exactly once");
    CheckCancelled(context);
}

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

}  // namespace avocet::inverted
