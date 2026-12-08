// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <algorithm>
#include <array>
#include <string_view>
#include <exception>
#include <span>

#include "avocet/inverted/multi_file.h"
#include "avocet/cancellation.h"
#include "filemanager/OutputStream.h"

namespace avocet::inverted {

enum class ComponentKind {
    IndexDirectory,
    Dictionary,
    Postings,
    Positions,
    Validity
};

// Only the inverted family interprets component names.
inline constexpr std::array<std::string_view, 5> kComponentNames{
    "index_directory", "dictionary", "postings", "positions", "validity"};

inline void
WriteComponent(const FileWriter& writer,
               ComponentKind kind,
               const FileProducer& produce,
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

    // A host callback must not turn failed serialization into a completed component.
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
