// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <algorithm>
#include <exception>
#include <span>
#include "avocet/components.h"
#include "avocet/extension/detail/context.h"
#include "filemanager/OutputStream.h"

namespace avocet::detail {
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
    writer(kind, [&](milvus::OutputStream& output) {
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

inline ComponentWriter
ComponentSinkWriter(ComponentSink& sink) {
    return [&sink](ComponentKind kind, const ComponentProducer& produce) {
        switch (kind) {
            case ComponentKind::IndexDirectory:
                return produce(sink.index_directory);
            case ComponentKind::Dictionary:
                return produce(sink.dictionary);
            case ComponentKind::Postings:
                return produce(sink.postings);
            case ComponentKind::Positions:
                return produce(*sink.positions);
        }
    };
}

inline void
ValidateComponentSink(const ComponentSink& sink, bool with_positions = false) {
    if ((sink.positions != nullptr) != with_positions)
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet position output disagrees with dictionary capability");
    if (&sink.index_directory == &sink.dictionary ||
        &sink.index_directory == &sink.postings ||
        &sink.dictionary == &sink.postings ||
        sink.positions == &sink.index_directory ||
        sink.positions == &sink.dictionary ||
        sink.positions == &sink.postings) {
        throw milvus::SegcoreError(
            milvus::UnexpectedError,
            "Avocet component outputs must be independent");
    }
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
}  // namespace avocet::detail

namespace avocet::extension {
using detail::WriteComponent;
using detail::ComponentSinkWriter;
using detail::ValidateComponentSink;
using detail::WriteBytes;
}  // namespace avocet::extension
