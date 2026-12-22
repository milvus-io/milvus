// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "inverted/index_file.h"

#include "avocet/cancellation.h"

namespace avocet::inverted::internal {
namespace {
[[noreturn]] void
MissingStorage(milvus::OpContext* context) {
    CheckCancelled(context);
    throw milvus::SegcoreError(milvus::NotImplemented,
                               "Avocet file storage is not implemented");
}
}  // namespace

LoadingResourceUsage
FileOverhead(std::string_view format) {
    if (format == "plain.v1")
        return {};
    MissingStorage(nullptr);
}

uint64_t
WriteFile(milvus::OutputStream&,
          milvus::OpContext* context,
          const FileKey*,
          folly::FunctionRef<void(const ComponentWriter&)>) {
    MissingStorage(context);
}

Components
ReadFile(IndexFile, milvus::OpContext* context) {
    MissingStorage(context);
}
folly::coro::Task<Components>
ReadFileAsync(IndexFile file, milvus::OpContext* context) {
    co_return ReadFile(std::move(file), context);
}

InvertedIndexInfo
ReadInfo(const Components&, milvus::OpContext* context) {
    avocet::CheckCancelled(context);
    throw milvus::SegcoreError(milvus::NotImplemented,
                               "Avocet directory reader is not implemented");
}

folly::coro::Task<InvertedIndexInfo>
ReadInfoAsync(Components source, milvus::OpContext* context) {
    co_return ReadInfo(source, context);
}

}  // namespace avocet::inverted::internal
