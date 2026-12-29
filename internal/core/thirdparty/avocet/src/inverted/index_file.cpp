// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "inverted/index_file.h"

#include "avocet/cancellation.h"

namespace avocet::inverted {
namespace {
[[noreturn]] void
MissingStorage(milvus::OpContext* context) {
    internal::CheckCancelled(context);
    throw milvus::SegcoreError(milvus::NotImplemented,
                               "Avocet file storage is not implemented");
}
}  // namespace

LoadingResourceUsage
FileOverhead(std::string_view format) {
    if (format == "plain.v1")
        return {};
    if (format == "encrypted.v1")
        MissingStorage(nullptr);
    throw milvus::SegcoreError(milvus::Unsupported,
                               "Unsupported Avocet file format");
}

uint64_t
WriteFile(milvus::OutputStream&,
          milvus::OpContext* context,
          const FileKey*,
          folly::FunctionRef<void(const ComponentSink&)>) {
    MissingStorage(context);
}

Result<std::vector<WrittenFile>>
WriteFiles(WriteDirectory&,
           milvus::OpContext* context,
           folly::FunctionRef<void(const ComponentSink&)>) {
    MissingStorage(context);
}

Result<Components>
ReadComponents(StorageSource, milvus::OpContext* context) {
    MissingStorage(context);
}
folly::coro::Task<Result<Components>>
ReadComponentsAsync(StorageSource source, milvus::OpContext* context) {
    co_return ReadComponents(std::move(source), context);
}

IndexInfo
ReadInfo(const Components&, milvus::OpContext* context) {
    internal::CheckCancelled(context);
    throw milvus::SegcoreError(milvus::NotImplemented,
                               "Avocet directory reader is not implemented");
}

folly::coro::Task<IndexInfo>
ReadInfoAsync(const Components& source, milvus::OpContext* context) {
    co_return ReadInfo(source, context);
}

std::unique_ptr<internal::RowValidity>
ReadValidity(const internal::ComponentSource&,
             uint64_t,
             milvus::OpContext* context) {
    MissingStorage(context);
}

folly::coro::Task<std::unique_ptr<internal::RowValidity>>
ReadValidityAsync(const internal::ComponentSource& source,
                  uint64_t expected_rows,
                  milvus::OpContext* context) {
    co_return ReadValidity(source, expected_rows, context);
}

}  // namespace avocet::inverted
