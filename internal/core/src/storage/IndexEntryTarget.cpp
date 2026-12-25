// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "storage/IndexEntryTarget.h"

#include <filesystem>
#include <unistd.h>
#include "storage/EntryStreamUtils.h"
#include "storage/LocalFileIOPool.h"
#include "storage/LoadScheduling.h"
#include "folly/coro/WithCancellation.h"

namespace milvus::storage {

IndexFileTarget::IndexFileTarget(std::string path,
                                 size_t file_size,
                                 bool retain_on_success,
                                 std::optional<WriteMode> write_mode)
    : path(std::move(path)),
      file_size(file_size),
      retain_on_success(retain_on_success),
      write_mode(write_mode) {
}

IndexFileTarget::~IndexFileTarget() {
    Cleanup();
}

void
IndexFileTarget::Prepare(io::Priority priority,
                         std::optional<LocalFileWriteContext> writes) {
    if (Prepared())
        return;
    const FileWriterOptions options{
        .priority = priority,
        .backend = writes ? writes->backend : AsyncFileIO::GetBackend(),
        .mode = write_mode,
        .order = writes ? std::optional{writes->order} : std::nullopt};
    writer_ = PositionedFileWriter::Open(path, file_size, options);
}

folly::coro::Task<void>
IndexFileTarget::PrepareAsync(proto::common::LoadPriority priority,
                              AsyncFileIO::Backend backend,
                              folly::CancellationToken token) {
    if (Prepared())
        co_return;
    const auto order = GetLoadOrder(
        co_await folly::coro::co_current_executor, nullptr, priority);
    auto open = [&]() -> folly::coro::Task<void> {
        ThrowIfCancelled(token, "IndexFileTarget::Prepare");
        auto parent = std::filesystem::path(path).parent_path();
        if (!parent.empty()) {
            std::error_code error;
            std::filesystem::create_directories(parent, error);
            if (error) {
                ThrowInfo(ErrorCode::FileCreateFailed,
                          "Failed to create index directory '{}': {}",
                          parent.string(),
                          error.message());
            }
        }

        writer_ = co_await folly::coro::co_withCancellation(
            token,
            PositionedFileWriter::OpenAsync(
                path,
                file_size,
                {.priority = io::GetPriorityFromLoadPriority(priority),
                 .backend = backend,
                 .mode = write_mode,
                 .order = order}));
    };
    co_await RunLocalFileWriteAsync(open(), order, backend);
}

folly::coro::Task<void>
IndexFileTarget::WriteAtAsync(size_t offset,
                              const void* data,
                              size_t bytes,
                              folly::CancellationToken token) {
    AssertInfo(writer_ != nullptr, "Staging file '{}' is not open", path);
    return writer_->WriteAtAsync(offset, data, bytes, std::move(token));
}

folly::coro::Task<void>
IndexFileTarget::FinishAsync(folly::CancellationToken token) {
    if (finished_)
        co_return;
    AssertInfo(writer_ != nullptr, "Staging file '{}' is not open", path);
    token = folly::cancellation_token_merge(
        token, co_await folly::coro::co_current_cancellation_token);
    co_await folly::coro::co_withCancellation(token, writer_->FinishAsync());
    writer_.reset();
    finished_ = true;
}

void
IndexFileTarget::Commit() {
    AssertInfo(
        finished_, "Staging file '{}' must be finished before commit", path);
    committed_ = retain_on_success;
}

void
IndexFileTarget::Cleanup() noexcept {
    if (committed_) {
        return;
    }
    const bool owns_file = Prepared();
    writer_.reset();
    finished_ = false;
    if (owns_file) {
        ::unlink(path.c_str());
    }
}

}  // namespace milvus::storage
