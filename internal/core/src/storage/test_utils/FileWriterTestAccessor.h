// Copyright (C) 2019-2025 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#pragma once

#include <functional>
#include <unistd.h>
#include <utility>

#include "common/ChunkTarget.h"
#include "storage/FileWriter.h"

namespace milvus::storage {

class FileWriterTestAccessor {
 public:
    static void
    SetSyncFileDataHook(MmapChunkTarget& target, std::function<void()> hook) {
        SetSyncFileDataHook(*target.file_writer_, std::move(hook));
    }

    static size_t
    BufferSize(const FileWriter& writer) {
        return writer.capacity_;
    }

    static bool
    ShouldFdatasyncOnFinish(const FileWriter& writer) {
        return writer.fdatasync_on_finish_ && !writer.file_.direct_;
    }

    static void
    SetSyncFileDataHook(FileWriter& writer, std::function<void()> hook) {
        writer.sync_file_data_hook_for_test_ = [hook = std::move(hook)] {
            hook();
            return 0;
        };
    }

    static void
    SetSyncResultHook(FileWriter& writer, std::function<int()> hook) {
        writer.sync_file_data_hook_for_test_ = std::move(hook);
    }

    static void
    InvalidateFd(FileWriter& writer, int invalid_fd = -1) {
        close(writer.file_.fd_);
        writer.file_.fd_ = invalid_fd;
    }
};

}  // namespace milvus::storage
