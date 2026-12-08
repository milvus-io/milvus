// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <thread>
#include <utility>

#include "arrow/filesystem/filesystem.h"
#include "arrow/io/interfaces.h"
#include "folly/ScopeGuard.h"
#include "milvus-storage/filesystem/fs.h"

namespace milvus::storage::test {

// Count actual worker reader lifetimes, including readers still opening or
// unwinding. Caller-thread metadata reads are deliberately excluded.
struct WorkerReadState {
    std::thread::id caller = std::this_thread::get_id();
    std::atomic<size_t> opened{0};
    std::atomic<size_t> active{0};
    std::function<arrow::Status(int64_t, int64_t)> before_read;
};

class TrackedInputFile : public arrow::io::RandomAccessFile {
 public:
    TrackedInputFile(std::shared_ptr<arrow::io::RandomAccessFile> file,
                     std::shared_ptr<WorkerReadState> state)
        : file_(std::move(file)), state_(std::move(state)) {
    }

    ~TrackedInputFile() override {
        (void)file_->Close();
        --state_->active;
    }

    arrow::Status
    Close() override {
        return file_->Close();
    }

    bool
    closed() const override {
        return file_->closed();
    }

    arrow::Result<int64_t>
    Tell() const override {
        return file_->Tell();
    }

    arrow::Status
    Seek(int64_t position) override {
        return file_->Seek(position);
    }

    arrow::Result<int64_t>
    GetSize() override {
        return file_->GetSize();
    }

    arrow::Result<int64_t>
    Read(int64_t nbytes, void* out) override {
        return file_->Read(nbytes, out);
    }

    arrow::Result<std::shared_ptr<arrow::Buffer>>
    Read(int64_t nbytes) override {
        return file_->Read(nbytes);
    }

    arrow::Result<int64_t>
    ReadAt(int64_t position, int64_t nbytes, void* out) override {
        if (state_->before_read) {
            ARROW_RETURN_NOT_OK(state_->before_read(position, nbytes));
        }
        return file_->ReadAt(position, nbytes, out);
    }

    arrow::Result<std::shared_ptr<arrow::Buffer>>
    ReadAt(int64_t position, int64_t nbytes) override {
        if (state_->before_read) {
            ARROW_RETURN_NOT_OK(state_->before_read(position, nbytes));
        }
        return file_->ReadAt(position, nbytes);
    }

 private:
    std::shared_ptr<arrow::io::RandomAccessFile> file_;
    std::shared_ptr<WorkerReadState> state_;
};

class TrackingFileSystem : public arrow::fs::SubTreeFileSystem {
 public:
    TrackingFileSystem(milvus_storage::ArrowFileSystemPtr fs,
                       std::shared_ptr<WorkerReadState> state)
        : SubTreeFileSystem("", std::move(fs)), state_(std::move(state)) {
    }

    using SubTreeFileSystem::OpenInputFile;

    arrow::Result<std::shared_ptr<arrow::io::RandomAccessFile>>
    OpenInputFile(const std::string& path) override {
        if (std::this_thread::get_id() == state_->caller) {
            return SubTreeFileSystem::OpenInputFile(path);
        }
        ++state_->opened;
        ++state_->active;
        auto failed_open = folly::makeGuard([&] { --state_->active; });
        ARROW_ASSIGN_OR_RAISE(auto file,
                              SubTreeFileSystem::OpenInputFile(path));
        std::shared_ptr<arrow::io::RandomAccessFile> tracked =
            std::make_shared<TrackedInputFile>(std::move(file), state_);
        failed_open.dismiss();
        return tracked;
    }

 private:
    std::shared_ptr<WorkerReadState> state_;
};

}  // namespace milvus::storage::test
