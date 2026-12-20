// Copyright (C) 2019-2020 Zilliz. All rights reserved.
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
#include <memory>
#include <optional>
#include <sys/mman.h>

#ifndef MAP_POPULATE
#define MAP_POPULATE 0
#endif
#include <sys/types.h>
#include <unistd.h>
#include <cstddef>
#include <string>
#include <utility>
#include "common/EasyAssert.h"
#include "storage/FileWriter.h"
#include "common/ChunkWritePlan.h"

namespace milvus {
class ChunkTarget {
 public:
    static constexpr size_t ALIGNED_SIZE = 4096;  // 4KB

    virtual ~ChunkTarget() = default;

    /**
     * @brief write data to the target at the current position
     * @param data the data to write
     * @param size the size of the data to write
     */
    virtual void
    write(const void* data, size_t size) = 0;

    // Stable sources may be borrowed by a planning target. Their owners must
    // stay alive until release has completed all writes.
    virtual void
    write_view(const void* data, size_t size) {
        write(data, size);
    }

    virtual void
    keep_alive(std::shared_ptr<const void>) {
    }

    virtual void
    write_zeros(size_t size);

    virtual void
    write_booleans(const uint8_t* bits, size_t offset, size_t count);

    /**
     * @brief finish writing and return the data pointer to the caller
     * @note owning targets retain fallback cleanup until TransferOwnership()
     *       is called after the caller has installed its own owner
     * @note no write() should be called after release()
     * @return the data pointer
     */
    virtual char*
    release() = 0;

    /**
     * @brief get the current position of the target
     * @return the current position
     */
    virtual size_t
    tell() = 0;
};

enum class MmapChunkWritebackMode {
    Disabled,
    FdatasyncOnFinish,
};

struct ChunkWriteContext {
    folly::CancellationToken token;
    std::optional<storage::LoadOrder> order;
    // Scheduling and open must agree even if configuration changes mid-load.
    storage::AsyncFileIO::Backend backend = storage::AsyncFileIO::GetBackend();
};

class MmapChunkTarget : public ChunkTarget {
 public:
    explicit MmapChunkTarget(std::string file_path,
                             bool populate,
                             size_t cap,
                             storage::io::Priority io_prio,
                             MmapChunkWritebackMode writeback_mode =
                                 MmapChunkWritebackMode::Disabled,
                             const ChunkWriteContext& context = {})
        : MmapChunkTarget(std::move(file_path), populate, cap, context.token) {
        file_writer_ =
            std::make_unique<storage::PositionedFileWriter>(file_path_,
                                                            cap_,
                                                            io_prio,
                                                            std::nullopt,
                                                            context.order,
                                                            context.backend);
        if (writeback_mode == MmapChunkWritebackMode::FdatasyncOnFinish) {
            file_writer_->SetFdatasyncOnFinish();
        }
    }

    static folly::coro::Task<std::shared_ptr<MmapChunkTarget>>
    CreateAsync(std::string file_path,
                bool populate,
                size_t cap,
                storage::io::Priority io_prio,
                MmapChunkWritebackMode writeback_mode,
                ChunkWriteContext context);

    ~MmapChunkTarget() override;

    void
    write(const void* data, size_t size) override;

    void
    write_view(const void* data, size_t size) override;
    void
    keep_alive(std::shared_ptr<const void> owner) override;
    void
    write_zeros(size_t size) override;
    void
    write_booleans(const uint8_t* bits, size_t offset, size_t count) override;

    char*
    release() override;

    [[nodiscard]] folly::coro::Task<char*>
    releaseAsync();

    // Disarm fallback cleanup after ChunkMmapGuard owns the mapping and path.
    void
    TransferOwnership() noexcept;

    size_t
    tell() override;

 private:
    friend class ArrayChunkWriter;
    friend class ChunkBitmap;
    friend class ChunkWritePlanTestAccessor;

    MmapChunkTarget(std::string file_path,
                    bool populate,
                    size_t cap,
                    folly::CancellationToken token)
        : token_(std::move(token)),
          file_path_(std::move(file_path)),
          cap_(cap),
          populate_(populate) {
    }

    // Borrows the prepared ARRAY writer, retained by keep_alive().
    void
    write_array_payload(const ArrayChunkWriter& writer, size_t size);

    void
    CheckWrite(size_t size) const;

    std::unique_ptr<storage::PositionedFileWriter> file_writer_{nullptr};
    folly::CancellationToken token_;
    std::optional<ChunkWritePlan> plan_{std::in_place};
    std::string file_path_{};
    size_t cap_{0};
    bool populate_{false};
    char* mapped_data_{nullptr};
};

class MemChunkTarget : public ChunkTarget {
 public:
    explicit MemChunkTarget(size_t cap, bool populate = true) : cap_(cap) {
        auto mmap_flag = MAP_PRIVATE | MAP_ANON;
        if (populate) {
            mmap_flag |= MAP_POPULATE;
        }
        auto m = mmap(nullptr, cap, PROT_READ | PROT_WRITE, mmap_flag, -1, 0);
        if (m == MAP_FAILED) {
            ThrowInfo(ErrorCode::MmapError,
                      "failed to map: {}, map_size={}",
                      strerror(errno),
                      cap_);
        }
        data_ = reinterpret_cast<char*>(m);
    }

    ~MemChunkTarget() override;

    MemChunkTarget(const MemChunkTarget&) = delete;
    MemChunkTarget&
    operator=(const MemChunkTarget&) = delete;

    void
    write(const void* data, size_t size) override;

    char*
    release() override;

    // Disarm fallback cleanup only after ChunkMmapGuard owns the mapping.
    void
    TransferOwnership() noexcept;

    size_t
    tell() override;

 private:
    char* data_{nullptr};
    size_t cap_;
    size_t size_ = 0;
};

}  // namespace milvus
