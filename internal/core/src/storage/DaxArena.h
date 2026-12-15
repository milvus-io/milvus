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
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.
#pragma once

#include <cstddef>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <string>

namespace milvus::storage {

class DaxAllocation;
class DaxArenaTestPeer;

// Ephemeral, process-local allocation over one Device DAX mapping. This owns
// the device lock as well as the mapping; allocations keep both alive.
class DaxArena : public std::enable_shared_from_this<DaxArena> {
 public:
    static constexpr size_t kChunkAlignment = 4096;

    static std::shared_ptr<DaxArena>
    Open(const std::string& device_path);

    ~DaxArena();
    DaxArena(const DaxArena&) = delete;
    DaxArena&
    operator=(const DaxArena&) = delete;

    std::shared_ptr<DaxAllocation>
    Allocate(size_t bytes);

    size_t
    Capacity() const {
        return capacity_;
    }

    size_t
    ReservedBytes() const;

 private:
    friend class DaxAllocation;
    friend class DaxArenaTestPeer;

    struct Range {
        size_t offset;
        size_t size;
        bool used;
    };
    using Ranges = std::list<Range>;

    DaxArena() = default;

    void
    Release(Ranges::iterator range) noexcept;

    int device_fd_{-1};
    int lock_fd_{-1};
    char* data_{nullptr};
    size_t capacity_{0};
    size_t reserved_bytes_{0};
    mutable std::mutex mutex_;
    // Keep an entry for allocated ranges too: release/coalescing never needs
    // to allocate metadata while unwinding a failed load.
    Ranges ranges_;
};

class DaxAllocation {
 public:
    ~DaxAllocation();
    DaxAllocation(const DaxAllocation&) = delete;
    DaxAllocation&
    operator=(const DaxAllocation&) = delete;

    char*
    Data() const {
        return arena_->data_ + range_->offset;
    }

    size_t
    Size() const {
        return range_->size;
    }

 private:
    friend class DaxArena;
    DaxAllocation(std::shared_ptr<DaxArena> arena,
                  DaxArena::Ranges::iterator range)
        : arena_(std::move(arena)), range_(range) {
    }

    std::shared_ptr<DaxArena> arena_;
    DaxArena::Ranges::iterator range_;
    bool committed_{false};
};

}  // namespace milvus::storage
