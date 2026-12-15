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

#include <sys/mman.h>

#include "common/EasyAssert.h"
#include "storage/DaxArena.h"
#include "storage/MmapManager.h"

namespace milvus::storage {

// Test-only backing. There is deliberately no file/anonymous fallback in the
// production factory; real Device DAX mmap is covered by opt-in device tests.
class DaxArenaTestPeer {
 public:
    static void
    SetWritable(const std::shared_ptr<DaxArena>& arena, bool writable) {
        AssertInfo(mprotect(arena->data_,
                            arena->capacity_,
                            PROT_READ | (writable ? PROT_WRITE : 0)) == 0,
                   "test arena protection failed");
    }

    // Tests must restore the previous arena after all load tasks have drained.
    static std::shared_ptr<DaxArena>
    ExchangeGlobal(std::shared_ptr<DaxArena> arena) {
        auto& manager = MmapManager::GetInstance();
        std::lock_guard<std::mutex> lock(manager.init_mutex_);
        manager.dax_arena_.swap(arena);
        return arena;
    }

    static std::shared_ptr<DaxArena>
    Create(size_t capacity) {
        auto arena = std::shared_ptr<DaxArena>(new DaxArena());
        auto mapping = mmap(nullptr,
                            capacity,
                            PROT_READ | PROT_WRITE,
                            MAP_PRIVATE | MAP_ANONYMOUS,
                            -1,
                            0);
        AssertInfo(mapping != MAP_FAILED, "test mapping failed");
        arena->data_ = static_cast<char*>(mapping);
        arena->capacity_ = capacity;
        arena->ranges_.push_back({0, capacity, false});
        return arena;
    }

    static bool
    Contains(const std::shared_ptr<DaxArena>& arena,
             const void* data,
             size_t size) {
        const auto ptr = reinterpret_cast<uintptr_t>(data);
        const auto base = reinterpret_cast<uintptr_t>(arena->data_);
        return ptr >= base && ptr - base <= arena->capacity_ &&
               size <= arena->capacity_ - (ptr - base);
    }
};

}  // namespace milvus::storage
