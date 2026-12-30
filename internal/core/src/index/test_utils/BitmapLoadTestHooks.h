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
#include <memory>

#include "index/scalar/bitmap/BitmapIndexReader.h"

namespace milvus::index::test {

// Slot creation is synchronous. The frozen writer may run on an I/O thread.
using BitmapTestSlot =
    cachinglayer::CacheSlot<BitmapPostingStorage<int64_t, roaring::Roaring>>;
extern thread_local std::weak_ptr<BitmapTestSlot> last_bitmap_slot;
extern std::atomic<size_t> last_frozen_writer_capacity;

}  // namespace milvus::index::test
