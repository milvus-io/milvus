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

#include <functional>
#include <memory>

#include "common/Types.h"
#include "storage/artifact/LoadOptions.h"

namespace milvus {

class ChunkStorage;

namespace segcore {

using ChunkedColumnResolver = std::function<std::shared_ptr<ChunkStorage>()>;

// Binds the searching read-state's vector column on the calling search thread
// so shared MRL index handles never capture a raw segment pointer across
// read-state forks.
class ScopedChunkedColumnBinding {
 public:
    ScopedChunkedColumnBinding(FieldId field_id,
                               std::shared_ptr<ChunkStorage> column);
    ~ScopedChunkedColumnBinding();

    ScopedChunkedColumnBinding(const ScopedChunkedColumnBinding&) = delete;
    ScopedChunkedColumnBinding&
    operator=(const ScopedChunkedColumnBinding&) = delete;

    static std::shared_ptr<ChunkStorage>
    Current(FieldId field_id);

 private:
    struct Frame {
        FieldId field_id;
        std::shared_ptr<ChunkStorage> column;
        const Frame* prev;
    };

    static thread_local const Frame* current_;
    Frame frame_;
};

// Creates logical-row data views whose chunk pins live for one search scope.
storage::VectorDataViewScope
CreateChunkedColumnDataViewScope(ChunkedColumnResolver resolve_column);

// Creates logical-row data views resolved from the active search thread's
// ScopedChunkedColumnBinding for `field_id`.
storage::VectorDataViewScope
CreateScopedChunkedColumnDataViewScope(FieldId field_id);

}  // namespace segcore
}  // namespace milvus
