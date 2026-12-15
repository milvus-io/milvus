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

#include "common/DaxChunkTarget.h"

#include "common/FastMem.h"

namespace milvus {

void
DaxChunkTarget::write(const void* data, size_t size) {
    AssertInfo(!finished_ && size <= cap_ - size_,
               "invalid DAX chunk write: size={}, position={}, capacity={}",
               size,
               size_,
               cap_);
    if (size != 0) {
        fastmem::FastMemcpy(allocation_->Data() + size_, data, size);
    }
    size_ += size;
}

char*
DaxChunkTarget::release() {
    AssertInfo(!finished_ && size_ == cap_, "incomplete DAX chunk");
    finished_ = true;
    return allocation_->Data();
}

}  // namespace milvus
