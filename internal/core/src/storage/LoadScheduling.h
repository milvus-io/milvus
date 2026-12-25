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

#pragma once

#include <memory>
#include <utility>

#include "folly/executors/CPUThreadPoolExecutor.h"

namespace milvus::storage {

// Keep the 3.0 pools independent. Each orders pending work by class and sequence.
[[nodiscard]] std::unique_ptr<folly::CPUThreadPoolExecutor>
MakeLoadPriorityExecutor(std::pair<size_t, size_t> threads,
                         std::shared_ptr<folly::ThreadFactory> thread_factory);

// For fixed-size pools from MakeLoadPriorityExecutor({n, n}, ...).
// Callers serialize resizes and handle disabling the pool separately.
void
ResizeFixedLoadExecutor(folly::CPUThreadPoolExecutor& executor, size_t count);

}  // namespace milvus::storage
