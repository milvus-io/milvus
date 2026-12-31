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

// Milvus precompiled header (Pareto-optimal Tier B) - STL + ubiquitous stable
// third-party & generated protobuf headers included across 70-85% of TUs.
// Built once via milvus_core_pch and reused across all Milvus-owned OBJECT
// targets via CMake REUSE_FROM.
//
// Keep lower-fanout heavy headers (folly/coro/*, arrow/api.h, milvus-storage/*,
// opentelemetry/*, pb/milvus.pb.h) out of the shared PCH so .gch load time
// stays small across all translation units.

// ---- STL headers ----
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <filesystem>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <set>
#include <shared_mutex>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

// ---- Core third-party headers (high fan-in after #57487 & #57624) ----
#include "fmt/core.h"
#include "glog/logging.h"
#include <folly/CancellationToken.h>
#include <folly/ExceptionWrapper.h>
#include <folly/FBVector.h>
#include <folly/ScopeGuard.h>
#include <folly/futures/Future.h>

// ---- Arrow type / CachingLayer / Generated Protobuf (>65% fan-in) ----
#include "arrow/type.h"
#include "cachinglayer/CacheSlot.h"
#include "cachinglayer/Manager.h"
#include "pb/common.pb.h"
#include "pb/schema.pb.h"
