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

#include <cstddef>
#include <cstdint>
#include <new>
#include <string>
#include <string_view>
#include <system_error>

#include "common/EasyAssert.h"
#include "storage/IndexEntryWriter.h"

namespace milvus::storage {

inline constexpr char kVoeMetaKey[] = "voe";
inline constexpr char kVoeVersionKey[] = "voe_version";
inline constexpr char kVoeValidityPrefix[] = "validity/";
inline constexpr char kVoeOffsetsPrefix[] = "offsets/";
inline constexpr int kVoeVersion = 1;
inline constexpr size_t kVoeCellBytes = 1 << 20;
inline constexpr size_t kVoeSliceBytes = 16 << 20;

// Depth starts at zero for each named field, including Struct children.
inline std::string
VoeStreamKey(int64_t field_id, size_t depth, bool offsets) {
    std::string key = offsets ? kVoeOffsetsPrefix : kVoeValidityPrefix;
    key += std::to_string(field_id);
    for (size_t i = 0; i < depth; ++i) {
        key += "[]";
    }
    return key;
}

inline std::string
VoeJsonKey(int64_t field_id, const std::string& column, bool offsets) {
    return VoeStreamKey(field_id, 0, offsets) + "/json" + column;
}

inline bool
IsVoeDataEntry(std::string_view name) {
    return !name.empty() && name != MILVUS_V3_META_ENTRY_NAME;
}

inline bool
IsVoeOffsets(const std::string& stream) {
    return stream.starts_with(kVoeOffsetsPrefix);
}

inline bool
IsValidVoePayloadSize(const std::string& stream,
                      size_t positions,
                      size_t bytes) {
    if (IsVoeOffsets(stream)) {
        return bytes % sizeof(int64_t) == 0 &&
               bytes / sizeof(int64_t) == positions;
    }
    return stream.starts_with(kVoeValidityPrefix) &&
           bytes == (positions + 7) / 8;
}

// Plugin diagnostics may contain key material. Preserve only the error code.
template <typename F>
auto
CallVoeCipher(const char* operation, F&& call) {
    ErrorCode code;
    try {
        return call();
    } catch (const SegcoreError& e) {
        code = e.get_error_code();
    } catch (const std::system_error& e) {
        code = e.code() == std::errc::timed_out
                   ? ErrorCode::StorageTransientError
                   : ErrorCode::StorageError;
    } catch (const std::bad_alloc&) {
        code = ErrorCode::MemAllocateFailed;
    } catch (...) {
        code = ErrorCode::StorageError;
    }
    ThrowInfo(code, "VOE cipher failed to {}", operation);
}

}  // namespace milvus::storage
