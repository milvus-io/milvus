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

#include "segcore/SourceLocationMap.h"

#include <algorithm>
#include <limits>
#include <optional>
#include <string_view>
#include <unordered_map>

#include "common/EasyAssert.h"
#include "fmt/format.h"
#include "milvus-storage/common/config.h"

namespace milvus::segcore {

namespace {

constexpr std::string_view row_suffix = "#row=";

size_t
DecimalDigits(int64_t row) {
    size_t digits = 1;
    while (row >= 10) {
        row /= 10;
        ++digits;
    }
    return digits;
}

bool
IsPhysicalObjectUri(const std::string& uri) {
    if (!IsNoRawDataExternalUri(uri)) {
        return false;
    }
    // Explore materializes endpoint-qualified paths. Inspect the encoded
    // spelling directly so escaped or repeated separators keep their identity.
    const auto path = uri.find('/', uri.find("://") + 3);
    if (path == std::string::npos) {
        return false;
    }
    const auto bucket_end = uri.find('/', path + 1);
    return bucket_end != std::string::npos && bucket_end != path + 1 &&
           bucket_end + 1 < uri.size();
}

}  // namespace

SourceLocationMap
SourceLocationMap::Build(const Schema& schema,
                         const milvus_storage::api::ColumnGroups& groups,
                         int64_t row_count) {
    if (!schema.is_no_raw_data_mode() || row_count <= 0) {
        ThrowInfo(DataFormatBroken,
                  "source location requires no-raw-data mode and a positive "
                  "segment row count");
    }

    // Source columns are named by their mappings, generated columns by IDs.
    std::unordered_map<std::string, bool> is_source_column;
    for (auto id : schema.get_field_ids()) {
        const bool generated = schema.is_function_output(id);
        if (!generated && !schema.IsExternalDataField(id)) {
            continue;
        }
        const auto column = generated ? std::to_string(id.get())
                                      : schema.GetPhysicalColumnName(id);
        if (!is_source_column.emplace(column, !generated).second) {
            ThrowInfo(DataFormatBroken,
                      "ambiguous source location column ownership");
        }
    }

    using milvus_storage::api::ColumnGroupFile;
    const std::vector<ColumnGroupFile>* original = nullptr;
    for (size_t i = 0; i < groups.size(); ++i) {
        const auto& group = groups[i];
        if (!group || group->columns.empty()) {
            ThrowInfo(DataFormatBroken,
                      "invalid column group {} for source location",
                      i);
        }
        std::optional<bool> is_source_group;
        for (const auto& column : group->columns) {
            const auto owner = is_source_column.find(column);
            if (owner == is_source_column.end() ||
                (is_source_group && *is_source_group != owner->second)) {
                ThrowInfo(DataFormatBroken,
                          "mixed or unknown ownership in source location "
                          "column group {}",
                          i);
            }
            is_source_group = owner->second;
        }
        if (!is_source_group.value_or(false)) {
            continue;
        }
        if (group->format != LOON_FORMAT_PARQUET) {
            ThrowInfo(DataFormatBroken,
                      "source location column group {} must be Parquet",
                      i);
        }
        if (!original) {
            original = &group->files;
            continue;
        }
        if (!std::equal(original->begin(),
                        original->end(),
                        group->files.begin(),
                        group->files.end(),
                        [](const auto& lhs, const auto& rhs) {
                            return lhs.path == rhs.path &&
                                   lhs.start_index == rhs.start_index &&
                                   lhs.end_index == rhs.end_index;
                        })) {
            ThrowInfo(DataFormatBroken,
                      "source location column group {} has a different ordered "
                      "fragment sequence",
                      i);
        }
    }
    if (!original) {
        ThrowInfo(DataFormatBroken,
                  "source location manifest has no original column group");
    }

    SourceLocationMap map;
    map.fragments_.reserve(original->size());
    int64_t segment_end = 0;
    for (size_t i = 0; i < original->size(); ++i) {
        const auto& file = (*original)[i];
        if (file.start_index < 0 || file.start_index >= file.end_index) {
            ThrowInfo(DataFormatBroken,
                      "invalid source location fragment {} row range",
                      i);
        }
        const auto length = file.end_index - file.start_index;
        if (segment_end > std::numeric_limits<int64_t>::max() - length) {
            ThrowInfo(DataFormatBroken,
                      "source location fragment {} overflows segment offsets",
                      i);
        }
        const auto suffix_bytes =
            row_suffix.size() + DecimalDigits(file.end_index - 1);
        if (file.path.size() > SOURCE_LOCATION_MAX_LENGTH - suffix_bytes) {
            ThrowInfo(
                DataFormatBroken,
                "source location fragment {} exceeds the {}-byte field limit",
                i,
                SOURCE_LOCATION_MAX_LENGTH);
        }
        if (!IsPhysicalObjectUri(file.path)) {
            ThrowInfo(DataFormatBroken,
                      "invalid physical URI for source location fragment {}",
                      i);
        }
        const auto segment_begin = segment_end;
        segment_end += length;
        map.fragments_.push_back(
            {segment_begin, segment_end, file.start_index, file.path});
        map.uri_bytes_ += file.path.size();
        map.max_location_bytes_ =
            std::max(map.max_location_bytes_, file.path.size() + suffix_bytes);
    }
    if (segment_end != row_count) {
        ThrowInfo(DataFormatBroken,
                  "source location fragments cover {} rows but segment has {}",
                  segment_end,
                  row_count);
    }
    return map;
}

std::vector<std::string>
SourceLocationMap::Resolve(const int64_t* offsets,
                           int64_t count,
                           size_t max_bytes,
                           const folly::CancellationToken& cancel_token) const {
    if (count < 0 || (count != 0 && offsets == nullptr)) {
        ThrowInfo(UnexpectedError, "invalid source location offset batch");
    }
    const auto find_fragment = [&](int64_t offset) -> const Fragment& {
        const auto it = std::upper_bound(fragments_.begin(),
                                         fragments_.end(),
                                         offset,
                                         [](auto row, const auto& fragment) {
                                             return row < fragment.segment_end;
                                         });
        if (it == fragments_.end() || offset < it->segment_begin) {
            ThrowInfo(OutOfRange,
                      "source location offset {} is out of range",
                      offset);
        }
        return *it;
    };
    const auto file_row = [](const Fragment& fragment, int64_t offset) {
        return fragment.file_begin + (offset - fragment.segment_begin);
    };
    const auto check_cancelled = [&cancel_token](int64_t row) {
        if (row % 1024 == 0 && cancel_token.isCancellationRequested()) {
            ThrowInfo(FollyCancel, "source location resolution cancelled");
        }
    };

    // Preflight before constructing any locator strings. A second lookup
    // keeps the budget check from allocating a per-offset working array.
    size_t bytes = 0;
    for (int64_t i = 0; i < count; ++i) {
        check_cancelled(i);
        const auto& fragment = find_fragment(offsets[i]);
        const auto size = fragment.uri.size() + row_suffix.size() +
                          DecimalDigits(file_row(fragment, offsets[i]));
        if (size > max_bytes - bytes) {
            ThrowInfo(InvalidParameter,
                      "source location batch exceeds the {}-byte limit",
                      max_bytes);
        }
        bytes += size;
    }

    std::vector<std::string> locations;
    locations.reserve(static_cast<size_t>(count));
    for (int64_t i = 0; i < count; ++i) {
        check_cancelled(i);
        const auto& fragment = find_fragment(offsets[i]);
        locations.push_back(fmt::format("{}{}{}",
                                        fragment.uri,
                                        row_suffix,
                                        file_row(fragment, offsets[i])));
    }
    return locations;
}

size_t
SourceLocationMap::MaxLocationBytes() const {
    return max_location_bytes_;
}

size_t
SourceLocationMap::MemoryUsage() const {
    return sizeof(*this) + fragments_.capacity() * sizeof(Fragment) +
           uri_bytes_;
}

size_t
SourceLocationMap::FragmentCount() const {
    return fragments_.size();
}

}  // namespace milvus::segcore
