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

#include "storage/IndexEntryFormat.h"
#include <charconv>
#include <algorithm>
#include <limits>
#include "common/Utils.h"
#include "common/FastMem.h"
#include "rapidjson/document.h"
#include "storage/JsonParser.h"
#include "storage/Crc32cUtil.h"
#include "storage/EntryStreamUtils.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/WithCancellation.h"

namespace milvus::storage {

const EntryMeta&
IndexEntryDirectory::At(std::string_view name) const {
    const auto it =
        std::lower_bound(entries_.begin(),
                         entries_.end(),
                         name,
                         [](const auto& entry, std::string_view key) {
                             return entry.name < key;
                         });
    if (it == entries_.end() || it->name != name) {
        ThrowInfo(ErrorCode::DataFormatBroken, "Entry not found: {}", name);
    }
    return *it;
}

namespace {
using DirectoryJsonPool = rapidjson::MemoryPoolAllocator<detail::JsonAllocator>;
using DirectoryJson = rapidjson::GenericDocument<rapidjson::UTF8<>,
                                                 DirectoryJsonPool,
                                                 detail::JsonAllocator>;
using DirectoryValue = DirectoryJson::ValueType;

// nlohmann keeps the last duplicate object field; preserve that lookup rule.
const DirectoryValue*
FindDirectoryMember(const DirectoryValue& value, std::string_view name) {
    if (!value.IsObject())
        ThrowInfo(DataFormatBroken, "packed directory value must be an object");
    for (auto it = value.MemberEnd(); it != value.MemberBegin();) {
        --it;
        if (std::string_view(it->name.GetString(),
                             it->name.GetStringLength()) == name)
            return &it->value;
    }
    return nullptr;
}
const DirectoryValue&
DirectoryMember(const DirectoryValue& value, std::string_view name) {
    const auto* member = FindDirectoryMember(value, name);
    if (!member)
        ThrowInfo(DataFormatBroken, "packed directory is missing {}", name);
    return *member;
}
std::string_view
DirectoryString(const DirectoryValue& value) {
    if (!value.IsString())
        ThrowInfo(DataFormatBroken, "packed directory value must be a string");
    return {value.GetString(), value.GetStringLength()};
}
// Preserve representable numeric conversions, without undefined out-of-range float casts.
uint64_t
DirectoryUnsigned(const DirectoryValue& value) {
    if (value.IsUint64())
        return value.GetUint64();
    if (value.IsInt64())
        return static_cast<uint64_t>(value.GetInt64());
    if (value.IsDouble() && value.GetDouble() > -1.0 &&
        value.GetDouble() < 0x1p64)
        return static_cast<uint64_t>(value.GetDouble());
    ThrowInfo(DataFormatBroken,
              "packed directory value is not representable as uint64");
}

// Estimate copied storage while the parsed input is still borrowed; no output allocation.
size_t
DirectoryStorageBytes(const DirectoryValue& json,
                      const folly::CancellationToken& token) {
    size_t bytes = 0;
    const auto add = [&](size_t count, size_t width = 1) {
        if (count > (static_cast<size_t>(INT64_MAX) - bytes) / width)
            ThrowInfo(InsufficientResource,
                      "packed directory owners exceed resource limits");
        bytes += count * width;
    };
    const auto* edek = FindDirectoryMember(json, "__edek__");
    if (edek)
        add(DirectoryString(*edek).size() + 1);
    const auto& entries = DirectoryMember(json, "entries");
    if (!entries.IsArray())
        ThrowInfo(DataFormatBroken,
                  "Packed directory entries must be an array");
    add(entries.Size(), sizeof(EntryMeta));
    for (const auto& entry : entries.GetArray()) {
        ThrowIfCancelled(token, "plan packed directory storage");
        add(DirectoryString(DirectoryMember(entry, "name")).size() + 1);
        if (edek) {
            const auto& slices = DirectoryMember(entry, "slices");
            if (!slices.IsArray())
                ThrowInfo(DataFormatBroken,
                          "Encrypted slices must be an array");
            add(slices.Size(), sizeof(EncryptedSliceSource));
        }
    }
    return bytes;
}

// Keep range validation and buffer ownership identical across both input methods.
template <bool Async>
folly::coro::Task<
    std::pair<IndexEntryDirectory, std::optional<IndexFileEncryption>>>
ReadIndexEntryDirectoryImpl(std::shared_ptr<milvus::InputStream> input,
                            int64_t file_size,
                            folly::CancellationToken token,
                            std::pmr::memory_resource& scratch,
                            std::function<void(size_t)> reserve_storage) {
    if constexpr (Async)
        token = folly::cancellation_token_merge(
            token, co_await folly::coro::co_current_cancellation_token);
    const auto read = [&](void* output,
                          size_t offset,
                          size_t size) -> folly::coro::Task<size_t> {
        ThrowIfCancelled(token, "read packed directory range");
        if constexpr (Async)
            co_return co_await folly::coro::co_withCancellation(
                folly::CancellationToken{},
                input->ReadAtAsync(output, offset, size));
        else
            co_return input->ReadAt(output, offset, size);
    };
    ThrowIfCancelled(token, "IndexEntryReader::ReadFooterAndDirectory");
    if (!(file_size >= MILVUS_V3_MAGIC_SIZE + MILVUS_V3_FOOTER_SIZE)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "V3 index file is too small: {}",
                  file_size);
    }
    size_t tail_size =
        std::min(static_cast<size_t>(file_size), kIndexEntryTailReadBytes);
    size_t tail_offset = file_size - tail_size;

    std::pmr::vector<uint8_t> tail_data(tail_size, &scratch);
    size_t bytes_read = co_await read(tail_data.data(), tail_offset, tail_size);
    ThrowIfCancelled(token, "IndexEntryReader::ReadFooterAndDirectory");
    if (!(bytes_read == tail_size)) {
        ThrowInfo(ErrorCode::FileReadFailed, "Failed to read file tail");
    }

    const auto dir_size = IndexEntryDirectorySize(
        std::span(tail_data).last(MILVUS_V3_FOOTER_SIZE), file_size);

    // Check if the directory itself needs a second read. The meta entry is
    // loaded separately by Open() and is not needed for directory parsing.
    size_t needed = static_cast<size_t>(dir_size) + MILVUS_V3_FOOTER_SIZE;
    size_t available_before_footer = tail_size - MILVUS_V3_FOOTER_SIZE;

    if (static_cast<size_t>(dir_size) > available_before_footer) {
        size_t new_tail_size = needed;
        size_t new_tail_offset = file_size - new_tail_size;

        std::pmr::vector<uint8_t> full_tail_data(new_tail_size, &scratch);
        size_t need_more = new_tail_size - tail_size;

        size_t additional_read =
            co_await read(full_tail_data.data(), new_tail_offset, need_more);
        ThrowIfCancelled(token, "IndexEntryReader::ReadFooterAndDirectory");
        if (!(additional_read == need_more)) {
            ThrowInfo(ErrorCode::FileReadFailed,
                      "Failed to read additional directory data");
        }

        milvus::fastmem::FastMemcpy(
            full_tail_data.data() + need_more, tail_data.data(), tail_size);

        tail_data = std::move(full_tail_data);
        tail_size = new_tail_size;
    }

    co_return ParseIndexEntryDirectory(
        std::span(tail_data).subspan(
            tail_size - MILVUS_V3_FOOTER_SIZE - dir_size, dir_size),
        file_size,
        scratch,
        token,
        std::move(reserve_storage));
}
}  // namespace

std::pair<IndexEntryDirectory, std::optional<IndexFileEncryption>>
ReadIndexEntryDirectory(const std::shared_ptr<milvus::InputStream>& input,
                        int64_t file_size,
                        const folly::CancellationToken& token,
                        std::pmr::memory_resource& scratch,
                        std::function<void(size_t)> reserve_storage) {
    return folly::coro::blockingWait(ReadIndexEntryDirectoryImpl<false>(
        input, file_size, token, scratch, std::move(reserve_storage)));
}

folly::coro::Task<
    std::pair<IndexEntryDirectory, std::optional<IndexFileEncryption>>>
ReadIndexEntryDirectoryAsync(std::shared_ptr<milvus::InputStream> input,
                             int64_t file_size,
                             folly::CancellationToken token,
                             std::pmr::memory_resource& scratch,
                             std::function<void(size_t)> reserve_storage) {
    return ReadIndexEntryDirectoryImpl<true>(std::move(input),
                                             file_size,
                                             std::move(token),
                                             scratch,
                                             std::move(reserve_storage));
}

size_t
IndexEntryDirectorySize(std::span<const uint8_t> footer, int64_t file_size) {
    if (!(file_size >= MILVUS_V3_MAGIC_SIZE + MILVUS_V3_FOOTER_SIZE)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "V3 index file is too small: {}",
                  file_size);
    }
    if (!(footer.size() == MILVUS_V3_FOOTER_SIZE)) {
        ThrowInfo(ErrorCode::DataFormatBroken, "Invalid V3 footer size");
    }
    uint16_t version;
    uint32_t meta_entry_size;
    uint32_t dir_size;

    milvus::fastmem::FastMemcpy(&version, footer.data() + 0, sizeof(uint16_t));
    milvus::fastmem::FastMemcpy(
        &meta_entry_size, footer.data() + 24, sizeof(uint32_t));
    milvus::fastmem::FastMemcpy(
        &dir_size, footer.data() + 28, sizeof(uint32_t));

    if (!(version == MILVUS_V3_FORMAT_VERSION)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "Unsupported V3 format version: {}",
                  version);
    }
    if (!(dir_size > 0)) {
        ThrowInfo(ErrorCode::DataFormatBroken, "Directory table size is zero");
    }
    if (!(static_cast<size_t>(dir_size) + meta_entry_size +
              MILVUS_V3_FOOTER_SIZE + MILVUS_V3_MAGIC_SIZE <=
          static_cast<size_t>(file_size))) {
        ThrowInfo(
            ErrorCode::DataFormatBroken,
            "Directory table + meta entry + footer size exceeds file size");
    }

    return dir_size;
}

std::pair<IndexEntryDirectory, std::optional<IndexFileEncryption>>
ParseIndexEntryDirectory(std::span<const uint8_t> bytes,
                         int64_t file_size,
                         std::pmr::memory_resource& scratch,
                         const folly::CancellationToken& token,
                         std::function<void(size_t)> reserve_storage) {
    ThrowIfCancelled(token, "parse packed directory");
    if (!(file_size >= MILVUS_V3_MAGIC_SIZE + MILVUS_V3_FOOTER_SIZE)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "V3 index file is too small: {}",
                  file_size);
    }
    if (bytes.size() > static_cast<size_t>(file_size - MILVUS_V3_MAGIC_SIZE -
                                           MILVUS_V3_FOOTER_SIZE)) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "Invalid packed directory size {}",
                  bytes.size());
    }
    if (bytes.size() > UINT32_MAX)
        ThrowInfo(DataFormatBroken,
                  "packed directory exceeds its uint32 format extent");
    detail::JsonAllocator allocator(&scratch);
    DirectoryJsonPool pool(4096, &allocator);
    DirectoryJson json(&pool, 256, &allocator);
    auto populate = [&](auto& handler) {
        detail::ReadJson(bytes, scratch, token, handler);
        return true;
    };
    json.Populate(populate);
    if (reserve_storage)
        reserve_storage(DirectoryStorageBytes(json, token));
    ThrowIfCancelled(token, "construct packed directory");
    IndexEntryDirectory directory;
    std::optional<IndexFileEncryption> encryption;
    size_t slice_size = 0;
    if (const auto* edek = FindDirectoryMember(json, "__edek__")) {
        const auto ez_id_text =
            DirectoryString(DirectoryMember(json, "__ez_id__"));
        int64_t ez_id;
        const auto result = std::from_chars(
            ez_id_text.data(), ez_id_text.data() + ez_id_text.size(), ez_id);
        if (result.ec != std::errc{} ||
            result.ptr != ez_id_text.data() + ez_id_text.size()) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "Invalid packed encryption zone id");
        }
        encryption =
            IndexFileEncryption{std::string(DirectoryString(*edek)), ez_id};
        slice_size = DirectoryUnsigned(DirectoryMember(json, "slice_size"));
        if (!(IsStreamSliceSizeAligned(slice_size))) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "Encrypted entry slice_size must be {}-byte aligned, "
                      "got {}",
                      kStreamSliceAlignment,
                      slice_size);
        }
    }
    const auto max_offset =
        static_cast<uint64_t>(file_size - MILVUS_V3_MAGIC_SIZE -
                              MILVUS_V3_FOOTER_SIZE - bytes.size());
    const auto& entries = DirectoryMember(json, "entries");
    if (!entries.IsArray()) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "Packed directory entries must be an array");
    }
    directory.entries_.reserve(entries.Size());
    for (const auto& value : entries.GetArray()) {
        ThrowIfCancelled(token, "parse packed directory entries");
        EntryMeta entry;
        entry.name =
            std::string(DirectoryString(DirectoryMember(value, "name")));
        const auto crc = DirectoryString(DirectoryMember(value, "crc32"));
        if (crc.size() != 8)
            ThrowInfo(DataFormatBroken,
                      "packed entry CRC must contain eight hex digits");
        entry.expected_crc = Crc32cFromHex(std::string(crc));
        if (encryption) {
            entry.plaintext_size =
                DirectoryUnsigned(DirectoryMember(value, "original_size"));
            EncryptedEntrySource source;
            const auto& slices = DirectoryMember(value, "slices");
            if (!slices.IsArray()) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Encrypted slices must be an array");
            }
            source.slices.reserve(slices.Size());
            size_t plaintext_offset = 0;
            for (const auto& slice : slices.GetArray()) {
                ThrowIfCancelled(token, "parse encrypted directory slices");
                const auto offset =
                    DirectoryUnsigned(DirectoryMember(slice, "offset"));
                const auto size =
                    DirectoryUnsigned(DirectoryMember(slice, "size"));
                if (plaintext_offset >= entry.plaintext_size) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "Encrypted slice exceeds original entry size {}",
                              entry.plaintext_size);
                }
                if (!(size > 0 && offset <= max_offset &&
                      size <= max_offset - offset)) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "Encrypted entry '{}' has an empty or "
                              "out-of-bounds range",
                              entry.name);
                }
                const auto plaintext_bytes = std::min(
                    slice_size, entry.plaintext_size - plaintext_offset);
                source.slices.push_back({MILVUS_V3_MAGIC_SIZE + offset,
                                         size,
                                         plaintext_offset,
                                         plaintext_bytes});
                plaintext_offset += plaintext_bytes;
            }
            if (plaintext_offset != entry.plaintext_size) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Encrypted slices cover {} bytes, expected {}",
                          plaintext_offset,
                          entry.plaintext_size);
            }
            entry.source = std::move(source);
        } else {
            const auto offset =
                DirectoryUnsigned(DirectoryMember(value, "offset"));
            entry.plaintext_size =
                DirectoryUnsigned(DirectoryMember(value, "size"));
            if (!(offset <= max_offset &&
                  entry.plaintext_size <= max_offset - offset)) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Entry '{}' range exceeds packed file",
                          entry.name);
            }
            entry.source = PlainEntrySource{MILVUS_V3_MAGIC_SIZE + offset};
        }
        directory.entries_.push_back(std::move(entry));
    }
    std::sort(directory.entries_.begin(),
              directory.entries_.end(),
              [](const auto& a, const auto& b) { return a.name < b.name; });
    if (!(std::adjacent_find(directory.entries_.begin(),
                             directory.entries_.end(),
                             [](const auto& a, const auto& b) {
                                 return a.name == b.name;
                             }) == directory.entries_.end())) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "Duplicate entries in V3 directory");
    }
    ThrowIfCancelled(token, "parse packed directory");
    return {std::move(directory), std::move(encryption)};
}
}  // namespace milvus::storage
