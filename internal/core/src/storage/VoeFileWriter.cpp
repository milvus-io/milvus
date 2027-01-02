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

#include "storage/VoeFileWriter.h"

#include <algorithm>
#include <bit>
#include <cstring>
#include <filesystem>
#include <limits>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "common/type_c.h"
#include "milvus-storage/filesystem/fs.h"
#include "storage/Crc32cUtil.h"
#include "storage/EntryStreamUtils.h"
#include "storage/PluginLoader.h"
#include "storage/RemoteOutputStream.h"
#include "storage/StatusToErrorCode.h"
#include "storage/VoeFormat.h"

namespace milvus::storage {

static_assert(IsStreamSliceSizeAligned(kVoeSliceBytes));

static void
ValidateInputs(std::span<const VoeFileWriter::Input> streams) {
    AssertInfo(!streams.empty(), "Cannot write a VOE file without streams");
    // Check fragments in logical order without changing physical write order.
    std::vector<const VoeFileWriter::Input*> order;
    order.reserve(streams.size());
    for (const auto& input : streams) {
        order.push_back(&input);
    }
    std::sort(order.begin(), order.end(), [](const auto* a, const auto* b) {
        return std::tie(a->key, a->begin) < std::tie(b->key, b->begin);
    });
    std::string_view previous;
    int64_t next = 0;
    int64_t last_offset = 0;
    for (const auto* fragment : order) {
        const auto& input = *fragment;
        if (previous != input.key) {
            next = 0;
            last_offset = 0;
        }
        const bool offsets = IsVoeOffsets(input.key);
        const auto positions = offsets
                                   ? static_cast<int64_t>(input.offsets.size())
                                   : input.bit_count;
        const auto bytes =
            offsets ? input.offsets.size_bytes() : input.bitmap.size();
        AssertInfo(
            input.begin >= next && positions > 0 &&
                positions <= std::numeric_limits<int64_t>::max() - input.begin,
            "Invalid VOE stream {}",
            input.key);
        AssertInfo((offsets ? input.bitmap.empty() && input.bit_count == 0
                            : input.offsets.empty()) &&
                       IsValidVoePayloadSize(input.key, positions, bytes),
                   "Invalid VOE payload for stream {}",
                   input.key);
        if (offsets) {
            const auto first = input.offsets.front();
            AssertInfo(
                (input.begin != 0 || first == 0) && first >= last_offset &&
                    std::is_sorted(input.offsets.begin(), input.offsets.end()),
                "Invalid absolute VOE offsets for stream {}",
                input.key);
            last_offset = input.offsets.back();
        }
        previous = input.key;
        next = input.begin + positions;
    }
}

void
VoeFileWriter::Write(const std::shared_ptr<arrow::fs::FileSystem>& fs,
                     const std::string& path,
                     const CPluginContext* plugin,
                     std::span<const Input> streams) {
    ValidateInputs(streams);
    VoeFileWriter file(fs, path, plugin);
    size_t id = 0;
    for (const auto& input : streams) {
        auto bytes = input.bitmap;
        int64_t remaining = input.bit_count;
        int64_t per_cell = kVoeCellBytes * 8;
        if (IsVoeOffsets(input.key)) {
            bytes = {reinterpret_cast<const uint8_t*>(input.offsets.data()),
                     input.offsets.size_bytes()};
            remaining = input.offsets.size();
            per_cell = kVoeCellBytes / sizeof(int64_t);
        }
        auto begin = input.begin;
        while (remaining > 0) {
            const auto count = std::min(per_cell, remaining);
            const auto size = std::min(kVoeCellBytes, bytes.size());
            const auto entry = fmt::format("p{}", id++);
            file.WriteEntry(entry, bytes.first(size));
            file.ranges_[input.key][entry] = {begin, begin + count};
            bytes = bytes.subspan(size);
            begin += count;
            remaining -= count;
        }
    }
    file.Finish();
}

VoeFileWriter::VoeFileWriter(const std::shared_ptr<arrow::fs::FileSystem>& fs,
                             const std::string& path,
                             const CPluginContext* plugin) {
    static_assert(std::endian::native == std::endian::little);
    AssertInfo(fs != nullptr, "Missing VOE output filesystem");
    const auto parent = std::filesystem::path(path).parent_path();
    if (!parent.empty() && milvus_storage::IsLocalFileSystem(fs)) {
        const auto status = fs->CreateDir(parent.string(), true);
        if (!status.ok()) {
            ThrowInfo(ArrowStatusToErrorCode(status),
                      "Create VOE directory: {}",
                      status.ToString());
        }
    }
    if (plugin) {
        auto cipher = PluginLoader::GetInstance().getCipherPlugin();
        // JSON registers its key before building. Sort passes a task keyset.
        AssertInfo(cipher && (!plugin->key || *plugin->key),
                   "Missing VOE writer encryption context");
        auto [encryptor, edek] = CallVoeCipher("create encryptor", [&] {
            if (plugin->key) {
                return cipher->GetEncryptorForKeyset(
                    plugin->ez_id, plugin->collection_id, plugin->key);
            }
            return cipher->GetEncryptor(plugin->ez_id, plugin->collection_id);
        });
        // All Cells and __meta__ must use the DEK paired with this EDEK.
        AssertInfo(encryptor && !edek.empty(),
                   "Missing VOE file encryption material");
        encryptor_ = std::move(encryptor);
        directory_["__edek__"] = std::move(edek);
        directory_["__ez_id__"] = std::to_string(plugin->ez_id);
        directory_["slice_size"] = kVoeSliceBytes;
    }
    auto output = fs->OpenOutputStream(path);
    if (!output.ok()) {
        ThrowInfo(ArrowStatusToErrorCode(output),
                  "Open VOE file: {}",
                  output.status().ToString());
    }
    output_ = std::make_unique<RemoteOutputStream>(std::move(*output));
    output_->Write(MILVUS_V3_MAGIC, MILVUS_V3_MAGIC_SIZE);
}

VoeFileWriter::~VoeFileWriter() = default;

void
VoeFileWriter::WriteEntry(const std::string& name,
                          std::span<const uint8_t> data) {
    nlohmann::json entry = {
        {"name", name},
        {"crc32", Crc32cToHex(Crc32cValue(data.data(), data.size()))}};
    if (encryptor_) {
        entry["original_size"] = data.size();
        // A Cell fits in one slice. The range directory can span several.
        auto& slices = entry["slices"];
        while (!data.empty()) {
            const auto len = std::min(data.size(), kVoeSliceBytes);
            const auto slice = CallVoeCipher("encrypt", [&] {
                return encryptor_->Encrypt(data.data(), len);
            });
            AssertInfo(!slice.empty(), "Empty encrypted VOE slice");
            slices.push_back({{"offset", offset_}, {"size", slice.size()}});
            offset_ += output_->Write(slice.data(), slice.size());
            data = data.subspan(len);
        }
    } else {
        entry["offset"] = offset_;
        entry["size"] = data.size();
        offset_ += output_->Write(data.data(), data.size());
    }
    directory_["entries"].push_back(std::move(entry));
}

void
VoeFileWriter::Finish() {
    const auto meta_start = offset_;
    {
        nlohmann::json meta;
        meta[kVoeVersionKey] = kVoeVersion;
        meta[kVoeMetaKey] = std::move(ranges_);
        const auto bytes = meta.dump();
        WriteEntry(
            MILVUS_V3_META_ENTRY_NAME,
            {reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()});
    }

    // The footer stores the on-disk size, including any encryption overhead.
    const auto directory = directory_.dump();
    const auto meta_size = ToV3FooterSize(offset_ - meta_start, "meta");
    const auto dir_size = ToV3FooterSize(directory.size(), "directory");
    uint8_t footer[MILVUS_V3_FOOTER_SIZE] = {};
    std::memcpy(
        footer, &MILVUS_V3_FORMAT_VERSION, sizeof(MILVUS_V3_FORMAT_VERSION));
    std::memcpy(footer + 24, &meta_size, sizeof(meta_size));
    std::memcpy(footer + 28, &dir_size, sizeof(dir_size));
    output_->Write(directory.data(), directory.size());
    output_->Write(footer, sizeof(footer));
    output_->Close();
}

}  // namespace milvus::storage
