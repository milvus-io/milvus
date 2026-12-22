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

#include "storage/VoeStream.h"

#include <algorithm>
#include <cstring>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/WithCancellation.h>
#include <limits>
#include <utility>

#include <bit>
#include <filesystem>

#include "PluginInterface.h"
#include "common/EasyAssert.h"
#include "common/type_c.h"
#include "storage/IndexEntryDirectStreamWriter.h"
#include "storage/IndexEntryEncryptedLocalWriter.h"
#include "storage/PluginLoader.h"
#include "storage/RemoteOutputStream.h"
#include "storage/StatusToErrorCode.h"
#include "milvus-storage/filesystem/fs.h"
#include "storage/IndexEntryReader.h"
#include "storage/IndexEntryWriter.h"

namespace milvus::storage {

static constexpr char kVoeMetaKey[] = "voe";
static constexpr char kVoeVersionKey[] = "voe_version";
static constexpr int kVoeVersion = 1;

static bool
IsVoeDataEntry(const std::string& name) {
    return !name.empty() && name != MILVUS_V3_META_ENTRY_NAME;
}

void
VoeFileWriter::Write(const std::shared_ptr<arrow::fs::FileSystem>& fs,
                     const std::string& path,
                     const CPluginContext* plugin,
                     std::span<const Input> streams) {
    static_assert(std::endian::native == std::endian::little);
    AssertInfo(fs != nullptr, "Missing VOE output filesystem");
    if (milvus_storage::IsLocalFileSystem(fs)) {
        const auto parent = std::filesystem::path(path).parent_path();
        const auto status = fs->CreateDir(parent.string(), true);
        if (!status.ok()) {
            ThrowInfo(ArrowStatusToErrorCode(status),
                      "Create VOE directory: {}",
                      status.ToString());
        }
    }
    std::unique_ptr<IndexEntryWriter> entries;
    if (plugin) {
        auto cipher = PluginLoader::GetInstance().getCipherPlugin();
        // JSON registers its key before building. Sort passes a task keyset.
        AssertInfo(cipher && (!plugin->key || *plugin->key),
                   "Missing VOE writer encryption context");
        entries = std::make_unique<IndexEntryEncryptedLocalWriter>(
            path,
            fs,
            std::move(cipher),
            plugin->ez_id,
            plugin->collection_id,
            "",
            IndexEntryEncryptedLocalWriter::kDefaultSliceSize,
            plugin->key);
    } else {
        auto output = fs->OpenOutputStream(path);
        if (!output.ok()) {
            ThrowInfo(ArrowStatusToErrorCode(output),
                      "Open VOE file: {}",
                      output.status().ToString());
        }
        // VOE writes only memory entries, never the file descriptor overload.
        entries = std::make_unique<IndexEntryDirectStreamWriter>(
            std::make_shared<RemoteOutputStream>(std::move(*output)),
            /*read_buf_size=*/0);
    }
    VoeFileWriter file(*entries);
    constexpr int64_t cell_bytes = 1 << 20;
    size_t entry = 0;
    for (const auto& input : streams) {
        const bool offsets = input.offsets != nullptr;
        AssertInfo(input.begin >= 0 && input.positions > 0 &&
                       input.positions <= INT64_MAX - input.begin &&
                       offsets != (input.bitmap != nullptr),
                   "Invalid VOE stream {}",
                   input.key);
        const int64_t per_cell =
            offsets ? cell_bytes / sizeof(int64_t) : cell_bytes * 8;
        for (int64_t begin = 0; begin < input.positions;) {
            const auto count = std::min(per_cell, input.positions - begin);
            const auto* data =
                offsets
                    ? reinterpret_cast<const uint8_t*>(input.offsets + begin)
                    : input.bitmap + begin / 8;
            const size_t bytes =
                offsets ? count * sizeof(int64_t) : (count + 7) / 8;
            file.WriteCell(input.key,
                           fmt::format("p{}", entry++),
                           input.begin + begin,
                           count,
                           {data, bytes});
            begin += count;
        }
    }
    file.Finish();
}

int64_t
VoeFileWriter::WriteCell(const std::string& stream,
                         const std::string& entry,
                         int64_t begin,
                         int64_t positions,
                         std::span<const uint8_t> data) {
    // A V3 write may fail after emitting bytes. Only a successful call
    // restores the writer for further writes or Finish().
    auto* writer = std::exchange(writer_, nullptr);
    AssertInfo(writer != nullptr, "VOE file is closed or failed");
    AssertInfo(!stream.empty() && IsVoeDataEntry(entry),
               "Invalid VOE stream '{}' or data entry '{}'",
               stream,
               entry);
    AssertInfo(begin >= 0 && positions > 0 &&
                   positions <= std::numeric_limits<int64_t>::max() - begin,
               "Invalid VOE Cell length {} at position {}",
               positions,
               begin);
    const auto end = begin + positions;
    writer->WriteEntry(entry, data.data(), data.size());
    ranges_[stream][entry] = {begin, end};
    writer_ = writer;
    return end;
}

void
VoeFileWriter::Finish() {
    auto* writer = std::exchange(writer_, nullptr);
    AssertInfo(writer != nullptr, "VOE file is closed or failed");
    writer->PutMeta(kVoeVersionKey, kVoeVersion);
    writer->PutMeta(kVoeMetaKey, std::move(ranges_));
    writer->Finish();
}

static int64_t
ReadVoePosition(const nlohmann::json& value) {
    if (!value.is_number_integer() ||
        (value.is_number_unsigned() &&
         value.get<uint64_t>() > std::numeric_limits<int64_t>::max())) {
        ThrowInfo(ErrorCode::DataFormatBroken, "Invalid VOE position");
    }
    return value.get<int64_t>();
}

std::string
VoeStream::Key(int64_t field_id, size_t depth, bool offsets) {
    auto key = fmt::format("{}/{}", offsets ? "offsets" : "validity", field_id);
    for (size_t i = 0; i < depth; ++i) {
        key += "[]";
    }
    return key;
}

std::string
VoeStream::JsonKey(int64_t field_id, const std::string& column, bool offsets) {
    return Key(field_id, 0, offsets) + "/json" + column;
}

void
VoeDirectory::AddFile(std::shared_ptr<IndexEntryReader> file) {
    AssertInfo(file != nullptr, "Missing VOE file reader");
    const auto meta = file->TakeIndexMeta();
    // Early v1 files predate the explicit version key.
    const auto version = meta.find(kVoeVersionKey);
    if (version != meta.end() &&
        (!version->is_number_integer() || *version != kVoeVersion)) {
        ThrowInfo(ErrorCode::DataFormatBroken, "Unsupported VOE file version");
    }
    const auto streams = meta.find(kVoeMetaKey);
    if (streams == meta.end() || !streams->is_object()) {
        ThrowInfo(ErrorCode::DataFormatBroken, "Missing VOE range directory");
    }
    const auto index = files_.size();
    files_.emplace_back(std::move(file));
    const auto& directory = files_.back()->Directory();
    for (const auto& [stream, ranges] : streams->items()) {
        auto& cells = ranges_[stream];
        try {
            if (!ranges.is_object() || ranges.empty()) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Invalid VOE stream '{}'",
                          stream);
            }
            for (const auto& [name, bounds] : ranges.items()) {
                if (!IsVoeDataEntry(name) || !bounds.is_array() ||
                    bounds.size() != 2) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "Invalid VOE range '{}'",
                              name);
                }
                cells.push_back({ReadVoePosition(bounds[0]),
                                 ReadVoePosition(bounds[1]),
                                 index,
                                 &directory.At(name).name});
            }
        } catch (const SegcoreError& error) {
            if (error.get_error_code() != DataFormatBroken) {
                throw;
            }
            // Defer this stream's error so unrelated columns stay usable.
            cells.push_back({0, 0, index, nullptr});
        }
    }
}

int64_t
VoeDirectory::MemoryUsage() const {
    size_t bytes = files_.capacity() * sizeof(files_.front()) +
                   ranges_.bucket_count() * sizeof(void*);
    for (const auto& item : ranges_) {
        bytes += sizeof(item) + item.first.size() +
                 item.second.capacity() * sizeof(Range);
    }
    for (const auto& file : files_) {
        const auto& entries = file->Directory().Entries();
        bytes += sizeof(*file) + entries.capacity() * sizeof(EntryMeta);
        for (const auto& entry : entries) {
            bytes += entry.name.size();
            if (const auto* encrypted =
                    std::get_if<EncryptedEntrySource>(&entry.source)) {
                bytes +=
                    encrypted->slices.capacity() * sizeof(EncryptedSliceSource);
            }
        }
    }
    return static_cast<int64_t>(bytes);
}

std::optional<VoeStream>
VoeStream::Open(const VoeDirectory& directory,
                const std::string& stream,
                int64_t expected_size) {
    AssertInfo(!stream.empty() && expected_size >= 0,
               "Invalid VOE stream '{}' or expected size {}",
               stream,
               expected_size);
    const auto it = directory.ranges_.find(stream);
    if (it == directory.ranges_.end()) {
        return std::nullopt;
    }
    std::vector<Cell> cells;
    cells.reserve(it->second.size());
    for (const auto& range : it->second) {
        if (!range.entry) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "Invalid VOE range for stream '{}' in file {}",
                      stream,
                      range.file);
        }
        cells.push_back({range.begin,
                         range.end,
                         directory.files_[range.file],
                         *range.entry,
                         range.file});
    }
    return VoeStream(expected_size, std::move(cells));
}

VoeStream::VoeStream(int64_t size, std::vector<Cell> cells)
    : size_(size), cells_(std::move(cells)) {
    std::sort(cells_.begin(), cells_.end(), [](const auto& a, const auto& b) {
        return a.begin < b.begin;
    });
    int64_t next = 0;
    for (const auto& cell : cells_) {
        if (cell.begin != next || cell.end <= cell.begin) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "Invalid VOE Cell '{}' [{}, {}) at stream position {}",
                      cell.entry,
                      cell.begin,
                      cell.end,
                      next);
        }
        next = cell.end;
    }
    if (next != size_) {
        ThrowInfo(ErrorCode::DataFormatBroken,
                  "VOE Cells cover {} logical positions, expected {}",
                  next,
                  size_);
    }
}

size_t
VoeStream::CellIndex(int64_t position) const {
    AssertInfo(position >= 0 && position < size_,
               "VOE position {} outside stream of size {}",
               position,
               size_);
    return std::upper_bound(
               cells_.begin(),
               cells_.end(),
               position,
               [](int64_t pos, const Cell& cell) { return pos < cell.end; }) -
           cells_.begin();
}

void
VoeStream::Cell::Read(std::vector<uint8_t>& bytes,
                      folly::CancellationToken token) const {
    bytes.resize(file->GetEntrySize(entry));
    // Positioned reads bypass the V3 small-entry cache. The reader is shared
    // across columns, and only the caller's cache slot should retain payloads.
    auto read = file->ReadEntryStreamAtAsync(
        entry, [&](size_t offset, const uint8_t* data, size_t len) {
            std::memcpy(bytes.data() + offset, data, len);
        });
    folly::coro::blockingWait(
        folly::coro::co_withCancellation(std::move(token), std::move(read)));
}

void
VoeStream::ReadCells(int64_t begin,
                     int64_t end,
                     const CellConsumer& consume) const {
    AssertInfo(begin >= 0 && begin <= end && end <= size_,
               "VOE range [{}, {}) outside stream of size {}",
               begin,
               end,
               size_);
    if (begin == end) {
        return;
    }
    AssertInfo(consume, "Missing VOE Cell consumer");
    auto it = cells_.begin() + CellIndex(begin);
    std::vector<uint8_t> bytes;
    for (; it != cells_.end() && it->begin < end; ++it) {
        it->Read(bytes);
        consume(bytes,
                std::max(begin, it->begin) - it->begin,
                std::min(end, it->end) - it->begin);
    }
}

void
VoeStream::ReadOffsets(int64_t begin,
                       int64_t end,
                       const CellConsumer& consume) const {
    AssertInfo(begin >= 0 && begin <= end && end < size_,
               "VOE parent range [{}, {}) outside {} boundaries",
               begin,
               end,
               size_);
    ReadCells(begin, end + 1, consume);
}

}  // namespace milvus::storage
