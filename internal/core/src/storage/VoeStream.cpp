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
#include <string_view>
#include <unordered_set>
#include <utility>

#include "common/EasyAssert.h"
#include "common/Json.h"
#include "common/OpContext.h"
#include "folly/coro/BlockingWait.h"
#include "folly/coro/Invoke.h"
#include "milvus-storage/common/extend_status.h"
#include "milvus-storage/filesystem/fs.h"
#include "storage/EntryStreamUtils.h"
#include "storage/RemoteInputStream.h"
#include "storage/VoeFileReader.h"
#include "storage/VoeFormat.h"

namespace milvus::storage {

void
VoeDirectory::AddFile(const std::shared_ptr<arrow::fs::FileSystem>& fs,
                      const std::string& path,
                      int64_t collection_id,
                      const OpContext* ctx) {
    AssertInfo(fs != nullptr, "Missing VOE input filesystem");
    const auto local = milvus_storage::IsLocalFileSystem(fs);
    // Open initializes the shared remote handle before publishing the file.
    auto open = [fs, path, local, remote = std::shared_ptr<InputStream>{}](
                    bool async) mutable
        -> folly::coro::Task<std::shared_ptr<InputStream>> {
        if (remote) {
            co_return remote;
        }
        std::shared_ptr<InputStream> input;
        if (async) {
            input = co_await RemoteInputStream::OpenAsync(fs, path);
        } else {
            auto file = fs->OpenInputFile(path);
            if (!file.ok()) {
                throw milvus_storage::ToSegcoreError(file.status());
            }
            input = std::make_shared<RemoteInputStream>(
                std::move(file).ValueOrDie());
        }
        if (!local) {
            remote = input;
        }
        co_return input;
    };
    AddFile(std::move(open), collection_id, ctx);
}

void
VoeDirectory::AddFile(VoeFileReader::OpenInput open,
                      int64_t collection_id,
                      const OpContext* ctx) {
    AssertInfo(open, "Missing VOE input factory");
    auto file = std::make_shared<VoeFileReader>(std::move(open), collection_id);
    file->Open(ctx, [&](const auto& bytes) {
        AddRanges(file,
                  bytes,
                  ctx ? ctx->cancellation_token : folly::CancellationToken{});
    });
}

static simdjson::dom::object
ReadVoeStreams(simdjson::dom::object meta,
               const folly::CancellationToken& token) {
    simdjson::dom::object streams;
    std::unordered_set<std::string_view> keys;
    for (const auto [name, value] : meta) {
        ThrowIfCancelled(token, "VOE metadata");
        if (!keys.insert(name).second) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "Duplicate VOE metadata key");
        }
        if (name == kVoeVersionKey) {
            int64_t version;
            if (value.get_int64().get(version) || version != kVoeVersion) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Unsupported VOE file version");
            }
        } else if (name == kVoeMetaKey && value.get_object().get(streams)) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "Invalid VOE range directory");
        }
    }
    // Early v1 files predate the explicit version key.
    if (!keys.contains(kVoeMetaKey)) {
        ThrowInfo(ErrorCode::DataFormatBroken, "Missing VOE range directory");
    }
    return streams;
}

void
VoeDirectory::AddRanges(const std::shared_ptr<VoeFileReader>& file,
                        const std::string& bytes,
                        const folly::CancellationToken& token) {
    simdjson::dom::parser parser;
    simdjson::dom::object meta;
    if (auto err =
            parser.parse(bytes.data(), bytes.size()).get_object().get(meta)) {
        ThrowInfo(SimdjsonParseErrorToErrorCode(err), "Invalid VOE metadata");
    }
    ThrowIfCancelled(token, "VOE metadata");
    const auto& directory = file->Directory();
    const auto& entries = directory.Entries();
    std::vector<bool> claimed(entries.size());
    File pending{file, {}};
    const auto streams = ReadVoeStreams(meta, token);
    pending.ranges.reserve(streams.size());
    for (const auto [stream, value] : streams) {
        ThrowIfCancelled(token, "VOE metadata");
        auto [it, inserted] = pending.ranges.try_emplace(std::string(stream));
        if (!inserted) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "Duplicate VOE metadata key");
        }
        simdjson::dom::object ranges;
        // One entry is reserved for __meta__. Isolate malformed streams.
        if (value.get_object().get(ranges) || ranges.size() == 0 ||
            ranges.size() >= entries.size()) {
            continue;
        }
        std::vector<Range> cells;
        cells.reserve(ranges.size());
        try {
            for (const auto [name, bounds] : ranges) {
                ThrowIfCancelled(token, "VOE metadata");
                simdjson::dom::array pair;
                int64_t begin, end;
                if (!IsVoeDataEntry(name) || bounds.get_array().get(pair) ||
                    pair.size() != 2 || pair.at(0).get_int64().get(begin) ||
                    pair.at(1).get_int64().get(end)) {
                    ThrowInfo(ErrorCode::DataFormatBroken,
                              "Invalid VOE range '{}'",
                              name);
                }
                const auto id = &directory.At(name) - entries.data();
                cells.push_back({begin, end, static_cast<size_t>(id)});
            }
        } catch (const SegcoreError& error) {
            if (error.get_error_code() != DataFormatBroken) {
                throw;
            }
            continue;
        }
        for (const auto& cell : cells) {
            ThrowIfCancelled(token, "VOE metadata");
            const auto id = cell.entry_index;
            if (claimed[id]) {
                ThrowInfo(ErrorCode::DataFormatBroken,
                          "Duplicate VOE entry reference '{}'",
                          entries[id].name);
            }
            claimed[id] = true;
        }
        it->second = std::move(cells);
    }
    // Publish only after the entire file has been decoded and checked.
    ThrowIfCancelled(token, "VOE metadata");
    files_.push_back(std::move(pending));
}

bool
VoeDirectory::Contains(const std::string& name) const {
    return std::any_of(files_.begin(), files_.end(), [&](const auto& file) {
        return file.ranges.contains(name);
    });
}

int64_t
VoeDirectory::MemoryUsage() const {
    size_t bytes = files_.capacity() * sizeof(File);
    for (const auto& file : files_) {
        bytes += file.ranges.bucket_count() * sizeof(void*);
        for (const auto& item : file.ranges) {
            bytes += sizeof(item) + item.first.size() +
                     item.second.capacity() * sizeof(Range);
        }
        bytes += file.reader->MemoryUsage();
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
    std::vector<Cell> cells;
    for (size_t i = 0; i < directory.files_.size(); ++i) {
        const auto& file = directory.files_[i];
        const auto it = file.ranges.find(stream);
        if (it == file.ranges.end()) {
            continue;
        }
        if (it->second.empty()) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "Invalid VOE range for stream '{}' in file {}",
                      stream,
                      i);
        }
        for (const auto& range : it->second) {
            cells.push_back(
                {range.begin, range.end, file.reader, range.entry_index, i});
        }
    }
    if (cells.empty()) {
        return std::nullopt;
    }
    return VoeStream(stream, expected_size, std::move(cells));
}

VoeStream::VoeStream(const std::string& stream,
                     int64_t size,
                     std::vector<Cell> cells)
    : size_(size), cells_(std::move(cells)) {
    std::sort(cells_.begin(), cells_.end(), [](const auto& a, const auto& b) {
        return a.begin < b.begin;
    });
    int64_t next = 0;
    for (const auto& cell : cells_) {
        const auto& entry = cell.Entry();
        if (cell.begin != next || cell.end <= cell.begin ||
            entry.plaintext_size > kVoeCellBytes ||
            !IsValidVoePayloadSize(
                stream, cell.end - cell.begin, entry.plaintext_size)) {
            ThrowInfo(ErrorCode::DataFormatBroken,
                      "Invalid VOE Cell '{}' [{}, {}) at stream position {}",
                      entry.name,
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

const EntryMeta&
VoeStream::Cell::Entry() const& {
    return file->Directory().Entries().at(entry_index);
}

std::string
VoeStream::Cell::Read(const OpContext* ctx) const {
    return folly::coro::blockingWait(ReadAsync(ctx));
}

folly::coro::Task<std::string>
VoeStream::Cell::ReadAsync(const OpContext* ctx) const {
    return folly::coro::co_invoke(
        &VoeFileReader::ReadCellAsync, file, entry_index, ctx);
}

}  // namespace milvus::storage
