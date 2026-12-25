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
#include <functional>
#include <folly/futures/Future.h>
#include <folly/coro/Task.h>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "folly/CancellationToken.h"
#include "common/EasyAssert.h"
#include "filemanager/InputStream.h"
#include "nlohmann/json.hpp"
#include "storage/FileWriter.h"
#include "storage/IndexEntryFormat.h"
#include "storage/IndexEntryWriter.h"
#include "storage/ThreadPools.h"
#include "storage/plugin/PluginInterface.h"

namespace milvus::storage {

struct EntryLoadPlan;

size_t
DefaultEntryStreamSliceSize();

struct Entry {
    std::vector<uint8_t> data;
};

class IndexEntryReader {
 public:
    static std::unique_ptr<IndexEntryReader>
    Open(std::shared_ptr<milvus::InputStream> input,
         int64_t file_size,
         int64_t collection_id = 0,
         ThreadPoolPriority priority = ThreadPoolPriority::HIGH,
         folly::CancellationToken cancellation_token =
             folly::CancellationToken());

    // Await admission and HIGH/LOW work; all issued work drains before return.
    // The reader, input and referenced arguments must outlive each task.
    static folly::coro::Task<std::unique_ptr<IndexEntryReader>>
    OpenAsync(std::shared_ptr<milvus::InputStream> input,
              int64_t file_size,
              int64_t collection_id = 0,
              ThreadPoolPriority priority = ThreadPoolPriority::HIGH,
              folly::CancellationToken token = {});

    folly::coro::Task<Entry>
    ReadEntryAsync(const std::string& name);

    folly::coro::Task<void>
    ReadEntryStreamAtAsync(
        const std::string& name,
        std::function<void(size_t, const uint8_t*, size_t)> write);

    folly::coro::Task<void>
    ReadEntryStreamAsync(const std::string& name,
                         std::function<void(const uint8_t*, size_t)> consume,
                         size_t slice_size = DefaultEntryStreamSliceSize());

    folly::coro::Task<void>
    ReadEntriesToFilesAsync(
        const std::vector<std::pair<std::string, std::string>>& paths);
    folly::coro::Task<void>
    ReadEntryStreamToFileAsync(const std::string& name,
                               const std::string& path,
                               io::Priority priority = io::Priority::MIDDLE);
    folly::coro::Task<void>
    ReadEntriesStreamToFilesAsync(
        const std::vector<std::pair<std::string, std::string>>& paths,
        io::Priority priority = io::Priority::MIDDLE);

    // Snapshot scheduling metadata without retaining the caller. The token also
    // includes coroutine cancellation. Rebind only between sequential reads.
    void
    SetLoadContext(const OpContext* context, folly::CancellationToken token);

    // Before sharing the reader, release its metadata handle and reopen the
    // same immutable file on demand. A stream download shares one handle.
    void
    SetInputFactory(
        std::function<std::shared_ptr<milvus::InputStream>()> open) {
        AssertInfo(open, "Missing index entry input factory");
        open_input_ = std::move(open);
        input_.reset();
    }

    Entry
    ReadEntry(const std::string& name);

    void
    ReadEntryToFile(const std::string& name, const std::string& local_path);

    void
    ReadEntriesToFiles(const std::vector<std::pair<std::string, std::string>>&
                           name_path_pairs);

    void
    ReadEntryStreamToFile(const std::string& name,
                          const std::string& local_path,
                          io::Priority write_priority = io::Priority::MIDDLE);

    void
    ReadEntriesStreamToFiles(
        const std::vector<std::pair<std::string, std::string>>& name_path_pairs,
        io::Priority write_priority = io::Priority::MIDDLE);

    /// Consume disjoint slices on the downloading worker, before its temporary
    /// buffers and admission reservation are released. Calls may arrive out of
    /// order and concurrently. The callback must write synchronously to a
    /// preallocated destination and must not retain the data pointer. All issued
    /// tasks drain before return or throw; CRC is combined in entry order.
    void
    ReadEntryStreamAt(
        const std::string& name,
        std::function<void(size_t offset, const uint8_t* data, size_t len)>
            write);

    /// Stream entry data with joint transient-byte and slot admission.
    /// Downloads are concurrent (full bandwidth). Slices are delivered in entry
    /// order to `slice_consumer`; the data pointer is valid only for the
    /// duration of that call. Global LoadAdmissionController controls total
    /// inflight slice bytes and count across all concurrent entry streams.
    /// CRC32c is verified incrementally. Consumers may receive partial data
    /// before a later slice error is reported. Slow consumers keep their slice
    /// reservations until the callback returns, which can block other streams.
    /// Plain entries are split into `slice_size` byte slices. Encrypted entries
    /// ignore `slice_size` and use the slice boundaries stored in the V3
    /// directory.
    void
    ReadEntryStream(
        const std::string& name,
        std::function<void(const uint8_t* data, size_t len)> slice_consumer,
        size_t slice_size = DefaultEntryStreamSliceSize());

    /// Return the uncompressed data size of an entry without reading it.
    size_t
    GetEntrySize(const std::string& name) const;

    // Immutable metadata available immediately after Open(); no I/O.
    const IndexEntryDirectory&
    Directory() const noexcept {
        return directory_;
    }

    // Index properties decoded from the metadata entry (not entry locations).
    const nlohmann::json&
    IndexMeta() const noexcept {
        return metadata_;
    }

    // Before sharing a reader whose consumer owns its decoded metadata.
    nlohmann::json
    TakeIndexMeta() {
        small_entry_cache_.erase(MILVUS_V3_META_ENTRY_NAME);
        return std::move(metadata_);
    }

    IndexEntryReader(const IndexEntryReader&) = delete;
    IndexEntryReader&
    operator=(const IndexEntryReader&) = delete;

    // Read adjacent plain entries using the same load context as individual
    // slices. Returns false without I/O for encrypted or oversized plans and
    // partial staging-file targets.
    folly::coro::Task<bool>
    TryReadContiguousAsync(const std::vector<EntryLoadPlan>& entries) const;

 private:
    IndexEntryReader() = default;

    void
    ReadFooterAndDirectory();
    void
    ValidateMagic();
    void
    CheckCancelled(const std::string& operation) const;

    folly::coro::Task<Entry>
    ReadPlainEntry(const EntryMeta& meta);
    folly::coro::Task<Entry>
    ReadEncryptedEntry(const EntryMeta& meta);

    folly::coro::Task<void>
    ReadPlainEntryStream(const EntryMeta& meta,
                         const std::function<void(const uint8_t* data,
                                                  size_t len)>& slice_consumer,
                         size_t slice_size);

    folly::coro::Task<void>
    ReadEncryptedEntryStream(
        const EntryMeta& meta,
        const std::function<void(const uint8_t* data, size_t len)>&
            slice_consumer);

    folly::coro::Task<void>
    ReadOrderedEntryStream(
        size_t num_slices,
        uint32_t expected_crc,
        const std::string& crc_error_context,
        const std::function<void(const uint8_t*, size_t)>& slice_consumer,
        const std::function<size_t(size_t)>& slice_transient_bytes,
        const std::function<std::vector<uint8_t>(size_t)>& load_slice) const;

    void
    VerifyCrc32c(uint32_t expected,
                 const uint8_t* data,
                 size_t size,
                 const std::string& name);

    // Helper struct for tracking entry download state
    struct RangeCrc {
        uint32_t crc;
        size_t len;
    };

    struct EntryDownloadState {
        std::string name;
        int fd;
        uint32_t expected_crc;
        std::vector<RangeCrc> range_crcs;
    };

    struct EntryStreamDownloadState {
        std::string name;
        std::unique_ptr<PositionedFileWriter> writer;
        std::function<void(size_t, const uint8_t*, size_t)> write;
        uint32_t expected_crc;
        std::vector<RangeCrc> range_crcs;
    };

    // Prepare download state for an entry (open file, allocate CRC vector)
    EntryDownloadState
    PrepareEntryDownload(const std::string& name,
                         const std::string& local_path,
                         const EntryMeta& meta);

    // Submit download tasks for an entry to the futures vector (does not wait)
    void
    SubmitEntryDownloadTasks(
        const EntryMeta& meta,
        EntryDownloadState& state,
        std::vector<folly::SemiFuture<folly::Unit>>& futures);

    static size_t
    DownloadRangeCount(uint64_t size);

    static size_t
    DownloadTaskCount(const EntryMeta& meta);

    // Verify CRC and close file descriptor
    void
    FinalizeEntryDownload(EntryDownloadState& state);

    EntryStreamDownloadState
    PrepareEntryStreamDownload(const std::string& name,
                               const std::string& local_path,
                               const EntryMeta& meta,
                               io::Priority write_priority);

    struct EntryStreamFailure;

    folly::coro::Task<void>
    SubmitEntryStreamDownloadTasks(
        const EntryMeta& meta,
        EntryStreamDownloadState& state,
        std::vector<folly::SemiFuture<folly::Unit>>& futures,
        EntryStreamFailure& failure);

    static size_t
    StreamDownloadTaskCount(const EntryMeta& meta);

    void
    FinalizeEntryStreamDownload(EntryStreamDownloadState& state);

    std::shared_ptr<milvus::InputStream>
    Input() const {
        return input_ ? input_ : open_input_();
    }

    std::shared_ptr<milvus::InputStream> input_;
    std::function<std::shared_ptr<milvus::InputStream>()> open_input_;
    int64_t file_size_ = 0;
    int64_t collection_id_ = 0;
    ThreadPoolPriority priority_ = ThreadPoolPriority::HIGH;
    LoadSchedulingPriority admission_priority_ = LoadSchedulingPriority::High;
    uint64_t sequence_id_ = 0;
    folly::CancellationToken cancellation_token_;

    std::optional<IndexFileEncryption> encryption_;

    std::shared_ptr<plugin::ICipherPlugin> cipher_plugin_;

    IndexEntryDirectory directory_;
    nlohmann::json metadata_;

    static constexpr size_t kSmallEntryCacheThreshold = 1 * 1024 * 1024;
    std::unordered_map<std::string, Entry> small_entry_cache_;
};

}  // namespace milvus::storage
