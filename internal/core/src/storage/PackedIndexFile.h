// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "storage/IndexEntryFormat.h"
#include "folly/coro/Task.h"
#include "storage/plugin/PluginInterface.h"

namespace milvus::storage {

/** @brief Immutable V3 directory/metadata and shared backing input, independent
 * of the legacy entry download readers. Entry streams retain this owner.
 */
class PackedIndexFile : public std::enable_shared_from_this<PackedIndexFile> {
 public:
    ~PackedIndexFile();
    PackedIndexFile(const PackedIndexFile&) = delete;
    PackedIndexFile&
    operator=(const PackedIndexFile&) = delete;
    /** @brief Validate file metadata without materializing index entries.
     * @param token Borrowed only during Open; never retained by entry streams.
     * @param cipher Required for encrypted files; retained for subsequent reads.
     * @pre A configured common cache Manager is required. Open reserves its raw
     * metadata buffer; encrypted reads additionally reserve ciphertext and
     * declared plaintext buffers. Admission may fail before payload I/O.
     * Directory and metadata parsers reserve their workspaces. Metadata JSON
     * reserves storage estimates before construction and keeps a preallocated
     * cleanup stack; destruction does not allocate another JSON traversal stack.
     * Directory storage is reserved before copying the parsed entries. Retained
     * directory/JSON estimates are charged with this owner. The shared file and
     * entry allocations include control blocks and remain charged through weak
     * owners. Shared inputs, plugin-private scratch and allocator overhead remain
     * excluded; ordinary containers use STL storage estimates.
     */
    static std::shared_ptr<PackedIndexFile>
    Open(std::shared_ptr<InputStream> input,
         int64_t collection_id = 0,
         std::shared_ptr<plugin::ICipherPlugin> cipher = {},
         folly::CancellationToken token = {});

    /** @brief Await opening reads with Open's validation and resource accounting.
     * Retains input/cipher through completion. Explicit and coroutine cancellation
     * are merged; issued I/O is drained before buffers are released. Parsing and
     * cipher callbacks remain synchronous. InputStream controls whether its
     * ReadAtAsync implementation performs nonblocking I/O.
     */
    static folly::coro::Task<std::shared_ptr<PackedIndexFile>>
    OpenAsync(std::shared_ptr<InputStream> input,
              int64_t collection_id = 0,
              std::shared_ptr<plugin::ICipherPlugin> cipher = {},
              folly::CancellationToken token = {});

    const IndexEntryDirectory&
    Directory() const noexcept {
        return directory_;
    }
    const nlohmann::json&
    IndexMeta() const noexcept {
        return metadata_;
    }

    /** @brief Return a plaintext stream whose offset zero is this entry's start.
     * ReadAt is concurrent; sequential Read/Seek/Tell require external ordering.
     * Partial reads do not verify the whole-entry CRC. The caller verifies its
     * own block checksums, or the CRC from Directory after reading a full entry.
     * ReadAtAsync awaits the backing stream; its async implementation determines
     * whether IO is nonblocking. Keep the stream and destination alive until
     * completion. Caller cancellation must drain the issued range before releasing
     * either; this future interface has no token. Cipher callbacks are synchronous.
     * Read(fd) is unsupported. No I/O occurs here. The shared allocation is
     * reserved before allocation and charged until its last weak owner releases
     * it; insufficient memory raises InsufficientResource without opening a stream.
     */
    std::shared_ptr<InputStream>
    OpenEntry(std::string_view name) const;

 private:
    class EntryStream;
    struct MetadataCharge;
    PackedIndexFile() = default;
    template <bool Async>
    static folly::coro::Task<std::shared_ptr<PackedIndexFile>>
    OpenImpl(std::shared_ptr<InputStream> input,
             int64_t collection_id,
             std::shared_ptr<plugin::ICipherPlugin> cipher,
             folly::CancellationToken token);
    size_t
    ReadAt(const EntryMeta& entry,
           void* output,
           size_t offset,
           size_t size,
           const folly::CancellationToken& token = {}) const;

    // Share validation, decryption and scratch ownership across both IO paths.
    template <bool Async>
    folly::coro::Task<size_t>
    ReadAtImpl(const EntryMeta& entry,
               void* output,
               size_t offset,
               size_t size,
               folly::CancellationToken token) const;

    // Declared first so metadata storage is destroyed before its charge is refunded.
    std::unique_ptr<MetadataCharge> metadata_charge_;
    std::shared_ptr<InputStream> input_;
    IndexEntryDirectory directory_;
    std::optional<IndexFileEncryption> encryption_;
    std::shared_ptr<plugin::ICipherPlugin> cipher_;
    int64_t collection_id_ = 0;
    std::vector<nlohmann::json*> metadata_cleanup_;
    nlohmann::json metadata_;
};
}  // namespace milvus::storage
