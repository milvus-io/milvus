// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <string_view>
#include <optional>
#include <vector>
#include <variant>
#include <span>
#include "base/term_descriptor.h"
#include "avocet/components.h"
#include "dictionary/byte_dictionary_view.h"
#include "storage/build_payload.h"
#include "base/byte_build_record.h"

namespace folly {
class Executor;
}

namespace avocet::detail {
class ByteBuildRuns;

/** @brief Own an immutable, encoded byte-string sorted, BlockTree or inline dictionary.
 * Input keys are borrowed only through construction. Vector inputs sort in memory;
 * merged-run input streams occurrences and maps distinct keys. Final dictionary and
 * position-group working storage can still grow with vocabulary/group size.
 */
class ByteDictionary {
 public:
    // Hard cap on dictionary blocks, not total memory. With positions, each record
    // is an occurrence; duplicate positions survive. Without positions all position
    // fields must be zero. Input order is unrestricted in either mode. BlockTree
    // splits natural prefix/floor groups to respect the cap; an indivisible group may fail.
    ByteDictionary(std::vector<ByteKeyDocument> records,
                   uint64_t document_count,
                   size_t max_block_bytes = 1024 * 1024,
                   milvus::OpContext* context = nullptr,
                   ByteKeyType key_type = ByteKeyType::Bytes,
                   bool with_positions = false,
                   DictionaryKind kind = DictionaryKind::Sorted,
                   size_t max_inline_bytes = 0,
                   const std::string& payload_directory = {},
                   folly::Executor* build_executor = nullptr,
                   size_t build_concurrency = 1);

    // Consume offset records without a second record array; borrow the arena only
    // through construction. Invalid arena references are internal contract errors.
    ByteDictionary(std::vector<ByteKeyOffsetDocument> records,
                   std::span<const char> arena,
                   uint64_t document_count,
                   size_t max_block_bytes,
                   milvus::OpContext* context,
                   ByteKeyType key_type,
                   bool with_positions,
                   DictionaryKind kind,
                   size_t max_inline_bytes,
                   const std::string& payload_directory = {},
                   folly::Executor* build_executor = nullptr,
                   size_t build_concurrency = 1);
    ByteDictionary(const ByteDictionary&) = delete;

    // Borrow a merged run through construction; require file-backed payload/key storage.
    ByteDictionary(ByteBuildRuns& records,
                   uint64_t document_count,
                   size_t max_block_bytes,
                   milvus::OpContext* context,
                   ByteKeyType key_type,
                   bool with_positions,
                   DictionaryKind kind,
                   size_t max_inline_bytes,
                   const std::string& payload_directory);
    ByteDictionary&
    operator=(const ByteDictionary&) = delete;
    ByteDictionary(ByteDictionary&&) noexcept = default;
    ByteDictionary&
    operator=(ByteDictionary&&) noexcept = default;
    ByteKeyType
    KeyType() const noexcept;
    uint64_t
    DocumentCount() const noexcept;
    uint64_t
    TermCount() const noexcept;
    bool
    HasPositions() const noexcept;

    // Includes this object, heap capacities and mapped pages; views borrow storage.
    size_t
    MemoryUsage() const noexcept {
        return sizeof(*this) + directory_bytes_.capacity() +
               DictionaryMemoryUsage() + posting_bytes_.MemoryUsage() +
               position_bytes_.MemoryUsage();
    }

    std::span<const uint8_t>
    DirectoryData() const noexcept;
    std::span<const uint8_t>
    DictionaryData() const noexcept;
    std::span<const uint8_t>
    PostingData() const noexcept;
    std::span<const uint8_t>
    PositionData() const noexcept;

    // Appends unpublished components; ownership/publication follow ComponentSink.
    void
    WriteComponents(ComponentSink& sink,
                    milvus::OpContext* context = nullptr) const;
    void
    WriteComponents(const ComponentWriter& writer,
                    milvus::OpContext* context) const;

    // The returned descriptor may borrow key; keep it alive while using the result.
    std::optional<ByteTermDescriptor>
    Find(std::string_view key, milvus::OpContext* context = nullptr) const;

    // The owner must remain alive and stationary while a cursor or View() is borrowed.
    using RangeCursor = ByteDictionaryView::RangeCursor;
    RangeCursor
    Select(const avocet::Range<std::string_view>& range,
           milvus::OpContext* context = nullptr,
           std::pmr::memory_resource* scratch =
               std::pmr::get_default_resource()) const;

    const ByteDictionaryView&
    View() const noexcept {
        return *view_;
    }

 private:
    template <class Record, class KeyOf>
    void
    BuildRecords(std::vector<Record> records,
                 KeyOf key_of,
                 uint64_t documents,
                 size_t max_block_bytes,
                 milvus::OpContext* context,
                 ByteKeyType key_type,
                 bool with_positions,
                 DictionaryKind kind,
                 size_t max_inline_bytes,
                 folly::Executor* build_executor,
                 size_t build_concurrency,
                 const std::string& payload_directory);
    template <class Input>
    void
    BuildSortedInput(Input& input,
                     uint64_t documents,
                     size_t max_block_bytes,
                     milvus::OpContext* context,
                     ByteKeyType key_type,
                     bool with_positions,
                     DictionaryKind kind,
                     size_t max_inline_bytes,
                     const std::string& payload_directory);
    size_t
    DictionaryMemoryUsage() const noexcept;
    std::vector<uint8_t> directory_bytes_;
    std::variant<std::vector<uint8_t>, BuildPayload> dictionary_storage_;
    BuildPayload posting_bytes_, position_bytes_;
    std::optional<ByteDictionaryView> view_;
};
}  // namespace avocet::detail
