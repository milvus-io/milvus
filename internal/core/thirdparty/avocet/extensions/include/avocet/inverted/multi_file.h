// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string_view>

#include "avocet/inverted_index.h"

namespace avocet::inverted {

/** @brief One immutable plaintext range. The stream retains its backing storage
 * and supports concurrent positioned reads. CRC32C covers exactly this range.
 */
struct FileRange {
    std::shared_ptr<milvus::InputStream> input;
    uint64_t offset;
    uint64_t length;
    uint32_t crc32c;
};

using FileProducer = std::function<void(milvus::OutputStream&)>;
using FileWriter =
    std::function<void(std::string_view name, const FileProducer&)>;
using FileReader =
    std::function<std::optional<FileRange>(std::string_view name)>;

/** @brief Write separate plaintext files without consuming the build.
 * Invoke each producer synchronously exactly once. Throw on failure and retry
 * with fresh streams. Neither the name nor the producer may escape the callback.
 */
template <ScalarKey Key>
[[nodiscard]] Result<void>
WriteFiles(const BuildResult<Key>& built,
           const FileWriter& write,
           milvus::OpContext* context) noexcept;

/** @brief Get load metadata after writing the files. Backends that cannot
 * estimate resource use return Unsupported. Publish only after all writes succeed.
 */
template <ScalarKey Key>
[[nodiscard]] Result<Properties>
GetFileMetadata(const BuildResult<Key>& built) noexcept;

/** @brief Open a set of files by logical name. Return nullopt for absent names
 * and throw on read failures. Avocet checks which files the index requires.
 */
template <ScalarKey Key>
[[nodiscard]] Result<std::shared_ptr<InvertedIndex<Key>>>
OpenFiles(const FileReader& read,
          const LoadConfig& config,
          milvus::OpContext* context) noexcept;

/** @brief The task owns the callback and config. Name lookup is synchronous.
 * Keep context and any objects borrowed by the callback alive through completion.
 */
template <ScalarKey Key>
[[nodiscard]] folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>
OpenFilesAsync(FileReader read, LoadConfig config, milvus::OpContext* context);

}  // namespace avocet::inverted
