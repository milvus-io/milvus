// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>

#include "avocet/config.h"
#include "avocet/result.h"

namespace milvus {
class InputStream;
class OutputStream;
}  // namespace milvus

namespace avocet {

/** @brief A file key resolved by the caller's key service.
 * Supply a fresh random key per artifact. The caller owns and clears the
 * original bytes and persists the wrapped key separately from the index.
 */
class FileKey final {
 public:
    // Opaque internal accessor defined only inside the library implementation.
    struct Access;

    /** @brief Copy 16, 24 or 32 bytes of binary key material. */
    [[nodiscard]] static Result<std::shared_ptr<const FileKey>>
    FromBytes(std::string_view bytes) noexcept;
    ~FileKey();
    FileKey(const FileKey&) = delete;
    FileKey&
    operator=(const FileKey&) = delete;

 private:
    explicit FileKey(std::string_view bytes) noexcept;
    std::array<uint8_t, 32> bytes_{};
    std::size_t size_;
};

/** @brief An immutable file or a bounded region of a larger object.
 * Length defaults to the rest of the stream. An absent key requires plaintext.
 * A supplied key requires encryption. Resolve the key before asynchronous open.
 * Select the mode from trusted publication state. The file key does not cover
 * temporary build files or decrypted caches.
 */
struct IndexFile {
    explicit IndexFile(std::shared_ptr<milvus::InputStream> input,
                       std::shared_ptr<const FileKey> key = {}) noexcept
        : input(std::move(input)), key(std::move(key)) {
    }

    std::shared_ptr<milvus::InputStream> input;
    std::shared_ptr<const FileKey> key;
    uint64_t offset = 0;
    std::optional<uint64_t> length;
};

/** @brief Publish these facts only after the host commits the output stream. */
struct WrittenIndex {
    uint64_t bytes;
    bool encrypted;
    Properties metadata;
};

}  // namespace avocet
