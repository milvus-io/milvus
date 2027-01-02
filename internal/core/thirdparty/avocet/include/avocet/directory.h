// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "avocet/index_file.h"

namespace milvus {
struct OpContext;
}  // namespace milvus

namespace avocet {

/** @brief A snapshot of one published index. Names are logical identifiers.
 * Lookups are local and thread safe, including during asynchronous open.
 * Return a stream that retains its backing storage independently of this
 * directory. Multiple names may select bounded ranges of the same stream.
 */
class ReadDirectory {
 public:
    virtual ~ReadDirectory() = default;

    [[nodiscard]] virtual Result<IndexFile>
    OpenInput(std::string_view name,
              milvus::OpContext* context) const noexcept = 0;
};

/** @brief Borrow a host stream until FinishOutput begins, or until WriteTo
 * returns if the attempt fails first. Supply a fresh key for each encrypted
 * file. Fail creation if a required key cannot be resolved.
 */
struct OutputFile {
    milvus::OutputStream& output;
    std::shared_ptr<const FileKey> key;
};

/** @brief One unpublished write attempt. Provide a fresh stream per name.
 * Names are borrowed for the call. The host closes all streams and publishes
 * the entire set together, or discards the attempt on any failure.
 */
class WriteDirectory {
 public:
    virtual ~WriteDirectory() = default;

    /** @brief Create a fresh output at offset zero. Reject duplicate names. */
    [[nodiscard]] virtual Result<OutputFile>
    CreateOutput(std::string_view name,
                 milvus::OpContext* context) noexcept = 0;

    /** @brief End the borrow once the last byte of this logical file is written.
     * The host may close and release the stream immediately, even on failure.
     * Return any close error to fail the attempt. A successful WriteTo requires
     * one successful FinishOutput per file. Publication stays with the host.
     */
    [[nodiscard]] virtual Result<void>
    FinishOutput(std::string_view name,
                 milvus::OpContext* context) noexcept = 0;
};

struct WrittenFile {
    std::string name;
    uint64_t bytes;
    bool encrypted;
};

/** @brief File facts and a single set of load properties for the index. */
struct WrittenDirectory {
    std::vector<WrittenFile> files;
    Properties metadata;
};

}  // namespace avocet
