// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <memory>
#include <string>
#include <string_view>
#include "avocet/components.h"

namespace milvus {
struct OpContext;
}

namespace avocet {
enum class ReadPolicy;
struct BuildSpec;
class IndexBuildResult;
struct ComponentSource;
}  // namespace avocet
namespace milvus::storage {
class IndexEntryWriter;
class LocalDirectory;
class PackedIndexFile;
}  // namespace milvus::storage

namespace folly {
class CancellationToken;
}

namespace milvus::index {

// Bytes/Utf8 host build options using the configured shared pool, capped at four
// sort participants including the caller. Create one spec per build: its executor
// counts that build until released. Helpers share spare capacity across byte builds;
// unconfigured or single-worker pools keep the serial default.
avocet::BuildSpec
MakeAvocetBuildSpec(uint64_t document_count);

// Empty parent selects heap (null owner). Otherwise validate the absolute parent
// before creating a private child. Retain the owner through Finish; anonymous
// payloads in the resulting artifact remain valid after this directory is removed.
std::shared_ptr<storage::LocalDirectory>
CreateAvocetBuildDirectory(const std::string& parent);

// Capture load priority, not OpContext. Acquire the configured local executor and
// write permit per operation; a disabled pool runs inline without a fallback pool.
avocet::LocalFileIO
MakeAvocetLocalFileIO(const milvus::OpContext* context);

// Write native components and common metadata without consuming the result or
// publishing the output. After failure, retry with a fresh writer/output.
void
WriteAvocetArtifact(const avocet::IndexBuildResult& result,
                    std::span<const size_t> null_offsets,
                    int64_t scalar_version,
                    storage::IndexEntryWriter& writer,
                    milvus::OpContext* context = nullptr);

// Validate native version, marker and exact component inventory, then return
// entry streams retaining the file owner. Does not read component payloads.
avocet::ComponentSource
OpenAvocetComponents(const storage::PackedIndexFile& file,
                     int64_t scalar_version);

// Borrow file, name and the exactly sized output buffer until completion. Await
// and drain issued reads before reporting cancellation; validate the full CRC.
folly::coro::Task<void>
ReadAvocetSidecarAsync(const storage::PackedIndexFile& file,
                       std::string_view name,
                       void* output,
                       size_t bytes,
                       folly::CancellationToken token);

}  // namespace milvus::index
