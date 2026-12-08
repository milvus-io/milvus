// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "index/scalar/AvocetArtifact.h"

#include <limits>
#include <atomic>
#include <algorithm>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "avocet/inverted_index.h"
#include "common/EasyAssert.h"
#include "common/OpContext.h"
#include "config/ConfigKnowhere.h"
#include "folly/executors/CPUThreadPoolExecutor.h"
#include "folly/ScopeGuard.h"
#include "index/Meta.h"
#include "storage/IndexEntryWriter.h"
#include "storage/artifact/LocalDirectory.h"
#include "storage/PackedIndexFile.h"
#include "storage/Crc32cUtil.h"
#include "storage/EntryStreamUtils.h"
#include "storage/LocalFileIOPool.h"
#include "storage/LoadPriority.h"
#include "folly/coro/WithCancellation.h"

namespace milvus::index {
namespace {
std::atomic<size_t> active_byte_builds{0};
std::atomic<size_t> byte_build_helpers{0};

class AvocetBuildExecutor final : public folly::Executor {
 public:
    explicit AvocetBuildExecutor(
        std::shared_ptr<folly::CPUThreadPoolExecutor> pool)
        : pool_(std::move(pool)) {
        ++active_byte_builds;
    }
    ~AvocetBuildExecutor() override {
        --active_byte_builds;
    }
    AvocetBuildExecutor(const AvocetBuildExecutor&) = delete;
    AvocetBuildExecutor&
    operator=(const AvocetBuildExecutor&) = delete;

    void
    add(folly::Func work) override {
        auto helpers = byte_build_helpers.load();
        for (;;) {
            const auto callers = active_byte_builds.load();
            const auto capacity = pool_->numThreads();
            // shortcut: arrivals/resize cannot revoke helpers; use host-wide admission if a hard CPU cap is needed.
            if (callers >= capacity || helpers >= capacity - callers) {
                work();
                return;
            }
            if (byte_build_helpers.compare_exchange_weak(helpers, helpers + 1))
                break;
        }
        // Refund on execution, callback destruction, or submission allocation failure.
        auto release = folly::makeGuard([] { --byte_build_helpers; });
        pool_->add([work = std::move(work),
                    release = std::move(release)]() mutable { work(); });
    }

 protected:
    bool
    keepAliveAcquire() noexcept override {
        return folly::Executor::keepAliveAcquire(pool_.get());
    }
    void
    keepAliveRelease() noexcept override {
        folly::Executor::keepAliveRelease(pool_.get());
    }

 private:
    const std::shared_ptr<folly::CPUThreadPoolExecutor> pool_;
};

const char*
ComponentEntryName(avocet::ComponentKind kind) {
    switch (kind) {
        case avocet::ComponentKind::IndexDirectory:
            return AVOCET_INDEX_DIRECTORY;
        case avocet::ComponentKind::Dictionary:
            return AVOCET_DICTIONARY;
        case avocet::ComponentKind::Postings:
            return AVOCET_POSTINGS;
        case avocet::ComponentKind::Positions:
            return AVOCET_POSITIONS;
    }
    ThrowInfo(UnexpectedError, "unknown Avocet component kind");
}

}  // namespace

avocet::BuildSpec
MakeAvocetBuildSpec(uint64_t document_count) {
    avocet::BuildSpec spec{avocet::ReadPolicy::Pinned, document_count};
    if (auto executor = config::GetKnowhereBuildExecutor()) {
        // Include the caller in the per-build limit; admit helpers across builds.
        const auto concurrency = std::min<size_t>(4, executor->numThreads());
        if (concurrency > 1) {
            spec.build_executor =
                std::make_shared<AvocetBuildExecutor>(std::move(executor));
            spec.build_concurrency = concurrency;
        }
    }
    return spec;
}

std::shared_ptr<storage::LocalDirectory>
CreateAvocetBuildDirectory(const std::string& parent) {
    if (parent.empty())
        return {};
    AssertInfo(
        parent.front() == '/' && parent.find('\0') == std::string::npos,
        "Avocet build staging parent must be absolute and contain no NUL");
    return storage::LocalDirectory::CreateOwned(
        parent, "avocet_build_XXXXXX", "Avocet build");
}

avocet::LocalFileIO
MakeAvocetLocalFileIO(const milvus::OpContext* context) {
    const auto priority = milvus::ResolveLoadPriority(context);
    return [priority](std::function<void()> operation) {
        return storage::RunLocalFileIOAsync(std::move(operation), priority);
    };
}

void
WriteAvocetArtifact(const avocet::IndexBuildResult& result,
                    std::span<const size_t> null_offsets,
                    int64_t scalar_version,
                    storage::IndexEntryWriter& sink,
                    milvus::OpContext* context) {
    AssertInfo(scalar_version >= AVOCET_MINIMUM_SCALAR_INDEX_VERSION,
               "Avocet artifact requires scalar version >= {}",
               AVOCET_MINIMUM_SCALAR_INDEX_VERSION);
    AssertInfo(null_offsets.size() <=
                   std::numeric_limits<size_t>::max() / sizeof(size_t),
               "Avocet null-offset byte size overflows size_t");
    sink.PutMeta(INVERTED_ENGINE, AVOCET_ENGINE);
    sink.PutMeta(SCALAR_INDEX_ENGINE_VERSION, scalar_version);
    sink.PutMeta(HAS_NULL, !null_offsets.empty());
    std::vector<std::string> names;
    names.reserve(4);
    result.WriteComponents(
        [&](avocet::ComponentKind kind,
            const avocet::ComponentProducer& produce) {
            std::string name = ComponentEntryName(kind);
            sink.WriteEntryStream(name, produce);
            names.push_back(std::move(name));
        },
        context);
    sink.PutMeta(FILE_NAMES, std::move(names));
    if (!null_offsets.empty()) {
        sink.WriteEntry(INDEX_NULL_OFFSET,
                        null_offsets.data(),
                        null_offsets.size() * sizeof(size_t));
    }
}

avocet::ComponentSource
OpenAvocetComponents(const storage::PackedIndexFile& file, int64_t version) {
    const auto& metadata = file.IndexMeta();
    const auto& directory = file.Directory();
    if (version < AVOCET_MINIMUM_SCALAR_INDEX_VERSION ||
        !metadata.contains(SCALAR_INDEX_ENGINE_VERSION) ||
        !metadata.at(SCALAR_INDEX_ENGINE_VERSION).is_number_integer() ||
        metadata.at(SCALAR_INDEX_ENGINE_VERSION) != version ||
        !metadata.contains(INVERTED_ENGINE) ||
        metadata.at(INVERTED_ENGINE) != AVOCET_ENGINE) {
        ThrowInfo(
            DataFormatBroken,
            "Avocet engine or scalar version disagrees with load metadata");
    }
    if (!metadata.contains(HAS_NULL) || !metadata.at(HAS_NULL).is_boolean() ||
        metadata.at(HAS_NULL) != directory.HasEntry(INDEX_NULL_OFFSET)) {
        ThrowInfo(DataFormatBroken,
                  "Avocet null sidecar disagrees with metadata");
    }
    std::set<std::string_view> components{
        AVOCET_INDEX_DIRECTORY, AVOCET_DICTIONARY, AVOCET_POSTINGS};
    const bool positions = directory.HasEntry(AVOCET_POSITIONS);
    if (positions)
        components.insert(AVOCET_POSITIONS);
    if (!metadata.contains(FILE_NAMES) || !metadata.at(FILE_NAMES).is_array() ||
        metadata.at(FILE_NAMES).size() != components.size()) {
        ThrowInfo(DataFormatBroken, "invalid Avocet component inventory");
    }
    for (const auto& name : metadata.at(FILE_NAMES)) {
        if (!name.is_string() ||
            !directory.HasEntry(name.get_ref<const std::string&>()) ||
            components.erase(name.get_ref<const std::string&>()) != 1) {
            ThrowInfo(DataFormatBroken, "invalid Avocet component name");
        }
    }
    for (const auto& entry : directory.Entries()) {
        if (entry.name != AVOCET_INDEX_DIRECTORY &&
            entry.name != AVOCET_DICTIONARY && entry.name != AVOCET_POSTINGS &&
            entry.name != AVOCET_POSITIONS && entry.name != INDEX_NULL_OFFSET &&
            entry.name != INDEX_NON_EXIST_OFFSET_FILE_NAME &&
            entry.name != INDEX_TYPE &&
            entry.name != storage::MILVUS_V3_META_ENTRY_NAME) {
            ThrowInfo(DataFormatBroken,
                      "unexpected Avocet artifact entry {}",
                      entry.name);
        }
    }
    const auto entry = [&](std::string_view name) {
        const auto& meta = directory.At(name);
        return avocet::EntrySource{
            file.OpenEntry(name), 0, meta.plaintext_size, meta.expected_crc};
    };
    return {
        entry(AVOCET_INDEX_DIRECTORY),
        entry(AVOCET_DICTIONARY),
        entry(AVOCET_POSTINGS),
        positions ? std::make_optional(entry(AVOCET_POSITIONS)) : std::nullopt};
}

// Sidecars are consumed in full; engine components retain their demand-read streams.
folly::coro::Task<void>
ReadAvocetSidecarAsync(const storage::PackedIndexFile& file,
                       std::string_view name,
                       void* output,
                       size_t bytes,
                       folly::CancellationToken token) {
    token = folly::cancellation_token_merge(
        token, co_await folly::coro::co_current_cancellation_token);
    storage::ThrowIfCancelled(token, "read Avocet sidecar");
    const auto& meta = file.Directory().At(name);
    AssertInfo(bytes == meta.plaintext_size,
               "Avocet sidecar target size mismatch");
    const auto input = file.OpenEntry(name);
    auto* data = static_cast<uint8_t*>(output);
    size_t done = 0;
    uint32_t crc = 0;
    while (done != bytes) {
        storage::ThrowIfCancelled(token, "read Avocet sidecar");
        // The borrowed destination must outlive the source operation, even after cancellation.
        const auto count = co_await folly::coro::co_withCancellation(
            folly::CancellationToken{},
            input->ReadAtAsync(
                data + done,
                done,
                std::min(bytes - done, size_t{8 * 1024 * 1024})));
        if (count == 0)
            ThrowInfo(FileReadFailed, "short Avocet sidecar read");
        storage::ThrowIfCancelled(token, "read Avocet sidecar");
        crc = storage::Crc32cUpdate(crc, data + done, count);
        done += count;
    }
    storage::ThrowIfCancelled(token, "read Avocet sidecar");
    if (crc != meta.expected_crc)
        ThrowInfo(DataFormatBroken, "Avocet sidecar CRC mismatch: {}", name);
}

}  // namespace milvus::index
