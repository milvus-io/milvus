// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include "storage/cached_storage.h"

#include <array>
#include <iostream>
#include <vector>
#include "cachinglayer/Manager.h"
#include "filemanager/impl/MemoryInputStream.h"
#include "folly/hash/Checksum.h"
#include "folly/ScopeGuard.h"

namespace {
using namespace avocet;
using namespace avocet::detail;
using milvus::cachinglayer::Manager;
constexpr int64_t kCapacity = 16 * 1024 * 1024;

void
Require(bool ok, const char* why) {
    if (!ok)
        throw std::runtime_error(why);
}

bool
Available(int64_t bytes = kCapacity) {
    auto& manager = Manager::GetInstance();
    const milvus::cachinglayer::ResourceUsage usage{bytes, kCapacity};
    const bool ok = manager.ReserveLoadingResourceWithTimeout(
        usage, std::chrono::milliseconds(0));
    if (ok)
        manager.ReleaseLoadingResource(usage);
    return ok;
}

template <class F>
void
Fails(F action, milvus::ErrorCode expected) {
    try {
        action();
    } catch (const milvus::SegcoreError& e) {
        Require(e.get_error_code() == expected, "wrong failure category");
        return;
    }
    throw std::runtime_error("expected failure");
}

class Input : public milvus::MemoryInputStream {
 public:
    explicit Input(std::vector<uint8_t> data = std::vector<uint8_t>(16))
        : MemoryInputStream(data.data(), data.size()), bytes(std::move(data)) {
    }

    std::vector<uint8_t> bytes;
    size_t reads = 0;
    size_t logical_size = bytes.size();

    size_t
    Size() const override {
        return logical_size;
    }

    size_t
    ReadAt(void* out, size_t offset, size_t count) override {
        ++reads;
        return MemoryInputStream::ReadAt(out, offset, count);
    }
};

EntrySource
Source(const std::shared_ptr<Input>& input) {
    return {input,
            0,
            input->logical_size,
            ~folly::crc32c(input->bytes.data(), input->bytes.size())};
}

void
Lifetime(CacheBacking kind) {
    Require(Available(), "previous owner leaked a charge");
    auto input = std::make_shared<Input>();
    auto storage = std::make_unique<CachedStorage>(
        std::vector<CachedEntry>{{Source(input), true}},
        kind,
        kind == CacheBacking::LocalFile ? "/tmp" : "");
    const auto bytes = storage->MetadataBytes();
    Require(bytes > 0 && Available() && input->reads == 0,
            "cold metadata must be reported without admission or payload I/O");
    const std::array ranges{ByteRange{0, 0, input->bytes.size()}};
    { auto lease = storage->Prepare(ranges, 4096, nullptr); }
    Require(storage->Evict(), "unpin did not allow payload eviction");
    Require(Available() && storage->MetadataBytes() == bytes,
            "payload eviction changed metadata reporting or leaked charges");
    {
        auto lease = storage->Prepare(ranges, 4096, nullptr);
        storage.reset();
        Require(!Available(), "lease lost its payload charge");
        Require(lease.Bytes(ranges[0]).size() == input->bytes.size(),
                "lease lost data");
    }
    Require(Available(), "last lease did not refund payload");
}

void
ConstructionAtFullBudget(CacheBacking kind) {
    auto& manager = Manager::GetInstance();
    const milvus::cachinglayer::ResourceUsage all{kCapacity, kCapacity};
    Require(manager.ReserveLoadingResourceWithTimeout(
                all, std::chrono::milliseconds(0)),
            "cannot fill budget");
    auto release =
        folly::makeGuard([&] { manager.ReleaseLoadingResource(all); });
    auto input = std::make_shared<Input>();
    const auto directory = kind == CacheBacking::LocalFile ? "/tmp" : "";
    CachedStorage empty({}, kind, directory);
    CachedStorage storage(
        {{Source(input), true}, {Source(input), true}}, kind, directory);
    Require(empty.MetadataBytes() > 0 &&
                storage.MetadataBytes() > empty.MetadataBytes(),
            "metadata reporting must include per-entry management objects");
    Require(input->reads == 0, "construction read payload");
    const std::array ranges{ByteRange{0, 0, input->bytes.size()}};
    Fails([&] { auto lease = storage.Prepare(ranges, 4096, nullptr); },
          milvus::InsufficientResource);
    Require(input->reads == 0, "failed payload admission started I/O");
}

void
FailedConstruction() {
    auto input = std::make_shared<Input>();
    auto empty = Source(input);
    empty.length = 0;
    empty.crc32c = 1;
    Fails(
        [&] {
            CachedStorage storage({{Source(input), true}, {empty, true}},
                                  CacheBacking::Memory);
        },
        milvus::DataFormatBroken);
    Require(Available() && input->reads == 0,
            "partially created slots leaked resources or read payload");
}
}  // namespace

TEST(AvocetCacheMetadata, Contracts) {
    Manager::ConfigureTieredStorage(
        {},
        {kCapacity, kCapacity, kCapacity, kCapacity, kCapacity, kCapacity},
        false,
        true,
        {0, false, 1000},
        std::chrono::milliseconds(0));
    Lifetime(CacheBacking::Memory);
    Lifetime(CacheBacking::LocalFile);
    ConstructionAtFullBudget(CacheBacking::Memory);
    ConstructionAtFullBudget(CacheBacking::LocalFile);
    FailedConstruction();
    std::cout << "cache metadata reporting/lifetime/failure checks passed\n";
}
