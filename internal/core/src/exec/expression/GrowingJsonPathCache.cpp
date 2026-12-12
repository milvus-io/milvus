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

#include "exec/expression/GrowingJsonPathCache.h"

#include <array>
#include <atomic>
#include <condition_variable>
#include <map>
#include <mutex>
#include <thread>
#include <tuple>

#include "cachinglayer/Manager.h"
#include "common/Json.h"
#include "exec/expression/EntryPool.h"

namespace milvus::exec {
namespace {
constexpr size_t kBlockRows = 4096;
// Conservative allowances for map nodes/shared ownership; the byte budget
// tracks requested allocations and metadata, not allocator RSS fragmentation.
constexpr size_t kNodeBytes = 128;

struct Charge {
    std::shared_ptr<ExprCacheMemoryBudget> budget;
    size_t bytes{0};
    explicit Charge(std::shared_ptr<ExprCacheMemoryBudget> b)
        : budget(std::move(b)) {
    }
    bool
    Reserve(size_t n) {
        if (!budget->TryAcquire(n))
            return false;
        try {
            cachinglayer::Manager::GetInstance().ChargeLoadedResource(
                {static_cast<int64_t>(n), 0});
        } catch (...) {
            budget->Release(n);
            throw;
        }
        bytes += n;
        return true;
    }
    ~Charge() {
        if (bytes != 0) {
            // Refund updates the accounting before waking queued loaders; a
            // wake-up allocation failure must neither terminate teardown nor
            // leak our private reservation. Do not retry an applied refund.
            try {
                cachinglayer::Manager::GetInstance().RefundLoadedResource(
                    {static_cast<int64_t>(bytes), 0});
            } catch (...) {
            }
            budget->Release(bytes);
        }
    }
};

CachedJsonNumber
Extract(const milvus::Json& json, const std::string& pointer) {
    // Raw parsing is deliberately outside all best-effort cache catches.
    auto result = json.at_numeric(pointer);
    if (result.error()) {
        switch (result.error()) {
            case simdjson::NO_SUCH_FIELD:
            case simdjson::INCORRECT_TYPE:
            case simdjson::INDEX_OUT_OF_BOUNDS:
                return {0, CachedJsonNumber::Kind::Invalid};
            default:
                // Preserve the evaluator's error-as-invalid behavior but do
                // not retain parser/resource/corruption failures in the cache.
                return {};
        }
    }
    const auto number = result.value();
    if (number.is_int64())
        return CachedJsonNumber::Signed(number.get_int64());
    if (number.is_uint64())
        return CachedJsonNumber::Unsigned(number.get_uint64());
    return CachedJsonNumber::Floating(number.get_double());
}
}  // namespace

class GrowingJsonPathCache::Path {
 public:
    struct Block {
        std::array<uint64_t, kBlockRows> values{};
        std::array<CachedJsonNumber::Kind, kBlockRows> states{};
    };
    struct ChargedBlock {
        Charge charge;
        std::unique_ptr<Block> data;
        explicit ChargedBlock(std::shared_ptr<ExprCacheMemoryBudget> budget)
            : charge(std::move(budget)) {
        }
    };
    // Reservations outlive the allocations they describe (reverse destruction).
    Charge charge;
    std::mutex mutex;
    bool retired{false};
    std::map<uint64_t, std::unique_ptr<ChargedBlock>> blocks;
    explicit Path(std::shared_ptr<ExprCacheMemoryBudget> budget)
        : charge(std::move(budget)) {
    }
};

struct GrowingJsonPathCache::Impl {
    using Key = std::tuple<uint64_t, int64_t, std::string>;
    struct Entry {
        Handle path;
        Clock::time_point accessed;
    };
    std::shared_ptr<ExprCacheMemoryBudget> budget =
        std::make_shared<ExprCacheMemoryBudget>(0);
    std::atomic<bool> enabled{false};
    std::mutex mutex;
    std::condition_variable cv;
    bool stopping{false};
    std::chrono::seconds idle{300};
    std::map<Key, Entry> entries;
    std::thread sweeper;

    static void
    Retire(const Handle& path) {
        std::lock_guard lock(path->mutex);
        path->retired = true;
    }
    void
    Expire(Clock::time_point now) {
        for (auto it = entries.begin(); it != entries.end();) {
            if (now - it->second.accessed >= idle) {
                Retire(it->second.path);
                it = entries.erase(it);
            } else {
                ++it;
            }
        }
    }
    ~Impl() {
        {
            std::lock_guard lock(mutex);
            stopping = true;
            for (auto& [key, entry] : entries) Retire(entry.path);
        }
        cv.notify_all();
        if (sweeper.joinable())
            sweeper.join();
    }
};

GrowingJsonPathCache::GrowingJsonPathCache() : impl_(std::make_unique<Impl>()) {
}
GrowingJsonPathCache::~GrowingJsonPathCache() = default;
GrowingJsonPathCache&
GrowingJsonPathCache::Instance() {
    // Cache reservations must be released before the accounting singleton.
    cachinglayer::Manager::GetInstance();
    static GrowingJsonPathCache cache;
    return cache;
}
void
GrowingJsonPathCache::Configure(bool enabled,
                                size_t bytes,
                                std::chrono::seconds idle) {
    std::lock_guard lock(impl_->mutex);
    impl_->enabled.store(false, std::memory_order_relaxed);
    for (auto& [key, entry] : impl_->entries) Impl::Retire(entry.path);
    impl_->entries.clear();
    impl_->budget->SetCapacity(bytes);
    impl_->idle = idle;
    if (!enabled || bytes == 0 || idle.count() <= 0)
        return;
    if (!impl_->sweeper.joinable()) {
        auto* state = impl_.get();
        impl_->sweeper = std::thread([state] {
            std::unique_lock lock(state->mutex);
            while (!state->cv.wait_for(lock, std::chrono::seconds(1), [state] {
                return state->stopping;
            })) {
                state->Expire(Clock::now());
            }
        });
    }
    impl_->enabled.store(true, std::memory_order_relaxed);
}
GrowingJsonPathCache::Handle
GrowingJsonPathCache::Acquire(uint64_t segment,
                              int64_t field,
                              const std::string& pointer) {
    if (!impl_->enabled.load(std::memory_order_relaxed))
        return {};
    try {
        std::lock_guard lock(impl_->mutex);
        if (!impl_->enabled.load(std::memory_order_relaxed))
            return {};
        const auto now = Clock::now();
        Impl::Key key{segment, field, pointer};
        auto it = impl_->entries.find(key);
        if (it != impl_->entries.end()) {
            if (now - it->second.accessed < impl_->idle) {
                it->second.accessed = now;
                return it->second.path;
            }
            Impl::Retire(it->second.path);
            impl_->entries.erase(it);
        }
        auto path = std::make_shared<Path>(impl_->budget);
        if (!path->charge.Reserve(sizeof(Path) + sizeof(Impl::Key) +
                                  pointer.capacity() + kNodeBytes))
            return {};
        impl_->entries.emplace(std::move(key), Impl::Entry{path, now});
        return path;
    } catch (...) {
        return {};  // Optional cache admission never fails a raw query.
    }
}
void
GrowingJsonPathCache::RemoveSegment(uint64_t segment) noexcept {
    std::lock_guard lock(impl_->mutex);
    auto it = impl_->entries.lower_bound(Impl::Key{segment, INT64_MIN, {}});
    while (it != impl_->entries.end() && std::get<0>(it->first) == segment) {
        Impl::Retire(it->second.path);
        it = impl_->entries.erase(it);
    }
}
size_t
GrowingJsonPathCache::MemoryUsage() const {
    return impl_->budget->GetUsedBytes();
}
void
GrowingJsonPathCache::GetBatch(const Handle& path,
                               int64_t start,
                               const int32_t* offsets,
                               std::span<CachedJsonNumber> values) noexcept {
    if (!path)
        return;
    std::lock_guard lock(path->mutex);
    // Keep a local block cursor: sequential reads need one directory lookup
    // per block, not one lookup per row.
    uint64_t current = UINT64_MAX;
    const Path::Block* block = nullptr;
    for (size_t i = 0; i < values.size(); ++i) {
        const int64_t row = offsets ? offsets[i] : start + i;
        if (row < 0)
            continue;
        const auto id = static_cast<uint64_t>(row) / kBlockRows;
        if (id != current) {
            current = id;
            auto it = path->blocks.find(id);
            block = it == path->blocks.end() ? nullptr : it->second->data.get();
        }
        if (block) {
            const auto slot = row % kBlockRows;
            values[i] = {block->values[slot], block->states[slot]};
        }
    }
}
void
GrowingJsonPathCache::PutBatch(
    const Handle& path,
    int64_t start,
    const int32_t* offsets,
    std::span<const CachedJsonNumber> values) noexcept {
    if (!path)
        return;
    try {
        std::lock_guard lock(path->mutex);
        if (path->retired)
            return;
        uint64_t current = UINT64_MAX;
        Path::Block* block = nullptr;
        for (size_t i = 0; i < values.size(); ++i) {
            if (values[i].kind == CachedJsonNumber::Kind::Unknown)
                continue;
            const int64_t row = offsets ? offsets[i] : start + i;
            if (row < 0)
                continue;
            const auto id = static_cast<uint64_t>(row) / kBlockRows;
            if (id != current) {
                current = id;
                auto it = path->blocks.find(id);
                if (it == path->blocks.end()) {
                    auto candidate = std::make_unique<Path::ChargedBlock>(
                        path->charge.budget);
                    if (!candidate->charge.Reserve(sizeof(Path::Block) +
                                                   sizeof(Path::ChargedBlock) +
                                                   kNodeBytes)) {
                        block = nullptr;
                        continue;
                    }
                    candidate->data = std::make_unique<Path::Block>();
                    it = path->blocks.emplace(id, std::move(candidate)).first;
                }
                block = it->second->data.get();
            }
            if (block) {
                const auto slot = row % kBlockRows;
                if (block->states[slot] == CachedJsonNumber::Kind::Unknown) {
                    block->values[slot] = values[i].bits;
                    block->states[slot] = values[i].kind;
                }
            }
        }
    } catch (...) {
        // Allocation/accounting failure leaves previously published cells valid.
    }
}

GrowingJsonPathCache::Batch::Batch(bool eligible,
                                   uint64_t segment,
                                   int64_t field,
                                   const std::string& pointer,
                                   int64_t start,
                                   const int32_t* offsets,
                                   size_t size) noexcept
    : start_(start), offsets_(offsets) {
    if (!eligible)
        return;
    try {
        path_ = Instance().Acquire(segment, field, pointer);
        if (path_) {
            values_.resize(size);
            GetBatch(path_, start_, offsets_, values_);
        }
    } catch (...) {
        path_.reset();
        values_.clear();
    }
}
CachedJsonNumber
GrowingJsonPathCache::Batch::Read(size_t position,
                                  const milvus::Json& json,
                                  const std::string& pointer) {
    if (path_ && values_[position].kind != CachedJsonNumber::Kind::Unknown)
        return values_[position];
    auto result = Extract(json, pointer);
    if (path_ && result.kind != CachedJsonNumber::Kind::Unknown) {
        values_[position] = result;
        dirty_ = true;
    }
    return result;
}
void
GrowingJsonPathCache::Batch::Flush() noexcept {
    if (dirty_) {
        PutBatch(path_, start_, offsets_, values_);
        dirty_ = false;
    }
}
}  // namespace milvus::exec
