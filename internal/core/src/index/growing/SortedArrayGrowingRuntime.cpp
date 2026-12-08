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

#include "index/growing/SortedArrayGrowingIndex.h"

#include <algorithm>
#include <atomic>
#include <array>
#include <limits>
#include <mutex>
#include <utility>
#include <vector>

#include <folly/CancellationToken.h>
#include <folly/futures/Future.h>

#include "cachinglayer/Manager.h"
#include "log/Log.h"
#include "storage/ThreadPools.h"
#include "index/contracts/growing/IGrowingIndex.h"
#include "index/contracts/query/INullReader.h"
#include "index/contracts/query/IPatternMatchReader.h"
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/growing/GrowingScalarSource.h"

namespace milvus::index {
namespace {

// Standard PMR allocations keep both replacement and retained generations
// charged. This resource owns no raw column memory.
class SortedArrayMemory final : public std::pmr::memory_resource {
 public:
    void
    Charge(size_t bytes) {
        cachinglayer::Manager::GetInstance().ChargeLoadedResource(
            {static_cast<int64_t>(bytes), 0});
        bytes_.fetch_add(bytes, std::memory_order_relaxed);
    }
    void
    Refund(size_t bytes) noexcept {
        cachinglayer::Manager::GetInstance().RefundLoadedResource(
            {static_cast<int64_t>(bytes), 0});
        bytes_.fetch_sub(bytes, std::memory_order_relaxed);
    }
    size_t
    Bytes() const {
        return bytes_.load(std::memory_order_relaxed);
    }

 private:
    void*
    do_allocate(size_t bytes, size_t alignment) override {
        auto* p = std::pmr::new_delete_resource()->allocate(bytes, alignment);
        try {
            Charge(bytes);
        } catch (...) {
            std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
            throw;
        }
        return p;
    }
    void
    do_deallocate(void* p, size_t bytes, size_t alignment) override {
        std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
        Refund(bytes);
    }
    bool
    do_is_equal(
        const std::pmr::memory_resource& other) const noexcept override {
        return this == &other;
    }
    std::atomic<size_t> bytes_{0};
};

// For non-PMR buffers/objects, retain a charge for precisely the same lifetime.
struct SortedArrayCharge {
    SortedArrayCharge(std::shared_ptr<SortedArrayMemory> memory, size_t bytes)
        : memory(std::move(memory)), bytes(bytes) {
        this->memory->Charge(bytes);
    }
    ~SortedArrayCharge() {
        memory->Refund(bytes);
    }
    SortedArrayCharge(const SortedArrayCharge&) = delete;
    SortedArrayCharge&
    operator=(const SortedArrayCharge&) = delete;
    std::shared_ptr<SortedArrayMemory> memory;
    size_t bytes;
};

struct SortedStringGeneration {
    SortedStringGeneration(
        std::shared_ptr<const GrowingStringSource::View> source,
        size_t end,
        const std::shared_ptr<SortedArrayMemory>& memory,
        const SortedStringArraySnapshot* previous)
        : charge(memory, sizeof(*this)),
          sorted(std::move(source), end, {}, memory, previous) {
    }
    SortedArrayCharge charge;
    SortedStringArraySnapshot sorted;
};

struct SortedStringReadState {
    SortedStringReadState(
        std::shared_ptr<const GrowingStringSource::View> source,
        std::shared_ptr<const SortedStringGeneration> generation,
        size_t row_end,
        const std::shared_ptr<SortedArrayMemory>& memory)
        : charge(memory, sizeof(*this)),
          source(std::move(source)),
          generation(std::move(generation)),
          row_end(row_end) {
    }
    SortedArrayCharge charge;
    const std::shared_ptr<const GrowingStringSource::View> source;
    const std::shared_ptr<const SortedStringGeneration> generation;
    const size_t row_end;
};

class SortedStringReader final
    : public IIndexReaderBase,
      public IScalarPredicateReader<std::string_view>,
      public INullReader,
      public IPatternMatchReader {
 public:
    SortedStringReader(std::shared_ptr<const SortedStringReadState> state,
                       size_t end)
        : state_(std::move(state)), count_(std::min(end, state_->row_end)) {
    }
    ReaderCaps
    Caps() const override {
        return {.predicate = true, .pattern_match = true};
    }
    Domain
    CoordDomain() const override {
        return Domain::Row;
    }
    DataType
    ValueType() const override {
        return DataType::VARCHAR;
    }
    int64_t
    Count() const override {
        return count_;
    }

    TargetBitmap
    In(size_t n, const std::string_view* values) const override {
        auto result =
            Prefix([&](const auto& s) { return s.In(n, values, count_); });
        if (count_ > state_->generation->sorted.Count() && n != 0) {
            std::vector<std::string_view> terms(values, values + n);
            std::sort(terms.begin(), terms.end());
            terms.erase(std::unique(terms.begin(), terms.end()), terms.end());
            Tail(result, [&](std::string_view value) {
                return std::binary_search(terms.begin(), terms.end(), value);
            });
        }
        return ValidOnly(std::move(result));
    }
    TargetBitmap
    NotIn(size_t n, const std::string_view* values) const override {
        auto result = In(n, values);
        result.flip();
        return ValidOnly(std::move(result));
    }
    TargetBitmap
    Range(const std::string_view& value, CompareOp op) const override {
        // Select a comparison once, rather than branch on the operation per row.
        switch (op) {
            case CompareOp::Equal:
                return Compare(
                    value, bitset::CompareOpType::EQ, std::equal_to<>{});
            case CompareOp::NotEqual:
                return Compare(
                    value, bitset::CompareOpType::NE, std::not_equal_to<>{});
            case CompareOp::LessThan:
                return Compare(value, bitset::CompareOpType::LT, std::less<>{});
            case CompareOp::LessEqual:
                return Compare(
                    value, bitset::CompareOpType::LE, std::less_equal<>{});
            case CompareOp::GreaterThan:
                return Compare(
                    value, bitset::CompareOpType::GT, std::greater<>{});
            case CompareOp::GreaterEqual:
                return Compare(
                    value, bitset::CompareOpType::GE, std::greater_equal<>{});
        }
        ThrowInfo(UnexpectedError, "invalid sorted string comparison");
    }
    TargetBitmap
    Range(const std::string_view& lo,
          bool lo_inc,
          const std::string_view& hi,
          bool hi_inc) const override {
        if (lo > hi || (lo == hi && (!lo_inc || !hi_inc)))
            return TargetBitmap(count_, false);
        auto result = Prefix([&](const auto& s) {
            return s.Range(lo, lo_inc, hi, hi_inc, count_);
        });
        Tail(result, [&](std::string_view value) {
            return (lo_inc ? value >= lo : value > lo) &&
                   (hi_inc ? value <= hi : value < hi);
        });
        return ValidOnly(std::move(result));
    }
    bool
    ShouldUseForOp(PatternOp op, std::string_view) const override {
        return op == PatternOp::PrefixMatch;
    }
    TargetBitmap
    PatternMatch(std::string_view pattern, PatternOp op) const override {
        AssertInfo(op == PatternOp::PrefixMatch,
                   "sorted string reader only supports literal prefix");
        auto result =
            Prefix([&](const auto& s) { return s.Prefix(pattern, count_); });
        Tail(result, [&](std::string_view value) {
            return value.starts_with(pattern);
        });
        return ValidOnly(std::move(result));
    }
    TargetBitmap
    IsNotNull() const override {
        auto result = state_->generation->sorted.IsNotNull(count_);
        const auto begin = result.size();
        result.resize(count_, true);
        if (state_->source->IsNullable() && begin < count_) {
            std::array<bool, 4096> valid;
            for (size_t row = begin; row < count_;) {
                const auto n = std::min(valid.size(), count_ - row);
                state_->source->CopyValidity(row, n, valid.data());
                for (size_t i = 0; i < n; ++i)
                    if (!valid[i])
                        result.reset(row + i);
                row += n;
            }
        }
        return result;
    }
    TargetBitmap
    IsNull() const override {
        auto result = IsNotNull();
        result.flip();
        return result;
    }

 private:
    template <typename Predicate>
    TargetBitmap
    Compare(std::string_view value,
            bitset::CompareOpType op,
            Predicate predicate) const {
        auto result =
            Prefix([&](const auto& s) { return s.Range(value, op, count_); });
        Tail(result,
             [&](std::string_view row) { return predicate(row, value); });
        return ValidOnly(std::move(result));
    }
    template <typename Evaluate>
    TargetBitmap
    Prefix(Evaluate evaluate) const {
        auto result = evaluate(state_->generation->sorted);
        result.resize(count_, false);
        return result;
    }
    template <typename Predicate>
    void
    Tail(TargetBitmap& result, Predicate predicate) const {
        const auto end = state_->generation->sorted.Count();
        if (count_ <= end)
            return;
        state_->source->VisitRange(
            end, count_, [&](int64_t begin, std::span<const std::string> rows) {
                for (size_t i = 0; i < rows.size(); ++i)
                    if (predicate(std::string_view(rows[i])))
                        result.set(begin + i);
            });
    }
    TargetBitmap
    ValidOnly(TargetBitmap result) const {
        if (state_->source->IsNullable())
            result &= IsNotNull();
        return result;
    }
    const std::shared_ptr<const SortedStringReadState> state_;
    const size_t count_;
};

class SortedStringPublication final : public IIndex {
 public:
    explicit SortedStringPublication(
        std::shared_ptr<const SortedStringReadState> state)
        : state_(std::move(state)) {
    }
    IndexMetadata
    Metadata() const override {
        return {{.predicate = true, .pattern_match = true},
                Domain::Row,
                DataType::VARCHAR,
                static_cast<int64_t>(state_->row_end)};
    }
    IIndexReaderBasePtr
    CreateReader(milvus::OpContext*) const override {
        return std::make_unique<SortedStringReader>(state_, state_->row_end);
    }
    IIndexReaderBasePtr
    CreateReaderForRows(milvus::OpContext*, int64_t end) const override {
        AssertInfo(end >= 0,
                   "sorted string query row bound must be nonnegative");
        return std::make_unique<SortedStringReader>(state_, end);
    }
    void
    CancelWarmup() const override {
    }

 private:
    const std::shared_ptr<const SortedStringReadState> state_;
};

class SortedStringGrowingIndex final : public IGrowingIndex {
 public:
    SortedStringGrowingIndex(std::shared_ptr<const GrowingStringSource> source,
                             SortedArrayOptions options)
        : memory_(std::make_shared<SortedArrayMemory>()),
          source_(std::move(source)),
          options_(options) {
        AssertInfo(
            source_ && options_.rebuild_rows > 0,
            "sorted string source and positive rebuild threshold are required");
    }
    ~SortedStringGrowingIndex() override {
        cancellation_.requestCancellation();
    }
    void
    OnRawDataReady(int64_t end) noexcept override {
        if (end < 0 || static_cast<uint64_t>(end) > UINT32_MAX)
            return;
        auto current = completed_end_.load(std::memory_order_relaxed);
        while (current < end &&
               !completed_end_.compare_exchange_weak(current, end)) {
        }
        CommitIfNeeded();
    }
    void
    CommitIfNeeded() noexcept override {
        Maintain(false);
    }
    void
    Flush() override {
        Maintain(true);
    }
    GrowingIndexSnapshotPin
    PinSnapshot(milvus::OpContext* op_ctx,
                std::optional<int64_t> query_row_end) const override {
        const auto end = query_row_end.value_or(completed_end_.load());
        AssertInfo(end >= 0 && static_cast<uint64_t>(end) <= UINT32_MAX,
                   "invalid sorted string query row bound");
        auto generation = std::atomic_load(&generation_);
        if (!generation)
            return {};
        // Invalid raw bounds remain errors. Only allocation failure of this
        // optional request reader falls back to the ordinary raw evaluator.
        std::shared_ptr<const GrowingStringSource::View> source;
        try {
            source = source_->Pin(end);
        } catch (const std::bad_alloc&) {
            return {};
        }
        try {
            auto state = std::make_shared<SortedStringReadState>(
                std::move(source), std::move(generation), end, memory_);
            return MakeSnapshotPin(
                std::make_shared<SortedStringPublication>(std::move(state)),
                end,
                op_ctx);
        } catch (const std::bad_alloc&) {
            return {};
        }
    }
    DataType
    ValueType() const override {
        return DataType::VARCHAR;
    }
    std::string
    Family() const override {
        return "GROWING_STRING_SORTED_ARRAY";
    }
    std::optional<size_t>
    MemoryUsage() const override {
        return memory_->Bytes();
    }

 private:
    using BuildFuture =
        folly::SemiFuture<std::shared_ptr<const SortedStringGeneration>>;

    void
    Maintain(bool force) noexcept {
        // A notifier never waits for another query/notifier or a worker.
        std::unique_lock lock(writer_mutex_, std::try_to_lock);
        if (!lock.owns_lock())
            return;
        const auto end = static_cast<size_t>(completed_end_.load());
        if (force)
            flush_end_ = end;
        if (pending_.valid() && pending_.isReady()) {
            // Remove even an exceptional future before observing its value.
            auto ready = std::move(pending_);
            pending_ = BuildFuture::makeEmpty();
            try {
                auto next = std::move(ready).get();
                if (next)
                    std::atomic_store(&generation_, std::move(next));
                else
                    failed_end_ = build_end_;
            } catch (...) {
                failed_end_ = build_end_;
            }
        }
        auto generation = std::atomic_load(&generation_);
        const auto sorted_end = generation ? generation->sorted.Count() : 0;
        if (pending_.valid() || end < kMinSortedArrayStringRows ||
            end <= sorted_end || (!force && failed_end_ == end) ||
            (generation && sorted_end >= flush_end_ &&
             end - sorted_end < options_.rebuild_rows))
            return;
        build_end_ = end;
        try {
            auto* executor = options_.build_executor;
            if (!executor)
                executor = &ThreadPools::GetExecutor(ThreadPoolPriority::LOW);
            // Raw pinning, validity collection and sorting all run on LOW.
            // The job retains its inputs and never accesses the index owner.
            pending_ =
                folly::via(
                    executor,
                    [source = source_,
                     memory = memory_,
                     generation,
                     end,
                     token = cancellation_.getToken()]()
                        -> std::shared_ptr<const SortedStringGeneration> {
                        if (token.isCancellationRequested())
                            return {};
                        auto pinned = source->Pin(end);
                        auto built = std::make_shared<SortedStringGeneration>(
                            pinned,
                            end,
                            memory,
                            generation ? &generation->sorted : nullptr);
                        if (token.isCancellationRequested())
                            return {};
                        return built;
                    })
                    .semi();
        } catch (...) {
            failed_end_ = end;
        }
    }
    const std::shared_ptr<SortedArrayMemory> memory_;
    const std::shared_ptr<const GrowingStringSource> source_;
    const SortedArrayOptions options_;
    std::mutex writer_mutex_;
    std::atomic<int64_t> completed_end_{0};
    std::shared_ptr<const SortedStringGeneration> generation_;
    size_t build_end_{0};
    size_t failed_end_{0};
    size_t flush_end_{0};
    folly::CancellationSource cancellation_;
    BuildFuture pending_{BuildFuture::makeEmpty()};
};

}  // namespace

std::unique_ptr<IGrowingIndex>
CreateSortedArrayGrowingIndex(std::shared_ptr<const GrowingStringSource> source,
                              SortedArrayOptions options) {
    return std::make_unique<SortedStringGrowingIndex>(std::move(source),
                                                      options);
}
}  // namespace milvus::index
