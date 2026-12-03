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
#include <limits>
#include <mutex>
#include <utility>
#include <vector>

#include <folly/CancellationToken.h>
#include <folly/futures/Future.h>

#include "cachinglayer/Manager.h"
#include "log/Log.h"
#include "storage/ThreadPools.h"
#include "index/SharedValidityBitmap.h"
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
        ValidityView validity,
        const std::shared_ptr<SortedArrayMemory>& memory)
        : charge(memory, sizeof(*this)),
          sorted(std::move(source), end, validity, memory) {
    }
    SortedArrayCharge charge;
    SortedStringArraySnapshot sorted;
};

struct SortedStringReadState {
    SortedStringReadState(
        std::shared_ptr<const GrowingStringSource::View> source,
        std::shared_ptr<const SortedStringGeneration> generation,
        SharedValidityBitmap::Snapshot validity,
        std::shared_ptr<SortedArrayCharge> validity_charge,
        const std::shared_ptr<SortedArrayMemory>& memory)
        : charge(memory, sizeof(*this)),
          source(std::move(source)),
          generation(std::move(generation)),
          validity(std::move(validity)),
          validity_charge(std::move(validity_charge)) {
    }
    SortedArrayCharge charge;
    const std::shared_ptr<const GrowingStringSource::View> source;
    const std::shared_ptr<const SortedStringGeneration> generation;
    const SharedValidityBitmap::Snapshot validity;
    const std::shared_ptr<SortedArrayCharge> validity_charge;
};

class SortedStringReader final
    : public IIndexReaderBase,
      public IScalarPredicateReader<std::string_view>,
      public INullReader,
      public IPatternMatchReader {
 public:
    SortedStringReader(std::shared_ptr<const SortedStringReadState> state,
                       size_t end)
        : state_(std::move(state)),
          count_(std::min(end, state_->validity.Count())) {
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
        return state_->validity.ToBitmap(count_);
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
        if (!state_->validity.AllValid())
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
                static_cast<int64_t>(state_->validity.Count())};
    }
    IIndexReaderBasePtr
    CreateReader(milvus::OpContext*) const override {
        return std::make_unique<SortedStringReader>(state_,
                                                    state_->validity.Count());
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

class SortedStringGrowingIndex final : public IGrowingIndex,
                                       public IAppendable<TextBatch> {
 public:
    SortedStringGrowingIndex(std::shared_ptr<const GrowingStringSource> source,
                             SortedArrayOptions options)
        : memory_(std::make_shared<SortedArrayMemory>()),
          source_(std::move(source)),
          options_(options),
          validity_(64) {
        AssertInfo(
            source_ && options_.rebuild_rows > 0,
            "sorted string source and positive rebuild threshold are required");
    }
    ~SortedStringGrowingIndex() override {
        cancellation_.requestCancellation();
    }
    void
    CommitIfNeeded() override {
        std::unique_lock lock(writer_mutex_, std::try_to_lock);
        if (lock.owns_lock())
            Complete(false);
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
    void
    Flush() override {
        std::lock_guard lock(writer_mutex_);
        Complete(true);
    }
    void
    Append(int64_t begin, const TextBatch& batch) override {
        AssertInfo(begin >= 0 &&
                       static_cast<uint64_t>(begin) <=
                           std::numeric_limits<uint32_t>::max() &&
                       batch.row_count <= std::numeric_limits<uint32_t>::max() -
                                              static_cast<uint64_t>(begin),
                   "sorted string append exceeds uint32 row domain");
        const size_t end = begin + batch.row_count;
        std::lock_guard lock(writer_mutex_);
        if (settled_end_ != accepted_end_)
            Complete(false);
        if (end <= accepted_end_) {
            Complete(false);
            return;
        }
        AssertInfo(
            static_cast<size_t>(begin) == accepted_end_ && batch.values,
            "sorted string append must provide the next raw-ready range");
        const bool has_null =
            batch.valid &&
            std::find(batch.valid, batch.valid + batch.row_count, false) !=
                batch.valid + batch.row_count;
        std::shared_ptr<SortedArrayCharge> replacement;
        validity_.PrepareAppend(end, has_null, [&](size_t bytes) {
            replacement = std::make_shared<SortedArrayCharge>(memory_, bytes);
        });
        if (replacement)
            validity_charge_ = std::move(replacement);
        if (has_null)
            for (size_t i = 0; i < batch.row_count; ++i)
                if (!batch.valid[i])
                    validity_.AppendNull(begin + i);
        validity_.FinishAppend(end);
        accepted_end_ = end;
        Complete(false);
    }

 private:
    using BuildFuture =
        folly::SemiFuture<std::shared_ptr<const SortedStringGeneration>>;

    void
    Complete(bool force) {
        if (force)
            flush_end_ = accepted_end_;
        // A failed publication leaves the ready result available for retry.
        auto next = generation_;
        const bool ready = pending_.valid() && pending_.isReady();
        if (ready) {
            try {
                next = pending_.value();
            } catch (const std::bad_alloc&) {
                // Executor submission can store allocation failure in the
                // future before our worker runs. Other exceptions propagate.
                next.reset();
            }
            if (!next) {
                next = generation_;
                failed_end_ = build_end_;
            }
        }
        if (next && (next != generation_ || settled_end_ != accepted_end_)) {
            auto state = std::make_shared<SortedStringReadState>(
                source_->Pin(accepted_end_),
                next,
                validity_.Freeze(),
                validity_charge_,
                memory_);
            auto publication =
                std::make_shared<SortedStringPublication>(std::move(state));
            PublishSnapshot(std::move(publication), accepted_end_);
            generation_ = std::move(next);
        }
        // Cold owners retain complete raw fallback while their first build runs.
        settled_end_ = accepted_end_;
        if (ready) {
            pending_ = BuildFuture::makeEmpty();
            try {
                LOG_INFO(
                    "growing sorted string build completed: segment={}, "
                    "field={}, build_end={}, sorted_end={}, accepted_end={}",
                    options_.segment_id,
                    options_.field_id,
                    build_end_,
                    generation_ ? generation_->sorted.Count() : 0,
                    accepted_end_);
            } catch (const std::bad_alloc&) {
                // Diagnostics must not fail a completed publication.
            }
        }
        const size_t sorted_end = generation_ ? generation_->sorted.Count() : 0;
        if (pending_.valid() || accepted_end_ < kMinSortedArrayStringRows ||
            sorted_end == accepted_end_ ||
            (!force && failed_end_ == accepted_end_) ||
            (generation_ && sorted_end >= flush_end_ &&
             accepted_end_ - sorted_end < options_.rebuild_rows))
            return;

        // Capture only owned inputs. The worker never accesses this publisher.
        build_end_ = accepted_end_;
        try {
            auto source = source_->Pin(build_end_);
            auto frozen = validity_.Freeze();
            auto* executor = options_.build_executor;
            if (!executor)
                executor = &ThreadPools::GetExecutor(ThreadPoolPriority::LOW);
            pending_ =
                folly::via(
                    executor,
                    [source = std::move(source),
                     frozen = std::move(frozen),
                     validity_charge = validity_charge_,
                     memory = memory_,
                     end = build_end_,
                     token = cancellation_.getToken()]()
                        -> std::shared_ptr<const SortedStringGeneration> {
                        if (token.isCancellationRequested())
                            return {};
                        try {
                            TargetBitmap valid;
                            ValidityView view;
                            std::optional<SortedArrayCharge> scratch;
                            if (!frozen.AllValid()) {
                                scratch.emplace(memory,
                                                ((frozen.Count() + 63) / 64) *
                                                    sizeof(uint64_t));
                                valid = frozen.ToBitmap();
                                view = ValidityView::FromPacked(
                                    reinterpret_cast<const uint8_t*>(
                                        valid.data()));
                            }
                            auto built =
                                std::make_shared<SortedStringGeneration>(
                                    source, end, view, memory);
                            if (token.isCancellationRequested())
                                return {};
                            return built;
                        } catch (const std::bad_alloc&) {
                            // Optional optimization: keep raw/old-prefix
                            // service and retry on a later append or Flush.
                            return {};
                        }
                    })
                    .semi();
        } catch (const std::bad_alloc&) {
            failed_end_ = build_end_;
        }
    }
    const std::shared_ptr<SortedArrayMemory> memory_;
    const std::shared_ptr<const GrowingStringSource> source_;
    const SortedArrayOptions options_;
    std::mutex writer_mutex_;
    SharedValidityBitmap validity_;
    std::shared_ptr<SortedArrayCharge> validity_charge_;
    std::shared_ptr<const SortedStringGeneration> generation_;
    size_t accepted_end_{0};
    size_t settled_end_{0};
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
