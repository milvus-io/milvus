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

#include "cachinglayer/Manager.h"
#include "log/Log.h"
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
        if (end <= accepted_end_)
            return;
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
    void
    Complete(bool force) {
        // Empty publication below the gate is successful, not a failed append.
        if (accepted_end_ < kMinSortedArrayStringRows) {
            settled_end_ = accepted_end_;
            return;
        }
        const size_t sorted_end = generation_ ? generation_->sorted.Count() : 0;
        if (settled_end_ == accepted_end_ &&
            (!force || sorted_end == accepted_end_))
            return;
        auto source = source_->Pin(accepted_end_);
        auto frozen = validity_.Freeze();
        auto next = generation_;
        const bool rebuild =
            !next || accepted_end_ - sorted_end >= options_.rebuild_rows ||
            (force && accepted_end_ != sorted_end);
        if (rebuild) {
            TargetBitmap valid;
            ValidityView view;
            std::optional<SortedArrayCharge> scratch_charge;
            if (!frozen.AllValid()) {
                valid = frozen.ToBitmap();
                scratch_charge.emplace(
                    memory_, ((valid.size() + 63) / 64) * sizeof(uint64_t));
                view = ValidityView::FromPacked(
                    reinterpret_cast<const uint8_t*>(valid.data()));
            }
            next = std::make_shared<SortedStringGeneration>(
                source, accepted_end_, view, memory_);
        }
        auto state = std::make_shared<SortedStringReadState>(
            source, next, std::move(frozen), validity_charge_, memory_);
        auto publication =
            std::make_shared<SortedStringPublication>(std::move(state));
        // Neither generation nor settled boundary changes until publication succeeds.
        PublishSnapshot(std::move(publication), accepted_end_);
        generation_ = std::move(next);
        settled_end_ = accepted_end_;
        if (rebuild) {
            try {
                LOG_INFO(
                    "growing sorted string array published: segment={}, "
                    "field={}, sorted_end={}, accepted_end={}",
                    options_.segment_id,
                    options_.field_id,
                    generation_->sorted.Count(),
                    accepted_end_);
            } catch (const std::bad_alloc&) {
                // Diagnostic formatting must not fail an already published append.
            }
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
};

}  // namespace

std::unique_ptr<IGrowingIndex>
CreateSortedArrayGrowingIndex(std::shared_ptr<const GrowingStringSource> source,
                              SortedArrayOptions options) {
    return std::make_unique<SortedStringGrowingIndex>(std::move(source),
                                                      options);
}
}  // namespace milvus::index
