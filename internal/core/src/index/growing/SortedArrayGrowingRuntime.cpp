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
#include "index/contracts/query/IScalarPredicateReader.h"
#include "index/growing/GrowingScalarSource.h"

namespace milvus::index {
namespace {

// Standard PMR allocations keep both replacement and retained generations
// charged. This resource owns no raw column memory and changes no BT allocator.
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

struct SortedArrayGeneration {
    SortedArrayGeneration(const GrowingScalarSource& source,
                          size_t end,
                          ValidityView validity,
                          const std::shared_ptr<SortedArrayMemory>& memory)
        : charge(memory, sizeof(*this)), sorted(source, end, validity, memory) {
    }
    SortedArrayCharge charge;
    SortedArraySnapshot sorted;
};

struct SortedArrayReadState {
    SortedArrayReadState(
        std::shared_ptr<const GrowingScalarSource> source,
        std::shared_ptr<const SortedArrayGeneration> generation,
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
    const std::shared_ptr<const GrowingScalarSource> source;
    const std::shared_ptr<const SortedArrayGeneration> generation;
    const SharedValidityBitmap::Snapshot validity;
    const std::shared_ptr<SortedArrayCharge> validity_charge;
};

class SortedArrayReader final : public IIndexReaderBase,
                                public IScalarPredicateReader<int64_t>,
                                public INullReader {
 public:
    SortedArrayReader(std::shared_ptr<const SortedArrayReadState> state,
                      size_t query_row_end)
        : state_(std::move(state)),
          count_(std::min(query_row_end, state_->validity.Count())) {
    }
    ReaderCaps
    Caps() const override {
        return {.predicate = true};
    }
    Domain
    CoordDomain() const override {
        return Domain::Row;
    }
    DataType
    ValueType() const override {
        return DataType::INT64;
    }
    int64_t
    Count() const override {
        return count_;
    }

    TargetBitmap
    In(size_t n, const int64_t* values) const override {
        AssertInfo(n == 0 || values != nullptr,
                   "sorted membership has null terms");
        // No Expr dependency. Sort query terms once; the raw tail holds no copy
        // of column values and probes only initialized rows in this request.
        std::vector<int64_t> terms;
        if (n != 0)
            terms.assign(values, values + n);
        std::sort(terms.begin(), terms.end());
        terms.erase(std::unique(terms.begin(), terms.end()), terms.end());
        auto result = Prefix([&](const auto& s) {
            return s.In(terms.size(), terms.data(), count_);
        });
        Tail([&](int64_t begin, std::span<const int64_t> rows) {
            for (size_t i = 0; i < rows.size(); ++i)
                if (std::binary_search(terms.begin(), terms.end(), rows[i]))
                    result.set(begin + i);
        });
        return ValidOnly(std::move(result));
    }
    TargetBitmap
    NotIn(size_t n, const int64_t* values) const override {
        auto result = In(n, values);
        result.flip();
        return ValidOnly(std::move(result));
    }
    TargetBitmap
    Range(const int64_t& value, CompareOp op) const override {
        const auto compare = Compare(op);
        auto result = Prefix(
            [&](const auto& s) { return s.Range(value, compare, count_); });
        Tail([&](int64_t begin, std::span<const int64_t> rows) {
            result.view(begin, rows.size())
                .inplace_compare_val(rows.data(), rows.size(), value, compare);
        });
        return ValidOnly(std::move(result));
    }
    TargetBitmap
    Range(const int64_t& lo,
          bool lo_inc,
          const int64_t& hi,
          bool hi_inc) const override {
        if (lo > hi || (lo == hi && (!lo_inc || !hi_inc)))
            return TargetBitmap(count_, false);
        auto result = Prefix([&](const auto& s) {
            return s.Range(lo, lo_inc, hi, hi_inc, count_);
        });
        const auto range = lo_inc ? (hi_inc ? bitset::RangeType::IncInc
                                            : bitset::RangeType::IncExc)
                                  : (hi_inc ? bitset::RangeType::ExcInc
                                            : bitset::RangeType::ExcExc);
        Tail([&](int64_t begin, std::span<const int64_t> rows) {
            result.view(begin, rows.size())
                .inplace_within_range_val(
                    lo, hi, rows.data(), rows.size(), range);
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
    static bitset::CompareOpType
    Compare(CompareOp op) {
        switch (op) {
            case CompareOp::Equal:
                return bitset::CompareOpType::EQ;
            case CompareOp::NotEqual:
                return bitset::CompareOpType::NE;
            case CompareOp::LessThan:
                return bitset::CompareOpType::LT;
            case CompareOp::LessEqual:
                return bitset::CompareOpType::LE;
            case CompareOp::GreaterThan:
                return bitset::CompareOpType::GT;
            case CompareOp::GreaterEqual:
                return bitset::CompareOpType::GE;
        }
        ThrowInfo(UnexpectedError, "invalid sorted scalar comparison");
    }
    template <typename Evaluate>
    TargetBitmap
    Prefix(Evaluate evaluate) const {
        if (!state_->generation)
            return TargetBitmap(count_, false);
        auto result = evaluate(state_->generation->sorted);
        result.resize(count_, false);
        return result;
    }
    template <typename Visit>
    void
    Tail(Visit visit) const {
        const auto sorted_end =
            state_->generation ? state_->generation->sorted.Count() : 0;
        if (count_ > sorted_end)
            state_->source->VisitRange(sorted_end, count_, visit);
    }
    TargetBitmap
    ValidOnly(TargetBitmap result) const {
        if (!state_->validity.AllValid())
            result &= IsNotNull();
        return result;
    }
    const std::shared_ptr<const SortedArrayReadState> state_;
    const size_t count_;
};

class SortedArrayPublication final : public IIndex {
 public:
    explicit SortedArrayPublication(
        std::shared_ptr<const SortedArrayReadState> state)
        : state_(std::move(state)) {
    }
    IndexMetadata
    Metadata() const override {
        return {{.predicate = true},
                Domain::Row,
                DataType::INT64,
                static_cast<int64_t>(state_->validity.Count())};
    }
    IIndexReaderBasePtr
    CreateReader(milvus::OpContext*) const override {
        return std::make_unique<SortedArrayReader>(state_,
                                                   state_->validity.Count());
    }
    IIndexReaderBasePtr
    CreateReaderForRows(milvus::OpContext*, int64_t end) const override {
        AssertInfo(end >= 0,
                   "sorted scalar query row bound must be nonnegative");
        return std::make_unique<SortedArrayReader>(state_, end);
    }
    void
    CancelWarmup() const override {
    }

 private:
    const std::shared_ptr<const SortedArrayReadState> state_;
};

class SortedArrayGrowingIndex final : public IGrowingIndex,
                                      public IAppendable<ScalarBatch<int64_t>> {
 public:
    SortedArrayGrowingIndex(std::shared_ptr<const GrowingScalarSource> source,
                            SortedArrayOptions options)
        : memory_(std::make_shared<SortedArrayMemory>()),
          source_(std::move(source)),
          options_(options),
          validity_(64) {
        AssertInfo(
            source_ && options_.rebuild_rows > 0,
            "sorted scalar source and positive rebuild threshold are required");
        PublishAccepted();
    }
    DataType
    ValueType() const override {
        return DataType::INT64;
    }
    std::string
    Family() const override {
        return "MUTABLE_SCALAR_SORTED_ARRAY";
    }
    std::optional<size_t>
    MemoryUsage() const override {
        return memory_->Bytes();
    }
    // The base no-op CommitIfNeeded is deliberate: a query never waits for a build.
    void
    Flush() override {
        std::lock_guard lock(writer_mutex_);
        Rebuild(true);
        PublishAccepted();
    }
    void
    Append(int64_t begin, const ScalarBatch<int64_t>& batch) override {
        AssertInfo(begin >= 0 &&
                       static_cast<uint64_t>(begin) <=
                           std::numeric_limits<uint32_t>::max() &&
                       batch.row_count <= std::numeric_limits<uint32_t>::max() -
                                              static_cast<uint64_t>(begin),
                   "sorted scalar append exceeds uint32 row domain");
        const size_t end = begin + batch.row_count;
        std::lock_guard lock(writer_mutex_);
        // Retry publication/build for previously accepted rows first. The same
        // immutable input range can then safely be retried without adding twice.
        if (published_end_ != accepted_end_) {
            Rebuild(false);
            PublishAccepted();
        }
        if (end <= accepted_end_)
            return;
        AssertInfo(
            static_cast<size_t>(begin) == accepted_end_ && batch.values,
            "sorted scalar append must provide the next raw-ready range");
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
        if (has_null) {
            for (size_t i = 0; i < batch.row_count; ++i)
                if (!batch.valid[i])
                    validity_.AppendNull(begin + i);
        }
        validity_.FinishAppend(end);
        accepted_end_ = end;
        Rebuild(false);
        PublishAccepted();
    }

 private:
    void
    Rebuild(bool force) {
        const size_t sorted_end = generation_ ? generation_->sorted.Count() : 0;
        if (accepted_end_ == sorted_end ||
            (!force && accepted_end_ - sorted_end < options_.rebuild_rows))
            return;
        // The build is private. Readers hold immutable old generations and raw
        // storage independently; a failure leaves them and their coverage intact.
        auto frozen = validity_.Freeze();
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
        auto next = std::make_shared<SortedArrayGeneration>(
            *source_, accepted_end_, view, memory_);
        generation_ = std::move(next);
    }
    void
    PublishAccepted() {
        auto state = std::make_shared<SortedArrayReadState>(source_,
                                                            generation_,
                                                            validity_.Freeze(),
                                                            validity_charge_,
                                                            memory_);
        auto publication =
            std::make_shared<SortedArrayPublication>(std::move(state));
        PublishSnapshot(std::move(publication), accepted_end_);
        // Build-completion evidence, outside query execution. This also confirms
        // that a static benchmark has no raw tail after the publication succeeds.
        if (generation_ && generation_->sorted.Count() == accepted_end_ &&
            published_end_ != accepted_end_) {
            LOG_INFO(
                "growing sorted array published: segment={}, field={}, "
                "sorted_end={}, accepted_end={}",
                options_.segment_id,
                options_.field_id,
                generation_->sorted.Count(),
                accepted_end_);
        }
        published_end_ = accepted_end_;
    }
    const std::shared_ptr<SortedArrayMemory> memory_;
    const std::shared_ptr<const GrowingScalarSource> source_;
    const SortedArrayOptions options_;
    std::mutex writer_mutex_;
    SharedValidityBitmap validity_;
    std::shared_ptr<SortedArrayCharge> validity_charge_;
    std::shared_ptr<const SortedArrayGeneration> generation_;
    size_t accepted_end_{0};
    size_t published_end_{0};
};
}  // namespace

std::unique_ptr<IGrowingIndex>
CreateSortedArrayGrowingIndex(std::shared_ptr<const GrowingScalarSource> source,
                              SortedArrayOptions options) {
    return std::make_unique<SortedArrayGrowingIndex>(std::move(source),
                                                     options);
}
}  // namespace milvus::index
