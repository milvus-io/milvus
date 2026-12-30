// Copyright (C) 2019-2020 Zilliz. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software distributed under the License
// is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express
// or implied. See the License for the specific language governing permissions and limitations under the License

#include "segcore/UpdatesRecord.h"
#include "segcore/UpdatesRecordSorted.h"
#include "common/ColumnarArrayChunkBuilder.h"
#include "storage/ThreadPools.h"
#include "log/Log.h"
#include <folly/Function.h>
#include <folly/executors/InlineExecutor.h>
#include <folly/futures/Future.h>
#include <deque>
#include <queue>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <limits>
#include <list>
#include <map>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <unordered_map>

#include "google/protobuf/util/message_differencer.h"

namespace milvus::segcore {
namespace {
using Commit = folly::Function<void() noexcept>;

void
RequireUpdate(bool condition, const char* message) {
    if (!condition) {
        ThrowInfo(DataFormatBroken, "Invalid update record: {}", message);
    }
}

template <typename T>
bool
EqualValue(const T& left, const T& right) {
    return left == right;
}
bool
EqualValue(const UpdateArray& left, const UpdateArray& right) {
    return google::protobuf::util::MessageDifferencer::Equals(*left, *right);
}
bool
EqualValue(const UpdateString& left, const UpdateString& right) {
    return *left == *right;
}

// One writer publishes complete cells for all fields under UpdatesRecord's
// mutex. Workers can only read a frozen tail, never the mutable field.
template <typename T>
struct FieldUpdates {
    using Cell = update_detail::UpdateCell<T>;
    using Tail = update_detail::UpdateTail<T>;
    using Part = update_detail::UpdatePart<T>;
    using Result = std::shared_ptr<const Part>;
    UpdatesRecord::Options options;
    std::vector<Result> parts;
    std::deque<std::shared_ptr<Tail>> tails;
    size_t version_count = 0, failures = 0;
    unsigned consecutive_failures = 0;
    bool sorting = false;
    std::optional<Timestamp> earliest_update_ts, latest_update_ts,
        collected_through;
    bool nullable = false, sorted_enabled = false, ordered = true;

    static UpdateValue
    AsValue(const Cell& cell) {
        return cell.null ? UpdateValue{} : UpdateValue(cell.value);
    }
    void
    FindInParts(uint32_t row, Timestamp ts, std::optional<Cell>& best) const {
        if (ordered && best)
            return;
        for (auto i = parts.rbegin(); i != parts.rend(); ++i) {
            const auto& p = **i;
            if (best && p.max_ts <= best->ts)
                continue;
            if (auto cell = p.Lookup(row, ts);
                cell && (!best || best->ts < cell->ts)) {
                best = std::move(cell);
                if (ordered)
                    break;
            }
        }
    }
    std::optional<Cell>
    Find(uint32_t row, Timestamp ts) const {
        std::optional<Cell> best;
        for (auto t = tails.rbegin(); t != tails.rend(); ++t) {
            if ((*t)->min_ts > ts)
                continue;
            for (auto i = (*t)->cells.rbegin(); i != (*t)->cells.rend(); ++i) {
                if (i->row == row && i->ts <= ts &&
                    (!best || best->ts < i->ts)) {
                    best = *i;
                    if (ordered)
                        return best;
                }
            }
        }
        FindInParts(row, ts, best);
        return best;
    }
    std::optional<UpdateValue>
    Lookup(int64_t row, Timestamp ts) const {
        if (row < 0 || uint64_t(row) > UINT32_MAX)
            return {};
        if (auto cell = Find(static_cast<uint32_t>(row), ts))
            return AsValue(*cell);
        return {};
    }
    // Allocate all storage before the cross-field commit. At most one tail
    // may be partially filled. A single Apply may span several exact batches.
    void
    ReserveAdditional(size_t n, size_t rows) {
        const size_t cap = options.sorted_batch_size;
        if (!tails.empty() && tails.back()->cells.size() < cap) {
            auto& active = *tails.back();
            size_t add = std::min(n, cap - active.cells.size());
            if (active.cells.size() + add > active.cells.capacity())
                active.cells.reserve(
                    std::min(cap,
                             std::max(active.cells.size() + add,
                                      active.cells.capacity() * 2)));
            active.row_count = std::max(rows, active.row_count);
            n -= add;
        }
        while (n) {
            const size_t add = std::min(n, cap);
            auto tail = std::make_shared<Tail>();
            tail->row_count = rows;
            tail->cells.reserve(add);
            tails.push_back(std::move(tail));
            n -= add;
        }
    }
    // Reserved empty batches must never remain after a cancelled transaction.
    void
    DiscardEmpty() {
        while (!tails.empty() && tails.back()->cells.empty()) tails.pop_back();
    }
    void
    Append(size_t& i, const Cell& c) noexcept {
        static_assert(std::is_nothrow_copy_constructible_v<Cell>);
        while (tails[i]->cells.size() == options.sorted_batch_size) ++i;
        tails[i]->Append(c);
        if (latest_update_ts && c.ts < *latest_update_ts)
            ordered = false;
        earliest_update_ts = std::min(earliest_update_ts.value_or(c.ts), c.ts);
        latest_update_ts = std::max(latest_update_ts.value_or(c.ts), c.ts);
        ++version_count;
    }
    Commit
    Prepare(const std::vector<int64_t>& rows,
            Timestamp ts,
            const T& value,
            bool is_null,
            size_t capacity) {
        RequireUpdate(!nullable || ts < (Timestamp{1} << 63),
                      "nullable update timestamp exceeds packed range");
        std::vector<uint32_t> add;
        add.reserve(rows.size());
        const bool replay = latest_update_ts && ts <= *latest_update_ts;
        // Check equal-TS fragments as a batch. Avoid a full raw scan per PK.
        std::unordered_map<uint32_t, const Cell*> existing;
        if (replay) {
            for (const auto& tail : tails) {
                if (ts < tail->min_ts || ts > tail->max_ts)
                    continue;
                for (const auto& c : tail->cells)
                    if (c.ts == ts)
                        existing.emplace(c.row, &c);
            }
        }
        for (uint32_t row : rows) {
            if (replay) {
                std::optional<Cell> old;
                if (auto it = existing.find(row); it != existing.end())
                    old = *it->second;
                else
                    for (auto i = parts.rbegin(); i != parts.rend(); ++i) {
                        if (ts < (*i)->min_ts || ts > (*i)->max_ts)
                            continue;
                        auto cell = (*i)->Lookup(row, ts);
                        if (cell && cell->ts == ts) {
                            old = std::move(cell);
                            break;
                        }
                    }
                if (old) {
                    RequireUpdate(
                        old->null == is_null &&
                            (is_null || EqualValue(old->value, value)),
                        "conflicting payload for replayed cell");
                    continue;
                }
            }
            if (!collected_through || ts > *collected_through)
                add.push_back(row);
        }
        if (add.empty())
            return []() noexcept {};
        const auto start = tails.empty() ? 0 : tails.size() - 1;
        ReserveAdditional(add.size(), capacity);
        return
            [this, add = std::move(add), value, ts, is_null, start]() noexcept {
                auto i = start;
                for (auto row : add) Append(i, {ts, value, row, is_null});
            };
    }

    // Merge row-ordered streams only for general visitors and late data.
    // Neither an N-row dictionary nor a copy of the sealed records is needed.
    template <typename Fn>
    size_t
    ForEachSorted(Fn visit) const {
        std::vector<Cell> raw;
        for (const auto& tail : tails)
            raw.insert(raw.end(), tail->cells.begin(), tail->cells.end());
        std::sort(raw.begin(), raw.end(), [](const Cell& a, const Cell& b) {
            return std::tie(a.row, a.ts) < std::tie(b.row, b.ts);
        });
        struct Cursor {
            const Part* part;
            size_t pos;
            Cell cell;
            bool
            operator<(const Cursor& rhs) const {
                return std::tie(cell.row, cell.ts) >
                       std::tie(rhs.cell.row, rhs.cell.ts);
            }
        };
        std::priority_queue<Cursor> heap;
        for (const auto& p : parts) heap.push({p.get(), 0, p->Read(0)});
        if (!raw.empty())
            heap.push({nullptr, 0, raw.front()});
        while (!heap.empty()) {
            auto c = heap.top();
            heap.pop();
            ++c.pos;
            if (c.pos < (c.part ? c.part->count : raw.size()))
                heap.push(
                    {c.part, c.pos, c.part ? c.part->Read(c.pos) : raw[c.pos]});
            visit(c.cell, heap.empty() || c.cell.row != heap.top().cell.row);
        }
        return version_count;
    }
    template <typename Fn>
    size_t
    Visible(Timestamp ts, Fn visit) const {
        if (!earliest_update_ts || ts < *earliest_update_ts)
            return 0;
        std::optional<Cell> found;
        return ForEachSorted([&](const Cell& cell, bool last) {
            if (cell.ts <= ts)
                found = cell;
            if (last) {
                if (found)
                    visit(*found);
                found.reset();
            }
        });
    }
    size_t
    Distinct(size_t rows) const {
        if (parts.empty() && tails.empty())
            return 0;
        if (tails.empty() && parts.size() == 1)
            return parts.front()->distinct;
        if (rows / 64 > version_count) {
            size_t n = 0;
            ForEachSorted([&](const Cell&, bool last) { n += last; });
            return n;
        }
        TargetBitmap covered(rows, false);
        for (const auto& p : parts) {
            const auto& mask = p->coverage;
            if (mask.bitmap.empty()) {
                for (auto row : mask.offsets) covered[row] = true;
            } else {
                covered.view(mask.first, mask.bitmap.size()) |=
                    mask.bitmap.view();
            }
        }
        for (const auto& t : tails)
            for (const auto& c : t->cells) covered[c.row] = true;
        return covered.count();
    }
    template <typename Offset>
    void
    ReadBatch(Timestamp ts,
              int64_t start,
              size_t n,
              const Offset* offsets,
              const TargetBitmapView& candidates,
              size_t mask_start,
              UpdatesRecord::ReadStats& stats,
              std::vector<UpdatesRecord::Patch>& out) const {
        if (!earliest_update_ts || ts < *earliest_update_ts)
            return;
        // Query-local positions only. Repeated output offsets keep their order.
        std::unordered_map<uint32_t, std::optional<Cell>> requests;
        auto each = [&](auto fn) {
            for (size_t i = 0; i < n; ++i) {
                if (!candidates.empty() && !candidates[mask_start + i])
                    continue;
                const int64_t row =
                    offsets ? offsets[i] : start + static_cast<int64_t>(i);
                if (row >= 0 && uint64_t(row) <= UINT32_MAX)
                    fn(i, static_cast<uint32_t>(row));
            }
        };
        if (!tails.empty()) {
            each([&](size_t, uint32_t row) { requests.try_emplace(row); });
            size_t remaining = requests.size();
            for (auto t = tails.rbegin(); t != tails.rend() && remaining; ++t) {
                if ((*t)->min_ts > ts)
                    continue;
                for (auto i = (*t)->cells.rbegin(); i != (*t)->cells.rend();
                     ++i) {
                    ++stats.scanned_entries;
                    if (i->ts > ts)
                        continue;
                    auto hit = requests.find(i->row);
                    if (hit == requests.end())
                        continue;
                    auto& best = hit->second;
                    if (!best || best->ts < i->ts) {
                        best = *i;
                        if (ordered && !--remaining)
                            break;
                    }
                }
            }
        }
        each([&](size_t pos, uint32_t row) {
            std::optional<Cell> best;
            if (!tails.empty())
                best = requests.at(row);
            ++stats.dictionary_probes;
            FindInParts(row, ts, best);
            if (best)
                out.push_back({pos, AsValue(*best)});
        });
    }
};

using Log = std::variant<FieldUpdates<bool>,
                         FieldUpdates<int8_t>,
                         FieldUpdates<int16_t>,
                         FieldUpdates<int32_t>,
                         FieldUpdates<int64_t>,
                         FieldUpdates<float>,
                         FieldUpdates<double>,
                         FieldUpdates<UpdateString>,
                         FieldUpdates<UpdateArray>>;

template <typename T>
bool
Fits(int32_t value) {
    return value >= std::numeric_limits<T>::min() &&
           value <= std::numeric_limits<T>::max();
}

bool
ValidArray(DataType element, const proto::schema::ScalarField& array) {
    switch (element) {
        case DataType::BOOL:
            return array.has_bool_data();
        case DataType::INT8:
        case DataType::INT16:
        case DataType::INT32:
            return array.has_int_data() &&
                   std::all_of(array.int_data().data().begin(),
                               array.int_data().data().end(),
                               [element](int32_t n) {
                                   return (element != DataType::INT8 ||
                                           Fits<int8_t>(n)) &&
                                          (element != DataType::INT16 ||
                                           Fits<int16_t>(n));
                               });
        case DataType::INT64:
            return array.has_long_data();
        case DataType::FLOAT:
            return array.has_float_data();
        case DataType::DOUBLE:
            return array.has_double_data();
        case DataType::VARCHAR:
            return array.has_string_data();
        default:
            return false;
    }
}

// NULL uses a typed placeholder only to dispatch to the correct log.
UpdateValue
Decode(const FieldMeta& meta, const proto::schema::UpdateLiteral& literal) {
    bool null = literal.has_set_null();
    RequireUpdate(!null || (meta.is_nullable() && literal.set_null()),
                  "illegal NULL assignment");
    const auto& v = literal.scalar_value();
    switch (meta.get_data_type()) {
        case DataType::BOOL:
            RequireUpdate(null || v.has_bool_data(), "expected BOOL");
            return v.bool_data();
        case DataType::INT8:
            RequireUpdate(
                null || (v.has_int_data() && Fits<int8_t>(v.int_data())),
                "expected INT8");
            return static_cast<int8_t>(v.int_data());
        case DataType::INT16:
            RequireUpdate(
                null || (v.has_int_data() && Fits<int16_t>(v.int_data())),
                "expected INT16");
            return static_cast<int16_t>(v.int_data());
        case DataType::INT32:
            RequireUpdate(null || v.has_int_data(), "expected INT32");
            return v.int_data();
        case DataType::INT64:
            RequireUpdate(null || v.has_long_data(), "expected INT64");
            return v.long_data();
        case DataType::FLOAT:
            RequireUpdate(
                null || (v.has_float_data() && std::isfinite(v.float_data())),
                "expected finite FLOAT");
            return v.float_data();
        case DataType::DOUBLE:
            RequireUpdate(
                null || (v.has_double_data() && std::isfinite(v.double_data())),
                "expected finite DOUBLE");
            return v.double_data();
        case DataType::TIMESTAMPTZ:
            RequireUpdate(null || v.has_timestamptz_data(),
                          "expected TIMESTAMPTZ");
            return v.timestamptz_data();
        case DataType::VARCHAR:
            RequireUpdate(null || v.has_string_data(), "expected VARCHAR");
            return null ? UpdateString{}
                        : std::make_shared<const std::string>(v.string_data());
        case DataType::ARRAY: {
            const auto element = meta.get_element_type();
            RequireUpdate(
                element == DataType::BOOL || element == DataType::INT8 ||
                    element == DataType::INT16 || element == DataType::INT32 ||
                    element == DataType::INT64 || element == DataType::FLOAT ||
                    element == DataType::DOUBLE || element == DataType::VARCHAR,
                "unsupported ARRAY element");
            RequireUpdate(null || (literal.has_array_value() &&
                                   ValidArray(element, literal.array_value())),
                          "expected scalar ARRAY");
            if (!null) {
                const auto& row = literal.array_value();
                const auto expected = meta.is_element_nullable()
                                          ? GetLeafElementCount(row, element)
                                          : 0;
                RequireUpdate(
                    static_cast<size_t>(row.valid_data_size()) == expected,
                    "invalid ARRAY element validity length");
            }
            return null ? UpdateArray{}
                        : std::make_shared<const proto::schema::ScalarField>(
                              literal.array_value());
        }
        default:
            ThrowInfo(DataFormatBroken,
                      "Unsupported update type {}",
                      meta.get_data_type());
    }
}

}  // namespace

struct UpdatesRecord::Impl : std::enable_shared_from_this<Impl> {
    std::mutex gc_mutex;
    // Protected by gc_mutex. Repacking may widen timestamp deltas. Retry a
    // losing candidate only when more of its versions have been superseded.
    std::map<std::weak_ptr<const void>, size_t, std::owner_less<>> no_savings;
    Options options;
    std::shared_mutex mutex;
    std::atomic<size_t> scanned_entries{0};
    std::atomic<size_t> history_scans{0}, history_selected{0},
        overlay_batches{0}, dictionary_probes{0};
    std::map<int64_t, Log> fields;
    std::atomic<uint64_t> sorted_candidates{0}, raw_entries{0},
        corrected_queries{0};
    size_t row_count = 0;
    std::optional<Timestamp> collected_through;
    struct Deferred {
        Timestamp timestamp;
        std::shared_ptr<const std::vector<int64_t>> offsets;
        UpdateAssignment assignment;
    };
    std::list<Deferred> pending;
    // Forks may prepare out of order. Keep the allocation watermark of the
    // original base, and remember fields introduced by any subsequent view.
    std::shared_ptr<const Schema> initial_schema;
    std::map<int64_t, std::shared_ptr<const Schema>> added_fields;
    std::set<int64_t> skipped_fields;

    const Schema&
    SchemaFor(const Schema& physical, FieldId field) const {
        if (physical.has_field(field) || !initial_schema)
            return physical;
        auto it = added_fields.find(field.get());
        return it != added_fields.end() ? *it->second : *initial_schema;
    }

    std::set<int64_t>
    ApplyLocked(const Schema& physical,
                size_t rows,
                const std::vector<int64_t>& offsets,
                Timestamp timestamp,
                const std::vector<UpdateAssignment>& assignments,
                const std::function<void()>& before_publish);

    // The scheduler and callbacks protect all mutable state with mutex.
    // Executor submission happens after unlock, including for inline executors.
    void
    Schedule(int64_t id, size_t retry = 0) noexcept;

    template <typename T>
    void
    Finish(int64_t id,
           const std::shared_ptr<update_detail::UpdateTail<T>>& tail,
           typename FieldUpdates<T>::Result part) noexcept;
};

void
UpdatesRecord::Impl::Schedule(int64_t id, size_t retry) noexcept {
    std::unique_lock lock(mutex);
    auto field = fields.find(id);
    if (field == fields.end())
        return;
    std::visit(
        [&](auto& updates) {
            using Field = std::decay_t<decltype(updates)>;
            if (updates.sorting || updates.tails.empty() ||
                updates.tails.front()->cells.size() <
                    options.sorted_batch_size ||
                (updates.consecutive_failures ? updates.failures : 0) != retry)
                return;
            updates.sorting = true;
            auto tail = updates.tails.front();
            const bool index = updates.sorted_enabled;
            lock.unlock();
            try {
                auto* executor =
                    options.build_executor
                        ? options.build_executor
                        : &ThreadPools::GetExecutor(ThreadPoolPriority::LOW);
                executor->add([weak = weak_from_this(),
                               id,
                               index,
                               input = std::weak_ptr(tail),
                               map = options.map_part] {
                    auto frozen = input.lock();
                    if (!frozen || weak.expired())
                        return;
                    typename Field::Result result;
                    try {
                        result = Field::Part::Build(*frozen, index, map);
                    } catch (...) {
                        // Keep the frozen input readable and retry off the pool.
                    }
                    if (auto owner = weak.lock())
                        owner->Finish(id, frozen, std::move(result));
                });
            } catch (...) {
                Finish(id, tail, {});
            }
        },
        field->second);
}

template <typename T>
void
UpdatesRecord::Impl::Finish(
    int64_t id,
    const std::shared_ptr<update_detail::UpdateTail<T>>& tail,
    typename FieldUpdates<T>::Result part) noexcept {
    std::unique_lock lock(mutex);
    auto it = fields.find(id);
    if (it == fields.end())
        return;
    auto* field = std::get_if<FieldUpdates<T>>(&it->second);
    if (!field || !field->sorting || field->tails.empty() ||
        field->tails.front() != tail)
        return;
    field->sorting = false;
    if (part) {
        try {
            field->parts.push_back(std::move(part));
            field->tails.pop_front();
            field->consecutive_failures = 0;
            lock.unlock();
            Schedule(id);
            return;
        } catch (...) {
            // Allocation failed before publication. The original tail is intact.
        }
    }

    const auto attempt = ++field->failures;
    const auto delay = std::chrono::seconds(
        std::min(60u, 1u << std::min(6u, field->consecutive_failures++)));
    const auto failures = field->consecutive_failures;
    lock.unlock();
    if (failures == 1 || failures % 10 == 0)
        LOG_WARN(
            "Update part build failed for field {} ({} consecutive failures), "
            "retrying in {}s",
            id,
            failures,
            delay.count());
    auto resume =
        [weak = weak_from_this(), id, attempt, input = std::weak_ptr(tail)] {
            if (auto owner = weak.lock(); owner && !input.expired())
                owner->Schedule(id, attempt);
        };
    try {
        if (options.defer_retry) {
            options.defer_retry(delay, std::move(resume));
        } else {
            folly::futures::sleep(delay)
                .via(&folly::InlineExecutor::instance())
                .thenValue(
                    [resume = std::move(resume)](folly::Unit) { resume(); });
        }
    } catch (...) {
        // Timer service unavailable. A subsequent write can resubmit.
        lock.lock();
        if (field->failures == attempt)
            field->consecutive_failures = 0;
        lock.unlock();
        LOG_WARN("Failed to schedule update part retry for field {}", id);
    }
}

UpdatesRecord::UpdatesRecord() : UpdatesRecord(Options{}) {
}
UpdatesRecord::UpdatesRecord(Options options)
    : impl_(std::make_shared<Impl>()) {
    AssertInfo(options.sorted_batch_size > 0 &&
                   options.sorted_batch_size <= UINT32_MAX,
               "invalid sorted update part size");
    AssertInfo(options.gc_min_redundancy_percent < 100,
               "invalid update GC redundancy threshold");
    impl_->options = std::move(options);
}
UpdatesRecord::~UpdatesRecord() = default;

void
UpdatesRecord::GC(Timestamp safe_ts) {
    std::lock_guard gc(impl_->gc_mutex);
    // Only immutable parts are pinned. Appends and sort completions may keep
    // extending the suffix while this snapshot is being examined.
    decltype(impl_->fields) snapshot;
    size_t rows;
    {
        std::unique_lock lock(impl_->mutex);
        if (impl_->collected_through && safe_ts < *impl_->collected_through)
            return;
        rows = impl_->row_count;
        impl_->collected_through = safe_ts;
        for (auto& [id, log] : impl_->fields) {
            const auto field = id;
            std::visit(
                [&](auto& typed) {
                    typed.collected_through = safe_ts;
                    if (!typed.ordered || typed.parts.empty())
                        return;
                    using Field = std::decay_t<decltype(typed)>;
                    auto& copy = std::get<Field>(
                        snapshot.try_emplace(field, std::in_place_type<Field>)
                            .first->second);
                    copy.sorted_enabled = typed.sorted_enabled;
                    for (auto& part : typed.parts) {
                        if (part->max_ts > safe_ts)
                            break;
                        copy.parts.push_back(part);
                    }
                },
                log);
        }
    }

    // One dense scratch mask per pass. Avoid unbounded allocation for
    // extremely sparse segments with a large physical offset domain.
    constexpr size_t max_scratch_bytes = 64 * 1024 * 1024;
    if (snapshot.empty() || rows > max_scratch_bytes * 8)
        return;
    std::erase_if(impl_->no_savings,
                  [](const auto& item) { return item.first.expired(); });
    TargetBitmap seen(rows, false);
    struct Candidate {
        int64_t field;
        size_t slot, kept;
        double bytes, fraction;
    };
    std::optional<Candidate> best;
    for (const auto& [id, log] : snapshot) {
        const auto field = id;
        seen.reset();
        std::visit(
            [&](const auto& typed) {
                for (size_t i = typed.parts.size(); i-- > 0;) {
                    const auto& p = *typed.parts[i];
                    const size_t kept = p.coverage.AddToAndCountNew(seen);
                    const size_t dropped = p.count - kept;
                    if (100ULL * dropped <=
                        impl_->options.gc_min_redundancy_percent *
                            uint64_t(p.count))
                        continue;
                    if (auto failed = impl_->no_savings.find(typed.parts[i]);
                        failed != impl_->no_savings.end() &&
                        failed->second == kept)
                        continue;
                    const double fraction = double(dropped) / p.count;
                    const double bytes = fraction * p.StructuralBytes();
                    if (!best || bytes > best->bytes ||
                        (bytes == best->bytes && fraction > best->fraction) ||
                        (bytes == best->bytes && fraction == best->fraction &&
                         field == best->field)) {
                        best = Candidate{field, i, kept, bytes, fraction};
                    }
                }
            },
            log);
    }
    if (!best)
        return;

    std::visit(
        [&](const auto& typed) {
            using Field = std::decay_t<decltype(typed)>;
            const size_t slot = best->slot;
            const auto& old = typed.parts[slot];
            typename Field::Result replacement;
            if (best->kept) {
                seen.reset();
                for (size_t i = slot + 1; i < typed.parts.size(); ++i)
                    typed.parts[i]->coverage.AddToAndCountNew(seen);
                typename Field::Tail survivors;
                survivors.row_count = rows;
                survivors.cells.reserve(best->kept);
                for (size_t i = 0; i < old->count; ++i) {
                    const auto row = old->Offset(i);
                    if ((i + 1 == old->count || old->Offset(i + 1) != row) &&
                        !seen[row])
                        survivors.Append(old->Read(i));
                }
                if (survivors.cells.size() != best->kept)
                    return;
                replacement = Field::Part::Build(
                    survivors, typed.sorted_enabled, impl_->options.map_part);
                if (!replacement)
                    return;
                if (replacement->StructuralBytes() >= old->StructuralBytes()) {
                    impl_->no_savings[old] = best->kept;
                    return;
                }
            }
            std::unique_lock lock(impl_->mutex);
            auto it = impl_->fields.find(best->field);
            if (it == impl_->fields.end())
                return;
            auto* live = std::get_if<Field>(&it->second);
            if (!live || !live->ordered ||
                live->parts.size() < typed.parts.size() ||
                !std::equal(typed.parts.begin() + slot,
                            typed.parts.end(),
                            live->parts.begin() + slot))
                return;
            // The snapshot owns the retired image until after unlock.
            if (replacement)
                live->parts[slot].swap(replacement);
            else
                live->parts.erase(live->parts.begin() + slot);
            live->version_count -= old->count - best->kept;
            live->earliest_update_ts = live->parts.front()->min_ts;
        },
        snapshot.at(best->field));
}

void
UpdatesRecord::Grow(size_t rows) {
    std::unique_lock lock(impl_->mutex);
    impl_->row_count = std::max(impl_->row_count, rows);
}

void
UpdatesRecord::Apply(const Schema& schema,
                     size_t row_count,
                     const std::vector<int64_t>& offsets,
                     Timestamp timestamp,
                     const std::vector<UpdateAssignment>& assignments,
                     const std::function<void()>& before_publish) {
    RequireUpdate(!assignments.empty(), "empty assignment list");
    RequireUpdate(std::all_of(offsets.begin(),
                              offsets.end(),
                              [row_count](int64_t row) {
                                  return row >= 0 && row <= UINT32_MAX &&
                                         static_cast<size_t>(row) < row_count;
                              }),
                  "offset outside physical segment");
    std::unique_lock lock(impl_->mutex);
    auto affected = impl_->ApplyLocked(
        schema, row_count, offsets, timestamp, assignments, before_publish);
    lock.unlock();
    for (auto id : affected) impl_->Schedule(id);
}

std::set<int64_t>
UpdatesRecord::Impl::ApplyLocked(
    const Schema& physical,
    size_t rows,
    const std::vector<int64_t>& offsets,
    Timestamp timestamp,
    const std::vector<UpdateAssignment>& assignments,
    const std::function<void()>& before_publish) {
    std::set<int64_t> seen;
    std::map<int64_t, Log> new_fields;
    std::vector<Commit> commits;
    std::list<Deferred> deferred;
    std::set<int64_t> skipped;
    std::shared_ptr<const std::vector<int64_t>> deferred_rows;
    const size_t capacity = std::max(row_count, rows);
    try {
        for (const auto& a : assignments) {
            const int64_t id = a.field.get();
            RequireUpdate(seen.insert(id).second, "duplicate field assignment");
            const auto& schema = SchemaFor(physical, a.field);
            if (initial_schema && !schema.has_field(a.field) &&
                id >= START_USER_FIELDID &&
                initial_schema->get_max_field_id() >= START_USER_FIELDID) {
                if (offsets.empty())
                    continue;
                if (id <= initial_schema->get_max_field_id()) {
                    skipped.insert(id);
                    continue;
                }
                if (!deferred_rows)
                    deferred_rows =
                        std::make_shared<const std::vector<int64_t>>(offsets);
                deferred.push_back({timestamp, deferred_rows, a});
                continue;
            }
            RequireUpdate(
                a.field.get() >= START_USER_FIELDID &&
                    schema.get_primary_field_id().value_or(FieldId(-1)).get() !=
                        a.field.get() &&
                    schema.get_ttl_field_id().value_or(FieldId(-1)).get() !=
                        a.field.get() &&
                    schema.has_field(a.field),
                "unknown or restricted update field");
            RequireUpdate(
                schema[a.field].get_data_type() != DataType::VARCHAR ||
                    !schema[a.field].enable_match(),
                "PK-update does not support enable_match VARCHAR fields");
            auto value = Decode(schema[a.field], a.literal);
            if (offsets.empty())
                continue;
            auto it = fields.find(a.field.get());
            std::visit(
                [&](const auto& payload) {
                    using T = std::decay_t<decltype(payload)>;
                    if constexpr (!std::is_same_v<T, std::monostate>) {
                        Log& log =
                            it == fields.end()
                                ? new_fields
                                      .try_emplace(
                                          a.field.get(),
                                          std::in_place_type<FieldUpdates<T>>)
                                      .first->second
                                : it->second;
                        auto* typed = std::get_if<FieldUpdates<T>>(&log);
                        RequireUpdate(typed != nullptr,
                                      "update field type changed");
                        if (it == fields.end()) {
                            typed->options = options;
                            typed->nullable = schema[a.field].is_nullable();
                            typed->sorted_enabled =
                                schema[a.field].get_data_type() ==
                                DataType::INT64;
                        }
                        RequireUpdate(
                            typed->nullable == schema[a.field].is_nullable(),
                            "update field nullability changed");
                        commits.push_back(
                            typed->Prepare(offsets,
                                           timestamp,
                                           payload,
                                           a.literal.has_set_null(),
                                           capacity));
                    }
                },
                value);
        }
        if (before_publish)
            before_publish();
    } catch (...) {
        for (auto& [id, log] : fields)
            std::visit([](auto& typed) { typed.DiscardEmpty(); }, log);
        throw;
    }
    for (auto& commit : commits) commit();
    fields.merge(new_fields);
    pending.splice(pending.end(), deferred);
    skipped_fields.merge(skipped);
    row_count = capacity;
    // The common case has a short active tail. Avoid reacquiring the writer
    // lock for a field that has no frozen work to submit.
    std::erase_if(seen, [&](int64_t id) {
        auto it = fields.find(id);
        return it == fields.end() ||
               std::visit(
                   [&](const auto& field) {
                       return field.sorting || field.tails.empty() ||
                              field.tails.front()->cells.size() <
                                  options.sorted_batch_size;
                   },
                   it->second);
    });
    return seen;
}

void
UpdatesRecord::ApplyPending(std::shared_ptr<const Schema> schema) {
    RequireUpdate(schema != nullptr, "missing prepared schema");
    std::unique_lock lock(impl_->mutex);
    if (!impl_->initial_schema) {
        impl_->initial_schema = std::move(schema);
        return;
    }
    if (schema == impl_->initial_schema)
        return;
    // Never admit an older fork if its field was already dropped at base
    // load and an assignment for that field has been discarded.
    decltype(impl_->added_fields) additions;
    for (auto field : schema->get_field_ids()) {
        if (impl_->initial_schema->has_field(field))
            continue;
        RequireUpdate(!impl_->skipped_fields.contains(field.get()),
                      "prepared field requires previously dropped updates");
        additions.emplace(field.get(), schema);
    }
    if (additions.empty())
        return;
    // Validate the entire replay in private fields. A failed decode must
    // leave both the old read and the original pending entries intact.
    Impl staged;
    staged.options = impl_->options;
    impl_->pending.sort(
        [](const auto& a, const auto& b) { return a.timestamp < b.timestamp; });
    for (const auto& item : impl_->pending) {
        if (schema->has_field(item.assignment.field))
            staged.ApplyLocked(*schema,
                               impl_->row_count,
                               *item.offsets,
                               item.timestamp,
                               {item.assignment},
                               {});
    }
    std::vector<int64_t> affected;
    for (const auto& [id, field] : staged.fields) {
        RequireUpdate(!impl_->fields.contains(id),
                      "pending field already active");
        affected.push_back(id);
    }
    impl_->fields.merge(staged.fields);
    impl_->pending.remove_if([&](const auto& item) {
        return schema->has_field(item.assignment.field);
    });
    // Reuse one schema owner for fields present in the same view.
    impl_->added_fields.merge(additions);
    for (const auto& [id, _] : additions) impl_->added_fields.at(id) = schema;
    lock.unlock();
    for (auto id : affected) impl_->Schedule(id);
}

std::optional<UpdateValue>
UpdatesRecord::Lookup(FieldId field,
                      int64_t offset,
                      Timestamp timestamp) const {
    std::shared_lock lock(impl_->mutex);
    auto it = impl_->fields.find(field.get());
    if (it == impl_->fields.end())
        return std::nullopt;
    return std::visit(
        [&](const auto& log) { return log.Lookup(offset, timestamp); },
        it->second);
}

bool
UpdatesRecord::TryCorrectInt64Range(FieldId field,
                                    Timestamp timestamp,
                                    int64_t lower,
                                    bool lower_inclusive,
                                    int64_t upper,
                                    bool upper_inclusive,
                                    TargetBitmap& matches,
                                    TargetBitmap& validity,
                                    ReadStats* stats) const {
    return CorrectInt64(field,
                        timestamp,
                        {lower, upper, lower_inclusive, upper_inclusive},
                        matches,
                        validity,
                        stats);
}

bool
UpdatesRecord::TryCorrectInt64Set(FieldId field,
                                  Timestamp timestamp,
                                  std::span<const int64_t> values,
                                  bool negate,
                                  TargetBitmap& matches,
                                  TargetBitmap& validity) const {
    std::vector<int64_t> sorted;
    if (values.size() > 1) {
        sorted.assign(values.begin(), values.end());
        std::sort(sorted.begin(), sorted.end());
        sorted.erase(std::unique(sorted.begin(), sorted.end()), sorted.end());
        values = sorted;
    }
    return CorrectInt64(field,
                        timestamp,
                        {0, 0, false, false, values, negate},
                        matches,
                        validity,
                        nullptr);
}

bool
UpdatesRecord::CorrectInt64(FieldId field,
                            Timestamp timestamp,
                            const update_detail::Int64Predicate& range,
                            TargetBitmap& matches,
                            TargetBitmap& validity,
                            ReadStats* stats) const {
    std::shared_lock lock(impl_->mutex);
    auto it = impl_->fields.find(field.get());
    if (it == impl_->fields.end() || matches.size() != validity.size())
        return false;
    auto* log = std::get_if<FieldUpdates<int64_t>>(&it->second);
    if (!log || !log->sorted_enabled || !log->version_count)
        return false;

    size_t indexed = 0, scanned = 0;
    // Only diagnostics request the number of final (non-overwritten) hits.
    std::optional<TargetBitmap> touched;
    if (stats)
        touched.emplace(matches.size(), false);
    auto apply = [&](const auto& c) {
        if (c.row >= matches.size())
            return;
        matches[c.row] = !c.null && range.Contains(c.value);
        validity[c.row] = !c.null;
        if (touched)
            (*touched)[c.row] = true;
    };
    if (!log->ordered) {
        scanned = log->Visible(timestamp, apply);
    } else {
        for (const auto& p : log->parts) {
            if (timestamp < p->min_ts)
                break;
            if (timestamp >= p->max_ts) {
                indexed += p->Correct(
                    range, matches, validity, touched ? &*touched : nullptr);
            } else {
                // Only one part can straddle the read timestamp in an ordered log.
                for (size_t i = 0; i < p->count; ++i) {
                    auto c = p->Read(i);
                    if (c.ts <= timestamp)
                        apply(c);
                }
                scanned += p->count;
                break;
            }
        }
        for (const auto& tail : log->tails) {
            if (tail->min_ts > timestamp)
                break;
            for (const auto& c : tail->cells) {
                if (c.ts > timestamp)
                    break;
                apply(c);
                ++scanned;
            }
        }
    }
    if (stats) {
        *touched &= matches;
        *stats = {indexed + scanned, touched->count(), 0, false};
    }
    impl_->sorted_candidates.fetch_add(indexed, std::memory_order_relaxed);
    impl_->raw_entries.fetch_add(scanned, std::memory_order_relaxed);
    impl_->corrected_queries.fetch_add(1, std::memory_order_relaxed);
    return true;
}

UpdatesRecord::SortedStats
UpdatesRecord::SortedStatistics() const {
    SortedStats stats;
    std::shared_lock lock(impl_->mutex);
    stats.sorted_candidates = impl_->sorted_candidates.load();
    stats.raw_entries = impl_->raw_entries.load();
    stats.corrected_queries = impl_->corrected_queries.load();
    for (auto& [field, log] : impl_->fields) {
        std::visit(
            [&](auto& typed) {
                if (!typed.sorted_enabled)
                    return;
                for (const auto& p : typed.parts) {
                    ++stats.parts;
                    stats.prefix_entries += p->count;
                    stats.index_entries += p->distinct;
                    stats.owned_bytes += p->offsets_begin - p->index_begin;
                    stats.mask_bytes += p->coverage.Bytes();
                    stats.shared_bytes +=
                        p->bytes - (p->offsets_begin - p->index_begin) +
                        p->blocks.capacity() *
                            sizeof(typename std::decay_t<decltype(*p)>::Block);
                    if (p->mapped)
                        stats.mapped_bytes += p->bytes;
                    stats.sort_nanos += p->sort_ns;
                    stats.build_nanos += p->build_ns;
                }
                for (const auto& t : typed.tails)
                    stats.tail_entries += t->cells.size();
                stats.pending_builds += typed.sorting;
                stats.build_failures += typed.failures;
            },
            log);
    }
    stats.builds = stats.parts;
    return stats;
}

UpdatesRecord::ReadDiagnostics
UpdatesRecord::Diagnostics() const {
    return {impl_->history_scans.load(std::memory_order_relaxed),
            impl_->scanned_entries.load(std::memory_order_relaxed),
            impl_->history_selected.load(std::memory_order_relaxed),
            impl_->overlay_batches.load(std::memory_order_relaxed),
            impl_->dictionary_probes.load(std::memory_order_relaxed)};
}

UpdatesRecord::ReadStats
UpdatesRecord::VisitUpdates(
    FieldId field,
    Timestamp timestamp,
    const std::function<void(int64_t, const UpdateValue&)>& visit) const {
    ReadStats stats;
    std::shared_lock lock(impl_->mutex);
    auto it = impl_->fields.find(field.get());
    if (it == impl_->fields.end())
        return stats;
    std::visit(
        [&](const auto& log) {
            stats.scanned_entries =
                log.Visible(timestamp, [&](const auto& cell) {
                    visit(cell.row, log.AsValue(cell));
                    ++stats.selected_offsets;
                });
        },
        it->second);
    impl_->scanned_entries.fetch_add(stats.scanned_entries,
                                     std::memory_order_relaxed);
    impl_->history_scans.fetch_add(1, std::memory_order_relaxed);
    impl_->history_selected.fetch_add(stats.selected_offsets,
                                      std::memory_order_relaxed);
    return stats;
}

std::vector<UpdatesRecord::Patch>
UpdatesRecord::ReadRangeUpdates(FieldId field,
                                Timestamp timestamp,
                                int64_t start,
                                size_t count,
                                const int32_t* offsets,
                                const TargetBitmapView& candidates,
                                size_t mask_start,
                                ReadStats* stats) const {
    return ReadBatch(
        field, timestamp, start, count, offsets, candidates, mask_start, stats);
}

std::vector<UpdatesRecord::Patch>
UpdatesRecord::Gather(FieldId field,
                      Timestamp timestamp,
                      const int64_t* offsets,
                      size_t count) const {
    return ReadBatch(field, timestamp, 0, count, offsets, {}, 0, nullptr);
}

template <typename Offset>
std::vector<UpdatesRecord::Patch>
UpdatesRecord::ReadBatch(FieldId field,
                         Timestamp timestamp,
                         int64_t start,
                         size_t count,
                         const Offset* offsets,
                         const TargetBitmapView& candidates,
                         size_t mask_start,
                         ReadStats* stats) const {
    AssertInfo(candidates.empty() || (mask_start <= candidates.size() &&
                                      count <= candidates.size() - mask_start),
               "update candidate mask does not cover batch");
    AssertInfo(
        offsets || (start >= 0 &&
                    count <= static_cast<size_t>(
                                 std::numeric_limits<int64_t>::max() - start)),
        "invalid update batch range");
    std::vector<Patch> patches;
    ReadStats local;
    std::shared_lock lock(impl_->mutex);
    auto it = impl_->fields.find(field.get());
    if (it != impl_->fields.end()) {
        std::visit(
            [&](const auto& log) {
                log.ReadBatch(timestamp,
                              start,
                              count,
                              offsets,
                              candidates,
                              mask_start,
                              local,
                              patches);
            },
            it->second);
    }
    local.selected_offsets = patches.size();
    if (local.dictionary_probes)
        impl_->dictionary_probes.fetch_add(local.dictionary_probes,
                                           std::memory_order_relaxed);
    if (!patches.empty())
        impl_->overlay_batches.fetch_add(1, std::memory_order_relaxed);
    if (stats)
        *stats = local;
    return patches;
}

UpdatesRecord::StoreStats
UpdatesRecord::StoreStatistics() const {
    StoreStats stats;
    std::shared_lock lock(impl_->mutex);
    stats.fields = impl_->fields.size();
    for (const auto& [id, field] : impl_->fields) {
        std::visit(
            [&](const auto& log) {
                stats.versions += log.version_count;
                stats.distinct_field_offsets += log.Distinct(impl_->row_count);
                for (const auto& p : log.parts) {
                    stats.entry_and_membership_bytes +=
                        p->bytes - (p->offsets_begin - p->index_begin) +
                        p->blocks.capacity() * sizeof(p->blocks[0]) +
                        p->owners.capacity() * sizeof(p->Value(0));
                    if (!log.sorted_enabled)
                        stats.entry_and_membership_bytes += p->coverage.Bytes();
                }
                for (const auto& tail : log.tails)
                    stats.entry_and_membership_bytes +=
                        tail->cells.capacity() * sizeof(tail->cells[0]);
            },
            field);
    }
    return stats;
}

bool
UpdatesRecord::HasUpdates(FieldId field) const {
    std::shared_lock lock(impl_->mutex);
    auto it = impl_->fields.find(field.get());
    return it != impl_->fields.end() &&
           std::visit([](const auto& log) { return log.version_count != 0; },
                      it->second);
}

UpdatesRecord::FieldStats
UpdatesRecord::Stats(FieldId field) const {
    std::shared_lock lock(impl_->mutex);
    auto it = impl_->fields.find(field.get());
    if (it == impl_->fields.end())
        return {};
    return std::visit(
        [&](const auto& log) {
            return FieldStats{log.version_count,
                              log.Distinct(impl_->row_count),
                              impl_->row_count};
        },
        it->second);
}
}  // namespace milvus::segcore
