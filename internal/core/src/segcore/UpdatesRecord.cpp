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
#include "storage/ThreadPools.h"
#include <folly/futures/Future.h>
#include <array>

#include <algorithm>
#include <atomic>
#include <limits>
#include <map>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <unordered_map>

#include "google/protobuf/util/message_differencer.h"

namespace milvus::segcore {
namespace {
using Commit = std::function<void()>;

void
RequireUpdate(bool condition, const char* message) {
    if (!condition) {
        ThrowInfo(DataFormatBroken, "Invalid update record: {}", message);
    }
}

template <typename T>
void
ReserveAppend(std::vector<T>& values, size_t added) {
    if (values.capacity() - values.size() < added) {
        values.reserve(std::max(values.size() + added, values.capacity() * 2));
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

// Immutable build inputs outlive the column. The worker never captures its owner.
struct SortedUpdateState {
    using Index = update_detail::UpdateRecordIndex;
    struct Built {
        std::shared_ptr<const Index> prefix;
        update_detail::BuildTiming timing;
    };
    using Future = folly::SemiFuture<Built>;
    struct BuildInput {
        std::shared_ptr<const Index> previous;
        std::shared_ptr<const Index> tail;
        std::shared_ptr<std::atomic<bool>> cancelled;
        update_detail::ReadUpdateValues read_values;
    };
    UpdatesRecord::Options options;
    update_detail::ReadUpdateValues read_values;
    std::shared_ptr<BuildInput> build_input;
    std::shared_ptr<update_detail::UpdateMemory> memory;
    std::shared_ptr<const Index> prefix;
    std::shared_ptr<const Index> frozen;
    std::shared_ptr<Index> active;
    TargetBitmap updated, latest_null;
    size_t observed = 0, failed_end = 0, attempted_observed = 0;
    uint64_t builds = 0, failures = 0, sort_nanos = 0, merge_nanos = 0;
    std::shared_ptr<std::atomic<bool>> cancelled =
        std::make_shared<std::atomic<bool>>(false);
    Future pending{Future::makeEmpty()};
    explicit SortedUpdateState(
        std::shared_ptr<update_detail::UpdateMemory> memory,
        UpdatesRecord::Options options,
        update_detail::ReadUpdateValues read_values)
        : options(options),
          read_values(std::move(read_values)),
          memory(std::move(memory)),
          active(std::make_shared<Index>(this->memory)) {
    }
    ~SortedUpdateState() {
        cancelled->store(true);
    }
    void
    Maintain(bool retry_failed = false) noexcept {
        if (pending.valid() && pending.isReady()) {
            auto ready = std::move(pending);
            pending = Future::makeEmpty();
            build_input.reset();
            try {
                auto built = std::move(ready).get();
                if (built.prefix) {
                    prefix = std::move(built.prefix);
                    frozen.reset();
                    sort_nanos += built.timing.sort_nanos;
                    merge_nanos += built.timing.merge_nanos;
                    ++builds;
                } else {
                    failed_end = attempted_observed;
                    ++failures;
                }
            } catch (...) {
                build_input.reset();
                failed_end = attempted_observed;
                ++failures;
            }
        }
        const auto sorted = prefix ? prefix->Size() : 0;
        if (pending.valid() || observed - sorted < options.sorted_batch_size ||
            (!retry_failed && observed == failed_end))
            return;
        attempted_observed = observed;
        try {
            // Reserve a fresh buffer before relinquishing the active one. If
            // scheduling fails, frozen inputs remain part of the readable tail.
            if (!frozen) {
                auto next = std::make_shared<Index>(memory);
                frozen = std::move(active);
                active = std::move(next);
            }
            build_input = std::make_shared<BuildInput>(
                BuildInput{prefix, frozen, cancelled, read_values});
            auto* executor =
                options.build_executor
                    ? options.build_executor
                    : &ThreadPools::GetExecutor(ThreadPoolPriority::LOW);
            // Queued work does not retain a discarded field generation. A
            // running worker holds immutable input until its cancellation check.
            pending = folly::via(
                          executor,
                          [weak = std::weak_ptr<BuildInput>(build_input)] {
                              Built result;
                              auto input = weak.lock();
                              if (!input)
                                  return result;
                              result.prefix = update_detail::MergeSortedUpdates(
                                  input->previous,
                                  input->tail,
                                  input->read_values,
                                  &result.timing,
                                  [token = input->cancelled] {
                                      return token->load();
                                  });
                              return result;
                          })
                          .semi();
        } catch (...) {
            build_input.reset();
            failed_end = attempted_observed;
            ++failures;
        }
    }
};

// Direct range slots contain a RecordID, or a history index selected by a bit.
// Values have one owner; expression indexes only retain stable RecordIDs.
template <typename T>
class UpdateLookup {
 public:
    using RecordID = update_detail::RecordID;
    static constexpr RecordID kInvalid = std::numeric_limits<RecordID>::max();
    static constexpr size_t kBlockSize = 4096;
    struct Version {
        Timestamp ts_and_null;
        T value;
    };
    struct Bucket {
        std::array<RecordID, 256> slots;
        uint64_t multi_version[4]{};
        Bucket() {
            slots.fill(kInvalid);
        }
    };
    struct RawBlock {
        std::array<uint64_t, kBlockSize> timestamps;
        std::array<uint32_t, kBlockSize> offsets;
    };
    struct RecordBlock {
        std::array<T, kBlockSize> values{};
        uint64_t latest[kBlockSize / 64]{};
        std::unique_ptr<RawBlock> raw = std::make_unique<RawBlock>();
        std::vector<uint8_t> packed;
        uint64_t ts_base = 0;
        uint8_t offset_bytes = 1, timestamp_bytes = 1;
    };
    struct HistoryRef {
        UpdateLookup* owner = nullptr;
        RecordID* slot = nullptr;
        uint64_t* tag = nullptr;
        uint64_t mask = 0;
        uint32_t row = 0;
        explicit operator bool() const {
            return slot && *slot != kInvalid;
        }
        bool
        IsMulti() const {
            return (*tag & mask) != 0;
        }
        size_t
        size() const {
            return IsMulti() ? owner->histories_[*slot].size() : 1;
        }
        size_t
        capacity() const {
            return IsMulti() ? owner->histories_[*slot].capacity() : 1;
        }
        RecordID
        Id(size_t i) const {
            return IsMulti() ? owner->histories_[*slot][i] : *slot;
        }
        RecordID
        back() const {
            return Id(size() - 1);
        }
        void
        Reserve(size_t n) {
            if (n <= capacity())
                return;
            if (IsMulti()) {
                const auto before = owner->histories_[*slot].capacity();
                owner->histories_[*slot].reserve(n);
                owner->history_bytes_ +=
                    (owner->histories_[*slot].capacity() - before) *
                    sizeof(RecordID);
            } else {
                AssertInfo(owner->histories_.size() < kInvalid,
                           "update history ID capacity exceeded");
                std::vector<RecordID> ids;
                ids.reserve(n);
                ids.push_back(*slot);
                owner->histories_.push_back(std::move(ids));
                owner->history_bytes_ +=
                    owner->histories_.back().capacity() * sizeof(RecordID);
                *slot = static_cast<RecordID>(owner->histories_.size() - 1);
                *tag |= mask;
            }
        }
        void
        Insert(size_t at, const Version& version) {
            const auto previous = back();
            const bool newest = at == size();
            const auto id = owner->Append(row, version);
            auto& ids = owner->histories_[*slot];
            ids.insert(ids.begin() + at,
                       id);  // Capacity was reserved by Prepare.
            if (newest) {
                owner->SetLatest(previous, false);
                owner->SetLatest(id, true);
            }
        }
    };
    mutable std::shared_mutex mutex;
    std::shared_ptr<update_detail::UpdateMemory> memory;
    bool nullable = false;
    size_t accounted = 0;
    ~UpdateLookup() {
        if (memory)
            memory->bytes.fetch_sub(accounted);
    }
    size_t
    size() const {
        return size_;
    }
    bool
    empty() const {
        return size_ == 0;
    }
    size_t
    RecordCount() const {
        return record_count_;
    }
    void
    Account() {
        const auto bytes = Bytes();
        if (memory)
            memory->Add(bytes - accounted);
        accounted = bytes;
    }
    HistoryRef
    Find(uint32_t row) const {
        const auto index = row / 256;
        if (index >= buckets_.size() || !buckets_[index])
            return {};
        auto& b = *buckets_[index];
        return {const_cast<UpdateLookup*>(this),
                &b.slots[row % 256],
                &b.multi_version[(row % 256) / 64],
                uint64_t{1} << (row % 64),
                row};
    }
    HistoryRef
    at(uint32_t row) const {
        auto h = Find(row);
        AssertInfo(static_cast<bool>(h), "missing update history");
        return h;
    }
    template <typename Visitor>
    void
    ForEach(Visitor&& visit) const {
        for (size_t b = 0; b < buckets_.size(); ++b) {
            if (!buckets_[b])
                continue;
            for (size_t i = 0; i < 256; ++i)
                if (buckets_[b]->slots[i] != kInvalid)
                    visit(static_cast<uint32_t>(b * 256 + i), at(b * 256 + i));
        }
    }
    void
    Prepare(const std::vector<uint32_t>& rows, size_t row_count, size_t) {
        struct Accounting {
            UpdateLookup* p;
            ~Accounting() {
                p->Account();
            }
        } guard{this};
        AssertInfo(rows.size() <= kInvalid - record_count_,
                   "update record ID capacity exceeded");
        offset_bytes_ =
            update_detail::PackedWidth(row_count ? row_count - 1 : 0);
        buckets_.resize(std::max(buckets_.size(), (row_count + 255) / 256));
        for (auto row : rows) {
            auto& bucket = buckets_[row / 256];
            if (!bucket) {
                bucket = std::make_unique<Bucket>();
                ++allocated_buckets_;
            }
            if (auto h = Find(row); h && h.size() == h.capacity())
                h.Reserve(h.size() * 2);
        }
        const auto needed =
            (record_count_ + rows.size() + kBlockSize - 1) / kBlockSize;
        while (blocks_.size() < needed) {
            blocks_.push_back(std::make_unique<RecordBlock>());
            block_bytes_ += sizeof(RecordBlock) + sizeof(RawBlock);
        }
    }
    HistoryRef
    Add(uint32_t row, const Version& v) {
        auto& slot = buckets_[row / 256]->slots[row % 256];
        slot = Append(row, v);
        SetLatest(slot, true);
        ++size_;
        return at(row);
    }
    uint32_t
    Offset(RecordID id) const {
        const auto& b = *blocks_[id / kBlockSize];
        const auto i = id % kBlockSize;
        return b.raw
                   ? b.raw->offsets[i]
                   : static_cast<uint32_t>(update_detail::ReadPacked(
                         b.packed.data() + i * b.offset_bytes, b.offset_bytes));
    }
    uint64_t
    EncodedTime(RecordID id) const {
        const auto& b = *blocks_[id / kBlockSize];
        const auto i = id % kBlockSize;
        if (b.raw)
            return b.raw->timestamps[i];
        const auto code = update_detail::ReadPacked(
            b.packed.data() + kBlockSize * b.offset_bytes +
                i * b.timestamp_bytes,
            b.timestamp_bytes);
        const auto ts = b.ts_base + (nullable ? code >> 1 : code);
        return ts | (nullable && (code & 1) ? uint64_t{1} << 63 : 0);
    }
    uint64_t
    Time(RecordID id) const {
        const auto ts = EncodedTime(id);
        return nullable ? ts & ~(uint64_t{1} << 63) : ts;
    }
    bool
    IsNull(RecordID id) const {
        return nullable && (EncodedTime(id) >> 63);
    }
    const T&
    Value(RecordID id) const {
        return blocks_[id / kBlockSize]->values[id % kBlockSize];
    }
    Version
    Read(RecordID id) const {
        return {EncodedTime(id), Value(id)};
    }
    bool
    IsLatest(RecordID id) const {
        return (blocks_[id / kBlockSize]->latest[(id % kBlockSize) / 64] >>
                (id % 64)) &
               1;
    }
    size_t
    Bytes() const {
        return buckets_.capacity() * sizeof(std::unique_ptr<Bucket>) +
               allocated_buckets_ * sizeof(Bucket) +
               blocks_.capacity() * sizeof(std::unique_ptr<RecordBlock>) +
               histories_.capacity() * sizeof(std::vector<RecordID>) +
               block_bytes_ + history_bytes_;
    }

 private:
    void
    SetLatest(RecordID id, bool latest) {
        auto& word = blocks_[id / kBlockSize]->latest[(id % kBlockSize) / 64];
        const auto mask = uint64_t{1} << (id % 64);
        if (latest)
            word |= mask;
        else
            word &= ~mask;
    }
    RecordID
    Append(uint32_t row, const Version& version) {
        const auto id = static_cast<RecordID>(record_count_++);
        auto& b = *blocks_[id / kBlockSize];
        const auto i = id % kBlockSize;
        b.raw->timestamps[i] = version.ts_and_null;
        b.raw->offsets[i] = row;
        b.values[i] = version.value;
        b.offset_bytes = std::max(b.offset_bytes, offset_bytes_);
        if (i + 1 == kBlockSize) {
            try {
                Pack(b);
            } catch (const std::bad_alloc&) {
                // The committed block remains readable in its original form.
            }
        }
        return id;
    }
    void
    Pack(RecordBlock& b) {
        const auto time = [&](uint64_t ts) {
            return nullable ? ts & ~(uint64_t{1} << 63) : ts;
        };
        uint64_t lo = time(b.raw->timestamps[0]), hi = lo;
        for (auto ts : b.raw->timestamps) {
            lo = std::min(lo, time(ts));
            hi = std::max(hi, time(ts));
        }
        const auto width = update_detail::PackedWidth(
            nullable ? ((hi - lo) << 1) | 1 : hi - lo);
        std::vector<uint8_t> packed(kBlockSize * (b.offset_bytes + width));
        for (size_t i = 0; i < kBlockSize; ++i) {
            update_detail::WritePacked(packed.data() + i * b.offset_bytes,
                                       b.offset_bytes,
                                       b.raw->offsets[i]);
            auto code = time(b.raw->timestamps[i]) - lo;
            if (nullable)
                code = (code << 1) | (b.raw->timestamps[i] >> 63);
            update_detail::WritePacked(
                packed.data() + kBlockSize * b.offset_bytes + i * width,
                width,
                code);
        }
        b.ts_base = lo;
        b.timestamp_bytes = width;
        b.packed = std::move(packed);
        block_bytes_ += b.packed.capacity() - sizeof(RawBlock);
        b.raw.reset();
    }
    std::vector<std::unique_ptr<Bucket>> buckets_;
    std::vector<std::unique_ptr<RecordBlock>> blocks_;
    std::vector<std::vector<RecordID>> histories_;
    size_t size_ = 0, allocated_buckets_ = 0, record_count_ = 0;
    size_t block_bytes_ = 0, history_bytes_ = 0;
    uint8_t offset_bytes_ = 1;
};

template <typename T>
struct TypedLog {
    using RowOffset = uint32_t;
    using Directory = UpdateLookup<T>;
    using Version = typename Directory::Version;
    using History = typename Directory::HistoryRef;
    static constexpr Timestamp kNullBit = Timestamp{1} << 63;
    std::shared_ptr<Directory> histories = std::make_shared<Directory>();
    std::vector<bool> membership;
    std::optional<Timestamp> earliest_update_ts, latest_update_ts;
    uint64_t version_count = 0;
    std::optional<Timestamp> collected_through;
    bool nullable = false;
    bool sorted_enabled = false;
    std::unique_ptr<SortedUpdateState> expression;

    Timestamp
    Time(const Version& version) const {
        return nullable ? version.ts_and_null & ~kNullBit : version.ts_and_null;
    }

    bool
    IsNull(const Version& version) const {
        return nullable && (version.ts_and_null & kNullBit) != 0;
    }

    size_t
    Bound(const History& h, Timestamp ts, bool upper) const {
        size_t first = 0, last = h.size();
        while (first < last) {
            const auto mid = first + (last - first) / 2;
            const auto t = histories->Time(h.Id(mid));
            if (t < ts || (upper && t == ts))
                first = mid + 1;
            else
                last = mid;
        }
        return first;
    }
    std::optional<Version>
    Visible(const History& history,
            Timestamp ts,
            size_t* examined = nullptr) const {
        if (examined)
            ++*examined;
        if (histories->Time(history.back()) <= ts)
            return histories->Read(history.back());
        size_t first = 0, last = history.size();
        while (first < last) {
            if (examined)
                ++*examined;
            const auto mid = first + (last - first) / 2;
            if (histories->Time(history.Id(mid)) <= ts)
                first = mid + 1;
            else
                last = mid;
        }
        return first ? std::optional<Version>(
                           histories->Read(history.Id(first - 1)))
                     : std::nullopt;
    }

    void
    RefreshExpression(
        size_t capacity,
        const std::shared_ptr<update_detail::UpdateMemory>& memory,
        UpdatesRecord::Options options,
        const std::vector<RowOffset>* added = nullptr) noexcept {
        if constexpr (std::is_same_v<T, int64_t>) {
            if (!sorted_enabled)
                return;
            try {
                const bool rebuild = !expression;
                if (rebuild) {
                    auto read_values =
                        [directory = histories](
                            const SortedUpdateState::Index& data,
                            size_t start,
                            size_t count,
                            update_detail::UpdateSortValue* values) {
                            std::shared_lock lock(directory->mutex);
                            for (size_t i = 0; i < count; ++i) {
                                const auto id = data.Id(start + i);
                                values[i] = {directory->Value(id),
                                             directory->IsNull(id)};
                            }
                        };
                    expression = std::make_unique<SortedUpdateState>(
                        memory, options, std::move(read_values));
                }
                auto& state = *expression;
                const auto count =
                    rebuild ? version_count : (added ? added->size() : 0);
                if (state.active->Size() + count > state.active->Capacity())
                    state.active->Reserve(
                        std::max(state.active->Size() + count,
                                 state.active->Capacity() * 2));
                state.updated.resize(capacity, false);
                state.latest_null.resize(capacity, false);
                const auto append = [&](typename Directory::RecordID id) {
                    state.active->Append(id, histories->IsNull(id));
                };
                if (rebuild) {
                    for (size_t id = 0; id < histories->RecordCount(); ++id)
                        append(id);
                    histories->ForEach([&](RowOffset row, History h) {
                        state.updated[row] = true;
                        state.latest_null[row] = histories->IsNull(h.back());
                    });
                } else if (added) {
                    const auto first = histories->RecordCount() - added->size();
                    for (size_t id = first; id < histories->RecordCount(); ++id)
                        append(id);
                    for (auto row : *added) {
                        state.updated[row] = true;
                        state.latest_null[row] =
                            histories->IsNull(histories->at(row).back());
                    }
                }
                state.observed = version_count;
                state.Maintain();
            } catch (...) {
                // Canonical histories remain committed; readers fall back to
                // per-offset version selection until the accelerator is rebuilt.
                expression.reset();
            }
        }
    }

    TypedLog
    Compact(Timestamp safe_ts) const {
        TypedLog result;
        result.histories->memory = histories->memory;
        result.nullable = nullable;
        result.histories->nullable = nullable;
        result.sorted_enabled = sorted_enabled;
        result.collected_through = safe_ts;
        result.latest_update_ts = latest_update_ts;
        result.membership = membership;
        histories->ForEach([&](RowOffset row, History history) {
            const auto end = Bound(history, safe_ts, true);
            const auto begin = end ? end - 1 : end;
            const std::vector<RowOffset> rows{row};
            for (size_t i = begin; i < history.size(); ++i) {
                auto version = histories->Read(history.Id(i));
                result.histories->Prepare(rows, membership.size(), i == begin);
                if (i == begin)
                    result.histories->Add(row, version);
                else {
                    auto h = result.histories->at(row);
                    h.Insert(h.size(), version);
                }
                result.earliest_update_ts =
                    std::min(result.earliest_update_ts.value_or(Time(version)),
                             Time(version));
                ++result.version_count;
            }
        });
        result.histories->Account();
        return result;
    }

    Commit
    Prepare(const std::vector<int64_t>& rows,
            Timestamp ts,
            const T& value,
            bool is_null,
            size_t capacity,
            bool bounded_rows,
            const std::shared_ptr<update_detail::UpdateMemory>& memory,
            UpdatesRecord::Options options) {
        // Only nullable histories use the high timestamp bit as a NULL tag.
        RequireUpdate(!nullable || ts < kNullBit,
                      "nullable update timestamp exceeds packed range");
        const Timestamp encoded_ts = ts | (is_null ? kNullBit : 0);
        std::unique_lock directory_lock(histories->mutex);
        auto additions = std::make_shared<std::vector<RowOffset>>();
        size_t new_rows = 0;
        for (auto row : rows) {
            auto history = histories->Find(static_cast<RowOffset>(row));
            if (history && histories->Time(history.back()) >= ts) {
                const auto pos = Bound(history, ts, false);
                if (pos != history.size() &&
                    histories->Time(history.Id(pos)) == ts) {
                    const auto version = histories->Read(history.Id(pos));
                    RequireUpdate(
                        IsNull(version) == is_null &&
                            (is_null || EqualValue(version.value, value)),
                        "conflicting payload for replayed cell");
                    continue;
                }
            }
            if (collected_through && ts <= *collected_through)
                continue;
            additions->push_back(static_cast<RowOffset>(row));
            new_rows += !history;
        }
        if (additions->empty())
            return [] {};

        histories->Prepare(*additions, capacity, new_rows);
        membership.reserve(capacity);
        return [this,
                additions,
                ts,
                encoded_ts,
                value,
                capacity,
                memory,
                options]() mutable {
            std::unique_lock directory_lock(histories->mutex);
            membership.resize(capacity);
            for (auto row : *additions) {
                auto history = histories->Find(row);
                if (!history) {
                    histories->Add(row, Version{encoded_ts, value});
                    membership[row] = true;
                    continue;
                }
                const auto at = Bound(history, ts, false);
                history.Insert(at, Version{encoded_ts, value});
                membership[row] = true;
            }
            histories->Account();
            version_count += additions->size();
            earliest_update_ts = std::min(earliest_update_ts.value_or(ts), ts);
            latest_update_ts = std::max(latest_update_ts.value_or(ts), ts);
            directory_lock.unlock();
            RefreshExpression(capacity, memory, options, additions.get());
        };
    }

    bool
    Contains(int64_t row) const {
        return row >= 0 &&
               static_cast<uint64_t>(row) <=
                   std::numeric_limits<RowOffset>::max() &&
               static_cast<size_t>(row) < membership.size() && membership[row];
    }

    std::optional<UpdateValue>
    Lookup(int64_t row, Timestamp ts) const {
        return Contains(row) ? LookupKnownRow(row, ts) : std::nullopt;
    }

    std::optional<UpdateValue>
    LookupKnownRow(int64_t row, Timestamp ts) const {
        const auto version =
            Visible(histories->at(static_cast<RowOffset>(row)), ts);
        if (!version)
            return std::nullopt;
        return IsNull(*version) ? UpdateValue{} : UpdateValue(version->value);
    }
};

using Log = std::variant<TypedLog<bool>,
                         TypedLog<int8_t>,
                         TypedLog<int16_t>,
                         TypedLog<int32_t>,
                         TypedLog<int64_t>,
                         TypedLog<UpdateString>,
                         TypedLog<UpdateArray>>;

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

struct UpdatesRecord::Impl {
    Options options;
    std::shared_mutex mutex;
    std::atomic<size_t> scanned_entries{0};
    std::atomic<size_t> history_scans{0}, history_selected{0},
        overlay_batches{0}, dictionary_probes{0};
    std::map<int64_t, Log> fields;
    std::shared_ptr<update_detail::UpdateMemory> lookup_memory =
        std::make_shared<update_detail::UpdateMemory>();
    std::shared_ptr<update_detail::UpdateMemory> expression_memory =
        std::make_shared<update_detail::UpdateMemory>();
    std::atomic<uint64_t> sorted_candidates{0}, raw_entries{0},
        candidate_probes{0}, corrected_queries{0};
    size_t row_count = 0;
    std::optional<Timestamp> collected_through;
};

UpdatesRecord::UpdatesRecord() : UpdatesRecord(Options{}) {
}
UpdatesRecord::UpdatesRecord(Options options)
    : impl_(std::make_unique<Impl>()) {
    AssertInfo(options.sorted_batch_size > 0,
               "sorted update batch size must be positive");
    impl_->options = options;
}
UpdatesRecord::~UpdatesRecord() = default;

void
UpdatesRecord::GC(Timestamp safe_ts) {
    decltype(impl_->fields) replacement;
    std::unique_lock lock(impl_->mutex);
    if (impl_->collected_through && safe_ts <= *impl_->collected_through)
        return;
    for (const auto& [field, log] : impl_->fields) {
        replacement.emplace(field,
                            std::visit(
                                [safe_ts](const auto& typed) -> Log {
                                    return typed.Compact(safe_ts);
                                },
                                log));
    }
    // Publish all rebuilt dictionaries together. Readers holding
    // the shared lock have finished; returned values own their payloads.
    impl_->fields.swap(replacement);
    impl_->collected_through = safe_ts;
    for (auto& [field, log] : impl_->fields)
        std::visit(
            [&](auto& typed) {
                typed.RefreshExpression(
                    impl_->row_count, impl_->expression_memory, impl_->options);
            },
            log);
}

void
UpdatesRecord::Grow(size_t rows) {
    std::unique_lock lock(impl_->mutex);
    if (rows <= impl_->row_count)
        return;
    for (auto& [field, log] : impl_->fields) {
        std::visit(
            [rows](auto& typed) {
                ReserveAppend(typed.membership, rows - typed.membership.size());
            },
            log);
    }
    for (auto& [field, log] : impl_->fields) {
        std::visit([rows](auto& typed) { typed.membership.resize(rows); }, log);
    }
    impl_->row_count = rows;
}

void
UpdatesRecord::Apply(const Schema& schema,
                     size_t row_count,
                     const std::vector<int64_t>& offsets,
                     Timestamp timestamp,
                     const std::vector<UpdateAssignment>& assignments,
                     const std::function<void()>& before_publish,
                     bool bounded_rows) {
    RequireUpdate(!assignments.empty(), "empty assignment list");
    std::vector<int64_t> rows(offsets);
    std::sort(rows.begin(), rows.end());
    rows.erase(std::unique(rows.begin(), rows.end()), rows.end());
    RequireUpdate(
        rows.empty() || (rows.front() >= 0 &&
                         static_cast<size_t>(rows.back()) < row_count &&
                         static_cast<uint64_t>(rows.back()) <=
                             std::numeric_limits<uint32_t>::max()),
        "offset outside physical segment");
    std::set<int64_t> seen;
    std::map<int64_t, Log> new_fields;
    std::vector<Commit> commits;
    std::unique_lock lock(impl_->mutex);
    const size_t capacity = std::max(impl_->row_count, row_count);
    for (const auto& a : assignments) {
        RequireUpdate(
            a.field.get() >= START_USER_FIELDID &&
                schema.get_primary_field_id().value_or(FieldId(-1)).get() !=
                    a.field.get() &&
                schema.get_ttl_field_id().value_or(FieldId(-1)).get() !=
                    a.field.get() &&
                schema.has_field(a.field),
            "unknown or restricted update field");
        RequireUpdate(seen.insert(a.field.get()).second,
                      "duplicate field assignment");
        RequireUpdate(schema[a.field].get_data_type() != DataType::VARCHAR ||
                          !schema[a.field].enable_match(),
                      "PK-update does not support enable_match VARCHAR fields");
        auto value = Decode(schema[a.field], a.literal);
        if (rows.empty())
            continue;
        auto it = impl_->fields.find(a.field.get());
        std::visit(
            [&](const auto& payload) {
                using T = std::decay_t<decltype(payload)>;
                if constexpr (!std::is_same_v<T, std::monostate>) {
                    Log& log =
                        it == impl_->fields.end()
                            ? new_fields
                                  .try_emplace(a.field.get(),
                                               std::in_place_type<TypedLog<T>>)
                                  .first->second
                            : it->second;
                    auto* typed = std::get_if<TypedLog<T>>(&log);
                    RequireUpdate(typed != nullptr,
                                  "update field type changed");
                    if (it == impl_->fields.end()) {
                        typed->histories->memory = impl_->lookup_memory;
                        typed->nullable = schema[a.field].is_nullable();
                        typed->histories->nullable = typed->nullable;
                        typed->sorted_enabled =
                            schema[a.field].get_data_type() == DataType::INT64;
                    }
                    RequireUpdate(
                        typed->nullable == schema[a.field].is_nullable(),
                        "update field nullability changed");
                    commits.push_back(typed->Prepare(rows,
                                                     timestamp,
                                                     payload,
                                                     a.literal.has_set_null(),
                                                     capacity,
                                                     bounded_rows,
                                                     impl_->expression_memory,
                                                     impl_->options));
                }
            },
            value);
    }
    if (before_publish)
        before_publish();
    for (auto& commit : commits) commit();
    impl_->fields.merge(new_fields);
    impl_->row_count = capacity;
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
    // Only harvest a ready build or schedule work; never wait for a worker.
    {
        std::unique_lock poll(impl_->mutex, std::try_to_lock);
        if (poll.owns_lock()) {
            auto it = impl_->fields.find(field.get());
            if (it != impl_->fields.end()) {
                if (auto* typed = std::get_if<TypedLog<int64_t>>(&it->second);
                    typed && typed->expression)
                    typed->expression->Maintain();
            }
        }
    }
    std::shared_lock lock(impl_->mutex);
    auto it = impl_->fields.find(field.get());
    if (it == impl_->fields.end())
        return false;
    auto* log = std::get_if<TypedLog<int64_t>>(&it->second);
    if (!log || log->histories->empty() || timestamp < *log->latest_update_ts ||
        !log->expression || matches.size() != validity.size())
        return false;
    const auto& state = *log->expression;
    if (state.observed != log->version_count)
        return false;
    ReadStats local;
    const size_t rows = matches.size();
    const size_t mask_rows = std::min(rows, state.updated.size());
    auto hits = matches.view(0, mask_rows);
    auto valid = validity.view(0, mask_rows);
    hits -= state.updated.view(0, mask_rows);
    valid |= state.updated.view(0, mask_rows);
    valid -= state.latest_null.view(0, mask_rows);
    bool complement = false;
    const auto accept = [&](update_detail::RecordID id) {
        if (!log->histories->IsLatest(id))
            return;
        const auto offset = log->histories->Offset(id);
        if (static_cast<uint64_t>(offset) >= rows)
            return;
        matches[offset] = !complement;
        ++local.selected_offsets;
    };
    size_t sorted_candidates = 0, raw_entries = 0;
    if (state.prefix) {
        const auto& data = *state.prefix;
        const auto value_at = [&](size_t i) {
            return log->histories->Value(data.Id(i));
        };
        const auto bound = [&](int64_t value, bool upper_bound) {
            size_t first = 0, last = data.non_null_count;
            while (first < last) {
                const auto mid = first + (last - first) / 2;
                const auto candidate = value_at(mid);
                if (candidate < value || (upper_bound && candidate == value))
                    first = mid + 1;
                else
                    last = mid;
            }
            return first;
        };
        const auto lo = bound(lower, !lower_inclusive);
        const auto hi = bound(upper, upper_inclusive);
        complement = lo < hi && hi - lo > data.non_null_count / 2;
        const auto visit = [&](size_t first, size_t last) {
            for (auto i = first; i < last; ++i) {
                ++sorted_candidates;
                accept(data.Id(i));
            }
        };
        if (complement) {
            // Start from all latest non-NULL updates, then clear only current
            // versions outside the range, including those in either raw tail.
            hits |= state.updated.view(0, mask_rows);
            hits -= state.latest_null.view(0, mask_rows);
            visit(0, lo);
            visit(hi, data.non_null_count);
        } else {
            visit(lo, hi);
        }
    }
    const auto raw = [&](const SortedUpdateState::Index& data) {
        raw_entries += data.Size();
        for (size_t i = 0; i < data.Size(); ++i) {
            const auto id = data.Id(i);
            if (!log->histories->IsLatest(id) || log->histories->IsNull(id))
                continue;
            const auto value = log->histories->Value(id);
            const bool in_range =
                (lower_inclusive ? value >= lower : value > lower) &&
                (upper_inclusive ? value <= upper : value < upper);
            if (in_range != complement)
                accept(id);
        }
    };
    if (state.frozen)
        raw(*state.frozen);
    raw(*state.active);
    local.scanned_entries = sorted_candidates + raw_entries;
    if (stats) {
        if (complement)
            local.selected_offsets =
                state.updated.view(0, mask_rows).count() -
                state.latest_null.view(0, mask_rows).count() -
                local.selected_offsets;
        *stats = local;
    }
    impl_->sorted_candidates.fetch_add(sorted_candidates,
                                       std::memory_order_relaxed);
    impl_->raw_entries.fetch_add(raw_entries, std::memory_order_relaxed);
    impl_->candidate_probes.fetch_add(local.dictionary_probes,
                                      std::memory_order_relaxed);
    impl_->corrected_queries.fetch_add(1, std::memory_order_relaxed);
    return true;
}

UpdatesRecord::SortedStats
UpdatesRecord::SortedStatistics() const {
    SortedStats stats;
    std::unique_lock lock(impl_->mutex);
    stats.sorted_candidates = impl_->sorted_candidates.load();
    stats.raw_entries = impl_->raw_entries.load();
    stats.candidate_probes = impl_->candidate_probes.load();
    stats.corrected_queries = impl_->corrected_queries.load();
    size_t reachable = 0;
    for (auto& [field, log] : impl_->fields) {
        auto* typed = std::get_if<TypedLog<int64_t>>(&log);
        if (!typed)
            continue;
        if (!typed->expression)
            typed->RefreshExpression(
                impl_->row_count, impl_->expression_memory, impl_->options);
        if (!typed->expression)
            continue;
        auto& state = *typed->expression;
        state.Maintain(true);
        if (state.prefix) {
            stats.prefix_entries += state.prefix->Size();
            reachable += state.prefix->Bytes();
        }
        stats.tail_entries += state.active->Size();
        reachable += state.active->Bytes();
        if (state.frozen) {
            stats.tail_entries += state.frozen->Size();
            reachable += state.frozen->Bytes();
        }
        stats.mask_bytes +=
            state.updated.size_in_bytes() + state.latest_null.size_in_bytes();
        stats.pending_builds += state.pending.valid();
        stats.builds += state.builds;
        stats.build_failures += state.failures;
        stats.sort_nanos += state.sort_nanos;
        stats.merge_nanos += state.merge_nanos;
    }
    stats.owned_bytes = impl_->expression_memory->bytes.load();
    stats.peak_owned_bytes = impl_->expression_memory->peak_bytes.load();
    stats.scratch_bytes = impl_->expression_memory->scratch_bytes.load();
    // Includes a completed-but-unpublished result or cancelled generation
    // still owned by a LOW worker. Read while workers allocate/free: a gauge.
    stats.worker_owned_bytes =
        stats.owned_bytes > reachable ? stats.owned_bytes - reachable : 0;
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
            if (!log.earliest_update_ts || timestamp < *log.earliest_update_ts)
                return;
            log.histories->ForEach([&](uint32_t row, auto history) {
                const auto version =
                    log.Visible(history, timestamp, &stats.scanned_entries);
                if (!version)
                    return;
                visit(row,
                      log.IsNull(*version) ? UpdateValue{}
                                           : UpdateValue(version->value));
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
                if (!log.earliest_update_ts ||
                    timestamp < *log.earliest_update_ts)
                    return;
                for (size_t i = 0; i < count; ++i) {
                    if (!candidates.empty() && !candidates[mask_start + i])
                        continue;
                    const int64_t row =
                        offsets ? offsets[i] : start + static_cast<int64_t>(i);
                    if (!log.Contains(row))
                        continue;
                    ++local.dictionary_probes;
                    if (auto value = log.LookupKnownRow(row, timestamp)) {
                        patches.push_back({i, std::move(*value)});
                    }
                }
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
                stats.distinct_field_offsets += log.histories->size();
                stats.entry_and_membership_bytes +=
                    (log.membership.capacity() + 7) / 8;
            },
            field);
    }
    // A running merge may still pin the pre-GC canonical generation.
    stats.entry_and_membership_bytes += impl_->lookup_memory->bytes.load();
    return stats;
}

UpdatesRecord::FieldStats
UpdatesRecord::Stats(FieldId field) const {
    std::shared_lock lock(impl_->mutex);
    auto it = impl_->fields.find(field.get());
    if (it == impl_->fields.end())
        return {};
    return std::visit(
        [](const auto& log) {
            return FieldStats{log.version_count,
                              log.histories->size(),
                              log.membership.size()};
        },
        it->second);
}
}  // namespace milvus::segcore
