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
#include <folly/small_vector.h>
#include <ankerl/unordered_dense.h>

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
    using SoA = update_detail::UpdateSoA<int64_t>;
    struct Built {
        std::shared_ptr<const SoA> prefix;
        update_detail::BuildTiming timing;
    };
    using Future = folly::SemiFuture<Built>;
    struct BuildInput {
        std::shared_ptr<const SoA> previous;
        std::shared_ptr<const SoA> tail;
        std::shared_ptr<std::atomic<bool>> cancelled;
    };
    UpdatesRecord::Options options;
    std::shared_ptr<BuildInput> build_input;
    std::shared_ptr<update_detail::UpdateMemory> memory;
    std::shared_ptr<const SoA> prefix;
    std::shared_ptr<const SoA> frozen;
    std::shared_ptr<SoA> active;
    TargetBitmap updated, latest_null;
    size_t observed = 0, failed_end = 0, attempted_observed = 0;
    uint64_t builds = 0, failures = 0, sort_nanos = 0, merge_nanos = 0;
    std::shared_ptr<std::atomic<bool>> cancelled =
        std::make_shared<std::atomic<bool>>(false);
    Future pending{Future::makeEmpty()};
    explicit SortedUpdateState(
        std::shared_ptr<update_detail::UpdateMemory> memory,
        UpdatesRecord::Options options)
        : options(options),
          memory(std::move(memory)),
          active(std::make_shared<SoA>(this->memory)) {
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
                auto next = std::make_shared<SoA>(memory);
                frozen = std::move(active);
                active = std::move(next);
            }
            build_input = std::make_shared<BuildInput>(
                BuildInput{prefix, frozen, cancelled});
            auto* executor =
                options.build_executor
                    ? options.build_executor
                    : &ThreadPools::GetExecutor(ThreadPoolPriority::LOW);
            // Queued work does not retain a discarded field generation. A
            // running worker holds immutable input until its cancellation check.
            pending =
                folly::via(executor,
                           [weak = std::weak_ptr<BuildInput>(build_input)] {
                               Built result;
                               auto input = weak.lock();
                               if (!input)
                                   return result;
                               result.prefix =
                                   update_detail::MergeSortedUpdates<int64_t>(
                                       input->previous,
                                       input->tail,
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

template <typename T>
struct TypedLog {
    using RowOffset = uint32_t;
    struct Version {
        Timestamp ts_and_null;
        T value;
    };
    static_assert(!std::is_same_v<T, int64_t> || sizeof(Version) == 16);
    static constexpr Timestamp kNullBit = Timestamp{1} << 63;
    using History = folly::small_vector<Version, 1>;
    using Directory = ankerl::unordered_dense::map<RowOffset, History>;
    std::shared_ptr<Directory> histories = std::make_shared<Directory>();
    std::vector<bool> membership;
    std::optional<Timestamp> earliest_update_ts, latest_update_ts;
    uint64_t version_count = 0;
    size_t spilled_history_bytes = 0;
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

    const Version*
    Visible(const History& history,
            Timestamp ts,
            size_t* examined = nullptr) const {
        if (examined)
            ++*examined;
        if (Time(history.back()) <= ts)
            return &history.back();
        auto end = std::upper_bound(
            history.begin(),
            history.end(),
            ts,
            [this, examined](Timestamp target, const Version& version) {
                if (examined)
                    ++*examined;
                return target < Time(version);
            });
        return end == history.begin() ? nullptr : &*std::prev(end);
    }

    void
    RefreshExpression(
        size_t capacity,
        const std::shared_ptr<update_detail::UpdateMemory>& memory,
        UpdatesRecord::Options options,
        const std::vector<RowOffset>* added = nullptr,
        Timestamp added_ts = 0) noexcept {
        if constexpr (std::is_same_v<T, int64_t>) {
            if (!sorted_enabled)
                return;
            try {
                const bool rebuild = !expression;
                if (rebuild)
                    expression =
                        std::make_unique<SortedUpdateState>(memory, options);
                auto& state = *expression;
                const auto count =
                    rebuild ? version_count : (added ? added->size() : 0);
                if (state.active->Size() + count >
                    state.active->values.capacity())
                    state.active->Reserve(
                        std::max(state.active->Size() + count,
                                 state.active->values.capacity() * 2));
                state.updated.resize(capacity, false);
                state.latest_null.resize(capacity, false);
                const auto append = [&](RowOffset row, const Version& version) {
                    state.active->Append(
                        version.value, Time(version), row, IsNull(version));
                };
                if (rebuild) {
                    for (const auto& [row, history] : *histories) {
                        for (const auto& version : history)
                            append(row, version);
                        state.updated[row] = true;
                        state.latest_null[row] = IsNull(history.back());
                    }
                } else if (added) {
                    for (auto row : *added) {
                        const auto& history = histories->at(row);
                        append(row, *Visible(history, added_ts));
                        state.updated[row] = true;
                        state.latest_null[row] = IsNull(history.back());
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
        result.nullable = nullable;
        result.sorted_enabled = sorted_enabled;
        result.collected_through = safe_ts;
        result.latest_update_ts = latest_update_ts;
        result.membership = membership;
        result.histories->reserve(histories->size());
        for (const auto& [row, history] : *histories) {
            auto end =
                std::upper_bound(history.begin(),
                                 history.end(),
                                 safe_ts,
                                 [this](Timestamp ts, const Version& version) {
                                     return ts < Time(version);
                                 });
            auto begin = end == history.begin() ? end : std::prev(end);
            History kept;
            kept.reserve(history.end() - begin);
            kept.insert(kept.end(), begin, history.end());
            result.earliest_update_ts =
                std::min(result.earliest_update_ts.value_or(Time(kept.front())),
                         Time(kept.front()));
            result.version_count += kept.size();
            if (kept.capacity() > 1)
                result.spilled_history_bytes +=
                    kept.capacity() * sizeof(Version);
            result.histories->emplace(row, std::move(kept));
        }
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
        auto additions = std::make_shared<std::vector<RowOffset>>();
        size_t new_rows = 0;
        for (auto row : rows) {
            auto it = histories->find(static_cast<RowOffset>(row));
            if (it != histories->end() && Time(it->second.back()) >= ts) {
                auto pos = std::lower_bound(
                    it->second.begin(),
                    it->second.end(),
                    ts,
                    [this](const Version& version, Timestamp target) {
                        return Time(version) < target;
                    });
                if (pos != it->second.end() && Time(*pos) == ts) {
                    RequireUpdate(
                        IsNull(*pos) == is_null &&
                            (is_null || EqualValue(pos->value, value)),
                        "conflicting payload for replayed cell");
                    continue;
                }
            }
            if (collected_through && ts <= *collected_through)
                continue;
            additions->push_back(static_cast<RowOffset>(row));
            new_rows += it == histories->end();
        }
        if (additions->empty())
            return [] {};

        // Reserve on a private directory: this library frees live buckets before
        // allocating replacements. Publish by pointer exchange, not table move.
        std::shared_ptr<Directory> replacement;
        const auto needed = histories->size() + new_rows;
        size_t replacement_spilled = spilled_history_bytes;
        if (needed > histories->values().capacity()) {
            replacement = std::make_shared<Directory>();
            const auto target =
                std::max(needed, histories->values().capacity() * 2);
            replacement->reserve(bounded_rows ? std::min(target, capacity)
                                              : target);
            replacement_spilled = 0;
            for (const auto& [row, history] : *histories) {
                auto [it, inserted] = replacement->emplace(row, history);
                if (it->second.capacity() > 1)
                    replacement_spilled +=
                        it->second.capacity() * sizeof(Version);
            }
        }
        auto& prepared = replacement ? *replacement : *histories;
        auto& spilled =
            replacement ? replacement_spilled : spilled_history_bytes;
        for (auto row : *additions) {
            auto it = prepared.find(row);
            if (it != prepared.end() &&
                it->second.size() == it->second.capacity()) {
                auto& history = it->second;
                const auto before = history.capacity() > 1
                                        ? history.capacity() * sizeof(Version)
                                        : 0;
                history.reserve(history.size() * 2);
                spilled += history.capacity() * sizeof(Version) - before;
            }
        }
        membership.reserve(capacity);
        return [this,
                additions,
                ts,
                encoded_ts,
                value,
                capacity,
                memory,
                options,
                replacement,
                replacement_spilled]() mutable {
            if (replacement) {
                histories.swap(replacement);
                spilled_history_bytes = replacement_spilled;
            }
            membership.resize(capacity);
            for (auto row : *additions) {
                auto [it, inserted] = histories->try_emplace(row);
                auto& history = it->second;
                auto at = std::lower_bound(
                    history.begin(),
                    history.end(),
                    ts,
                    [this](const Version& version, Timestamp target) {
                        return Time(version) < target;
                    });
                history.insert(at, Version{encoded_ts, value});
                membership[row] = true;
            }
            version_count += additions->size();
            earliest_update_ts = std::min(earliest_update_ts.value_or(ts), ts);
            latest_update_ts = std::max(latest_update_ts.value_or(ts), ts);
            RefreshExpression(capacity, memory, options, additions.get(), ts);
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
        const auto* version =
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
                        typed->nullable = schema[a.field].is_nullable();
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
    const bool unique = log->version_count == log->histories->size();
    const auto accept = [&](const SortedUpdateState::SoA& data, size_t i) {
        const auto offset = data.offsets[i];
        if (static_cast<uint64_t>(offset) >= rows)
            return;
        if (!unique) {
            ++local.dictionary_probes;
            const auto& history = log->histories->at(offset);
            if (log->Time(history.back()) != data.timestamps[i])
                return;
        }
        matches[offset] = true;
        ++local.selected_offsets;
    };
    size_t sorted_candidates = 0, raw_entries = 0;
    if (state.prefix) {
        const auto& data = *state.prefix;
        const auto begin = data.values.begin();
        const auto end = begin + data.non_null_count;
        const auto lo = lower_inclusive ? std::lower_bound(begin, end, lower)
                                        : std::upper_bound(begin, end, lower);
        const auto hi = upper_inclusive ? std::upper_bound(begin, end, upper)
                                        : std::lower_bound(begin, end, upper);
        for (auto p = lo; p < hi; ++p) {
            ++sorted_candidates;
            accept(data, p - begin);
        }
    }
    const auto raw = [&](const SortedUpdateState::SoA& data) {
        raw_entries += data.Size();
        for (size_t i = 0; i < data.Size(); ++i) {
            const auto value = data.values[i];
            if (!data.IsNull(i) &&
                (lower_inclusive ? value >= lower : value > lower) &&
                (upper_inclusive ? value <= upper : value < upper))
                accept(data, i);
        }
    };
    if (state.frozen)
        raw(*state.frozen);
    raw(*state.active);
    local.scanned_entries = sorted_candidates + raw_entries;
    if (stats)
        *stats = local;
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
            for (const auto& [row, history] : *log.histories) {
                const auto* version =
                    log.Visible(history, timestamp, &stats.scanned_entries);
                if (!version)
                    continue;
                visit(row,
                      log.IsNull(*version) ? UpdateValue{}
                                           : UpdateValue(version->value));
                ++stats.selected_offsets;
            }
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
                    log.histories->values().capacity() *
                        sizeof(log.histories->values().front()) +
                    log.histories->bucket_count() *
                        sizeof(ankerl::unordered_dense::bucket_type::standard) +
                    (log.membership.capacity() + 7) / 8 +
                    log.spilled_history_bytes;
            },
            field);
    }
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
