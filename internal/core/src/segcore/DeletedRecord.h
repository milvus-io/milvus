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

#pragma once

#include <algorithm>
#include <limits>
#include <memory>
#include <mutex>
#include <numeric>
#include <shared_mutex>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>
#include <folly/ConcurrentSkipList.h>
#include <folly/ScopeGuard.h>

#include "AckResponder.h"
#include "common/Common.h"
#include "common/Schema.h"
#include "common/Types.h"
#include "segcore/Record.h"
#include "segcore/InsertRecord.h"
#include "segcore/SegmentInterface.h"
#include "ConcurrentVector.h"

namespace milvus::segcore {

using Offset = int32_t;

struct Comparator {
    bool
    operator()(const std::pair<Timestamp, Offset>& left,
               const std::pair<Timestamp, Offset>& right) const {
        if (left.first == right.first) {
            return left.second < right.second;
        }
        return left.first < right.first;
    }
};

// a lock-free list for multi-thread insert && read
using SortedDeleteList =
    folly::ConcurrentSkipList<std::pair<Timestamp, Offset>, Comparator>;

static int32_t DELETE_PAIR_SIZE = sizeof(std::pair<Timestamp, Offset>);
// a node of EarliestDeleteIndex plus its bucket pointer
static int32_t EARLIEST_DELETE_TS_ENTRY_SIZE =
    sizeof(std::pair<Offset, Timestamp>) + 2 * sizeof(void*);

// atomic snapshot for fast path query optimization
// contains a consistent view of (max_timestamp, deleted_bitset)
struct DeleteSnapshot {
    Timestamp max_ts{0};
    BitsetType bitset;

    DeleteSnapshot() = default;
    DeleteSnapshot(Timestamp ts, BitsetType&& b)
        : max_ts(ts), bitset(std::move(b)) {
    }
    DeleteSnapshot(Timestamp ts, const BitsetType& b)
        : max_ts(ts), bitset(b.clone()) {
    }
};

template <bool is_sealed = false>
class DeletedRecord {
 public:
    DeletedRecord(InsertRecord<is_sealed>* insert_record,
                  std::function<void(
                      const std::vector<PkType>& pks,
                      const Timestamp* timestamps,
                      std::function<void(SegOffset offset, Timestamp ts)> cb)>
                      search_pk_func,
                  int64_t segment_id)
        : insert_record_(insert_record),
          search_pk_func_(std::move(search_pk_func)),
          segment_id_(segment_id),
          deleted_lists_(SortedDeleteList::createInstance()) {
    }

    ~DeletedRecord() {
        if constexpr (is_sealed) {
            if (estimated_memory_size_ > 0) {
                cachinglayer::Manager::GetInstance().RefundLoadedResource(
                    {estimated_memory_size_, 0});
                estimated_memory_size_ = 0;
            }
        }
    }

    DeletedRecord(DeletedRecord<is_sealed>&& delete_record) = delete;

    DeletedRecord<is_sealed>&
    operator=(DeletedRecord<is_sealed>&& delete_record) = delete;

    void
    LoadPush(std::vector<PkType> pks, const Timestamp* timestamps) {
        if (pks.empty()) {
            return;
        }

        std::vector<Timestamp> sorted_timestamps;
        timestamps = SortByTimestamp(pks, timestamps, sorted_timestamps);
        auto max_deleted_ts = InternalPush(pks, timestamps);

        if (max_deleted_ts > max_load_timestamp_) {
            max_load_timestamp_ = max_deleted_ts;
        }

        //TODO: add support for dump snapshot when load finished
    }

    void
    StreamPush(std::vector<PkType> pks, const Timestamp* timestamps) {
        if (pks.empty()) {
            return;
        }

        std::vector<Timestamp> sorted_timestamps;
        timestamps = SortByTimestamp(pks, timestamps, sorted_timestamps);
        InternalPush(pks, timestamps);

        bool can_dump = timestamps[0] >= max_load_timestamp_;
        if (can_dump) {
            DumpSnapshot();
        }
    }

    // Sorts pks by timestamp in place and returns the sorted timestamps:
    // `timestamps` itself when already sorted, otherwise `sorted`.
    static const Timestamp*
    SortByTimestamp(std::vector<PkType>& pks,
                    const Timestamp* timestamps,
                    std::vector<Timestamp>& sorted) {
        if (std::is_sorted(timestamps, timestamps + pks.size())) {
            return timestamps;
        }
        std::vector<size_t> order(pks.size());
        std::iota(order.begin(), order.end(), 0);
        std::sort(order.begin(), order.end(), [&](size_t a, size_t b) {
            return std::tie(timestamps[a], a) < std::tie(timestamps[b], b);
        });
        sorted.resize(pks.size());
        for (size_t i = 0; i < order.size(); ++i) {
            sorted[i] = timestamps[order[i]];
        }
        // move pks[order[i]] to position i, one cycle of the permutation at
        // a time
        for (size_t i = 0; i < order.size(); ++i) {
            if (order[i] == i) {
                continue;
            }
            auto first = std::move(pks[i]);
            auto j = i;
            while (order[j] != i) {
                auto next = order[j];
                pks[j] = std::move(pks[next]);
                order[j] = j;
                j = next;
            }
            pks[j] = std::move(first);
            order[j] = j;
        }
        return sorted.data();
    }

    // timestamps must be sorted
    Timestamp
    InternalPush(const std::vector<PkType>& pks, const Timestamp* timestamps) {
        int64_t removed_num = 0;
        int64_t mem_add = 0;
        Timestamp max_timestamp = timestamps[pks.size() - 1];
        // keep counters right if the push throws part way
        auto account = folly::makeGuard([&] {
            n_.fetch_add(removed_num);
            mem_size_.fetch_add(mem_add);
        });
        // a push that throws part way must not leave a stale latest snapshot
        // behind; queries take the slow path until the next push completes
        auto clear_latest_on_failure =
            folly::makeGuard([this] { ClearLatestSnapshot(); });

        SortedDeleteList::Accessor accessor(deleted_lists_);

        // search_pk_func_ reports the matches of a row in input order, so a
        // row's first match in this push is its earliest delete in this push.
        //
        // A row's effective delete timestamp is its earliest one. Deletes can
        // arrive out of timestamp order across pushes (e.g. persisted deltalogs
        // before a remaining L0 segment, or a re-forwarded delete buffer), so a
        // deleted row only needs deletes earlier than its earliest entry.
        // Entries before this push have ts <= max_ts_before_push, which
        // settles in-order pushes without the per-row index; rows deleted
        // earlier in this push only see later matches.
        const Timestamp max_ts_before_push = max_inserted_ts_;
        // Rows whose earliest delete is settled for the rest of this push
        // after an older match; their later matches are not earlier. Only
        // allocated when older deletes arrive.
        std::vector<bool> settled;
        auto settle = [&](int64_t row_id) {
            if (row_id >= static_cast<int64_t>(settled.size())) {
                settled.resize(
                    std::max<int64_t>(row_id + 1, deleted_mask_.size()));
            }
            settled[row_id] = true;
        };
        search_pk_func_(
            pks,
            timestamps,
            [&](const SegOffset offset, const Timestamp delete_ts) {
                auto row_id = offset.get();
                bool already_deleted =
                    deleted_mask_.size() > row_id && deleted_mask_[row_id];
                if (already_deleted && delete_ts >= max_ts_before_push) {
                    return;
                }
                bool older = delete_ts < max_ts_before_push;
                if (older && row_id < static_cast<int64_t>(settled.size()) &&
                    settled[row_id]) {
                    return;
                }
                if (already_deleted &&
                    delete_ts >= EarliestDeleteTs(accessor, row_id)) {
                    settle(row_id);
                    return;
                }
                // Skip delete when delete_ts <= insert_ts.
                // Normal segment callers search PKs with include_same_ts=false,
                // so only rows with insert_ts < delete_ts reach this callback.
                // This check is therefore redundant for normal production
                // callers and keeps direct callers/tests on the same boundary.
                // Sealed-segment search callbacks perform the same check from
                // one published snapshot before invoking this callback.
                Timestamp insert_ts = 0;
                if (insert_record_ != nullptr &&
                    !insert_record_->timestamps_.empty()) {
                    insert_ts = insert_record_->timestamps_[row_id];
                }
                if (insert_ts != 0 && delete_ts <= insert_ts) {
                    return;
                }
                // A new row's index entry is added before the delete list
                // changes and removed if inserting into the list fails, so an
                // allocation failure leaves both as they were.
                bool indexed_new_row =
                    earliest_delete_ts_ != nullptr && !already_deleted &&
                    earliest_delete_ts_->try_emplace(row_id, delete_ts).second;
                auto entry = std::make_pair(delete_ts, Offset(row_id));
                bool inserted;
                try {
                    inserted = accessor.insert(entry).second;
                } catch (...) {
                    if (indexed_new_row) {
                        earliest_delete_ts_->erase(row_id);
                    }
                    throw;
                }
                if (inserted) {
                    mem_add += DELETE_PAIR_SIZE;
                }
                max_inserted_ts_ = std::max(max_inserted_ts_, delete_ts);
                if (indexed_new_row) {
                    mem_add += EARLIEST_DELETE_TS_ENTRY_SIZE;
                } else if (earliest_delete_ts_ != nullptr) {
                    // the row is already indexed, so this does not allocate
                    earliest_delete_ts_->at(row_id) = delete_ts;
                }
                if (!already_deleted) {
                    if constexpr (is_sealed) {
                        Assert(deleted_mask_.size() > 0);
                        deleted_mask_.set(row_id);
                    } else {
                        // need to add mask size firstly for growing segment
                        deleted_mask_.resize(insert_record_->row_count());
                        deleted_mask_.set(row_id);
                    }
                    removed_num++;
                }
                InvalidateSnapshotsCovering(entry);
                if (older) {
                    settle(row_id);
                }
            });

        if (ENABLE_LATEST_DELETE_SNAPSHOT_OPTIMIZATION.load()) {
            UpdateLatestSnapshot(max_inserted_ts_);
        } else {
            ClearLatestSnapshot();
        }
        clear_latest_on_failure.dismiss();

        if constexpr (is_sealed) {
            // update estimated memory size to caching layer only when the delta is large enough (64KB)
            constexpr int64_t MIN_DELTA_SIZE = 64 * 1024;
            auto new_estimated_size = size();
            if (std::abs(new_estimated_size - estimated_memory_size_) >
                MIN_DELTA_SIZE) {
                auto delta_size = new_estimated_size - estimated_memory_size_;
                if (delta_size >= 0) {
                    cachinglayer::Manager::GetInstance().ChargeLoadedResource(
                        {delta_size, 0});
                } else {
                    cachinglayer::Manager::GetInstance().RefundLoadedResource(
                        {-delta_size, 0});
                }
                estimated_memory_size_ = new_estimated_size;
            }
        } else {
            // The resource usage of DeletedRecord for a Growing Segment is already counted in
            // SegmentGrowingImpl::EstimateSegmentResourceUsage(), so there is no need to count it here.
            // The reason we don't count it here is that we treat the Growing Segment as a single unit,
            // we do not track memory separately for each field.
            // If you intend to add this tracking here, first consider how to count the memory usage separately
            // within the growing segment.
        }

        return max_timestamp;
    }

    // Earliest delete timestamp of a deleted row. The index is built from the
    // delete list on first use, i.e. on the first delete for an already
    // deleted row that is older than the list's max when its push started,
    // and maintained by later inserts.
    Timestamp
    EarliestDeleteTs(SortedDeleteList::Accessor& accessor, int64_t row_id) {
        if (earliest_delete_ts_ == nullptr) {
            auto index = std::make_unique<EarliestDeleteIndex>();
            index->reserve(n_.load());
            // the list is sorted by timestamp, so a row's first entry is its
            // earliest one
            for (const auto& [ts, row] : accessor) {
                index->try_emplace(row, ts);
            }
            mem_size_.fetch_add(index->size() * EARLIEST_DELETE_TS_ENTRY_SIZE);
            earliest_delete_ts_ = std::move(index);
        }
        auto it = earliest_delete_ts_->find(Offset(row_id));
        AssertInfo(it != earliest_delete_ts_->end(),
                   "deleted row {} has no delete record in segment {}",
                   row_id,
                   segment_id_);
        return it->second;
    }

    // A snapshot covers the delete list prefix before its next position.
    // Discard all snapshots when an entry lands in that prefix; the next
    // DumpSnapshot rebuilds them from scratch.
    void
    InvalidateSnapshotsCovering(const std::pair<Timestamp, Offset>& entry) {
        // snapshots are only changed by pushes, so the pushing thread can
        // read them without the lock
        if (snap_next_pos_.empty() ||
            !Comparator()(entry, snap_next_pos_.back())) {
            return;
        }
        std::unique_lock<std::shared_mutex> lock(snap_lock_);
        auto discarded = snapshots_.size();
        snapshots_.clear();
        snap_next_pos_.clear();
        dumped_entry_count_.store(0);
        LOG_INFO(
            "delete record inserted before snapshot cursor at ts: {}, "
            "discarded {} snapshots for segment: {}",
            entry.first,
            discarded,
            segment_id_);
    }

    void
    ClearLatestSnapshot() {
        std::lock_guard<std::mutex> lock(snapshot_update_mutex_);
        std::atomic_store(&latest_snapshot_,
                          std::shared_ptr<const DeleteSnapshot>());
    }

    // update the atomic snapshot with current deleted_mask_ and max timestamp
    // this ensures a consistent view for fast path query
    void
    UpdateLatestSnapshot(Timestamp new_max_ts) {
        std::lock_guard<std::mutex> lock(snapshot_update_mutex_);

        auto new_snapshot =
            std::make_shared<const DeleteSnapshot>(new_max_ts, deleted_mask_);

        std::atomic_store(&latest_snapshot_, new_snapshot);
    }

    void
    Query(BitsetTypeView& bitset,
          int64_t insert_barrier,
          Timestamp query_timestamp) {
        Assert(bitset.size() == insert_barrier);

        SortedDeleteList::Accessor accessor(deleted_lists_);
        if (accessor.size() == 0) {
            return;
        }

        // fast path: use atomic snapshot when query_timestamp >= max_delete_timestamp
        // this avoids traversing the SkipList entirely
        auto snapshot = std::atomic_load(&latest_snapshot_);
        if (snapshot && snapshot->max_ts > 0 &&
            query_timestamp >= snapshot->max_ts) {
            auto or_size = std::min({snapshot->bitset.size(), bitset.size()});
            bitset.inplace_or(snapshot->bitset, or_size);
            return;
        }

        // slow path: try use snapshot to skip iterations
        bool hit_snapshot = false;
        SortedDeleteList::iterator next_iter;
        {
            std::shared_lock<std::shared_mutex> lock(snap_lock_);
            // find last meeted snapshot
            if (!snapshots_.empty()) {
                int loc = snapshots_.size() - 1;
                while (loc >= 0 && snapshots_[loc].first > query_timestamp) {
                    loc--;
                }
                if (loc >= 0) {
                    // use lower_bound to relocate the iterator in current accessor
                    next_iter = accessor.lower_bound(snap_next_pos_[loc]);
                    auto or_size =
                        std::min(snapshots_[loc].second.size(), bitset.size());
                    bitset.inplace_or(snapshots_[loc].second, or_size);
                    hit_snapshot = true;
                }
            }
        }

        auto it = hit_snapshot ? next_iter : accessor.begin();

        while (it != accessor.end() && it->first <= query_timestamp) {
            if (it->second < insert_barrier) {
                bitset.set(it->second);
            }
            it++;
        }
    }

    // Filters ascending unique candidate IDs in O(V) without allocating an
    // N-bit bitmap. Returns true and populates `surviving` only when at least
    // one candidate was deleted; returns false when all candidates survive.
    bool
    FilterSurvivingIds(const int32_t* ids,
                       size_t count,
                       int64_t insert_barrier,
                       Timestamp query_timestamp,
                       std::vector<int32_t>& surviving) const {
        if (count == 0) {
            return false;
        }
        SortedDeleteList::Accessor accessor(deleted_lists_);
        if (accessor.size() == 0) {
            return false;
        }

        auto snapshot = std::atomic_load(&latest_snapshot_);
        if (snapshot && snapshot->max_ts > 0 &&
            query_timestamp >= snapshot->max_ts) {
            const size_t snap_size = snapshot->bitset.size();
            surviving.clear();
            surviving.reserve(count);
            for (size_t i = 0; i < count; ++i) {
                const auto id = static_cast<size_t>(ids[i]);
                if (id >= snap_size || !snapshot->bitset[id]) {
                    surviving.push_back(ids[i]);
                }
            }
            return surviving.size() != count;
        }

        std::vector<uint8_t> deleted(count, 0);
        bool any_deleted = false;
        bool hit_snapshot = false;
        SortedDeleteList::iterator next_iter;
        {
            std::shared_lock<std::shared_mutex> lock(snap_lock_);
            int loc = static_cast<int>(snapshots_.size()) - 1;
            while (loc >= 0 && snapshots_[loc].first > query_timestamp) {
                --loc;
            }
            if (loc >= 0) {
                next_iter = accessor.lower_bound(snap_next_pos_[loc]);
                const auto& snap_bm = snapshots_[loc].second;
                const size_t snap_size = snap_bm.size();
                for (size_t i = 0; i < count; ++i) {
                    const auto id = static_cast<size_t>(ids[i]);
                    if (id < snap_size && snap_bm[id]) {
                        deleted[i] = 1;
                        any_deleted = true;
                    }
                }
                hit_snapshot = true;
            }
        }
        for (auto it = hit_snapshot ? next_iter : accessor.begin();
             it != accessor.end() && it->first <= query_timestamp;
             ++it) {
            if (it->second < insert_barrier) {
                auto pos = std::lower_bound(ids, ids + count, it->second);
                if (pos != ids + count && *pos == it->second) {
                    deleted[static_cast<size_t>(pos - ids)] = 1;
                    any_deleted = true;
                }
            }
        }
        if (!any_deleted) {
            return false;
        }
        surviving.clear();
        surviving.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            if (!deleted[i]) {
                surviving.push_back(ids[i]);
            }
        }
        return true;
    }

    void
    DumpSnapshot() {
        SortedDeleteList::Accessor accessor(deleted_lists_);
        int total_size = accessor.size();

        while (total_size - dumped_entry_count_.load() >
               DELETE_DUMP_BATCH_SIZE) {
            int32_t bitsize = 0;
            if constexpr (is_sealed) {
                bitsize = sealed_row_count_;
            } else {
                bitsize = insert_record_->row_count();
            }
            BitsetType bitmap(bitsize, false);

            auto it = accessor.begin();
            Timestamp last_dump_ts = 0;
            if (!snapshots_.empty()) {
                it = accessor.lower_bound(snap_next_pos_.back());
                bitmap.inplace_or(snapshots_.back().second,
                                  snapshots_.back().second.size());
            }

            bool need_rebuild = false;
            while (total_size - dumped_entry_count_.load() >
                       DELETE_DUMP_BATCH_SIZE &&
                   it != accessor.end()) {
                Timestamp dump_ts = 0;

                for (auto size = 0;
                     size < DELETE_DUMP_BATCH_SIZE && it != accessor.end();
                     ++it, ++size) {
                    bitmap.set(it->second);
                    dump_ts = it->first;
                }

                if (it == accessor.end() || !it.good()) {
                    // Iterator exhausted before expected: elements
                    // were inserted before cursor (same timestamp,
                    // smaller row_id), making existing snapshots
                    // incorrect — those deletes are missing from
                    // the bitmap. Discard all snapshots and rebuild
                    // from scratch.
                    need_rebuild = true;
                    break;
                }

                {
                    std::unique_lock<std::shared_mutex> lock(snap_lock_);
                    if (dump_ts == last_dump_ts) {
                        // only update
                        snapshots_.back().second = bitmap.clone();
                        snap_next_pos_.back() = *it;
                    } else {
                        // add new snapshot
                        snapshots_.push_back(
                            std::make_pair(dump_ts, bitmap.clone()));
                        snap_next_pos_.push_back(*it);
                    }
                }

                dumped_entry_count_.fetch_add(DELETE_DUMP_BATCH_SIZE);
                LOG_INFO(
                    "dump delete record snapshot at ts: {}, cursor: {}, "
                    "total size:{} "
                    "current snapshot size: {} for segment: {}",
                    dump_ts,
                    dumped_entry_count_.load(),
                    total_size,
                    snapshots_.size(),
                    segment_id_);
                last_dump_ts = dump_ts;
            }

            if (need_rebuild) {
                {
                    std::unique_lock<std::shared_mutex> lock(snap_lock_);
                    auto old_size = snapshots_.size();
                    snapshots_.clear();
                    snap_next_pos_.clear();
                    dumped_entry_count_.store(0);
                    LOG_INFO(
                        "dump delete record snapshot detected elements "
                        "before cursor, discarded {} snapshots and "
                        "rebuilding from scratch, total size: {} "
                        "for segment: {}",
                        old_size,
                        total_size,
                        segment_id_);
                }
                // Continue outer loop — next iteration rebuilds
                // from accessor.begin() with empty snapshots.
                continue;
            }
        }
    }

    int64_t
    size() const {
        SortedDeleteList::Accessor accessor(deleted_lists_);
        return accessor.size();
    }

    size_t
    mem_size() const {
        return mem_size_.load();
    }

    int64_t
    deleted_row_count() const {
        return n_.load();
    }

    void
    set_sealed_row_count(size_t row_count) {
        sealed_row_count_ = row_count;
        deleted_mask_.resize(row_count);
    }

    std::vector<std::pair<Timestamp, BitsetType>>
    get_snapshots() const {
        std::shared_lock<std::shared_mutex> lock(snap_lock_);
        std::vector<std::pair<Timestamp, BitsetType>> snapshots;
        for (const auto& snap : snapshots_) {
            snapshots.emplace_back(snap.first, snap.second.clone());
        }
        return snapshots;
    }

 public:
    std::atomic<int64_t> n_ = 0;
    std::atomic<int64_t> mem_size_ = 0;
    std::conditional_t<is_sealed, InsertRecordSealed, InsertRecordGrowing>*
        insert_record_;
    // reports every row inserted before a delete, and a row's matches in input
    // order (InternalPush relies on it)
    std::function<void(const std::vector<PkType>& pks,
                       const Timestamp* timestamps,
                       std::function<void(SegOffset offset, Timestamp ts)>)>
        search_pk_func_;
    int64_t segment_id_{0};
    std::shared_ptr<SortedDeleteList> deleted_lists_;
    // max timestamp of deleted records which replayed in load process
    Timestamp max_load_timestamp_{0};
    // max timestamp of entries in deleted_lists_, maintained by pushes
    // under the same single-writer assumption as deleted_mask_
    Timestamp max_inserted_ts_{0};
    // row -> earliest delete timestamp, see EarliestDeleteTs
    // folly F14 is avoided: on x86 the conan folly is built in SSE4.2 mode,
    // which segcore is not compiled with
    using EarliestDeleteIndex = std::unordered_map<Offset, Timestamp>;
    std::unique_ptr<EarliestDeleteIndex> earliest_delete_ts_;
    int32_t sealed_row_count_;
    // used to remove duplicated deleted records for fast access
    BitsetType deleted_mask_;

    // dump snapshot low frequency
    mutable std::shared_mutex snap_lock_;
    std::vector<std::pair<Timestamp, BitsetType>> snapshots_;
    // next delete record position that follows every snapshot
    // store position (timestamp, offset)
    std::vector<std::pair<Timestamp, Offset>> snap_next_pos_;
    // total number of delete entries that have been incorporated into snapshots
    std::atomic<int64_t> dumped_entry_count_{0};
    // estimated memory size of DeletedRecord, only used for sealed segment
    int64_t estimated_memory_size_{0};

    // atomic snapshot for fast path query optimization
    // when query_timestamp >= snapshot.max_ts, we can directly use the bitset
    // without traversing the SkipList
    std::shared_ptr<const DeleteSnapshot> latest_snapshot_;
    mutable std::mutex snapshot_update_mutex_;
};

}  // namespace milvus::segcore
