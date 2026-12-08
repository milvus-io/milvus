// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "position/position_reads.h"
#include <algorithm>
#include "base/error.h"
#include "storage/query_batch.h"
#include <array>
#include <iterator>
#include <map>

namespace avocet::detail {
void
PositionReads::ReadHeaderWindow(CachedPositionReader& reader,
                                ByteRange window) {
    reader.header_.reset();
    reader.window_ = window;
    reader.header_ = std::allocate_shared<ReadLease>(
        std::pmr::polymorphic_allocator<ReadLease>(&reader.memory_),
        reader.storage_.Prepare(std::array{reader.window_},
                                reader.max_batch_bytes_,
                                reader.context_));
}

void
PositionReads::Prepare(CachedPositionReader& reader,
                       uint64_t ordinal,
                       Region group) {
    reader.ValidateGroup(ordinal, group);
    if (reader.HasGroup(ordinal, group)) {
        CheckCancelled(reader.context_);
        return;
    }

    const CachedPositionReader::GroupRequest request{ordinal, group};
    auto plan = reader.PlanHeader(request);
    reader.ResetGroup();
    ReadHeaderWindow(reader, plan.window);
    if (reader.ExtendHeader(plan, request))
        ReadHeaderWindow(reader, plan.window);
    reader.DecodeHeader(plan, request);
    CheckCancelled(reader.context_);
}

void
PositionReads::PrepareBatch(
    std::span<CachedPositionReader> readers,
    std::span<const CachedPositionReader::GroupRequest> requests) {
    if (readers.size() != requests.size())
        ThrowError(milvus::UnexpectedError,
                   "Avocet position header batch differs from reader count");
    if (readers.empty())
        return;

    auto& owner = readers.front();
    size_t missing = 0, count = 0;
    for (size_t i = 0; i < readers.size(); ++i) {
        auto& reader = readers[i];
        const auto request = requests[i];
        reader.ValidateGroup(request.ordinal, request.group);
        if (reader.HasGroup(request.ordinal, request.group))
            continue;
        if (&reader.storage_ != &owner.storage_ ||
            reader.max_batch_bytes_ != owner.max_batch_bytes_ ||
            reader.context_ != owner.context_ ||
            &reader.memory_ != &owner.memory_)
            ThrowError(
                milvus::UnexpectedError,
                "Avocet position batch mixes storage, contexts, budgets or "
                "memory");
        missing = i;
        ++count;
    }

    if (count == 0)
        return;
    if (count == 1) {
        Prepare(readers[missing],
                requests[missing].ordinal,
                requests[missing].group);
        return;
    }

    struct Request {
        size_t clause;
        CachedPositionReader::HeaderPlan plan;
    };

    std::pmr::vector<Request> pending(&owner.memory_);
    pending.reserve(count);
    for (size_t i = 0; i < readers.size(); ++i)
        if (!readers[i].HasGroup(requests[i].ordinal, requests[i].group))
            pending.push_back({i, readers[i].PlanHeader(requests[i])});
    for (const auto& item : pending) readers[item.clause].ResetGroup();

    const auto load = [&] {
        std::sort(
            pending.begin(), pending.end(), [](const auto& a, const auto& b) {
                return a.plan.window.offset < b.plan.window.offset ||
                       (a.plan.window.offset == b.plan.window.offset &&
                        a.plan.window.length < b.plan.window.length);
            });

        std::pmr::vector<ByteRange> ranges(&owner.memory_);
        ranges.reserve(pending.size());
        for (const auto& item : pending)
            if (ranges.empty() || ranges.back() != item.plan.window)
                ranges.push_back(item.plan.window);

        size_t request_index = 0;
        for (size_t begin = 0; begin < ranges.size();) {
            const auto end =
                BatchEnd(ranges, begin, owner.max_batch_bytes_, owner.storage_);
            auto leases = owner.storage_.PrepareIndependent(
                std::span(ranges).subspan(begin, end - begin),
                owner.max_batch_bytes_,
                owner.context_,
                owner.memory_);
            for (size_t i = begin; i < end; ++i) {
                const auto window = ranges[i];

                // Share identical windows without retaining other windows' pins.
                const auto header = std::allocate_shared<ReadLease>(
                    std::pmr::polymorphic_allocator<ReadLease>(&owner.memory_),
                    std::move(leases[i - begin]));
                do {
                    auto& next = readers[pending[request_index].clause];
                    next.window_ = window;
                    next.header_ = header;
                    ++request_index;
                } while (request_index < pending.size() &&
                         pending[request_index].plan.window == window);
            }
            begin = end;
        }
    };

    load();

    // Prefix probes reveal exact header sizes; batch only the windows that need another read.
    size_t extensions = 0;
    for (auto item : pending) {
        auto& reader = readers[item.clause];
        const auto request = requests[item.clause];
        if (reader.ExtendHeader(item.plan, request)) {
            reader.header_.reset();
            pending[extensions++] = item;
        } else
            reader.DecodeHeader(item.plan, request);
    }

    pending.resize(extensions);
    if (!pending.empty()) {
        load();
        for (const auto& item : pending)
            readers[item.clause].DecodeHeader(item.plan, requests[item.clause]);
    }
    CheckCancelled(owner.context_);
}

void
PositionReads::OpenBatch(
    std::span<CachedPositionReader> readers,
    std::span<const CachedPositionReader::GroupRequest> requests,
    std::pmr::vector<CachedPositionCursor>& output) {
    if (!output.empty())
        ThrowError(milvus::UnexpectedError,
                   "Avocet position output must be empty");
    if (readers.size() != requests.size())
        ThrowError(milvus::UnexpectedError,
                   "Avocet position batch differs from reader count");
    if (readers.empty())
        return;

    // Reuse already pinned headers and bodies before planning any additional reads.
    output.reserve(readers.size());
    size_t first = 0;
    ByteRange missing{};
    for (; first < readers.size(); ++first) {
        auto& reader = readers[first];
        reader.ValidateGroup(requests[first].ordinal, requests[first].group);
        if (!reader.HasGroup(requests[first].ordinal, requests[first].group))
            break;
        missing = reader.OpenRange(requests[first].ordinal);
        if (missing.length)
            break;
        output.push_back(
            readers[first].OpenPrepared(requests[first].ordinal, std::nullopt));
    }
    if (first == readers.size())
        return;

    PrepareBatch(readers, requests);

    auto& owner = readers.front();
    for (const auto& reader : readers)
        if (&reader.storage_ != &owner.storage_ ||
            reader.max_batch_bytes_ != owner.max_batch_bytes_ ||
            reader.context_ != owner.context_ ||
            &reader.memory_ != &owner.memory_)
            ThrowError(milvus::UnexpectedError,
                       "Avocet position batch mixes storage, "
                       "contexts, budgets or memory");

    std::pmr::vector<ByteRange> ranges(&owner.memory_);
    ranges.reserve(readers.size() - first);
    for (size_t i = first; i < readers.size(); ++i)
        ranges.push_back(readers[i].OpenRange(requests[i].ordinal));

    const auto limit = owner.max_batch_bytes_;
    for (size_t begin = 0; begin < ranges.size();) {
        size_t end = begin, nonempty = 0;
        uint64_t bytes = 0;
        std::pmr::map<uint64_t, uint64_t> windows(&owner.memory_);
        for (; end < ranges.size(); ++end) {
            if (!ranges[end].length)
                continue;
            const auto charge = owner.storage_.SlicePinBytes(ranges[end]);
            if (charge > limit) {
                if (!nonempty) {
                    ++nonempty;
                    ++end;
                }
                break;
            }

            // OpenRange returns slice-aligned windows; only accounting includes tail padding.
            auto first_byte = ranges[end].offset;
            auto until = first_byte + charge;
            auto first = windows.lower_bound(first_byte);
            if (first != windows.begin() &&
                std::prev(first)->second >= first_byte)
                --first;
            auto last = first;
            uint64_t replaced = 0;
            while (last != windows.end() && last->first <= until) {
                first_byte = std::min(first_byte, last->first);
                until = std::max(until, last->second);
                replaced += last->second - last->first;
                ++last;
            }
            const auto added = until - first_byte - replaced;
            if (added > limit - bytes)
                break;

            // Preserve clause order while charging each retained slice only once.
            if (added) {
                windows.erase(first, last);
                windows.emplace(first_byte, until);
                bytes += added;
            }
            ++nonempty;
        }

        std::pmr::vector<ReadLease> leases(&owner.memory_);
        if (nonempty)
            leases = owner.storage_.PrepareIndependent(
                std::span(ranges).subspan(begin, end - begin),
                owner.max_batch_bytes_,
                owner.context_,
                owner.memory_);
        for (size_t i = begin; i < end; ++i) {
            auto& reader = readers[first + i];
            const auto request = requests[first + i];
            output.push_back(reader.OpenPrepared(
                request.ordinal,
                ranges[i].length
                    ? std::optional<ReadLease>(std::move(leases[i - begin]))
                    : std::nullopt));
        }
        begin = end;
    }
    CheckCancelled(owner.context_);
}

CachedPositionCursor
PositionReads::Open(CachedPositionReader& reader,
                    uint64_t ordinal,
                    Region group) {
    Prepare(reader, ordinal, group);
    return LoadDocument(reader, ordinal);
}

CachedPositionCursor
PositionReads::LoadDocument(CachedPositionReader& reader, uint64_t ordinal) {
    const auto range = reader.OpenRange(ordinal);
    std::optional<ReadLease> body;
    if (range.length)
        body.emplace(reader.storage_.Prepare(
            std::array{range}, reader.max_batch_bytes_, reader.context_));
    return reader.OpenPrepared(ordinal, std::move(body));
}

std::optional<CachedPositionCursor>
PositionReads::OpenIfAtLeast(CachedPositionReader& reader,
                             uint64_t ordinal,
                             Region group,
                             uint64_t minimum) {
    Prepare(reader, ordinal, group);
    const auto count = reader.shared_
                           ? reader.shared_->Count(ordinal % 256)
                           : reader.view_->Document(ordinal % 256).count;
    if (count < minimum)
        return std::nullopt;
    return LoadDocument(reader, ordinal);
}

std::optional<uint32_t>
PositionReads::operator()(CachedPositionCursor& cursor, uint32_t target) const {
    const auto plan = cursor.PlanSeek(target);
    if (!plan)
        return std::nullopt;
    cursor.DecodeGroup(
        plan->group,
        cursor.storage_.Prepare(
            std::array{plan->range}, cursor.max_batch_bytes_, cursor.context_));
    const auto* value = cursor.SeekBuffered(target);
    return value ? std::optional(*value) : std::nullopt;
}

void
PositionReads::operator()(std::span<CachedPositionCursor> cursors,
                          std::span<const std::optional<uint32_t>> targets,
                          std::span<std::optional<uint32_t>> results,
                          std::pmr::memory_resource& memory) const {
    if (cursors.size() != targets.size() || cursors.size() != results.size())
        ThrowError(milvus::UnexpectedError,
                   "Avocet position seek batch shape differs");

    struct Pending {
        size_t clause;
        uint64_t group;
        ByteRange window;
    };

    std::pmr::vector<Pending> pending(&memory);
    bool validated = false;
    for (size_t i = 0; i < cursors.size(); ++i) {
        auto& cursor = cursors[i];
        CheckCancelled(cursor.context_);
        if (!targets[i]) {
            results[i] = std::nullopt;
            continue;
        }
        const auto* value = cursor.SeekBuffered(*targets[i]);
        results[i] = value ? std::optional(*value) : std::nullopt;
        if (value)
            continue;

        const auto plan = cursor.PlanSeek(*targets[i]);
        if (!plan)
            continue;
        if (!validated) {
            const auto& owner = cursors.front();
            for (const auto& selected : cursors)
                if (&selected.storage_ != &owner.storage_ ||
                    selected.context_ != owner.context_ ||
                    selected.max_batch_bytes_ != owner.max_batch_bytes_)
                    ThrowError(milvus::UnexpectedError,
                               "Avocet position seek batch mixes "
                               "storage, contexts or budgets");
            validated = true;
        }

        const auto window = cursor.storage_.SliceWindow(plan->range);
        if (auto ready = cursor.storage_.TryPrepare(
                std::array{window}, cursor.max_batch_bytes_, cursor.context_)) {
            cursor.DecodeGroup(plan->group, std::move(*ready));
            const auto* value = cursor.SeekBuffered(*targets[i]);
            results[i] = value ? std::optional(*value) : std::nullopt;
            continue;
        }
        if (pending.empty())
            pending.reserve(cursors.size() - i);
        pending.push_back({i, plan->group, window});
    }

    if (pending.empty())
        return;

    auto& owner = cursors.front();
    std::sort(pending.begin(), pending.end(), [](const auto& a, const auto& b) {
        return a.window.offset < b.window.offset ||
               (a.window.offset == b.window.offset &&
                a.window.length < b.window.length);
    });

    std::pmr::vector<ByteRange> ranges(&memory);
    ranges.reserve(pending.size());
    for (const auto& item : pending) ranges.push_back(item.window);

    for (size_t begin = 0; begin < pending.size();) {
        const auto end =
            BatchEnd(ranges, begin, owner.max_batch_bytes_, owner.storage_);
        auto leases = owner.storage_.PrepareIndependent(
            std::span(ranges).subspan(begin, end - begin),
            owner.max_batch_bytes_,
            owner.context_,
            memory);
        for (size_t i = begin; i < end; ++i) {
            const auto item = pending[i];
            auto& cursor = cursors[item.clause];
            cursor.DecodeGroup(item.group, std::move(leases[i - begin]));
            const auto* value = cursor.SeekBuffered(*targets[item.clause]);
            results[item.clause] = value ? std::optional(*value) : std::nullopt;
        }
        begin = end;
    }
    CheckCancelled(owner.context_);
}
}  // namespace avocet::detail
