// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/byte_prefix.h"
#include "avocet/extension/detail/build_workers.h"
#include "avocet/extension/byte_build_record.h"
#include <type_traits>
#include <algorithm>
#include <array>
#include <span>

namespace avocet::detail {
// Borrow immutable key storage and reorder records by unsigned key/docID/position.
// KeyOf must support concurrent read-only calls when an executor is supplied.
// document_count is the containing index row count; UINT64_MAX means unknown.
// Serial sorting allocates no heap; non-largest recursion bounds depth by log2(N).
// Each frame has up to three 257-entry size_t arrays. Cancellation can leave
// records partially ordered; the consuming builder must discard them on failure.
template <class Record, class KeyOf>
void
SortByteBuildRecords(std::span<Record> records,
                     KeyOf key_of,
                     milvus::OpContext* context,
                     folly::Executor* executor = nullptr,
                     size_t concurrency = 1,
                     uint64_t document_count = UINT64_MAX) {
    CheckCancelled(context);
    size_t cache_base = 0;
    if constexpr (std::is_same_v<Record, ByteKeyOffsetDocument>) {
        if (records.size() > 64) {
            const auto first = key_of(records.front());
            cache_base = first.size();
            for (size_t i = 1; i < records.size() && cache_base; ++i) {
                if (i % 4096 == 0)
                    CheckCancelled(context);
                cache_base = CommonPrefix(
                    first.substr(0, cache_base), key_of(records[i]), context);
            }

            // Cache after the shared prefix, before any worker can reorder records.
            for (size_t i = 0; i < records.size(); ++i) {
                if (i % 4096 == 0)
                    CheckCancelled(context);
                auto& record = records[i];
                record.sort_prefix = 0;
                if (record.length == cache_base)
                    continue;
                const auto key = key_of(record).substr(cache_base);
                for (size_t j = 0; j < std::min(size_t{4}, key.size()); ++j)
                    record.sort_prefix |=
                        uint32_t(static_cast<unsigned char>(key[j])) << (8 * j);
            }
        }
    }

    const auto sort_documents = [&](std::span<Record> part) {
        size_t operations = 0;

        // Many occurrences per index row guarantee repeated docIDs; avoid extra
        // position loads for sparse terms. Unknown document count keeps the old path.
        if (part.size() / 4 >= document_count) {
            std::sort(
                part.begin(), part.end(), [&](const auto& a, const auto& b) {
                    if (++operations % 4096 == 0)
                        CheckCancelled(context);
                    return ((uint64_t{a.document} << 32) | a.position) <
                           ((uint64_t{b.document} << 32) | b.position);
                });
        } else {
            std::sort(
                part.begin(), part.end(), [&](const auto& a, const auto& b) {
                    if (++operations % 4096 == 0)
                        CheckCancelled(context);
                    return a.document < b.document ||
                           (a.document == b.document &&
                            a.position < b.position);
                });
        }
    };

    const auto sort = [&](auto&& self,
                          std::span<Record> part,
                          size_t depth,
                          bool parallel) -> void {
        // Each worker owns its comparison/cancellation counter.
        size_t operations = 0;
        const auto tick = [&] {
            if (++operations % 4096 == 0)
                CheckCancelled(context);
        };
        const auto less = [&](const auto& a, const auto& b) {
            tick();
            const auto order = key_of(a).compare(key_of(b));
            return order < 0 ||
                   (order == 0 &&
                    (a.document < b.document ||
                     (a.document == b.document && a.position < b.position)));
        };

        while (part.size() > 64) {
            CheckCancelled(context);
            const auto first = key_of(part.front());
            size_t shared = first.size();
            for (size_t i = 1; i < part.size() && shared > depth; ++i) {
                tick();
                shared =
                    depth + CommonPrefix(first.substr(depth, shared - depth),
                                         key_of(part[i]).substr(depth),
                                         context);
            }

            depth = shared;
            const auto bucket = [&](const auto& record) -> size_t {
                if constexpr (std::is_same_v<Record, ByteKeyOffsetDocument>) {
                    if (record.length == depth)
                        return 0;
                    if (depth - cache_base < 4)
                        return 1 + ((record.sort_prefix >>
                                     (8 * (depth - cache_base))) &
                                    0xff);
                }
                const auto key = key_of(record);
                return key.size() == depth
                           ? 0
                           : 1 + static_cast<unsigned char>(key[depth]);
            };

            // Bucket zero contains keys ending here; other buckets use the next unsigned byte.
            std::array<size_t, 257> ends{}, next{};
            for (const auto& record : part) {
                tick();
                ++ends[bucket(record)];
            }

            size_t total = 0, largest = 1, largest_count = 0;
            for (size_t i = 0; i < ends.size(); ++i) {
                const auto count = ends[i];
                next[i] = total;
                total += count;
                ends[i] = total;
                if (i && count > largest_count) {
                    largest = i;
                    largest_count = count;
                }
            }

            // Each swap fills one destination slot; no second occurrence array is needed.
            for (size_t i = 0; i < ends.size(); ++i) {
                while (next[i] < ends[i]) {
                    tick();
                    const auto target = bucket(part[next[i]]);
                    if (target == i)
                        ++next[i];
                    else
                        std::swap(part[next[i]], part[next[target]++]);
                }
            }

            if (parallel && part.size() >= 32768) {
                std::array<size_t, 257> active{};
                size_t count = 0;
                const auto size = [&](size_t i) {
                    return ends[i] - (i ? ends[i - 1] : 0);
                };
                for (size_t i = 0; i < ends.size(); ++i)
                    if (size(i) > 1)
                        active[count++] = i;

                if (count > 1) {
                    std::sort(
                        active.begin(),
                        active.begin() + count,
                        [&](size_t a, size_t b) { return size(a) > size(b); });
                    RunBuildTasks(
                        executor,
                        concurrency,
                        count,
                        [&](size_t task) {
                            const auto i = active[task];
                            const auto child =
                                part.subspan(i ? ends[i - 1] : 0, size(i));
                            if (i)
                                self(self, child, depth + 1, false);
                            else
                                sort_documents(child);
                        },
                        context);
                    return;
                }
            }

            // Sort terminal keys by document/position. Recurse into smaller buckets and
            // iterate the largest one to bound stack depth.
            sort_documents(part.first(ends[0]));
            for (size_t i = 1; i < ends.size(); ++i) {
                const auto count = ends[i] - ends[i - 1];
                if (i != largest && count > 1)
                    self(self,
                         part.subspan(ends[i - 1], count),
                         depth + 1,
                         parallel);
            }

            part = part.subspan(ends[largest - 1], largest_count);
            ++depth;
        }

        std::sort(part.begin(), part.end(), less);
        CheckCancelled(context);
    };

    sort(sort,
         records,
         cache_base,
         executor && concurrency > 1 && !folly::getExecutorBlockingContext());
    CheckCancelled(context);
}
}  // namespace avocet::detail

namespace avocet::extension {
using detail::SortByteBuildRecords;
}  // namespace avocet::extension
