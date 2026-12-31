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

#pragma once

#include <chrono>
#include <memory>
#include <string>
#include <utility>
#include <folly/futures/Future.h>

#include "common/FeatureBits.h"
#include "common/Types.h"
#include "common/Vector.h"
#include "exec/expression/ExprCache.h"
#include "exec/expression/ExprCacheFlight.h"
#include "segcore/SegmentInterface.h"

namespace milvus {
namespace exec {

// Wrapper around ExprResCacheManager to simplify the get→compute→put pattern
// for expression implementations. Each expression only needs to:
//   1. Provide a memoized logical expression signature
//   2. Wrap its compute logic in a lambda
//
// The helper handles: cache lookup, miss path timing, put, and the
// sealed-segment / enabled checks.
//
// Example usage in an expression:
//
//   auto cached = exec::ExprCacheHelper::GetOrCompute(
//       segment_, snapshot_, [this]() { return CacheSignature(); }, active_count_,
//       [&]() -> exec::ExprCacheHelper::ComputeResult {
//           TargetBitmap res = do_actual_computation();
//           TargetBitmap valid = compute_valid();
//           return {std::move(res), std::move(valid)};
//       });
//   result_bitmap = cached.result;
//   valid_bitmap = cached.valid;

class ExprCacheHelper {
 public:
    static bool
    HasCacheIdentity(const segcore::SegmentInternalInterface* segment,
                     const segcore::SegmentReadSnapshot* snapshot) {
        return segment != nullptr && segment->type() == SegmentType::Sealed &&
               snapshot != nullptr && snapshot->GetExprCacheGeneration();
    }

    static ExprResCacheManager::Key
    MakeKey(const segcore::SegmentInternalInterface* segment,
            const segcore::SegmentReadSnapshot* snapshot,
            ExprCacheSignature signature) {
        return {segment->get_segment_id(),
                std::move(signature),
                snapshot ? snapshot->GetExprCacheGeneration() : nullptr};
    }

    // The cache's aliasing pointers own the materialization lease. Keep them
    // with a moved output so destroying the evaluator cannot return the budget
    // while its caller still holds the bitmap buffers.
    static ColumnVectorPtr
    MoveToColumn(std::shared_ptr<TargetBitmap> result,
                 std::shared_ptr<TargetBitmap> valid) {
        struct OwnedColumn {
            std::shared_ptr<TargetBitmap> result_owner;
            std::shared_ptr<TargetBitmap> valid_owner;
            ColumnVector column;
            OwnedColumn(std::shared_ptr<TargetBitmap> r,
                        std::shared_ptr<TargetBitmap> v)
                : result_owner(std::move(r)),
                  valid_owner(std::move(v)),
                  column(std::move(*result_owner), std::move(*valid_owner)) {
            }
        };
        auto owner =
            std::make_shared<OwnedColumn>(std::move(result), std::move(valid));
        return ColumnVectorPtr(owner, &owner->column);
    }

    struct CachedBitmaps {
        std::shared_ptr<TargetBitmap> result;
        std::shared_ptr<TargetBitmap> valid;
        // Only a complete index miss can return a borrowed column.
        ColumnVectorPtr column{};
    };

    // Return type of the compute lambda: (result_bitmap, valid_bitmap).
    // Valid bitmap may be all-ones for expressions that don't produce
    // nullability (e.g. unary comparisons on non-nullable fields).
    struct ComputeResult {
        TargetBitmap result;
        TargetBitmap valid;
        std::optional<BitmapValidity> validity{};
        std::shared_ptr<const TargetBitmap> posting{};
        // Time this evaluation took before `compute`. It counts for the latency
        // gate as well.
        int64_t spent_us{0};

        CachedBitmaps
        BorrowColumn() && {
            if (posting) {
                return {nullptr,
                        nullptr,
                        std::make_shared<ColumnVector>(std::move(posting),
                                                       std::move(*validity))};
            }
            return {nullptr,
                    nullptr,
                    std::make_shared<ColumnVector>(std::move(result),
                                                   std::move(*validity))};
        }
    };

    // Try cache; on miss, call `compute`, put result into cache, return.
    // Backend semantics:
    //   - Both backends require a sealed snapshot generation.
    //   - Disk mode is sealed-segment only. DiskSlotFile uses fixed-size slots
    //     derived from row_count; if a segment's row_count changes, the manager
    //     drops that disk file and skips disk caching for the segment.
    //
    // Skips the cache entirely if disabled or the segment is growing.
    //
    // Correctness requirements for the caller:
    //   - `make_signature` returns the memoized identity of the expression
    //     and all its parameters, including any execution-domain distinction.
    //   - `active_count` MUST be the current segment row count. Used to
    //     detect staleness after insert/compaction.
    //   - `snapshot` MUST be the snapshot used by `compute`; sealed calls without
    //     a snapshot bypass the cache. Never fetch the latest generation on Put.
    //   - `compute` MUST be deterministic: same segment generation + same signature
    //     + same active_count must always produce the same bitmaps.
    template <typename SignatureFn, typename ComputeFn>
    static CachedBitmaps
    GetOrCompute(const segcore::SegmentInternalInterface* segment,
                 const segcore::SegmentReadSnapshot* snapshot,
                 SignatureFn&& make_signature,
                 int64_t active_count,
                 ComputeFn&& compute,
                 bool enable_cache_write = true,
                 FeatureRecorder* recorder = nullptr,
                 const ExprCacheFlightOptions* flight_options = nullptr) {
        ExprResCacheManager* manager = nullptr;
        bool cache_eligible = false;
        ExprCacheSignature expr_signature;
        if (ExprResCacheManager::IsEnabled() &&
            HasCacheIdentity(segment, snapshot)) {
            RunExprCacheBestEffort([&]() {
                manager = &ExprResCacheManager::Instance();
                if (!manager->CanCacheSegment(segment->type())) {
                    return;
                }
                expr_signature = std::forward<SignatureFn>(make_signature)();
                cache_eligible = true;
            });
        }

        bool genuine_miss = false;
        if (cache_eligible) {
            ExprResCacheManager::Value got;
            bool cache_hit = false;
            RunExprCacheBestEffort([&]() {
                auto key = MakeKey(segment, snapshot, expr_signature);
                got.active_count = active_count;
                const auto status = manager->GetWithStatus(key, got);
                cache_hit = status == ExprResCacheManager::LookupResult::Hit;
                genuine_miss =
                    status == ExprResCacheManager::LookupResult::Miss;
            });
            if (cache_hit) {
                MarkFeature(recorder, FeatureBit::ExprCacheHit);
                return {got.result, got.valid_result};
            }
        }

        // Explicit opt-in: other helpers (including internal validity artifacts)
        // and all disabled/hit paths keep their original execution behavior.
        if (flight_options && genuine_miss && manager->Flights().IsEnabled() &&
            !ExprCacheFlightCoordinator::IsComputing() &&
            segment->type() == SegmentType::Sealed) {
            std::optional<ExprResCacheManager::Key> key;
            RunExprCacheBestEffort(
                [&] { key = MakeKey(segment, snapshot, expr_signature); });
            if (key) {
                return GetOrComputeFlight(*manager,
                                          *key,
                                          active_count,
                                          compute,
                                          enable_cache_write,
                                          recorder,
                                          *flight_options);
            }
        }

        const bool cache_can_write = cache_eligible && enable_cache_write;
        if (!cache_can_write) {
            ComputeResult out = compute();
            if (out.validity) {
                return std::move(out).BorrowColumn();
            }
            return OwnResult(std::move(out));
        }

        // Miss: run compute with timing for latency admission.
        auto t0 = std::chrono::steady_clock::now();
        ComputeResult out = compute();
        auto eval_us = out.spent_us +
                       std::chrono::duration_cast<std::chrono::microseconds>(
                           std::chrono::steady_clock::now() - t0)
                           .count();

        // Keep cache hits and single-flight publications privately owned.
        // A normal miss only needs to materialize if it passes both gates.
        ExprResCacheManager::AdmissionTicket ticket;
        if (out.validity) {
            RunExprCacheBestEffort([&]() {
                ticket = manager->ObserveMiss(
                    MakeKey(segment, snapshot, expr_signature),
                    active_count,
                    segment->type(),
                    eval_us);
            });
            if (!ticket.admitted) {
                return std::move(out).BorrowColumn();
            }
        }
        auto owned = OwnResult(std::move(out));

        RunExprCacheBestEffort([&]() {
            auto key = MakeKey(segment, snapshot, expr_signature);
            ExprResCacheManager::Value v;
            v.result = owned.result;
            v.valid_result = owned.valid;
            v.active_count = active_count;
            v.eval_duration_us = eval_us;
            if (ticket.admitted) {
                manager->PutAdmitted(key, v, ticket);
            } else {
                manager->Put(key, v);
            }
        });

        return owned;
    }

 private:
    static void
    CheckFlightCancellation(const ExprCacheFlightOptions& options) {
        if (options.cancel && options.cancel->isCancellationRequested()) {
            throw folly::FutureCancellation();
        }
    }

    static CachedBitmaps
    OwnResult(ComputeResult out) {
        if (out.posting) {
            out.result = out.posting->clone();
        }
        if (out.validity) {
            out.valid = out.validity->bits
                            ? out.validity->bits->clone()
                            : TargetBitmap(
                                  out.result.size(),
                                  out.validity->kind == ValidityKind::AllValid);
        }
        return {std::make_shared<TargetBitmap>(std::move(out.result)),
                std::make_shared<TargetBitmap>(std::move(out.valid))};
    }

    template <typename ComputeFn>
    static CachedBitmaps
    GetOrComputeFlight(ExprResCacheManager& manager,
                       const ExprResCacheManager::Key& key,
                       int64_t active_count,
                       ComputeFn& compute,
                       bool enable_cache_write,
                       FeatureRecorder* recorder,
                       const ExprCacheFlightOptions& options) {
        using Coordinator = ExprCacheFlightCoordinator;
        auto& coordinator = manager.Flights();
        CheckFlightCancellation(options);
        ExprResCacheManager::AdmissionTicket ticket;
        if (enable_cache_write) {
            RunExprCacheBestEffort([&] {
                ticket =
                    manager.ObserveMiss(key, active_count, SegmentType::Sealed);
            });
        }
        const auto epoch = ticket.config_epoch != 0 ? ticket.config_epoch
                                                    : manager.ConfigEpoch();
        const auto current = [&] {
            return ExprResCacheManager::IsEnabled() &&
                   manager.ConfigEpoch() == epoch && key.generation &&
                   !key.generation->IsRetired();
        };
        Coordinator::Handle handle;
        RunExprCacheBestEffort([&] {
            if (current())
                handle = coordinator.TryJoin({key, active_count, epoch});
        });
        // A handle immediately owns cleanup, including every exceptional exit.
        if (handle)
            coordinator.OfferAdmission(handle, ticket);

        if (handle && !handle.IsLeader()) {
            std::shared_ptr<const Coordinator::Bitmaps> waited;
            RunExprCacheBestEffort([&] {
                waited = coordinator.Wait(handle, options.cancel, current);
            });
            CheckFlightCancellation(options);
            std::shared_ptr<Coordinator::Bitmaps> copy;
            if (waited && current()) {
                RunExprCacheBestEffort([&] {
                    auto lease =
                        manager.TryAcquireMaterialization(active_count);
                    if (lease)
                        copy = std::make_shared<Coordinator::Bitmaps>(
                            std::move(*lease), waited->result, waited->valid);
                });
            }
            waited.reset();
            handle.Reset();
            CheckFlightCancellation(options);
            if (copy && current()) {
                return {std::shared_ptr<TargetBitmap>(copy, &copy->result),
                        std::shared_ptr<TargetBitmap>(copy, &copy->valid)};
            }
            copy.reset();
            // No recursive joining or duplicate Put on a follower fallback.
            return OwnResult(compute());
        }

        // Also suppress nested flights for bypass computation in this path.
        Coordinator::ComputeScope compute_scope;
        bool can_share = static_cast<bool>(handle);
        if (handle) {
            ExprResCacheManager::Value got;
            got.active_count = active_count;
            auto status = ExprResCacheManager::LookupResult::ResourceLimit;
            RunExprCacheBestEffort(
                [&] { status = manager.GetWithStatus(key, got); });
            CheckFlightCancellation(options);
            if (status == ExprResCacheManager::LookupResult::Hit) {
                RunExprCacheBestEffort([&] {
                    if (!current() || !coordinator.HasWaiters(handle))
                        return;
                    auto lease =
                        manager.TryAcquireMaterialization(active_count);
                    if (lease && current()) {
                        coordinator.Complete(
                            handle,
                            std::make_shared<Coordinator::Bitmaps>(
                                std::move(*lease),
                                *got.result,
                                *got.valid_result));
                    }
                });
                MarkFeature(recorder, FeatureBit::ExprCacheHit);
                return {got.result, got.valid_result};
            }
            if (status != ExprResCacheManager::LookupResult::Miss) {
                coordinator.Abort(handle);
                can_share = false;
            }
        }

        CheckFlightCancellation(options);
        const auto start = std::chrono::steady_clock::now();
        // Deliberately outside best-effort handling: preserve compute errors.
        auto out = compute();
        const auto eval_us =
            out.spent_us +
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - start)
                .count();
        CheckFlightCancellation(options);
        auto owned = OwnResult(std::move(out));
        if (handle) {
            RunExprCacheBestEffort([&] {
                if (can_share && current() && coordinator.HasWaiters(handle) &&
                    owned.result->size() == static_cast<size_t>(active_count) &&
                    owned.valid->size() == static_cast<size_t>(active_count)) {
                    // Reserve only when the shared copy is ready to be made;
                    // computation must not hold budget needed by cache hits.
                    auto lease =
                        manager.TryAcquireMaterialization(active_count);
                    if (lease) {
                        coordinator.Complete(
                            handle,
                            std::make_shared<Coordinator::Bitmaps>(
                                std::move(*lease),
                                *owned.result,
                                *owned.valid));
                    }
                }
            });
            // If sharing failed, wake followers before any potentially slow Put.
            coordinator.Abort(handle);
            ticket = coordinator.TakeAdmission(handle);
        }
        if (enable_cache_write && current()) {
            ExprResCacheManager::Value value;
            value.result = owned.result;
            value.valid_result = owned.valid;
            value.active_count = active_count;
            value.eval_duration_us = eval_us;
            manager.PutAdmitted(key, value, ticket);
        }
        return owned;
    }
};

}  // namespace exec
}  // namespace milvus
