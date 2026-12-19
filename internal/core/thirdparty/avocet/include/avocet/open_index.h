// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>
#include <utility>

#include "avocet/index.h"
#include "avocet/inverted/components.h"
#include "avocet/inverted/types.h"
#include "avocet/load_config.h"
#include "folly/coro/Task.h"

namespace avocet {

namespace inverted::detail {
struct InvertedLoader;
}

namespace inverted {

/** @brief A bounded inspection tied to the immutable entries it checked.
 * No backend is selected and no payload is pinned. Keep the underlying data
 * unchanged through open and the lifetime of any readers that borrow it.
 */
class Inspection final {
 public:
    Inspection(Inspection&&) noexcept = default;
    Inspection&
    operator=(Inspection&&) noexcept = default;

    // Borrow until this inspection is moved or destroyed.
    [[nodiscard]] Result<const InvertedIndexInfo*>
    Info() const& noexcept;
    Result<const InvertedIndexInfo*>
    Info() const&& = delete;

 private:
    friend struct detail::InvertedLoader;

    Inspection(IndexSource source, InvertedIndexInfo info)
        : source_(std::move(source)), info_(std::move(info)) {
    }

    IndexSource source_;
    InvertedIndexInfo info_;
};

}  // namespace inverted

/** @brief Check the directory prefix and entry bounds before resource admission.
 * The result retains the streams for open. The context is borrowed only during
 * inspection. Payload integrity and backend compatibility are checked separately.
 */
[[nodiscard]] Result<inverted::Inspection>
InspectIndex(inverted::IndexSource source, milvus::OpContext* context) noexcept;

[[nodiscard]] folly::coro::Task<Result<inverted::Inspection>>
InspectIndexAsync(inverted::IndexSource source, milvus::OpContext* context);

/** @brief Open directly or consume an inspection to skip the prefix check.
 * Both paths validate backend compatibility and open the full reader. A moved
 * inspection is consumed even if open fails. Async tasks own their inputs and
 * borrow the context until completion.
 */
template <ScalarKey Key>
[[nodiscard]] Result<std::shared_ptr<Index<Key>>>
OpenIndex(inverted::IndexSource source,
          const LoadConfig& config,
          milvus::OpContext* context) noexcept;

template <ScalarKey Key>
[[nodiscard]] Result<std::shared_ptr<Index<Key>>>
OpenIndex(inverted::Inspection inspected,
          const LoadConfig& config,
          milvus::OpContext* context) noexcept;

template <ScalarKey Key>
[[nodiscard]] folly::coro::Task<Result<std::shared_ptr<Index<Key>>>>
OpenIndexAsync(inverted::IndexSource source,
               LoadConfig config,
               milvus::OpContext* context);

template <ScalarKey Key>
[[nodiscard]] folly::coro::Task<Result<std::shared_ptr<Index<Key>>>>
OpenIndexAsync(inverted::Inspection inspected,
               LoadConfig config,
               milvus::OpContext* context);

}  // namespace avocet
