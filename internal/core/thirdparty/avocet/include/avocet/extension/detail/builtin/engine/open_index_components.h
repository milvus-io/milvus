// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/inverted_types.h"
#include "avocet/extension/detail/context.h"
#include "avocet/extension/detail/builtin/engine/numeric_index_components.h"
#include "avocet/extension/detail/builtin/engine/byte_index_components.h"
#include "folly/coro/WithCancellation.h"

namespace avocet::detail {
// Own source/config through all awaits; transfer a fully prepared reader only on success.
// make_index is owned by this task. Context is borrowed until completion.
// Readers supplies only the concrete types allowed by Mode/StrictMode.
template <EngineKey Key,
          bool Async,
          class Result,
          class Readers,
          ReadPolicy Mode = ReadPolicy::Pinned,
          bool StrictMode = false,
          class MakeIndex>
folly::coro::Task<Result>
OpenIndexComponents(ComponentSource source,
                    LoadConfig config,
                    milvus::OpContext* context,
                    MakeIndex make_index) {
    const auto token = co_await folly::coro::co_current_cancellation_token;
    const auto check_cancelled = [&] {
        detail::CheckCancelled(context);
        if (token.isCancellationRequested())
            throw milvus::SegcoreError(milvus::FollyCancel,
                                       "Avocet operation cancelled");
    };
    check_cancelled();
    const auto wrap = [&](auto index) {
        check_cancelled();
        return make_index(std::move(index));
    };
    // The selected Resident reader requests full pins after metadata validation.
    const auto pin_resident = [&](auto& components) -> folly::coro::Task<void> {
        check_cancelled();
        if constexpr (Async)
            components.pinned = co_await components.storage->PrepareAllAsync(
                config.max_resident_bytes, context);
        else
            components.pinned = components.storage->PrepareAll(
                config.max_resident_bytes, context);
        check_cancelled();
    };
    if constexpr (NumericKey<Key>) {
        const auto prepare =
            [&]() -> folly::coro::Task<detail::PreparedNumericComponents> {
            if constexpr (Async)
                co_return co_await detail::PrepareNumericComponentsAsync(
                    std::move(source),
                    config,
                    context,
                    detail::KeyTypeFor<Key>());
            else
                co_return detail::PrepareNumericComponents(
                    std::move(source),
                    config,
                    context,
                    detail::KeyTypeFor<Key>());
        };

        auto components = co_await prepare();
        check_cancelled();
        if (std::holds_alternative<detail::BlockTreeDirectoryView>(
                components.directory)) {
            if constexpr (!StrictMode || Mode == ReadPolicy::Pinned) {
                co_await pin_resident(components);
                co_return wrap(
                    std::make_unique<typename Readers::ResidentNumericIndex>(
                        std::move(components), config, context));
            } else {
                throw milvus::SegcoreError(
                    milvus::Unsupported,
                    "Avocet component reader does not support this layout");
            }
        }
        if (const auto* directory =
                std::get_if<detail::IndexDirectoryView>(&components.directory);
            directory &&
            directory->Kind() == detail::DictionaryKind::SortedResident) {
            if constexpr (!StrictMode || Mode == ReadPolicy::Pinned) {
                co_await pin_resident(components);
                co_return wrap(
                    std::make_unique<typename Readers::ResidentSortedIndex>(
                        std::move(components), context));
            } else {
                throw milvus::SegcoreError(
                    milvus::Unsupported,
                    "Avocet component reader does not support this layout");
            }
        }
        if (const auto* directory =
                std::get_if<detail::InlineNumericDirectoryView>(
                    &components.directory);
            directory &&
            directory->Kind() == detail::DictionaryKind::InlineResident) {
            if constexpr (!StrictMode || Mode == ReadPolicy::Pinned) {
                co_await pin_resident(components);
                co_return wrap(
                    std::make_unique<typename Readers::ResidentInlineIndex>(
                        std::move(components), context));
            } else {
                throw milvus::SegcoreError(
                    milvus::Unsupported,
                    "Avocet component reader does not support this layout");
            }
        }
        if constexpr (!StrictMode || Mode == ReadPolicy::OnDemand) {
            co_return wrap(std::make_unique<typename Readers::OpenedInt64Index>(
                std::move(components), config, context));
        } else {
            throw milvus::SegcoreError(
                milvus::Unsupported,
                "Avocet component reader does not support this layout");
        }
    } else {
        const auto prepare =
            [&]() -> folly::coro::Task<detail::PreparedByteComponents> {
            if constexpr (Async)
                co_return co_await detail::PrepareByteComponentsAsync(
                    std::move(source),
                    config,
                    context,
                    detail::ByteKeyTypeFor<Key>());
            else
                co_return detail::PrepareByteComponents(
                    std::move(source),
                    config,
                    context,
                    detail::ByteKeyTypeFor<Key>());
        };

        auto components = co_await prepare();
        check_cancelled();

        // The persisted layout selects the reader; LoadConfig only controls loading resources.
        const auto* inlined =
            std::get_if<detail::InlineByteDirectoryView>(&components.directory);
        const auto* sorted =
            std::get_if<detail::ByteDirectoryView>(&components.directory);
        if (std::holds_alternative<detail::BlockTreeDirectoryView>(
                components.directory) ||
            std::holds_alternative<detail::FstDirectoryView>(
                components.directory) ||
            (inlined &&
             inlined->Kind() == detail::DictionaryKind::InlineResident) ||
            (sorted &&
             sorted->Kind() == detail::DictionaryKind::SortedResident)) {
            if constexpr (!StrictMode || Mode == ReadPolicy::Pinned) {
                co_await pin_resident(components);
                co_return wrap(
                    std::make_unique<typename Readers::ResidentByteIndex>(
                        std::move(components), config, context));
            } else {
                throw milvus::SegcoreError(
                    milvus::Unsupported,
                    "Avocet component reader does not support this layout");
            }
        }
        if constexpr (!StrictMode || Mode == ReadPolicy::OnDemand) {
            co_return wrap(std::make_unique<typename Readers::OpenedByteIndex>(
                std::move(components), config, context));
        } else {
            throw milvus::SegcoreError(
                milvus::Unsupported,
                "Avocet component reader does not support this layout");
        }
    }
}
}  // namespace avocet::detail
