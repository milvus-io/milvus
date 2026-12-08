// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include "avocet/extension/detail/builtin/engine/open_index_components.h"
#include "folly/coro/BlockingWait.h"
#include "avocet/extension/builtin_builder.h"
#include "avocet/extension/detail/builtin/engine/backend_index.h"
#include "avocet/extension/detail/builtin/engine/legacy_index_format.h"

namespace avocet::detail {
namespace builtin_backend {
template <EngineKey Key, ReadPolicy Mode, class Readers, bool Async>
folly::coro::Task<std::shared_ptr<extension::Index<Key>>>
OpenBackend(ComponentSource source,
            LoadConfig config,
            milvus::OpContext* context) {
    return OpenIndexComponents<Key,
                               Async,
                               std::shared_ptr<extension::Index<Key>>,
                               Readers,
                               Mode,
                               true>(
        std::move(source),
        std::move(config),
        context,
        []<class Reader>(std::unique_ptr<Reader> reader)
            -> std::shared_ptr<extension::Index<Key>> {
            return std::make_shared<BackendIndex<Key, Reader>>(
                std::move(reader));
        });
}

template <EngineKey Key, ReadPolicy Mode, class Readers>
class BuiltinBackend final : public extension::InvertedBackend<Key> {
 public:
    explicit BuiltinBackend(std::string legacy_mode)
        : legacy_mode_(std::move(legacy_mode)) {
    }

    std::unique_ptr<extension::Builder<Key>>
    CreateBuilder(const BuildSpec& spec,
                  const Properties& options) const override {
        const auto legacy = options.find("avocet_build_mode");
        if (!legacy_mode_.empty() && legacy != options.end() &&
            legacy->second != legacy_mode_)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "avocet_backend conflicts with avocet_build_mode");
        auto selected = spec;
        selected.read_policy = Mode;
        const auto dictionary = options.find("avocet_resident_dictionary");
        if (dictionary != options.end()) {
            if (dictionary->second == "fst")
                selected.resident_byte_dictionary = ResidentByteDictionary::Fst;
            else if (dictionary->second == "blocktree")
                selected.resident_byte_dictionary =
                    ResidentByteDictionary::BlockTree;
            else
                throw milvus::SegcoreError(
                    milvus::DataTypeInvalid,
                    "avocet_resident_dictionary must be blocktree or fst");
            if constexpr (Mode != ReadPolicy::Pinned || !ByteStringKey<Key>)
                throw milvus::SegcoreError(
                    milvus::DataTypeInvalid,
                    "avocet_resident_dictionary requires Resident byte/string "
                    "keys");
        }
        return extension::CreateBuiltinBuilder<Key>(selected);
    }

    bool
    Supports(const InvertedIndexInfo& info) const noexcept override {
        return SupportsLegacyFormats<Key, Mode>(info);
    }

    std::shared_ptr<extension::Index<Key>>
    Open(ComponentSource source,
         const LoadConfig& config,
         milvus::OpContext* context) const override {
        return folly::coro::blockingWait(OpenBackend<Key, Mode, Readers, false>(
            std::move(source), config, context));
    }

    folly::coro::Task<std::shared_ptr<extension::Index<Key>>>
    OpenAsync(ComponentSource source,
              LoadConfig config,
              milvus::OpContext* context) const override {
        return OpenBackend<Key, Mode, Readers, true>(
            std::move(source), std::move(config), context);
    }

 private:
    const std::string legacy_mode_;
};

}  // namespace builtin_backend

}  // namespace avocet::detail

namespace avocet::extension {
/** @brief Assemble the existing build/open/query operations with backend-owned readers.
 * Readers supplies the concrete types for Mode; ownership and cancellation follow
 * the component-opening contract. The factory does not register a backend.
 * An optional legacy_mode validates the old build-mode option for this composition.
 * This composition uses the built-in formats/options, not custom persisted layouts.
 */
template <EngineKey Key, ReadPolicy Mode, class Readers>
std::shared_ptr<const InvertedBackend<Key>>
MakeBuiltinBackend(std::string legacy_mode = {}) {
    return std::make_shared<
        detail::builtin_backend::BuiltinBackend<Key, Mode, Readers>>(
        std::move(legacy_mode));
}
}  // namespace avocet::extension
