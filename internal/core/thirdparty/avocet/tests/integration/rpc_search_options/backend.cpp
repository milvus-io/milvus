// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/extension/detail/builtin/engine/builtin_backend.h"
#include "common/EasyAssert.h"

namespace {
using Key = int64_t;
using namespace avocet;

// Delegate production index operations while checking options at the View boundary.
class ProbeIndex final : public extension::Index<Key> {
 public:
    explicit ProbeIndex(std::shared_ptr<extension::Index<Key>> inner)
        : inner_(std::move(inner)) {
    }

    int64_t
    Count() const noexcept override {
        return inner_->Count();
    }

    uint64_t
    TermCount() const noexcept override {
        return inner_->TermCount();
    }

    std::unique_ptr<extension::IndexView<Key>>
    CreateView(milvus::OpContext* context,
               const Properties& options,
               const QueryConfig& config) const override {
        const auto value = options.find("private.search_probe");
        if (value == options.end() || value->second != "opaque-rpc-value") {
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "avocet RPC probe: wrong search option");
        }
        return inner_->CreateView(context, options, config);
    }

 private:
    std::shared_ptr<extension::Index<Key>> inner_;
};

class ProbeBackend final : public extension::InvertedBackend<Key> {
 public:
    std::unique_ptr<extension::Builder<Key>>
    CreateBuilder(const BuildSpec& spec,
                  const Properties& options) const override {
        return inner_->CreateBuilder(spec, options);
    }

    bool
    Supports(const InvertedIndexInfo& info) const noexcept override {
        return inner_->Supports(info);
    }

    std::shared_ptr<extension::Index<Key>>
    Open(ComponentSource source,
         const LoadConfig& config,
         milvus::OpContext* context) const override {
        return std::make_shared<ProbeIndex>(
            inner_->Open(std::move(source), config, context));
    }

    folly::coro::Task<std::shared_ptr<extension::Index<Key>>>
    OpenAsync(ComponentSource source,
              LoadConfig config,
              milvus::OpContext* context) const override {
        co_return std::make_shared<ProbeIndex>(co_await inner_->OpenAsync(
            std::move(source), std::move(config), context));
    }

 private:
    const std::shared_ptr<const extension::InvertedBackend<Key>> inner_ =
        detail::MakeBuiltinBackend<Key, ReadPolicy::Pinned>();
};

// The SDK selects this fixture explicitly via the index's build/load metadata.
[[maybe_unused]] const auto registered = [] {
    extension::RegisterInvertedBackend<Key>("rpc-search-options-probe",
                                            std::make_shared<ProbeBackend>());
    return true;
}();
}  // namespace
