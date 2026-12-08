// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/inverted_index.h"
#include "engine/builtin_backend.h"
#include "avocet/extension/inverted_backend.h"

#include <mutex>
#include <unordered_map>
#include <utility>
#include <variant>

#include "base/context.h"

namespace avocet {
namespace {

[[noreturn]] void
InvalidBackend(const char* message) {
    throw milvus::SegcoreError(milvus::Unsupported, message);
}

[[noreturn]] void
InvalidState(const char* message) {
    throw milvus::SegcoreError(milvus::UnexpectedError, message);
}

template <EngineKey Key>
class BackendRegistry {
 public:
    BackendRegistry() {
        backends_.emplace(
            "resident", detail::MakeBuiltinBackend<Key, ReadPolicy::Pinned>());
    }

    void
    Register(std::string id,
             std::shared_ptr<const extension::InvertedBackend<Key>> backend) {
        if (id.empty() || !backend)
            InvalidBackend("Avocet backend registration is incomplete");
        std::lock_guard guard(mutex_);
        if (frozen_)
            InvalidBackend("Avocet backend registration is already frozen");
        if (!backends_.emplace(std::move(id), std::move(backend)).second)
            InvalidBackend("Avocet backend ID is already registered");
    }

    std::shared_ptr<const extension::InvertedBackend<Key>>
    Find(const std::string& id) {
        std::lock_guard guard(mutex_);
        frozen_ = true;
        const auto found = backends_.find(id);
        if (found == backends_.end())
            InvalidBackend("Avocet backend is unavailable");
        return found->second;
    }

    // Each supplied selector is a compatibility constraint; the explicit ID wins.
    std::shared_ptr<const extension::InvertedBackend<Key>>
    Find(const InvertedIndexInfo& info, const Properties& options) {
        std::shared_ptr<const extension::InvertedBackend<Key>> selected;
        for (const auto key : {"avocet_backend", "avocet_build_mode"}) {
            const auto option = options.find(key);
            if (option == options.end())
                continue;
            auto candidate = Find(option->second);
            if (!candidate->Supports(info))
                throw milvus::SegcoreError(milvus::DataFormatBroken,
                                           "Avocet backend selection disagrees "
                                           "with persisted formats");
            if (!selected)
                selected = std::move(candidate);
        }
        return selected ? selected : Find(info);
    }

    std::shared_ptr<const extension::InvertedBackend<Key>>
    Find(const InvertedIndexInfo& info) {
        {
            std::lock_guard guard(mutex_);
            frozen_ = true;
        }
        std::shared_ptr<const extension::InvertedBackend<Key>> selected;
        for (const auto& [id, backend] : backends_) {
            if (!backend->Supports(info))
                continue;
            if (selected)
                InvalidBackend("Multiple Avocet backends accept this index");
            selected = backend;
        }
        if (!selected)
            InvalidBackend("Avocet index backend is unavailable");
        return selected;
    }

 private:
    std::mutex mutex_;
    bool frozen_{false};
    std::unordered_map<std::string,
                       std::shared_ptr<const extension::InvertedBackend<Key>>>
        backends_;
};

template <EngineKey Key>
BackendRegistry<Key>&
Registry() {
    static BackendRegistry<Key> registry;
    return registry;
}

std::string
SelectedBackend(const Properties& options) {
    const auto explicit_id = options.find("avocet_backend");
    if (explicit_id != options.end())
        return explicit_id->second;
    const auto legacy_id = options.find("avocet_build_mode");
    if (legacy_id != options.end())
        return legacy_id->second;
    return "resident";
}

}  // namespace

template <EngineKey Key>
struct InvertedIndexView<Key>::Impl {
    Impl(std::shared_ptr<extension::Index<Key>> owner,
         std::unique_ptr<extension::IndexView<Key>> value)
        : owner(std::move(owner)), value(std::move(value)) {
    }
    std::shared_ptr<extension::Index<Key>> owner;
    std::unique_ptr<extension::IndexView<Key>> value;
};

template <EngineKey Key>
InvertedIndexView<Key>::InvertedIndexView(std::unique_ptr<Impl> impl)
    : impl_(std::move(impl)) {
}
template <EngineKey Key>
InvertedIndexView<Key>::~InvertedIndexView() = default;
template <EngineKey Key>
InvertedIndexView<Key>::InvertedIndexView(InvertedIndexView&&) noexcept =
    default;
template <EngineKey Key>
InvertedIndexView<Key>&
InvertedIndexView<Key>::operator=(InvertedIndexView&&) noexcept = default;
template <EngineKey Key>
void
InvertedIndexView<Key>::Execute(const Query<Key>& query,
                                BitmapView output,
                                ResultMode mode) {
    impl_->value->Execute(query, output, mode);
}

template <EngineKey Key>
struct InvertedIndex<Key>::Impl {
    explicit Impl(std::shared_ptr<extension::Index<Key>> value)
        : value(std::move(value)) {
    }
    std::shared_ptr<extension::Index<Key>> value;
};

template <EngineKey Key>
InvertedIndex<Key>::InvertedIndex(std::shared_ptr<Impl> impl)
    : impl_(std::move(impl)) {
}
template <EngineKey Key>
InvertedIndex<Key>::~InvertedIndex() = default;
template <EngineKey Key>
int64_t
InvertedIndex<Key>::Count() const noexcept {
    return impl_->value->Count();
}
template <EngineKey Key>
uint64_t
InvertedIndex<Key>::TermCount() const noexcept {
    return impl_->value->TermCount();
}
template <EngineKey Key>
std::unique_ptr<InvertedIndexView<Key>>
InvertedIndex<Key>::CreateView(milvus::OpContext* context,
                               const Properties& search_options,
                               const QueryConfig& config) const {
    auto view = impl_->value->CreateView(context, search_options, config);
    if (!view)
        InvalidState("Avocet backend returned a null index view");
    return std::unique_ptr<InvertedIndexView<Key>>(new InvertedIndexView<Key>(
        std::make_unique<typename InvertedIndexView<Key>::Impl>(
            impl_->value, std::move(view))));
}

struct IndexBuildResult::Impl {
    using Storage =
        std::variant<std::unique_ptr<extension::BuiltIndex<bool>>,
                     std::unique_ptr<extension::BuiltIndex<int8_t>>,
                     std::unique_ptr<extension::BuiltIndex<int16_t>>,
                     std::unique_ptr<extension::BuiltIndex<int32_t>>,
                     std::unique_ptr<extension::BuiltIndex<int64_t>>,
                     std::unique_ptr<extension::BuiltIndex<float>>,
                     std::unique_ptr<extension::BuiltIndex<double>>,
                     std::unique_ptr<extension::BuiltIndex<Bytes>>,
                     std::unique_ptr<extension::BuiltIndex<Utf8>>>;

    template <EngineKey Key>
    explicit Impl(std::unique_ptr<extension::BuiltIndex<Key>> result)
        : value(std::move(result)) {
    }
    Storage value;
};

template <EngineKey Key>
IndexBuildResult::IndexBuildResult(
    std::unique_ptr<extension::BuiltIndex<Key>> value)
    : impl_(std::make_unique<Impl>(std::move(value))) {
    if (!std::get<std::unique_ptr<extension::BuiltIndex<Key>>>(impl_->value))
        InvalidState("Avocet backend returned a null build result");
}
IndexBuildResult::~IndexBuildResult() = default;
IndexBuildResult::IndexBuildResult(IndexBuildResult&&) noexcept = default;
IndexBuildResult&
IndexBuildResult::operator=(IndexBuildResult&&) noexcept = default;
size_t
IndexBuildResult::MemoryUsage() const noexcept {
    if (!impl_)
        return 0;
    return std::visit([](const auto& value) { return value->MemoryUsage(); },
                      impl_->value);
}
void
IndexBuildResult::WriteComponents(ComponentSink& sink,
                                  milvus::OpContext* context) const {
    if (!impl_)
        InvalidState("Avocet build result has already been consumed");
    std::visit(
        [&](const auto& value) { value->WriteComponents(sink, context); },
        impl_->value);
}
void
IndexBuildResult::WriteComponents(const ComponentWriter& writer,
                                  milvus::OpContext* context) const {
    if (!impl_)
        InvalidState("Avocet build result has already been consumed");
    std::visit(
        [&](const auto& value) { value->WriteComponents(writer, context); },
        impl_->value);
}
template <EngineKey Key>
std::shared_ptr<InvertedIndex<Key>>
IndexBuildResult::IntoIndex(milvus::OpContext* context) && {
    if (!impl_)
        InvalidState("Avocet build result has already been consumed");
    using Built = std::unique_ptr<extension::BuiltIndex<Key>>;
    if (!std::holds_alternative<Built>(impl_->value))
        InvalidState("Avocet build result key type differs from index type");
    auto index = std::move(*std::get<Built>(impl_->value)).IntoIndex(context);
    if (!index)
        InvalidState("Avocet backend returned a null index");
    impl_.reset();
    return std::shared_ptr<InvertedIndex<Key>>(new InvertedIndex<Key>(
        std::make_shared<typename InvertedIndex<Key>::Impl>(std::move(index))));
}

template <EngineKey Key>
struct InvertedIndexBuilder<Key>::Impl {
    explicit Impl(std::unique_ptr<extension::Builder<Key>> value)
        : value(std::move(value)) {
    }
    std::unique_ptr<extension::Builder<Key>> value;
};

template <EngineKey Key>
InvertedIndexBuilder<Key>::InvertedIndexBuilder(const BuildSpec& spec,
                                                const Properties& build_options)
    : impl_(std::make_unique<Impl>(Registry<Key>()
                                       .Find(SelectedBackend(build_options))
                                       ->CreateBuilder(spec, build_options))) {
    if (!impl_->value)
        InvalidState("Avocet backend returned a null builder");
}
template <EngineKey Key>
InvertedIndexBuilder<Key>::~InvertedIndexBuilder() = default;
template <EngineKey Key>
InvertedIndexBuilder<Key>::InvertedIndexBuilder(
    InvertedIndexBuilder&&) noexcept = default;
template <EngineKey Key>
InvertedIndexBuilder<Key>&
InvertedIndexBuilder<Key>::operator=(InvertedIndexBuilder&&) noexcept = default;
template <EngineKey Key>
void
InvertedIndexBuilder<Key>::AddDocuments(const DocumentBatch<Key>& batch,
                                        milvus::OpContext* context) {
    if (!impl_)
        InvalidState("Avocet index builder has already been consumed");
    impl_->value->AddDocuments(batch, context);
}
template <EngineKey Key>
IndexBuildResult
InvertedIndexBuilder<Key>::Finish(milvus::OpContext* context) && {
    if (!impl_)
        InvalidState("Avocet index builder has already been consumed");
    auto result = IndexBuildResult(std::move(*impl_->value).Finish(context));
    impl_.reset();
    return result;
}

template <EngineKey Key>
void
ValidateInvertedIndexBackend(const InvertedIndexInfo& info,
                             const Properties& options) {
    (void)Registry<Key>().Find(info, options);
}

template <EngineKey Key>
std::shared_ptr<InvertedIndex<Key>>
OpenInvertedIndex(ComponentSource source,
                  const LoadConfig& config,
                  milvus::OpContext* context) {
    const auto info = InspectInvertedIndex(source, context);
    auto index = Registry<Key>()
                     .Find(info, config.options)
                     ->Open(std::move(source), config, context);
    if (!index)
        InvalidState("Avocet backend returned a null index");
    return std::shared_ptr<InvertedIndex<Key>>(new InvertedIndex<Key>(
        std::make_shared<typename InvertedIndex<Key>::Impl>(std::move(index))));
}

template <EngineKey Key>
folly::coro::Task<std::shared_ptr<InvertedIndex<Key>>>
OpenInvertedIndexAsync(ComponentSource source,
                       LoadConfig config,
                       milvus::OpContext* context) {
    const auto info = co_await InspectInvertedIndexAsync(source, context);
    auto index = co_await Registry<Key>()
                     .Find(info, config.options)
                     ->OpenAsync(std::move(source), std::move(config), context);
    if (!index)
        InvalidState("Avocet backend returned a null index");
    co_return std::shared_ptr<InvertedIndex<Key>>(new InvertedIndex<Key>(
        std::make_shared<typename InvertedIndex<Key>::Impl>(std::move(index))));
}

namespace extension {
template <EngineKey Key>
void
RegisterInvertedBackend(std::string id,
                        std::shared_ptr<const InvertedBackend<Key>> backend) {
    Registry<Key>().Register(std::move(id), std::move(backend));
}
}  // namespace extension

#define AVOCET_INSTANTIATE_INDEX(Key)                                         \
    template void ValidateInvertedIndexBackend<Key>(const InvertedIndexInfo&, \
                                                    const Properties&);       \
    template class InvertedIndexView<Key>;                                    \
    template class InvertedIndex<Key>;                                        \
    template class InvertedIndexBuilder<Key>;                                 \
    template IndexBuildResult::IndexBuildResult(                              \
        std::unique_ptr<extension::BuiltIndex<Key>>);                         \
    template std::shared_ptr<InvertedIndex<Key>>                              \
    IndexBuildResult::IntoIndex<Key>(milvus::OpContext*)&&;                   \
    template std::shared_ptr<InvertedIndex<Key>> OpenInvertedIndex<Key>(      \
        ComponentSource, const LoadConfig&, milvus::OpContext*);              \
    template folly::coro::Task<std::shared_ptr<InvertedIndex<Key>>>           \
    OpenInvertedIndexAsync<Key>(                                              \
        ComponentSource, LoadConfig, milvus::OpContext*);                     \
    template void extension::RegisterInvertedBackend<Key>(                    \
        std::string, std::shared_ptr<const extension::InvertedBackend<Key>>)

AVOCET_INSTANTIATE_INDEX(bool);
AVOCET_INSTANTIATE_INDEX(int8_t);
AVOCET_INSTANTIATE_INDEX(int16_t);
AVOCET_INSTANTIATE_INDEX(int32_t);
AVOCET_INSTANTIATE_INDEX(int64_t);
AVOCET_INSTANTIATE_INDEX(float);
AVOCET_INSTANTIATE_INDEX(double);
AVOCET_INSTANTIATE_INDEX(Bytes);
AVOCET_INSTANTIATE_INDEX(Utf8);

#undef AVOCET_INSTANTIATE_INDEX
}  // namespace avocet
