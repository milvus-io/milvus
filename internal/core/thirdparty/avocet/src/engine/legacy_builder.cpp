// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "avocet/inverted_build.h"
#include "engine/builtin_builder.h"

namespace avocet {
BuildResult::BuildResult(std::unique_ptr<detail::Int64Dictionary> dictionary)
    : dictionary_(std::move(dictionary)) {
}

BuildResult::BuildResult(
    std::unique_ptr<detail::NumericBlockTreeDictionary> dictionary)
    : dictionary_(std::move(dictionary)) {
}

BuildResult::BuildResult(std::unique_ptr<detail::ByteDictionary> dictionary)
    : dictionary_(std::move(dictionary)) {
}

BuildResult::~BuildResult() = default;
BuildResult::BuildResult(BuildResult&&) noexcept = default;
BuildResult&
BuildResult::operator=(BuildResult&&) noexcept = default;

size_t
BuildResult::MemoryUsage() const noexcept {
    return detail::BuiltDictionaryAccess::MemoryUsage(dictionary_);
}
void
BuildResult::WriteComponents(ComponentSink& sink,
                             milvus::OpContext* context) const {
    detail::BuiltDictionaryAccess::Write(dictionary_, sink, context);
}
void
BuildResult::WriteComponents(const ComponentWriter& writer,
                             milvus::OpContext* context) const {
    detail::BuiltDictionaryAccess::Write(dictionary_, writer, context);
}

template <typename Key>
    requires EngineKey<Key>
struct InvertedEngineBuilder<Key>::Impl : detail::BuiltinBuilder<Key> {
    using detail::BuiltinBuilder<Key>::BuiltinBuilder;
};
template <typename Key>
    requires EngineKey<Key>
InvertedEngineBuilder<Key>::InvertedEngineBuilder(const BuildSpec& spec)
    : impl_(std::make_unique<Impl>(spec)) {
}
template <typename Key>
    requires EngineKey<Key>
InvertedEngineBuilder<Key>::~InvertedEngineBuilder() = default;
template <typename Key>
    requires EngineKey<Key>
InvertedEngineBuilder<Key>::InvertedEngineBuilder(
    InvertedEngineBuilder&&) noexcept = default;
template <typename Key>
    requires EngineKey<Key>
InvertedEngineBuilder<Key>&
InvertedEngineBuilder<Key>::operator=(InvertedEngineBuilder&&) noexcept =
    default;
template <typename Key>
    requires EngineKey<Key>
void
InvertedEngineBuilder<Key>::AddDocuments(const DocumentBatch<Key>& batch,
                                         milvus::OpContext* context) {
    if (!impl_)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet builder has already been consumed");
    impl_->AddDocuments(batch, context);
}
template <typename Key>
    requires EngineKey<Key>
BuildResult
InvertedEngineBuilder<Key>::Finish(milvus::OpContext* context) && {
    if (!impl_)
        throw milvus::SegcoreError(milvus::UnexpectedError,
                                   "Avocet builder has already been consumed");
    return std::visit(
        [](auto dictionary) { return BuildResult(std::move(dictionary)); },
        std::move(*impl_).Finish(context));
}
template class InvertedEngineBuilder<bool>;
template class InvertedEngineBuilder<int8_t>;
template class InvertedEngineBuilder<int16_t>;
template class InvertedEngineBuilder<int32_t>;
template class InvertedEngineBuilder<int64_t>;
template class InvertedEngineBuilder<double>;
template class InvertedEngineBuilder<float>;
template class InvertedEngineBuilder<Bytes>;
template class InvertedEngineBuilder<Utf8>;
}  // namespace avocet
