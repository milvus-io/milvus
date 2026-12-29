// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/inverted_index.h"

#include <cstdint>
#include <utility>
#include <variant>

#include "avocet/cancellation.h"
#include "avocet/component.h"
#include "capture.h"
#include "common/EasyAssert.h"
#include "inverted/backend_registry.h"
#include "inverted/index_file.h"
#include "inverted/index_impl.h"
#include "inverted/writer.h"
#include "loading.h"
#include "metadata.h"
#include "properties_convert.h"
#include "row_validity.h"
#include "scalar_key.h"
#include "search.h"

namespace avocet {

namespace {

// Only the inverted family interprets this selector. Other options stay opaque.
const std::string&
SelectedBackend(const Properties& options) {
    const auto selected = options.find("inverted_backend");
    if (selected == options.end()) {
        static const std::string default_id = "default";
        return default_id;
    }
    if (selected->second.empty())
        throw milvus::SegcoreError(milvus::ConfigInvalid,
                                   "Inverted backend selector is empty");
    return selected->second;
}

void
CheckSource(const inverted::StorageSource& input) {
    if (const auto* dir =
            std::get_if<std::shared_ptr<const ReadDirectory>>(&input)) {
        if (!*dir)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Avocet read directory is null");
        return;
    }
    const auto& file = std::get<IndexFile>(input);
    if (!file.input)
        throw milvus::SegcoreError(milvus::InvalidParameter,
                                   "Avocet index file input stream is null");
    if (file.length && file.offset > UINT64_MAX - *file.length)
        throw milvus::SegcoreError(milvus::InvalidParameter,
                                   "Avocet index file range overflows");
}

// Check family requirements before asking the selected backend about codecs.
template <ScalarKey Key>
void
CheckFormats(const inverted::Backend<Key>& backend,
             const inverted::IndexInfo& info) {
    if (!inverted::AcceptsPositions<Key>(info.position_format.has_value()) ||
        !backend.Supports(info))
        throw milvus::SegcoreError(
            milvus::ConfigInvalid,
            "Inverted backend selection disagrees with persisted formats");
}

using internal::InvalidMetadata;
using internal::Number;
using internal::Required;

inverted::ComponentStats
ReadStats(const Properties& m) {
    if (internal::ReadFamily(m) != IndexFamily::Inverted)
        throw milvus::SegcoreError(milvus::ConfigInvalid,
                                   "Avocet load family mismatch");
    if (Required(m, "avocet.version") != "1")
        inverted::InvalidBackend("Unsupported Avocet metadata version");
    inverted::ComponentStats stats{
        {Number(m, "avocet.rows"),
         {Required(m, "avocet.dictionary"),
          Number<uint32_t>(m, "avocet.dictionary_version")},
         {Required(m, "avocet.posting"),
          Number<uint32_t>(m, "avocet.posting_version")},
         std::nullopt,
         Number<uint32_t>(m, "avocet.envelope_version")},
        Number(m, "avocet.directory_bytes"),
        Number(m, "avocet.dictionary_bytes"),
        Number(m, "avocet.posting_bytes"),
        Number(m, "avocet.position_bytes")};
    if (m.contains("avocet.position") || m.contains("avocet.position_version"))
        stats.info.position_format = internal::ComponentFormat{
            Required(m, "avocet.position"),
            Number<uint32_t>(m, "avocet.position_version")};
    if (!stats.Valid())
        InvalidMetadata();
    return stats;
}

}  // namespace

namespace inverted {

template <ScalarKey Key>
uint64_t
Searcher<Key>::DoCount(const InvertedQuery<Key>&) {
    throw milvus::SegcoreError(milvus::Unsupported,
                               "Avocet searcher does not support counting");
}

template <ScalarKey Key>
ComponentStats
BuildResult<Key>::Describe() const {
    InvalidBackend("Avocet backend does not provide load metadata");
}

template <ScalarKey Key>
LoadingResourceUsage
Backend<Key>::EstimateResources(const ComponentStats&,
                                const LoadConfig&) const {
    InvalidBackend("Avocet backend does not estimate load resources");
}

}  // namespace inverted

template <ScalarKey Key>
Result<LoadingResourceUsage>
InvertedIndex<Key>::EstimateResources(const Properties& metadata,
                                      const LoadConfig& config) noexcept {
    return avocet::internal::Capture([&] {
        const auto stats = ReadStats(metadata);
        if (Required(metadata, "avocet.key") !=
            std::string_view(internal::KeyName<Key>()))
            throw milvus::SegcoreError(milvus::ConfigInvalid,
                                       "Avocet load key type mismatch");
        const auto validity =
            avocet::internal::ParseBool(Required(metadata, "avocet.validity"));
        if (!validity)
            InvalidMetadata();
        auto backend =
            inverted::Registry<Key>().Find(SelectedBackend(config.options));
        CheckFormats(*backend, stats.info);
        auto usage = backend->EstimateResources(stats, config);
        internal::CheckUsage(usage);
        internal::AddOverhead(
            usage, inverted::FileOverhead(Required(metadata, "avocet.file")));
        if (*validity) {
            LoadingResourceUsage bitmap{};
            bitmap.resident.memory_bytes =
                internal::RowValidity::LoadedBytes(stats.info.row_count);
            internal::AddOverhead(usage, bitmap);
        }
        return usage;
    });
}

template <ScalarKey Key>
InvertedIndex<Key>::InvertedIndex(std::unique_ptr<Impl> impl) noexcept
    : impl_(std::move(impl)) {
}

template <ScalarKey Key>
InvertedIndex<Key>::~InvertedIndex() = default;

template <ScalarKey Key>
int64_t
InvertedIndex<Key>::Count() const noexcept {
    return impl_->backend->Count();
}

template <ScalarKey Key>
InvertedCapabilities
InvertedIndex<Key>::Caps() const noexcept {
    return impl_->backend->Caps();
}

template <ScalarKey Key>
uint64_t
InvertedIndex<Key>::TermCount() const noexcept {
    return impl_->backend->TermCount();
}

template <ScalarKey Key>
bool
InvertedIndex<Key>::Supports(const Query& query) const noexcept {
    const auto caps = Caps();
    return std::visit(
        [&]<typename Q>(const Q& q) {
            if constexpr (std::same_as<Q, In<Key>>)
                return caps.in;
            else if constexpr (std::same_as<Q, Range<Key>>)
                return caps.range;
            else if constexpr (std::same_as<Q, NumericRange>)
                return caps.numeric_range;
            else if constexpr (std::same_as<Q, Pattern>)
                return caps.pattern;
            else if constexpr (std::same_as<Q, PrefixedUtf8Pattern>)
                return caps.prefixed_utf8_pattern;
            else if constexpr (std::same_as<Q, Fuzzy>)
                return caps.fuzzy;
            else if constexpr (std::same_as<Q, Match>)
                return caps.match;
            else {
                static_assert(std::same_as<Q, Phrase>);
                return caps.phrase && (q.terms.size() <= 1 || caps.positions);
            }
        },
        query);
}

template <ScalarKey Key>
std::optional<ValidityView>
InvertedIndex<Key>::Validity() const noexcept {
    if (!impl_->validity)
        return std::nullopt;
    return impl_->validity->View();
}

template <ScalarKey Key>
Result<std::unique_ptr<InvertedSearcher<Key>>>
InvertedIndex<Key>::CreateSearcher(milvus::OpContext* context,
                                   const SearchConfig& config) const noexcept {
    return avocet::internal::Capture([&] {
        internal::CheckCancelled(context);
        auto searcher = impl_->backend->CreateSearcher(context, config);
        return InvertedSearcher<Key>::Impl::FromBackend(
            this->shared_from_this(), std::move(searcher), context);
    });
}

template <ScalarKey Key>
Result<std::unique_ptr<InvertedIndexWriter<Key>>>
InvertedIndexWriter<Key>::Create(const InvertedBuildConfig& config) noexcept {
    return avocet::internal::Capture([&] {
        if (config.row_count > (uint64_t{1} << 32))
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Avocet supports at most 2^32 rows");
        if (!inverted::AcceptsPositions<Key>(config.with_positions))
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Avocet positions require Utf8 keys");
        auto backend =
            inverted::Registry<Key>().Find(SelectedBackend(config.options));
        auto impl =
            std::make_unique<Impl>(config, backend->CreateBuilder(config));
        return std::unique_ptr<InvertedIndexWriter>(
            new InvertedIndexWriter(std::move(impl)));
    });
}

namespace {

template <ScalarKey Key>
Result<std::shared_ptr<InvertedIndex<Key>>>
OpenIndex(inverted::StorageSource input,
          const LoadConfig& config,
          milvus::OpContext* context) noexcept {
    try {
        internal::CheckCancelled(context);
        auto backend =
            inverted::Registry<Key>().Find(SelectedBackend(config.options));
        CheckSource(input);
        auto resolved = inverted::ReadComponents(std::move(input), context);
        if (!resolved)
            return folly::makeUnexpected(std::move(resolved).error());
        internal::CheckCancelled(context);
        auto& source = *resolved;
        const auto info = inverted::ReadInfo(source, context);
        CheckFormats(*backend, info);

        auto validity_source = std::exchange(source.validity, std::nullopt);
        std::unique_ptr<internal::RowValidity> validity;
        if (validity_source)
            validity = inverted::ReadValidity(
                *validity_source, info.row_count, context);
        auto opened = backend->Open(std::move(source), config, context);
        internal::CheckCancelled(context);
        return InvertedIndex<Key>::Impl::FromBackend(
            std::move(opened),
            info.row_count,
            info.position_format.has_value(),
            std::move(validity));
    } catch (...) {
        return internal::CurrentFailure();
    }
}

template <ScalarKey Key>
folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>
OpenIndexAsync(inverted::StorageSource input,
               LoadConfig config,
               milvus::OpContext* context) {
    try {
        const auto token = co_await folly::coro::co_current_cancellation_token;
        internal::CheckSearchCancellation(context, token);
        auto backend =
            inverted::Registry<Key>().Find(SelectedBackend(config.options));
        CheckSource(input);
        auto resolved =
            co_await inverted::ReadComponentsAsync(std::move(input), context);
        if (!resolved)
            co_return folly::makeUnexpected(std::move(resolved).error());
        internal::CheckSearchCancellation(context, token);
        auto& source = *resolved;
        const auto info = co_await inverted::ReadInfoAsync(source, context);
        CheckFormats(*backend, info);

        auto validity_source = std::exchange(source.validity, std::nullopt);
        std::unique_ptr<internal::RowValidity> validity;
        if (validity_source)
            validity = co_await inverted::ReadValidityAsync(
                *validity_source, info.row_count, context);
        auto opened = co_await backend->OpenAsync(
            std::move(source), std::move(config), context);
        internal::CheckSearchCancellation(context, token);
        co_return InvertedIndex<Key>::Impl::FromBackend(
            std::move(opened),
            info.row_count,
            info.position_format.has_value(),
            std::move(validity));
    } catch (...) {
        co_return avocet::internal::CurrentFailure();
    }
}

}  // namespace

template <ScalarKey Key>
Result<std::shared_ptr<InvertedIndex<Key>>>
InvertedIndex<Key>::Open(Source input,
                         const LoadConfig& config,
                         milvus::OpContext* context) noexcept {
    return OpenIndex<Key>(std::move(input), config, context);
}

template <ScalarKey Key>
folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>
InvertedIndex<Key>::OpenAsync(Source input,
                              LoadConfig config,
                              milvus::OpContext* context) {
    return OpenIndexAsync<Key>(std::move(input), std::move(config), context);
}

template <ScalarKey Key>
Result<std::shared_ptr<InvertedIndex<Key>>>
InvertedIndex<Key>::Open(DirectorySource input,
                         const LoadConfig& config,
                         milvus::OpContext* context) noexcept {
    return OpenIndex<Key>(std::move(input), config, context);
}

template <ScalarKey Key>
folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>
InvertedIndex<Key>::OpenAsync(DirectorySource input,
                              LoadConfig config,
                              milvus::OpContext* context) {
    return OpenIndexAsync<Key>(std::move(input), std::move(config), context);
}

#define AVOCET_INSTANTIATE_INDEX(Key)                                      \
    template class InvertedIndex<Key>;                                     \
    template Result<std::unique_ptr<InvertedIndexWriter<Key>>>             \
    InvertedIndexWriter<Key>::Create(const InvertedBuildConfig&) noexcept; \
    template class inverted::Searcher<Key>;                                \
    template class inverted::BackendIndex<Key>;                            \
    template class inverted::Backend<Key>;                                 \
    template class inverted::BuildResult<Key>;                             \
    static_assert(IndexContract<InvertedIndex<Key>> &&                     \
                  LoadableIndex<InvertedIndex<Key>>)

AVOCET_FOR_EACH_SCALAR_KEY(AVOCET_INSTANTIATE_INDEX);

#undef AVOCET_INSTANTIATE_INDEX

}  // namespace avocet
