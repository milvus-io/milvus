// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/inverted_index.h"
#include "row_validity.h"
#include "inverted/backend_registry.h"
#include "inverted/writer.h"

#include <utility>
#include <variant>

#include "avocet/cancellation.h"
#include "avocet/component.h"
#include "common/EasyAssert.h"

#include "capture.h"
#include "scalar_key.h"
#include "properties_convert.h"
#include "inverted/index_file.h"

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

[[noreturn]] void
InvalidMetadata() {
    throw milvus::SegcoreError(milvus::DataFormatBroken,
                               "Invalid Avocet load metadata");
}

const std::string&
Required(const Properties& metadata, const char* name) {
    const auto it = metadata.find(name);
    if (it == metadata.end() || it->second.empty())
        InvalidMetadata();
    return it->second;
}

template <typename T = uint64_t>
T
Number(const Properties& metadata, const char* name) {
    const auto value =
        avocet::internal::ParseInteger<T>(Required(metadata, name));
    if (!value)
        InvalidMetadata();
    return *value;
}

IndexFamily
Family(const Properties& metadata) {
    if (Required(metadata, "avocet.family") != "inverted")
        inverted::InvalidBackend("Unsupported Avocet index family");
    return IndexFamily::Inverted;
}

inverted::ComponentStats
ReadStats(const Properties& m) {
    Family(m);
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

void
CheckUsage(const LoadingResourceUsage& usage) {
    const auto check = [](int64_t resident, int64_t local, int64_t shared) {
        if (resident < 0 || local < 0 || shared < 0 ||
            local > INT64_MAX - resident ||
            shared > INT64_MAX - resident - local)
            internal::InvalidState("Invalid Avocet backend resource estimate");
    };
    check(usage.resident.memory_bytes,
          usage.private_overhead.memory_bytes,
          usage.shared_overhead.memory_bytes);
    check(usage.resident.file_bytes,
          usage.private_overhead.file_bytes,
          usage.shared_overhead.file_bytes);
}

}  // namespace

Result<IndexFamily>
GetIndexFamily(const Properties& metadata) noexcept {
    return avocet::internal::Capture([&] { return Family(metadata); });
}

namespace inverted {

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
        CheckUsage(usage);
        const auto extra =
            inverted::FileOverhead(Required(metadata, "avocet.file"));
        if (usage.resident.memory_bytes >
            INT64_MAX - usage.private_overhead.memory_bytes -
                usage.shared_overhead.memory_bytes -
                extra.resident.memory_bytes -
                extra.private_overhead.memory_bytes)
            throw milvus::SegcoreError(milvus::InsufficientResource,
                                       "Avocet file estimate overflows");
        usage.resident.memory_bytes += extra.resident.memory_bytes;
        usage.private_overhead.memory_bytes +=
            extra.private_overhead.memory_bytes;
        if (*validity) {
            const auto bytes = sizeof(avocet::internal::RowValidity) +
                               avocet::internal::RowValidity::BitmapBytes(
                                   stats.info.row_count);
            if (bytes >
                static_cast<uint64_t>(INT64_MAX - usage.resident.memory_bytes -
                                      usage.private_overhead.memory_bytes -
                                      usage.shared_overhead.memory_bytes))
                throw milvus::SegcoreError(milvus::InsufficientResource,
                                           "Avocet load estimate overflows");
            usage.resident.memory_bytes += bytes;
        }
        return usage;
    });
}

template <ScalarKey Key>
InvertedIndex<Key>::InvertedIndex() = default;

template <ScalarKey Key>
InvertedIndex<Key>::~InvertedIndex() = default;

template <ScalarKey Key>
std::shared_ptr<InvertedIndex<Key>>
InvertedIndex<Key>::CheckAndAttachValidity(
    std::shared_ptr<InvertedIndex<Key>> index,
    uint64_t expected_rows,
    std::unique_ptr<avocet::internal::RowValidity> validity) {
    if (!index)
        internal::InvalidState("Avocet backend returned a null index");
    if (!std::cmp_equal(expected_rows, index->Count()))
        internal::InvalidState(
            "Avocet backend count disagrees with the declared row count");
    if (validity) {
        if (validity->View().RowCount() != expected_rows)
            internal::InvalidState("Avocet validity has the wrong row count");
        index->validity_ = std::move(validity);
    }
    return index;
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
    if (!validity_)
        return std::nullopt;
    return validity_->View();
}

template <ScalarKey Key>
Result<std::unique_ptr<InvertedSearcher<Key>>>
InvertedIndex<Key>::CreateSearcher(milvus::OpContext* context,
                                   const SearchConfig& config) const noexcept {
    return avocet::internal::Capture([&] {
        internal::CheckCancelled(context);
        auto searcher = DoCreateSearcher(context, config);
        if (!searcher)
            internal::InvalidState("Avocet backend returned a null searcher");
        return searcher;
    });
}

template <ScalarKey Key>
Result<std::unique_ptr<InvertedIndexWriter<Key>>>
InvertedIndexWriter<Key>::Create(const BuildConfig& config) noexcept {
    return avocet::internal::Capture([&] {
        if (config.row_count > (uint64_t{1} << 32))
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Avocet supports at most 2^32 rows");
        if (!inverted::AcceptsPositions<Key>(config.with_positions))
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Avocet positions require Utf8 keys");
        auto backend =
            inverted::Registry<Key>().Find(SelectedBackend(config.options));
        return std::make_unique<inverted::Writer<Key>>(
            config, backend->CreateBuilder(config));
    });
}

template <ScalarKey Key>
Result<std::shared_ptr<InvertedIndex<Key>>>
InvertedIndex<Key>::Open(Source input,
                         const LoadConfig& config,
                         milvus::OpContext* context) noexcept {
    return avocet::internal::Capture([&] {
        internal::CheckCancelled(context);
        auto backend =
            inverted::Registry<Key>().Find(SelectedBackend(config.options));
        auto source = inverted::ReadFile(std::move(input), context);
        const auto info = inverted::ReadInfo(source, context);
        CheckFormats(*backend, info);

        return CheckAndAttachValidity(
            backend->Open(std::move(source), config, context),
            info.row_count,
            nullptr);
    });
}

template <ScalarKey Key>
folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>
InvertedIndex<Key>::OpenAsync(Source input,
                              LoadConfig config,
                              milvus::OpContext* context) {
    try {
        const auto token = co_await folly::coro::co_current_cancellation_token;
        if (token.isCancellationRequested())
            avocet::internal::ThrowCancelled();
        internal::CheckCancelled(context);
        auto backend =
            inverted::Registry<Key>().Find(SelectedBackend(config.options));
        auto source =
            co_await inverted::ReadFileAsync(std::move(input), context);
        const auto info = co_await inverted::ReadInfoAsync(source, context);
        CheckFormats(*backend, info);

        auto index = co_await backend->OpenAsync(
            std::move(source), std::move(config), context);
        co_return CheckAndAttachValidity(
            std::move(index), info.row_count, nullptr);
    } catch (...) {
        co_return avocet::internal::CurrentFailure();
    }
}

#define AVOCET_INSTANTIATE_INDEX(Key)                  \
    template class InvertedIndex<Key>;                 \
    template class InvertedIndexWriter<Key>;           \
    template class inverted::Backend<Key>;             \
    template class inverted::BuildResult<Key>;         \
    static_assert(IndexContract<InvertedIndex<Key>> && \
                  LoadableIndex<InvertedIndex<Key>>)

AVOCET_FOR_EACH_SCALAR_KEY(AVOCET_INSTANTIATE_INDEX);

#undef AVOCET_INSTANTIATE_INDEX

}  // namespace avocet
