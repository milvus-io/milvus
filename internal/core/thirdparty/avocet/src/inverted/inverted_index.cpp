// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/inverted_index.h"
#include "inverted/row_validity.h"
#include "avocet/inverted/backend.h"

#include <arrow/api.h>
#include <arrow/util/bitmap_ops.h>
#include <mutex>
#include <unordered_map>
#include <utility>

#include "avocet/cancellation.h"
#include "common/EasyAssert.h"

#include "capture.h"
#include "inverted/read_info.h"

namespace avocet {

using namespace inverted;

namespace {

[[noreturn]] void
InvalidBackend(const char* message) {
    throw milvus::SegcoreError(milvus::Unsupported, message);
}

[[noreturn]] void
InvalidState(const char* message) {
    throw milvus::SegcoreError(milvus::UnexpectedError, message);
}

// Only inverted-index selection belongs to this facade; other KV stays opaque.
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

// Format compatibility is checked on the selected composition, never by fallback.
template <ScalarKey Key>
void
CheckFormats(const inverted::InvertedBackend<Key>& backend,
             const InvertedIndexInfo& info) {
    if (!backend.Supports(info))
        throw milvus::SegcoreError(
            milvus::ConfigInvalid,
            "Inverted backend selection disagrees with persisted formats");
}

// Match physical key types without casting or rebuilding the input array.
template <ScalarKey Key>
bool
AcceptsKeyType(arrow::Type::type type) {
    if constexpr (std::same_as<Key, Bytes>)
        return type == arrow::Type::BINARY || type == arrow::Type::LARGE_BINARY;
    else if constexpr (std::same_as<Key, Utf8>)
        return type == arrow::Type::STRING || type == arrow::Type::LARGE_STRING;
    else
        return type == arrow::CTypeTraits<Key>::ArrowType::type_id;
}

void
CheckArrowInput(const arrow::Status& status) {
    if (!status.ok())
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Invalid Avocet Arrow input: " + status.ToString());
}

// Arrow validation itself may read offsets and validity bits. Check buffer
// metadata first, including the fields of List<Struct<term, position>>.
void
CheckCpuBuffers(const arrow::ArrayData& data, unsigned depth = 0) {
    if (depth > 2 || data.dictionary)
        throw milvus::SegcoreError(milvus::InvalidParameter,
                                   "Unsupported Avocet Arrow input shape");
    for (const auto& buffer : data.buffers) {
        if (buffer && !buffer->is_cpu())
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet Arrow input must be CPU-accessible");
    }
    for (const auto& child : data.child_data) {
        if (!child)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Missing Avocet Arrow child array");
        CheckCpuBuffers(*child, depth + 1);
    }
}

// Arrow's basic validation checks bitmap bounds, but not the stored null count.
void
ValidateNullCount(const arrow::Array& array) {
    const auto count = array.data()->null_count.load();
    if (count != arrow::kUnknownNullCount && array.null_bitmap() &&
        array.length() != 0 &&
        count != array.length() -
                     arrow::internal::CountSetBits(array.null_bitmap_data(),
                                                   array.offset(),
                                                   array.length()))
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Invalid Avocet Arrow input: null count disagrees with bitmap");
}

template <ScalarKey Key>
void
ValidateKeys(const arrow::Array& values) {
    if (!AcceptsKeyType<Key>(values.type_id()))
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet Arrow key type differs from builder key type");
    CheckArrowInput(values.ValidateFull());
}

// A List slice retains the complete child. Check buffer bounds and list offsets
// before taking a zero-copy child slice for the expensive validation.
template <ScalarKey Key, typename List>
void
ValidateListRows(const List& rows, bool positions, milvus::OpContext* context) {
    CheckArrowInput(rows.Validate());
    ValidateNullCount(rows);

    int64_t first = 0;
    int64_t last = 0;
    if (rows.length() != 0) {
        // Validate() has already checked both endpoints against values().length().
        first = rows.value_offset(0);
        last = rows.value_offset(rows.length());
        auto previous = first;
        for (int64_t row = 1; row < rows.length(); ++row) {
            if ((row & 4095) == 0)
                avocet::CheckCancelled(context);
            const auto offset = rows.value_offset(row);
            if (offset < previous || offset > last)
                throw milvus::SegcoreError(milvus::InvalidParameter,
                                           "Invalid Avocet Arrow input: list "
                                           "offsets must be nondecreasing");
            previous = offset;
        }
    }

    const auto& child = rows.values();
    const auto values = first == 0 && last == child->length()
                            ? child
                            : child->Slice(first, last - first);
    if (!positions) {
        ValidateKeys<Key>(*values);
        return;
    }

    if (values->type_id() != arrow::Type::STRUCT)
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet positions require a list of term/position structs");
    const auto& tokens = static_cast<const arrow::StructArray&>(*values);
    const auto& type = static_cast<const arrow::StructType&>(*tokens.type());
    if (type.num_fields() != 2 || type.field(0)->name() != "term" ||
        type.field(1)->name() != "position" ||
        !AcceptsKeyType<Utf8>(type.field(0)->type()->id()) ||
        type.field(1)->type()->id() != arrow::Type::UINT32)
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet tokens require term: utf8 and position: uint32");

    ValidateNullCount(tokens);
    // StructArray::ValidateFull() recurses into unsliced fields. field() returns
    // the field for the selected range, including the struct's own offset.
    const auto& terms = *tokens.field(0);
    const auto& position_values = *tokens.field(1);
    CheckArrowInput(terms.ValidateFull());
    CheckArrowInput(position_values.ValidateFull());
    avocet::CheckCancelled(context);
    if (tokens.null_count() == 0 && terms.null_count() == 0 &&
        position_values.null_count() == 0)
        return;

    for (int64_t row = 0; row < rows.length(); ++row) {
        if ((row & 4095) == 0)
            avocet::CheckCancelled(context);
        if (rows.IsNull(row))
            continue;
        const int64_t begin = rows.value_offset(row) - first;
        const int64_t end = rows.value_offset(row + 1) - first;
        for (auto i = begin; i < end; ++i) {
            if ((i & 4095) == 0)
                avocet::CheckCancelled(context);
            if (tokens.IsNull(i) || terms.IsNull(i) ||
                position_values.IsNull(i))
                throw milvus::SegcoreError(
                    milvus::InvalidParameter,
                    "Avocet positioned tokens must not contain nulls");
        }
    }
}

// Shape/type errors are rejected before the backend can modify build state.
template <ScalarKey Key>
void
ValidateRows(const arrow::Array& rows,
             bool positions,
             milvus::OpContext* context) {
    if (rows.type_id() == arrow::Type::LIST)
        ValidateListRows<Key>(
            static_cast<const arrow::ListArray&>(rows), positions, context);
    else if (rows.type_id() == arrow::Type::LARGE_LIST)
        ValidateListRows<Key>(static_cast<const arrow::LargeListArray&>(rows),
                              positions,
                              context);
    else if (positions)
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet positions require a list of term/position structs");
    else
        ValidateKeys<Key>(rows);
}

template <ScalarKey Key>
class BackendRegistry {
 public:
    BackendRegistry() = default;

    void
    Register(std::string id,
             std::shared_ptr<const inverted::InvertedBackend<Key>> backend) {
        if (id.empty() || !backend)
            InvalidBackend("Avocet backend registration is incomplete");
        std::lock_guard guard(mutex_);
        if (frozen_)
            InvalidBackend("Avocet backend registration is already frozen");
        // Keep an owner outside the lock even if insertion throws. A host
        // deleter may reenter this registry.
        if (!backends_.try_emplace(std::move(id), backend).second)
            InvalidBackend("Avocet backend ID is already registered");
    }

    std::shared_ptr<const inverted::InvertedBackend<Key>>
    Find(const std::string& id) {
        std::lock_guard guard(mutex_);
        frozen_ = true;
        const auto found = backends_.find(id);
        if (found == backends_.end())
            InvalidBackend("Avocet backend is unavailable");
        return found->second;
    }

    std::shared_ptr<const inverted::InvertedBackend<Key>>
    Find(const InvertedIndexInfo& info, const Properties& options) {
        auto selected = Find(SelectedBackend(options));
        CheckFormats(*selected, info);
        return selected;
    }

 private:
    std::mutex mutex_;
    bool frozen_{false};
    std::unordered_map<std::string,
                       std::shared_ptr<const inverted::InvertedBackend<Key>>>
        backends_;
};

template <ScalarKey Key>
BackendRegistry<Key>&
Registry() {
    static BackendRegistry<Key> registry;
    return registry;
}

}  // namespace

template <ScalarKey Key>
InvertedIndex<Key>::InvertedIndex(
    std::shared_ptr<inverted::IndexImpl<Key>> impl,
    std::unique_ptr<StoredValidity> validity)
    : impl_(std::move(impl)), validity_(std::move(validity)) {
    if (validity_ &&
        !std::cmp_equal(validity_->View().RowCount(), impl_->Count()))
        InvalidState("Avocet backend count disagrees with row validity");
}

template <ScalarKey Key>
InvertedIndex<Key>::~InvertedIndex() = default;

template <ScalarKey Key>
int64_t
InvertedIndex<Key>::Count() const noexcept {
    return impl_->Count();
}

template <ScalarKey Key>
SearchCapabilities
InvertedIndex<Key>::Caps() const noexcept {
    return impl_->Caps();
}

template <ScalarKey Key>
uint64_t
InvertedIndex<Key>::TermCount() const noexcept {
    return impl_->TermCount();
}

template <ScalarKey Key>
std::optional<ValidityView>
InvertedIndex<Key>::Validity() const noexcept {
    if (!validity_)
        return std::nullopt;
    return validity_->View();
}

template <ScalarKey Key>
Result<Searcher<Key>>
InvertedIndex<Key>::CreateSearcher(milvus::OpContext* context,
                                   const SearchConfig& config) const noexcept {
    return avocet::detail::Capture([&] {
        avocet::CheckCancelled(context);
        return Searcher<Key>(
            impl_, impl_->CreateSearcher(context, config), context);
    });
}

template <ScalarKey Key>
std::shared_ptr<Index<Key>>
inverted::BuildResultImpl<Key>::Open(std::unique_ptr<StoredValidity> validity,
                                     milvus::OpContext* context) && {
    auto index = std::move(*this).IntoIndex(context);
    if (!index)
        InvalidState("Avocet backend returned a null index");
    return std::shared_ptr<InvertedIndex<Key>>(
        new InvertedIndex<Key>(std::move(index), std::move(validity)));
}

template <ScalarKey Key>
Result<InvertedIndexBuilder<Key>>
InvertedIndexBuilder<Key>::Create(const BuildConfig& config) noexcept {
    return avocet::detail::Capture(
        [&] { return InvertedIndexBuilder(config); });
}

template <ScalarKey Key>
InvertedIndexBuilder<Key>::InvertedIndexBuilder(const BuildConfig& config)
    : expected_rows_(config.row_count), with_positions_(config.with_positions) {
    if constexpr (!std::same_as<Key, Utf8>) {
        if (with_positions_)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Avocet positions require Utf8 keys");
    }
    impl_ = Registry<Key>()
                .Find(SelectedBackend(config.options))
                ->CreateBuilder(config);
    if (!impl_)
        InvalidState("Avocet backend returned a null builder");
    if (config.store_validity)
        validity_ =
            std::make_unique<inverted::detail::RowValidity>(config.row_count);
}

template <ScalarKey Key>
InvertedIndexBuilder<Key>::~InvertedIndexBuilder() = default;

template <ScalarKey Key>
InvertedIndexBuilder<Key>::InvertedIndexBuilder(
    InvertedIndexBuilder&&) noexcept = default;

template <ScalarKey Key>
InvertedIndexBuilder<Key>&
InvertedIndexBuilder<Key>::operator=(InvertedIndexBuilder&&) noexcept = default;

template <ScalarKey Key>
Result<void>
InvertedIndexBuilder<Key>::AddRows(const arrow::Array& rows,
                                   milvus::OpContext* context) noexcept {
    return avocet::detail::Capture([&] {
        if (!impl_)
            InvalidState("Avocet index builder has already been consumed");
        avocet::CheckCancelled(context);
        if (rows.length() < 0)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Negative Avocet Arrow batch length");
        if (static_cast<uint64_t>(rows.length()) >
            expected_rows_ - appended_rows_)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet batch exceeds the declared document count");
        CheckCpuBuffers(*rows.data());
        ValidateRows<Key>(rows, with_positions_, context);
        avocet::CheckCancelled(context);

        // A backend may have appended only a prefix when it throws.
        try {
            impl_->AddRows(rows, context);
            if (validity_)
                validity_->Append(rows, appended_rows_);
            appended_rows_ += rows.length();
        } catch (...) {
            impl_.reset();
            validity_.reset();
            throw;
        }
    });
}

template <ScalarKey Key>
Result<BuildResult<Key>>
InvertedIndexBuilder<Key>::Finish(milvus::OpContext* context) && noexcept {
    return avocet::detail::Capture([&] {
        if (!impl_)
            InvalidState("Avocet index builder has already been consumed");
        avocet::CheckCancelled(context);
        if (appended_rows_ != expected_rows_)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet build has not received the declared document count");
        auto consumed = std::move(impl_);
        auto validity = std::move(validity_);
        auto built = std::move(*consumed).Finish(context);
        if (!built)
            InvalidState("Avocet backend returned a null build result");
        return BuildResult<Key>(std::move(built), std::move(validity));
    });
}

template <ScalarKey Key>
Result<void>
ValidateInvertedIndexBackend(const InvertedIndexInfo& info,
                             const Properties& options) noexcept {
    return avocet::detail::Capture(
        [&] { (void)Registry<Key>().Find(info, options); });
}

Result<const InvertedIndexInfo*>
inverted::Inspection::Info() const& noexcept {
    return avocet::detail::Capture([&] {
        if (!source_.index_directory.input)
            InvalidState("Avocet inspection has been moved from");
        return &info_;
    });
}

namespace inverted::detail {

// A direct open starts with only the source. The only other way in is a
// successful inspection, which carries its own source and validated metadata.
struct InvertedLoader {
    explicit InvertedLoader(IndexSource source) : source_(std::move(source)) {
    }

    explicit InvertedLoader(Inspection inspected)
        : source_(std::move(inspected.source_)),
          info_(std::move(inspected.info_)) {
    }

    static Inspection
    Inspected(IndexSource source, InvertedIndexInfo info) {
        return Inspection(std::move(source), std::move(info));
    }

    template <ScalarKey Key>
    static std::shared_ptr<InvertedIndex<Key>>
    Open(InvertedLoader input,
         const LoadConfig& config,
         milvus::OpContext* context) {
        auto backend = input.Select<Key>(config, context);
        auto& source = input.source_;
        if (!input.info_)
            input.info_ = inverted::detail::ReadInfo(source, context);
        CheckFormats(*backend, *input.info_);
        std::unique_ptr<RowValidity> validity;
        auto index = backend->Open(std::move(source), config, context);
        return Finish<Key>(std::move(index), std::move(validity));
    }

    template <ScalarKey Key, class Interface>
    static folly::coro::Task<Result<std::shared_ptr<Interface>>>
    OpenAsync(InvertedLoader input,
              LoadConfig config,
              milvus::OpContext* context) {
        try {
            // An inspected open can go straight to a custom backend with no
            // intervening EntryReader to observe inherited cancellation.
            const auto token =
                co_await folly::coro::co_current_cancellation_token;
            if (token.isCancellationRequested())
                avocet::detail::ThrowCancelled();
            auto backend = input.Select<Key>(config, context);
            auto& source = input.source_;
            if (!input.info_)
                input.info_ =
                    co_await inverted::detail::ReadInfoAsync(source, context);
            CheckFormats(*backend, *input.info_);
            std::unique_ptr<RowValidity> validity;
            auto index = co_await backend->OpenAsync(
                std::move(source), std::move(config), context);
            co_return std::shared_ptr<Interface>(
                Finish<Key>(std::move(index), std::move(validity)));
        } catch (...) {
            co_return avocet::detail::CurrentFailure();
        }
    }

 private:
    template <ScalarKey Key>
    std::shared_ptr<const InvertedBackend<Key>>
    Select(const LoadConfig& config, milvus::OpContext* context) const {
        CheckCancelled(context);
        if (info_ && !source_.index_directory.input)
            InvalidState("Avocet inspection has been moved from");
        return Registry<Key>().Find(SelectedBackend(config.options));
    }

    template <ScalarKey Key>
    static std::shared_ptr<InvertedIndex<Key>>
    Finish(std::shared_ptr<inverted::IndexImpl<Key>> index,
           std::unique_ptr<RowValidity> validity) {
        if (!index)
            InvalidState("Avocet backend returned a null index");
        return std::shared_ptr<InvertedIndex<Key>>(
            new InvertedIndex<Key>(std::move(index), std::move(validity)));
    }

    IndexSource source_;
    std::optional<InvertedIndexInfo> info_;
};

}  // namespace inverted::detail

Result<inverted::InvertedIndexInfo>
InspectInvertedIndex(const IndexSource& source,
                     milvus::OpContext* context) noexcept {
    return avocet::detail::Capture(
        [&] { return inverted::detail::ReadInfo(source, context); });
}

folly::coro::Task<Result<inverted::InvertedIndexInfo>>
InspectInvertedIndexAsync(IndexSource source, milvus::OpContext* context) {
    try {
        co_return co_await inverted::detail::ReadInfoAsync(std::move(source),
                                                           context);
    } catch (...) {
        co_return avocet::detail::CurrentFailure();
    }
}

Result<inverted::Inspection>
InspectIndex(IndexSource source, milvus::OpContext* context) noexcept {
    return avocet::detail::Capture([&] {
        auto info = inverted::detail::ReadInfo(source, context);
        return inverted::detail::InvertedLoader::Inspected(std::move(source),
                                                           std::move(info));
    });
}

folly::coro::Task<Result<inverted::Inspection>>
InspectIndexAsync(IndexSource source, milvus::OpContext* context) {
    try {
        auto info = co_await inverted::detail::ReadInfoAsync(source, context);
        co_return inverted::detail::InvertedLoader::Inspected(std::move(source),
                                                              std::move(info));
    } catch (...) {
        co_return avocet::detail::CurrentFailure();
    }
}

template <ScalarKey Key>
Result<std::shared_ptr<InvertedIndex<Key>>>
OpenInvertedIndex(IndexSource source,
                  const LoadConfig& config,
                  milvus::OpContext* context) noexcept {
    return avocet::detail::Capture([&] {
        return inverted::detail::InvertedLoader::Open<Key>(
            inverted::detail::InvertedLoader(std::move(source)),
            config,
            context);
    });
}

template <ScalarKey Key>
folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>
OpenInvertedIndexAsync(IndexSource source,
                       LoadConfig config,
                       milvus::OpContext* context) {
    return inverted::detail::InvertedLoader::OpenAsync<Key, InvertedIndex<Key>>(
        inverted::detail::InvertedLoader(std::move(source)),
        std::move(config),
        context);
}

template <ScalarKey Key>
Result<std::shared_ptr<Index<Key>>>
OpenIndex(IndexSource source,
          const LoadConfig& config,
          milvus::OpContext* context) noexcept {
    return avocet::detail::Capture([&]() -> std::shared_ptr<Index<Key>> {
        return inverted::detail::InvertedLoader::Open<Key>(
            inverted::detail::InvertedLoader(std::move(source)),
            config,
            context);
    });
}

template <ScalarKey Key>
Result<std::shared_ptr<Index<Key>>>
OpenIndex(Inspection inspected,
          const LoadConfig& config,
          milvus::OpContext* context) noexcept {
    return avocet::detail::Capture([&]() -> std::shared_ptr<Index<Key>> {
        return inverted::detail::InvertedLoader::Open<Key>(
            inverted::detail::InvertedLoader(std::move(inspected)),
            config,
            context);
    });
}

template <ScalarKey Key>
folly::coro::Task<Result<std::shared_ptr<Index<Key>>>>
OpenIndexAsync(IndexSource source,
               LoadConfig config,
               milvus::OpContext* context) {
    return inverted::detail::InvertedLoader::OpenAsync<Key, Index<Key>>(
        inverted::detail::InvertedLoader(std::move(source)),
        std::move(config),
        context);
}

template <ScalarKey Key>
folly::coro::Task<Result<std::shared_ptr<Index<Key>>>>
OpenIndexAsync(Inspection inspected,
               LoadConfig config,
               milvus::OpContext* context) {
    return inverted::detail::InvertedLoader::OpenAsync<Key, Index<Key>>(
        inverted::detail::InvertedLoader(std::move(inspected)),
        std::move(config),
        context);
}

namespace inverted {

template <ScalarKey Key>
Result<void>
RegisterInvertedBackend(
    std::string id,
    std::shared_ptr<const InvertedBackend<Key>> backend) noexcept {
    return avocet::detail::Capture(
        [&] { Registry<Key>().Register(std::move(id), std::move(backend)); });
}

}  // namespace inverted

#define AVOCET_INSTANTIATE_INDEX(Key)                                         \
    template Result<void> ValidateInvertedIndexBackend<Key>(                  \
        const InvertedIndexInfo&, const Properties&) noexcept;                \
    template class InvertedIndex<Key>;                                        \
    template class InvertedIndexBuilder<Key>;                                 \
    template class inverted::BuildResultImpl<Key>;                            \
    template Result<std::shared_ptr<InvertedIndex<Key>>>                      \
    OpenInvertedIndex<Key>(                                                   \
        IndexSource, const LoadConfig&, milvus::OpContext*) noexcept;         \
    template folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>   \
    OpenInvertedIndexAsync<Key>(IndexSource, LoadConfig, milvus::OpContext*); \
    template Result<std::shared_ptr<Index<Key>>> OpenIndex<Key>(              \
        IndexSource, const LoadConfig&, milvus::OpContext*) noexcept;         \
    template Result<std::shared_ptr<Index<Key>>> OpenIndex<Key>(              \
        Inspection, const LoadConfig&, milvus::OpContext*) noexcept;          \
    template folly::coro::Task<Result<std::shared_ptr<Index<Key>>>>           \
    OpenIndexAsync<Key>(IndexSource, LoadConfig, milvus::OpContext*);         \
    template folly::coro::Task<Result<std::shared_ptr<Index<Key>>>>           \
    OpenIndexAsync<Key>(Inspection, LoadConfig, milvus::OpContext*);          \
    template Result<void> inverted::RegisterInvertedBackend<Key>(             \
        std::string,                                                          \
        std::shared_ptr<const inverted::InvertedBackend<Key>>) noexcept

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
