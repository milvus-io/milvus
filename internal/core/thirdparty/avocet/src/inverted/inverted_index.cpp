// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/inverted_index.h"
#include "avocet/inverted/backend.h"

#include <arrow/api.h>
#include <arrow/util/bitmap_ops.h>
#include <mutex>
#include <unordered_map>
#include <utility>

#include "context.h"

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
const std::string*
SelectedBackend(const Properties& options) {
    const auto selected = options.find("inverted_backend");
    if (selected == options.end())
        return nullptr;
    if (selected->second.empty())
        throw milvus::SegcoreError(milvus::ConfigInvalid,
                                   "Inverted backend selector is empty");
    return &selected->second;
}

// Format compatibility is checked on the selected composition, never by fallback.
template <InvertedKey Key>
void
CheckFormats(const inverted::InvertedBackend<Key>& backend,
             const InvertedIndexInfo& info) {
    if (!backend.Supports(info))
        throw milvus::SegcoreError(
            milvus::ConfigInvalid,
            "Inverted backend selection disagrees with persisted formats");
}

// Match physical key types without casting or rebuilding the input array.
template <InvertedKey Key>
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

template <InvertedKey Key>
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
template <InvertedKey Key, typename List>
void
ValidateListRows(const List& rows, bool positions, milvus::OpContext* context) {
    CheckArrowInput(rows.Validate());
    ValidateNullCount(rows);
    int64_t first = 0;
    int64_t last = 0;
    if (rows.length() != 0) {
        if (!rows.value_offsets()->is_cpu())
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet Arrow list offsets must be in CPU memory");
        // Validate() has already checked both endpoints against values().length().
        first = rows.value_offset(0);
        last = rows.value_offset(rows.length());
        auto previous = first;
        for (int64_t row = 1; row < rows.length(); ++row) {
            if ((row & 4095) == 0)
                detail::CheckCancelled(context);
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
    detail::CheckCancelled(context);
    if (tokens.null_count() == 0 && terms.null_count() == 0 &&
        position_values.null_count() == 0)
        return;
    for (int64_t row = 0; row < rows.length(); ++row) {
        if ((row & 4095) == 0)
            detail::CheckCancelled(context);
        if (rows.IsNull(row))
            continue;
        const int64_t begin = rows.value_offset(row) - first;
        const int64_t end = rows.value_offset(row + 1) - first;
        for (auto i = begin; i < end; ++i) {
            if ((i & 4095) == 0)
                detail::CheckCancelled(context);
            if (tokens.IsNull(i) || terms.IsNull(i) ||
                position_values.IsNull(i))
                throw milvus::SegcoreError(
                    milvus::InvalidParameter,
                    "Avocet positioned tokens must not contain nulls");
        }
    }
}

// Shape/type errors are rejected before the backend can modify build state.
template <InvertedKey Key>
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

template <InvertedKey Key>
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
        if (!backends_.emplace(std::move(id), std::move(backend)).second)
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
        const auto* id = SelectedBackend(options);
        auto selected = Find(id ? *id : "default");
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

template <InvertedKey Key>
BackendRegistry<Key>&
Registry() {
    static BackendRegistry<Key> registry;
    return registry;
}

}  // namespace

template <InvertedKey Key>
InvertedIndexView<Key>::InvertedIndexView(
    std::shared_ptr<inverted::IndexImpl<Key>> owner,
    std::unique_ptr<inverted::ViewImpl<Key>> view,
    const milvus::OpContext* context)
    : owner_(std::move(owner)), view_(std::move(view)), context_(context) {
}

template <InvertedKey Key>
InvertedIndexView<Key>::~InvertedIndexView() = default;
template <InvertedKey Key>
InvertedIndexView<Key>::InvertedIndexView(InvertedIndexView&& other) noexcept
    : owner_(std::move(other.owner_)),
      view_(std::move(other.view_)),
      context_(std::exchange(other.context_, nullptr)) {
}
template <InvertedKey Key>
InvertedIndexView<Key>&
InvertedIndexView<Key>::operator=(InvertedIndexView&& other) noexcept {
    if (this != &other) {
        view_.reset();
        owner_ = std::move(other.owner_);
        view_ = std::move(other.view_);
        context_ = std::exchange(other.context_, nullptr);
    }
    return *this;
}

template <InvertedKey Key>
void
InvertedIndexView<Key>::Execute(const Query<Key>& query,
                                BitmapView output,
                                ResultMode mode) {
    if (!view_)
        InvalidState("Avocet index view has been moved from");
    detail::CheckCancelled(context_);
    view_->Execute(query, output, mode);
}

template <InvertedKey Key>
InvertedIndex<Key>::InvertedIndex(
    std::shared_ptr<inverted::IndexImpl<Key>> impl)
    : impl_(std::move(impl)) {
}

template <InvertedKey Key>
InvertedIndex<Key>::~InvertedIndex() = default;
template <InvertedKey Key>
int64_t
InvertedIndex<Key>::Count() const noexcept {
    return impl_->Count();
}

template <InvertedKey Key>
uint64_t
InvertedIndex<Key>::TermCount() const noexcept {
    return impl_->TermCount();
}

template <InvertedKey Key>
InvertedIndexView<Key>
InvertedIndex<Key>::CreateView(milvus::OpContext* context,
                               const Properties& search_options,
                               const QueryConfig& config) const {
    detail::CheckCancelled(context);
    auto view = impl_->CreateView(context, search_options, config);
    if (!view)
        InvalidState("Avocet backend returned a null index view");
    return InvertedIndexView<Key>(impl_, std::move(view), context);
}

template <InvertedKey Key>
InvertedIndexBuildResult<Key>::InvertedIndexBuildResult(
    std::unique_ptr<inverted::BuildResultImpl<Key>> impl)
    : impl_(std::move(impl)) {
    if (!impl_)
        InvalidState("Avocet backend returned a null build result");
}

template <InvertedKey Key>
InvertedIndexBuildResult<Key>::~InvertedIndexBuildResult() = default;
template <InvertedKey Key>
InvertedIndexBuildResult<Key>::InvertedIndexBuildResult(
    InvertedIndexBuildResult&&) noexcept = default;
template <InvertedKey Key>
InvertedIndexBuildResult<Key>&
InvertedIndexBuildResult<Key>::operator=(InvertedIndexBuildResult&&) noexcept =
    default;
template <InvertedKey Key>
size_t
InvertedIndexBuildResult<Key>::MemoryUsage() const noexcept {
    return impl_ ? impl_->MemoryUsage() : 0;
}

template <InvertedKey Key>
void
InvertedIndexBuildResult<Key>::WriteComponents(
    const ComponentWriter& writer, milvus::OpContext* context) const {
    if (!impl_)
        InvalidState("Avocet build result has already been consumed");
    if (!writer)
        throw milvus::SegcoreError(milvus::InvalidParameter,
                                   "Avocet component writer is empty");
    detail::CheckCancelled(context);
    impl_->WriteComponents(writer, context);
}

template <InvertedKey Key>
std::shared_ptr<InvertedIndex<Key>>
InvertedIndexBuildResult<Key>::IntoIndex(milvus::OpContext* context) && {
    if (!impl_)
        InvalidState("Avocet build result has already been consumed");
    detail::CheckCancelled(context);
    auto consumed = std::move(impl_);
    auto index = std::move(*consumed).IntoIndex(context);
    if (!index)
        InvalidState("Avocet backend returned a null index");
    return std::shared_ptr<InvertedIndex<Key>>(
        new InvertedIndex<Key>(std::move(index)));
}

template <InvertedKey Key>
InvertedIndexBuilder<Key>::InvertedIndexBuilder(const BuildSpec& spec,
                                                const Properties& build_options)
    : with_positions_(spec.with_positions) {
    if constexpr (!std::same_as<Key, Utf8>) {
        if (with_positions_)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Avocet positions require Utf8 keys");
    }
    const auto* id = SelectedBackend(build_options);
    impl_ = Registry<Key>()
                .Find(id ? *id : "default")
                ->CreateBuilder(spec, build_options);
    if (!impl_)
        InvalidState("Avocet backend returned a null builder");
}

template <InvertedKey Key>
InvertedIndexBuilder<Key>::~InvertedIndexBuilder() = default;
template <InvertedKey Key>
InvertedIndexBuilder<Key>::InvertedIndexBuilder(
    InvertedIndexBuilder&&) noexcept = default;
template <InvertedKey Key>
InvertedIndexBuilder<Key>&
InvertedIndexBuilder<Key>::operator=(InvertedIndexBuilder&&) noexcept = default;
template <InvertedKey Key>
void
InvertedIndexBuilder<Key>::AddRows(const arrow::Array& rows,
                                   milvus::OpContext* context) {
    if (!impl_)
        InvalidState("Avocet index builder has already been consumed");
    detail::CheckCancelled(context);
    ValidateRows<Key>(rows, with_positions_, context);
    detail::CheckCancelled(context);
    impl_->AddRows(rows, context);
}

template <InvertedKey Key>
InvertedIndexBuildResult<Key>
InvertedIndexBuilder<Key>::Finish(milvus::OpContext* context) && {
    if (!impl_)
        InvalidState("Avocet index builder has already been consumed");
    detail::CheckCancelled(context);
    auto consumed = std::move(impl_);
    return InvertedIndexBuildResult<Key>(std::move(*consumed).Finish(context));
}

template <InvertedKey Key>
void
ValidateInvertedIndexBackend(const InvertedIndexInfo& info,
                             const Properties& options) {
    (void)Registry<Key>().Find(info, options);
}

template <InvertedKey Key>
std::shared_ptr<InvertedIndex<Key>>
OpenInvertedIndex(ComponentSource source,
                  const LoadConfig& config,
                  milvus::OpContext* context) {
    detail::CheckCancelled(context);
    const auto* id = SelectedBackend(config.options);
    auto backend = Registry<Key>().Find(id ? *id : "default");
    const auto info = InspectInvertedIndex(source, context);
    CheckFormats(*backend, info);
    auto index = backend->Open(std::move(source), config, context);
    if (!index)
        InvalidState("Avocet backend returned a null index");
    return std::shared_ptr<InvertedIndex<Key>>(
        new InvertedIndex<Key>(std::move(index)));
}

template <InvertedKey Key>
folly::coro::Task<std::shared_ptr<InvertedIndex<Key>>>
OpenInvertedIndexAsync(ComponentSource source,
                       LoadConfig config,
                       milvus::OpContext* context) {
    detail::CheckCancelled(context);
    const auto* id = SelectedBackend(config.options);
    auto backend = Registry<Key>().Find(id ? *id : "default");
    const auto info = co_await InspectInvertedIndexAsync(source, context);
    CheckFormats(*backend, info);
    auto index = co_await backend->OpenAsync(
        std::move(source), std::move(config), context);
    if (!index)
        InvalidState("Avocet backend returned a null index");
    co_return std::shared_ptr<InvertedIndex<Key>>(
        new InvertedIndex<Key>(std::move(index)));
}

namespace inverted {

template <InvertedKey Key>
void
RegisterInvertedBackend(std::string id,
                        std::shared_ptr<const InvertedBackend<Key>> backend) {
    Registry<Key>().Register(std::move(id), std::move(backend));
}

}  // namespace inverted

#define AVOCET_INSTANTIATE_INDEX(Key)                                         \
    template void ValidateInvertedIndexBackend<Key>(const InvertedIndexInfo&, \
                                                    const Properties&);       \
    template class InvertedIndexView<Key>;                                    \
    template class InvertedIndex<Key>;                                        \
    template class InvertedIndexBuilder<Key>;                                 \
    template class InvertedIndexBuildResult<Key>;                             \
    template std::shared_ptr<InvertedIndex<Key>> OpenInvertedIndex<Key>(      \
        ComponentSource, const LoadConfig&, milvus::OpContext*);              \
    template folly::coro::Task<std::shared_ptr<InvertedIndex<Key>>>           \
    OpenInvertedIndexAsync<Key>(                                              \
        ComponentSource, LoadConfig, milvus::OpContext*);                     \
    template void inverted::RegisterInvertedBackend<Key>(                     \
        std::string, std::shared_ptr<const inverted::InvertedBackend<Key>>)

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
