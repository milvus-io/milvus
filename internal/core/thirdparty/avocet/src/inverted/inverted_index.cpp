// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/inverted_index.h"
#include "inverted/row_validity.h"
#include "avocet/inverted/backend.h"
#include "avocet/inverted/component_writer.h"

#include <arrow/api.h>
#include <arrow/util/bitmap_ops.h>
#include <mutex>
#include <unordered_map>
#include <utility>

#include "avocet/cancellation.h"
#include "common/EasyAssert.h"

#include "capture.h"
#include "properties_convert.h"
#include "inverted/index_file.h"
#include "folly/ScopeGuard.h"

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
        avocet::detail::ParseInteger<T>(Required(metadata, name));
    if (!value)
        InvalidMetadata();
    return *value;
}

IndexFamily
Family(const Properties& metadata) {
    if (Required(metadata, "avocet.family") != "inverted")
        InvalidBackend("Unsupported Avocet index family");
    return IndexFamily::Inverted;
}

template <ScalarKey Key>
constexpr const char*
KeyName() {
    if constexpr (std::same_as<Key, Utf8>)
        return "utf8";
    if constexpr (std::same_as<Key, Bytes>)
        return "bytes";
    if constexpr (std::same_as<Key, bool>)
        return "bool";
    if constexpr (std::same_as<Key, float>)
        return "float";
    if constexpr (std::same_as<Key, double>)
        return "double";
    if constexpr (std::same_as<Key, int8_t>)
        return "int8";
    if constexpr (std::same_as<Key, int16_t>)
        return "int16";
    if constexpr (std::same_as<Key, int32_t>)
        return "int32";
    return "int64";
}

bool
ValidStats(const ComponentStats& stats) {
    const auto& info = stats.info;
    const auto valid = [](const ComponentFormat& format) {
        return !format.id.empty() && format.version != 0;
    };
    return info.row_count <= (uint64_t{1} << 32) && stats.directory_bytes &&
           stats.directory_bytes <= INT64_MAX &&
           stats.dictionary_bytes <= INT64_MAX &&
           stats.posting_bytes <= INT64_MAX &&
           stats.position_bytes <= INT64_MAX && valid(info.dictionary_format) &&
           valid(info.posting_format) &&
           (info.position_format ? valid(*info.position_format)
                                 : stats.position_bytes == 0);
}

ComponentStats
ReadStats(const Properties& m) {
    Family(m);
    if (Required(m, "avocet.version") != "1")
        InvalidBackend("Unsupported Avocet metadata version");
    ComponentStats stats{{Number(m, "avocet.rows"),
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
        stats.info.position_format =
            ComponentFormat{Required(m, "avocet.position"),
                            Number<uint32_t>(m, "avocet.position_version")};
    if (!ValidStats(stats))
        InvalidMetadata();
    return stats;
}

void
CheckUsage(const LoadingResourceUsage& usage) {
    const auto check = [](int64_t resident, int64_t local, int64_t shared) {
        if (resident < 0 || local < 0 || shared < 0 ||
            local > INT64_MAX - resident ||
            shared > INT64_MAX - resident - local)
            InvalidState("Invalid Avocet backend resource estimate");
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
    return avocet::detail::Capture([&] { return Family(metadata); });
}

template <ScalarKey Key>
InvertedIndexBuildResult<Key>::InvertedIndexBuildResult() = default;

template <ScalarKey Key>
InvertedIndexBuildResult<Key>::InvertedIndexBuildResult(
    InvertedIndexBuildResult&& other) noexcept
    : validity_(std::move(other.validity_)),
      usable_(std::exchange(other.usable_, false)) {
}

template <ScalarKey Key>
InvertedIndexBuildResult<Key>::~InvertedIndexBuildResult() = default;

template <ScalarKey Key>
void
InvertedIndexBuildResult<Key>::CheckUsable() const {
    if (!usable_)
        InvalidState("Avocet build result has already been consumed");
}

template <ScalarKey Key>
size_t
InvertedIndexBuildResult<Key>::MemoryUsage() const noexcept {
    return usable_ ? PayloadBytes() + (validity_ ? validity_->MemoryUsage() : 0)
                   : 0;
}

template <ScalarKey Key>
ComponentStats
InvertedIndexBuildResult<Key>::Describe() const {
    InvalidBackend("Avocet backend does not provide load metadata");
}

template <ScalarKey Key>
Properties
InvertedIndexBuildResult<Key>::Metadata() const {
    CheckUsable();
    const auto stats = Describe();
    const auto& info = stats.info;
    if (!ValidStats(stats) ||
        (validity_ && validity_->View().RowCount() != info.row_count))
        InvalidState("Invalid Avocet build metadata");
    Properties m{
        {"avocet.family", "inverted"},
        {"avocet.version", "1"},
        {"avocet.key", KeyName<Key>()},
        {"avocet.rows", std::to_string(info.row_count)},
        {"avocet.validity", validity_ ? "true" : "false"},
        {"avocet.envelope_version", std::to_string(info.envelope_version)},
        {"avocet.directory_bytes", std::to_string(stats.directory_bytes)},
        {"avocet.dictionary", info.dictionary_format.id},
        {"avocet.dictionary_version",
         std::to_string(info.dictionary_format.version)},
        {"avocet.dictionary_bytes", std::to_string(stats.dictionary_bytes)},
        {"avocet.posting", info.posting_format.id},
        {"avocet.posting_version", std::to_string(info.posting_format.version)},
        {"avocet.posting_bytes", std::to_string(stats.posting_bytes)},
        {"avocet.position_bytes", std::to_string(stats.position_bytes)}};
    if (info.position_format) {
        m.emplace("avocet.position", info.position_format->id);
        m.emplace("avocet.position_version",
                  std::to_string(info.position_format->version));
    }
    return m;
}

template <ScalarKey Key>
auto
InvertedIndexBuildResult<Key>::BeginWrite(milvus::OpContext* context) const {
    CheckUsable();
    CheckCancelled(context);
    if (writing_.test_and_set())
        InvalidState("Avocet serialization is already in progress");
    return folly::makeGuard([this] { writing_.clear(); });
}

template <ScalarKey Key>
void
InvertedIndexBuildResult<Key>::WriteAll(const FileWriter& writer,
                                        milvus::OpContext* context) const {
    if (validity_)
        validity_->Write(writer, context);
    WritePayload(writer, context);
}

template <ScalarKey Key>
Result<WrittenIndex>
InvertedIndexBuildResult<Key>::WriteTo(milvus::OutputStream& output,
                                       milvus::OpContext* context,
                                       const FileKey* key) const noexcept {
    try {
        auto guard = BeginWrite(context);
        const auto bytes = inverted::detail::WriteFile(
            output, context, key, [&](const FileWriter& writer) {
                WriteAll(writer, context);
            });
        // Numeric encoders only know their final sizes after serialization.
        auto metadata = Metadata();
        metadata["avocet.file"] = key ? "encrypted.v1" : "plain.v1";
        return WrittenIndex{bytes, key != nullptr, std::move(metadata)};
    } catch (...) {
        return avocet::detail::CurrentFailure();
    }
}

namespace {
template <ScalarKey Key>
const InvertedIndexBuildResult<Key>&
InvertedBuild(const BuildResult<Key>& built) {
    auto* result = dynamic_cast<const InvertedIndexBuildResult<Key>*>(&built);
    if (!result)
        InvalidBackend("Avocet file adapter requires an inverted build");
    return *result;
}
}  // namespace

template <ScalarKey Key>
Result<Properties>
inverted::GetFileMetadata(const BuildResult<Key>& built) noexcept {
    return avocet::detail::Capture(
        [&] { return InvertedBuild(built).Metadata(); });
}

template <ScalarKey Key>
Result<void>
inverted::WriteFiles(const BuildResult<Key>& built,
                     const FileWriter& writer,
                     milvus::OpContext* context) noexcept {
    return avocet::detail::Capture([&] {
        const auto& result = InvertedBuild(built);
        auto guard = result.BeginWrite(context);
        if (!writer)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Avocet file writer is empty");
        result.WriteAll(writer, context);
    });
}

template <ScalarKey Key>
Result<std::shared_ptr<Index<Key>>>
InvertedIndexBuildResult<Key>::IntoIndex(
    milvus::OpContext* context) && noexcept {
    return avocet::detail::Capture([&]() -> std::shared_ptr<Index<Key>> {
        CheckUsable();
        CheckCancelled(context);
        if (writing_.test())
            InvalidState("Cannot consume an Avocet build during serialization");
        usable_ = false;
        auto validity = std::move(validity_);
        return inverted::detail::RowValidity::Attach(
            std::move(*this).OpenBuilt(context), std::move(validity));
    });
}

template <ScalarKey Key>
LoadingResourceUsage
inverted::InvertedBackend<Key>::EstimateResources(const ComponentStats&,
                                                  const LoadConfig&) const {
    InvalidBackend("Avocet backend does not estimate load resources");
}

template <ScalarKey Key>
Result<LoadingResourceUsage>
InvertedIndex<Key>::EstimateResources(const Properties& metadata,
                                      const LoadConfig& config) noexcept {
    return avocet::detail::Capture([&] {
        const auto stats = ReadStats(metadata);
        if (Required(metadata, "avocet.key") !=
            std::string_view(KeyName<Key>()))
            throw milvus::SegcoreError(milvus::ConfigInvalid,
                                       "Avocet load key type mismatch");
        const auto validity =
            avocet::detail::ParseBool(Required(metadata, "avocet.validity"));
        if (!validity)
            InvalidMetadata();
        auto backend = Registry<Key>().Find(SelectedBackend(config.options));
        CheckFormats(*backend, stats.info);
        auto usage = backend->EstimateResources(stats, config);
        CheckUsage(usage);
        if (auto file = metadata.find("avocet.file"); file != metadata.end()) {
            const auto extra = inverted::detail::FileOverhead(file->second);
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
        }
        if (*validity) {
            const auto bytes = sizeof(inverted::detail::RowValidity) +
                               inverted::detail::RowValidity::EncodedSize(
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
inverted::detail::RowValidity::Attach(
    std::shared_ptr<InvertedIndex<Key>> index,
    std::unique_ptr<inverted::detail::RowValidity> validity) {
    if (!index)
        InvalidState("Avocet backend returned a null index");
    if (validity) {
        if (!std::cmp_equal(validity->View().RowCount(), index->Count()))
            InvalidState("Avocet backend count disagrees with row validity");
        index->validity_ = std::move(validity);
    }
    return index;
}

template <ScalarKey Key>
std::optional<ValidityView>
InvertedIndex<Key>::Validity() const noexcept {
    if (!validity_)
        return std::nullopt;
    return validity_->View();
}

template <ScalarKey Key>
Result<std::unique_ptr<avocet::Searcher<Key>>>
InvertedIndex<Key>::CreateSearcher(milvus::OpContext* context,
                                   const SearchConfig& config) const noexcept {
    return avocet::detail::Capture(
        [&]() -> std::unique_ptr<avocet::Searcher<Key>> {
            CheckCancelled(context);
            auto searcher = DoCreateSearcher(context, config);
            if (!searcher)
                InvalidState("Avocet backend returned a null searcher");
            return searcher;
        });
}

template <ScalarKey Key>
Result<std::unique_ptr<InvertedIndexBuilder<Key>>>
InvertedIndexBuilder<Key>::Create(const BuildConfig& config) noexcept {
    return avocet::detail::Capture([&] {
        if constexpr (!std::same_as<Key, Utf8>) {
            if (config.with_positions)
                throw milvus::SegcoreError(
                    milvus::InvalidParameter,
                    "Avocet positions require Utf8 keys");
        }
        auto backend = Registry<Key>().Find(SelectedBackend(config.options));
        auto builder = backend->CreateBuilder(config);
        if (!builder)
            InvalidState("Avocet backend returned a null builder");
        if (builder->remaining_rows_ != config.row_count ||
            builder->with_positions_ != config.with_positions)
            InvalidState("Avocet backend changed the requested row domain");
        if (config.store_validity)
            builder->validity_ =
                std::make_unique<inverted::detail::RowValidity>(
                    config.row_count);
        return builder;
    });
}

template <ScalarKey Key>
InvertedIndexBuilder<Key>::InvertedIndexBuilder(uint64_t row_count,
                                                bool with_positions)
    : remaining_rows_(row_count), with_positions_(with_positions) {
}

template <ScalarKey Key>
InvertedIndexBuilder<Key>::~InvertedIndexBuilder() = default;

template <ScalarKey Key>
Result<void>
InvertedIndexBuilder<Key>::AddRows(const arrow::Array& rows,
                                   milvus::OpContext* context) noexcept {
    return avocet::detail::Capture([&] {
        if (!usable_)
            InvalidState("Avocet index builder has already been consumed");
        avocet::CheckCancelled(context);
        if (rows.length() < 0)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Negative Avocet Arrow batch length");
        if (static_cast<uint64_t>(rows.length()) > remaining_rows_)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet batch exceeds the declared document count");
        CheckCpuBuffers(*rows.data());
        ValidateRows<Key>(rows, with_positions_, context);
        avocet::CheckCancelled(context);

        // A backend may have appended only a prefix when it throws.
        try {
            DoAddRows(rows, context);
            if (validity_)
                validity_->Append(rows, remaining_rows_);
            remaining_rows_ -= rows.length();
        } catch (...) {
            usable_ = false;
            validity_.reset();
            throw;
        }
    });
}

template <ScalarKey Key>
Result<std::unique_ptr<BuildResult<Key>>>
InvertedIndexBuilder<Key>::Finish(milvus::OpContext* context) && noexcept {
    return avocet::detail::Capture([&]() -> std::unique_ptr<BuildResult<Key>> {
        if (!usable_)
            InvalidState("Avocet index builder has already been consumed");
        avocet::CheckCancelled(context);
        if (remaining_rows_ != 0)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet build has not received the declared document count");
        usable_ = false;
        auto validity = std::move(validity_);
        auto built = std::move(*this).DoFinish(context);
        if (!built)
            InvalidState("Avocet backend returned a null build result");
        built->validity_ = std::move(validity);
        return built;
    });
}

namespace {
Components
ResolveFiles(const FileReader& read, milvus::OpContext* context) {
    if (!read)
        throw milvus::SegcoreError(milvus::InvalidParameter,
                                   "Avocet file reader is empty");
    auto lookup = [&](ComponentKind kind) {
        CheckCancelled(context);
        return read(kComponentNames[static_cast<size_t>(kind)]);
    };
    auto require = [&](ComponentKind kind) {
        auto file = lookup(kind);
        if (!file)
            throw milvus::SegcoreError(
                milvus::DataFormatBroken,
                "Missing required Avocet file: " +
                    std::string(kComponentNames[static_cast<size_t>(kind)]));
        return std::move(*file);
    };
    return {require(ComponentKind::IndexDirectory),
            require(ComponentKind::Dictionary),
            require(ComponentKind::Postings),
            lookup(ComponentKind::Positions),
            lookup(ComponentKind::Validity)};
}

template <ScalarKey Key, class Input>
Result<std::shared_ptr<InvertedIndex<Key>>>
OpenImpl(Input&& input,
         const LoadConfig& config,
         milvus::OpContext* context) noexcept {
    return avocet::detail::Capture([&] {
        CheckCancelled(context);
        auto backend = Registry<Key>().Find(SelectedBackend(config.options));
        auto source = [&] {
            if constexpr (std::same_as<Input, IndexFile>)
                return inverted::detail::ReadFile(std::move(input), context);
            else
                return ResolveFiles(input, context);
        }();
        const auto info = inverted::detail::ReadInfo(source, context);
        CheckFormats(*backend, info);

        std::unique_ptr<inverted::detail::RowValidity> validity;
        return inverted::detail::RowValidity::Attach(
            backend->Open(std::move(source), config, context),
            std::move(validity));
    });
}

template <ScalarKey Key, class Input>
folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>
OpenAsyncImpl(Input input, LoadConfig config, milvus::OpContext* context) {
    try {
        const auto token = co_await folly::coro::co_current_cancellation_token;
        if (token.isCancellationRequested())
            avocet::detail::ThrowCancelled();
        CheckCancelled(context);
        auto backend = Registry<Key>().Find(SelectedBackend(config.options));
        Components source;
        if constexpr (std::same_as<Input, IndexFile>)
            source = co_await inverted::detail::ReadFileAsync(std::move(input),
                                                              context);
        else
            source = ResolveFiles(input, context);
        const auto info =
            co_await inverted::detail::ReadInfoAsync(source, context);
        CheckFormats(*backend, info);

        std::unique_ptr<inverted::detail::RowValidity> validity;
        auto index = co_await backend->OpenAsync(
            std::move(source), std::move(config), context);
        co_return inverted::detail::RowValidity::Attach(std::move(index),
                                                        std::move(validity));
    } catch (...) {
        co_return avocet::detail::CurrentFailure();
    }
}

}  // namespace

template <ScalarKey Key>
Result<std::shared_ptr<InvertedIndex<Key>>>
InvertedIndex<Key>::Open(Source source,
                         const LoadConfig& config,
                         milvus::OpContext* context) noexcept {
    return OpenImpl<Key>(std::move(source), config, context);
}

template <ScalarKey Key>
folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>
InvertedIndex<Key>::OpenAsync(Source source,
                              LoadConfig config,
                              milvus::OpContext* context) {
    return OpenAsyncImpl<Key>(std::move(source), std::move(config), context);
}

template <ScalarKey Key>
Result<std::shared_ptr<InvertedIndex<Key>>>
inverted::OpenFiles(const FileReader& read,
                    const LoadConfig& config,
                    milvus::OpContext* context) noexcept {
    return OpenImpl<Key>(read, config, context);
}

template <ScalarKey Key>
folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>
inverted::OpenFilesAsync(FileReader read,
                         LoadConfig config,
                         milvus::OpContext* context) {
    return OpenAsyncImpl<Key>(std::move(read), std::move(config), context);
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

#define AVOCET_INSTANTIATE_INDEX(Key)                                          \
    template class InvertedIndex<Key>;                                         \
    template class InvertedIndexBuilder<Key>;                                  \
    template class inverted::InvertedBackend<Key>;                             \
    template class InvertedIndexBuildResult<Key>;                              \
    static_assert(IndexContract<InvertedIndex<Key>, Key> &&                    \
                  LoadableIndex<InvertedIndex<Key>>);                          \
    template Result<Properties> inverted::GetFileMetadata<Key>(                \
        const BuildResult<Key>&) noexcept;                                     \
    template Result<void> inverted::WriteFiles<Key>(                           \
        const BuildResult<Key>&,                                               \
        const FileWriter&,                                                     \
        milvus::OpContext*) noexcept;                                          \
    template Result<std::shared_ptr<InvertedIndex<Key>>>                       \
    inverted::OpenFiles<Key>(                                                  \
        const FileReader&, const LoadConfig&, milvus::OpContext*) noexcept;    \
    template folly::coro::Task<Result<std::shared_ptr<InvertedIndex<Key>>>>    \
    inverted::OpenFilesAsync<Key>(FileReader, LoadConfig, milvus::OpContext*); \
    template Result<void> inverted::RegisterInvertedBackend<Key>(              \
        std::string,                                                           \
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
