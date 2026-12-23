// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "avocet/inverted_index.h"
#include "row_validity.h"
#include "inverted/backend_registry.h"
#include "inverted/build_serializer.h"

#include <arrow/api.h>
#include <arrow/util/bitmap_ops.h>
#include <arrow/util/utf8.h>
#include <algorithm>
#include <array>
#include <utility>
#include <variant>

#include "avocet/cancellation.h"
#include "avocet/component_sink.h"
#include "avocet/storage/write_bytes.h"
#include "common/EasyAssert.h"

#include "capture.h"
#include "properties_convert.h"
#include "inverted/index_file.h"

namespace avocet {

namespace {

void
WriteValidity(const inverted::ComponentSink& sink,
              ValidityView validity,
              milvus::OpContext* context) {
    // The inverted validity component starts with a version tag and LE row count.
    std::array<uint8_t, 16> header{'A', 'V', 'V', 'A', 'L', 'I', 'D', 1};
    for (size_t i = 0; i < sizeof(uint64_t); ++i)
        header[8 + i] = static_cast<uint8_t>(validity.RowCount() >> (8 * i));
    internal::WriteComponent(
        sink,
        inverted::ComponentKind::Validity,
        [&](milvus::OutputStream& out) {
            internal::storage::WriteBytes(out, header, context);
            internal::storage::WriteBytes(out, validity.DenseBitmap(), context);
        },
        context);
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

template <ScalarKey Key>
constexpr bool
AcceptsPositions(bool positioned) noexcept {
    return !positioned || std::same_as<Key, Utf8>;
}

// Check family requirements before asking the selected backend about codecs.
template <ScalarKey Key>
void
CheckFormats(const inverted::Backend<Key>& backend,
             const inverted::IndexInfo& info) {
    if (!AcceptsPositions<Key>(info.position_format.has_value()) ||
        !backend.Supports(info))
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
ValidateNullCount(const arrow::Array& array, milvus::OpContext* context) {
    const auto count = array.data()->null_count.load();
    if (count == arrow::kUnknownNullCount || !array.null_bitmap())
        return;
    int64_t nulls = 0;
    for (int64_t i = 0; i < array.length();) {
        internal::CheckCancelled(context);
        const auto n = std::min<int64_t>(array.length() - i, 1 << 20);
        nulls += n - arrow::internal::CountSetBits(
                         array.null_bitmap_data(), array.offset() + i, n);
        i += n;
    }
    if (nulls != count)
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Invalid Avocet Arrow input: null count disagrees with bitmap");
}

// Validate() bounds the two endpoints. Check the intervening offsets before
// slicing a list or reading any variable-length value.
template <typename Array>
void
ValidateOffsets(const Array& values, milvus::OpContext* context) {
    if (values.length() == 0)
        return;
    auto previous = values.value_offset(0);
    const auto last = values.value_offset(values.length());
    for (int64_t i = 1; i < values.length(); ++i) {
        if ((i & 4095) == 0)
            internal::CheckCancelled(context);
        const auto offset = values.value_offset(i);
        if (offset < previous || offset > last)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Invalid Avocet Arrow input: offsets must be nondecreasing");
        previous = offset;
    }
}

// One LargeString can span gigabytes. Split only at UTF-8 code point
// boundaries and leave malformed sequences for Arrow to reject.
bool
ValidUtf8(std::string_view text, milvus::OpContext* context) {
    constexpr size_t chunk = 1 << 20;
    while (text.size() > chunk) {
        size_t end = chunk;
        while (end > chunk - 3 && (text[end] & 0xc0) == 0x80) --end;
        if (!arrow::util::ValidateUTF8(text.substr(0, end)))
            return false;
        text.remove_prefix(end);
        internal::CheckCancelled(context);
    }
    return arrow::util::ValidateUTF8(text);
}

template <typename Strings>
void
ValidateStrings(const Strings& values, milvus::OpContext* context) {
    ValidateOffsets(values, context);
    arrow::util::InitializeUTF8();
    for (int64_t i = 0; i < values.length(); ++i) {
        internal::CheckCancelled(context);
        if (values.IsValid(i) && !ValidUtf8(values.GetView(i), context))
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Invalid Avocet Arrow input: invalid UTF-8");
    }
}

void
ValidateFlat(const arrow::Array& values, milvus::OpContext* context) {
    if (!context || !context->cancellation_token.canBeCancelled() ||
        values.length() == 0)
        return CheckArrowInput(values.ValidateFull());

    // Keep Arrow's structural checks on the complete array. Only the linear
    // scans need cancellation points.
    CheckArrowInput(values.Validate());
    ValidateNullCount(values, context);
    switch (values.type_id()) {
        case arrow::Type::STRING:
            return ValidateStrings(
                static_cast<const arrow::StringArray&>(values), context);
        case arrow::Type::LARGE_STRING:
            return ValidateStrings(
                static_cast<const arrow::LargeStringArray&>(values), context);
        case arrow::Type::BINARY:
            return ValidateOffsets(
                static_cast<const arrow::BinaryArray&>(values), context);
        case arrow::Type::LARGE_BINARY:
            return ValidateOffsets(
                static_cast<const arrow::LargeBinaryArray&>(values), context);
        default:
            // The remaining supported types are fixed-width numbers and bool.
            return;
    }
}

template <ScalarKey Key>
void
ValidateKeys(const arrow::Array& values, milvus::OpContext* context) {
    if (!AcceptsKeyType<Key>(values.type_id()))
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet Arrow key type differs from writer key type");
    ValidateFlat(values, context);
}

// A List slice retains the complete child. Check buffer bounds and list offsets
// before taking a zero-copy child slice for the expensive validation.
template <ScalarKey Key, typename List>
void
ValidateListRows(const List& rows, bool positions, milvus::OpContext* context) {
    CheckArrowInput(rows.Validate());
    ValidateNullCount(rows, context);
    ValidateOffsets(rows, context);
    const int64_t first = rows.length() ? rows.value_offset(0) : 0;
    const int64_t last = rows.length() ? rows.value_offset(rows.length()) : 0;
    const auto& child = rows.values();
    const auto values = first == 0 && last == child->length()
                            ? child
                            : child->Slice(first, last - first);
    if (!positions) {
        ValidateKeys<Key>(*values, context);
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

    ValidateNullCount(tokens, context);
    // StructArray::ValidateFull() recurses into unsliced fields. field() returns
    // the field for the selected range, including the struct's own offset.
    const auto& terms = *tokens.field(0);
    const auto& position_values = *tokens.field(1);
    ValidateFlat(terms, context);
    ValidateFlat(position_values, context);
    internal::CheckCancelled(context);
    if (!tokens.data()->MayHaveNulls() && !terms.data()->MayHaveNulls() &&
        !position_values.data()->MayHaveNulls())
        return;

    for (int64_t row = 0; row < rows.length(); ++row) {
        if ((row & 4095) == 0)
            internal::CheckCancelled(context);
        if (rows.IsNull(row))
            continue;
        const int64_t begin = rows.value_offset(row) - first;
        const int64_t end = rows.value_offset(row + 1) - first;
        for (auto i = begin; i < end; ++i) {
            if ((i & 4095) == 0)
                internal::CheckCancelled(context);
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
        ValidateKeys<Key>(rows, context);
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
    return avocet::internal::Capture([&] { return Family(metadata); });
}

namespace inverted {

template <ScalarKey Key>
void
Writer<Key>::CheckFinished() const {
    if (!built_)
        InvalidState("Avocet writer has no finished build");
}

template <ScalarKey Key>
size_t
Writer<Key>::MemoryUsage() const noexcept {
    if (!built_)
        return 0;
    return built_->PayloadBytes() + (validity_ ? validity_->MemoryUsage() : 0);
}

template <ScalarKey Key>
ComponentStats
BuildResult<Key>::Describe() const {
    InvalidBackend("Avocet backend does not provide load metadata");
}

template <ScalarKey Key>
Properties
BuildSerializer<Key>::Metadata(bool encrypted) const {
    const auto stats = writer_.built_->Describe();
    const auto& info = stats.info;
    const bool positioned = info.position_format.has_value();
    if (!stats.Valid() || !AcceptsPositions<Key>(positioned) ||
        writer_.with_positions_ != positioned ||
        (writer_.validity_ &&
         writer_.validity_->View().RowCount() != info.row_count))
        InvalidState("Invalid Avocet build metadata");
    Properties m{
        {"avocet.family", "inverted"},
        {"avocet.file", encrypted ? "encrypted.v1" : "plain.v1"},
        {"avocet.version", "1"},
        {"avocet.key", KeyName<Key>()},
        {"avocet.rows", std::to_string(info.row_count)},
        {"avocet.validity", writer_.validity_ ? "true" : "false"},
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
BuildSerializer<Key>::BuildSerializer(const Writer<Key>& writer,
                                      milvus::OpContext* context)
    : writer_(writer), context_(context) {
    writer_.CheckFinished();
    internal::CheckCancelled(context);
    if (writer_.writing_.test_and_set())
        InvalidState("Avocet serialization is already in progress");
}

template <ScalarKey Key>
BuildSerializer<Key>::~BuildSerializer() {
    writer_.writing_.clear();
}

template <ScalarKey Key>
void
BuildSerializer<Key>::Write(const ComponentSink& sink) const {
    if (writer_.validity_)
        WriteValidity(sink, writer_.validity_->View(), context_);
    writer_.built_->WritePayload(sink, context_);
}

template <ScalarKey Key>
Result<WrittenIndex>
Writer<Key>::WriteTo(milvus::OutputStream& output,
                     milvus::OpContext* context,
                     const FileKey* key) const noexcept {
    try {
        BuildSerializer<Key> serializer(*this, context);
        const auto bytes =
            WriteFile(output, context, key, [&](const ComponentSink& sink) {
                serializer.Write(sink);
            });
        // Numeric encoders only know their final sizes after serialization.
        auto metadata = serializer.Metadata(key != nullptr);
        return WrittenIndex{bytes, key != nullptr, std::move(metadata)};
    } catch (...) {
        return avocet::internal::CurrentFailure();
    }
}

template <ScalarKey Key>
Result<std::shared_ptr<InvertedIndex<Key>>>
Writer<Key>::IntoIndex(milvus::OpContext* context) && noexcept {
    return avocet::internal::Capture([&] {
        CheckFinished();
        internal::CheckCancelled(context);
        if (writing_.test())
            InvalidState("Cannot consume an Avocet build during serialization");
        auto built = std::move(built_);
        auto validity = std::move(validity_);
        return InvertedIndex<Key>::AttachValidity(
            std::move(*built).OpenBuilt(context), std::move(validity));
    });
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
            std::string_view(KeyName<Key>()))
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
InvertedIndex<Key>::AttachValidity(
    std::shared_ptr<InvertedIndex<Key>> index,
    std::unique_ptr<avocet::internal::RowValidity> validity) {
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
            InvalidState("Avocet backend returned a null searcher");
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
        if (!AcceptsPositions<Key>(config.with_positions))
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Avocet positions require Utf8 keys");
        auto backend =
            inverted::Registry<Key>().Find(SelectedBackend(config.options));
        return std::make_unique<inverted::Writer<Key>>(
            config, backend->CreateBuilder(config));
    });
}

namespace inverted {

template <ScalarKey Key>
Writer<Key>::Writer(const BuildConfig& config,
                    std::unique_ptr<Builder<Key>> builder)
    : builder_(std::move(builder)),
      remaining_rows_(config.row_count),
      with_positions_(config.with_positions) {
    if (!builder_)
        InvalidState("Avocet backend returned a null builder");
    if (builder_->row_count != remaining_rows_ ||
        builder_->with_positions != with_positions_)
        InvalidState("Avocet backend changed the requested row domain");
    if (config.store_validity)
        validity_ = std::make_unique<internal::RowValidity>(config.row_count);
}

template <ScalarKey Key>
Writer<Key>::~Writer() = default;

template <ScalarKey Key>
Result<void>
Writer<Key>::AddRows(const arrow::Array& rows,
                     milvus::OpContext* context) noexcept {
    return avocet::internal::Capture([&] {
        if (!builder_)
            InvalidState("Avocet writer is closed for input");
        internal::CheckCancelled(context);
        if (rows.length() < 0)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Negative Avocet Arrow batch length");
        if (static_cast<uint64_t>(rows.length()) > remaining_rows_)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet batch exceeds the declared document count");
        CheckCpuBuffers(*rows.data());
        ValidateRows<Key>(rows, with_positions_, context);
        internal::CheckCancelled(context);

        // A backend may have appended only a prefix when it throws.
        try {
            builder_->AddRows(rows, context);
            if (validity_)
                validity_->Append(rows, remaining_rows_);
            remaining_rows_ -= rows.length();
        } catch (...) {
            builder_.reset();
            validity_.reset();
            throw;
        }
    });
}

template <ScalarKey Key>
Result<void>
Writer<Key>::Finish(milvus::OpContext* context) & noexcept {
    return avocet::internal::Capture([&] {
        if (!builder_)
            InvalidState("Avocet writer is closed for input");
        internal::CheckCancelled(context);
        if (remaining_rows_ != 0)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet build has not received the declared document count");

        // Consume the encoder only after preflight. A failed backend finish
        // releases the encoder and bitmap without publishing a partial build.
        auto builder = std::move(builder_);
        auto validity = std::move(validity_);
        auto built = std::move(*builder).Finish(context);
        if (!built)
            InvalidState("Avocet backend returned a null build result");
        validity_ = std::move(validity);
        built_ = std::move(built);
    });
}

}  // namespace inverted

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

        return AttachValidity(backend->Open(std::move(source), config, context),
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
        co_return AttachValidity(std::move(index), nullptr);
    } catch (...) {
        co_return avocet::internal::CurrentFailure();
    }
}

#define AVOCET_INSTANTIATE_INDEX(Key)                  \
    template class InvertedIndex<Key>;                 \
    template class InvertedIndexWriter<Key>;           \
    template class inverted::Writer<Key>;              \
    template class inverted::Backend<Key>;             \
    template class inverted::BuildResult<Key>;         \
    static_assert(IndexContract<InvertedIndex<Key>> && \
                  LoadableIndex<InvertedIndex<Key>>);  \
    template class inverted::BuildSerializer<Key>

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
