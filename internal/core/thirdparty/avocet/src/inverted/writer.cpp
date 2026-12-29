// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "inverted/writer.h"

#include <arrow/array.h>
#include <utility>

#include "avocet/cancellation.h"
#include "avocet/component.h"
#include "capture.h"
#include "common/EasyAssert.h"
#include "arrow_input.h"
#include "inverted/build_serializer.h"
#include "inverted/index_file.h"
#include "inverted/index_impl.h"
#include "row_validity.h"
#include "scalar_key.h"

namespace avocet::inverted {
namespace {

// Arrow validation itself may read offsets and validity bits. Check buffer
// metadata first, including the fields of List<Struct<term, position>>.
void
CheckInputTree(const arrow::ArrayData& data, unsigned depth = 0) {
    if (depth > 2 || data.dictionary)
        throw milvus::SegcoreError(milvus::InvalidParameter,
                                   "Unsupported Avocet Arrow input shape");
    internal::CheckCpuBuffers(data);
    for (const auto& child : data.child_data) {
        if (!child)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Missing Avocet Arrow child array");
        CheckInputTree(*child, depth + 1);
    }
}

template <typename List>
void
ValidateListRows(const List& rows,
                 arrow::Type::type key_type,
                 bool positions,
                 milvus::OpContext* context) {
    const auto [values, first] = internal::ValidateArrowList(rows, context);
    if (!positions) {
        internal::ValidateArrowValues(*values, key_type, context);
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
        !internal::MatchesArrowType(type.field(0)->type()->id(),
                                    arrow::Type::STRING) ||
        type.field(1)->type()->id() != arrow::Type::UINT32)
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet tokens require term: utf8 and position: uint32");

    internal::ValidateNullCount(tokens, context);
    // StructArray::ValidateFull() recurses into unsliced fields. field() returns
    // the field for the selected range, including the struct's own offset.
    const auto& terms = *tokens.field(0);
    const auto& position_values = *tokens.field(1);
    internal::ValidateArrowValues(terms, arrow::Type::STRING, context);
    internal::ValidateArrowValues(
        position_values, arrow::Type::UINT32, context);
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

void
ValidateRows(const arrow::Array& rows,
             arrow::Type::type key_type,
             bool positions,
             milvus::OpContext* context) {
    CheckInputTree(*rows.data());
    if (rows.type_id() == arrow::Type::LIST)
        ValidateListRows(static_cast<const arrow::ListArray&>(rows),
                         key_type,
                         positions,
                         context);
    else if (rows.type_id() == arrow::Type::LARGE_LIST)
        ValidateListRows(static_cast<const arrow::LargeListArray&>(rows),
                         key_type,
                         positions,
                         context);
    else if (positions)
        throw milvus::SegcoreError(
            milvus::InvalidParameter,
            "Avocet positions require a list of term/position structs");
    else
        internal::ValidateArrowValues(rows, key_type, context);
}

}  // namespace

template <ScalarKey Key>
Writer<Key>::Writer(const InvertedBuildConfig& config,
                    std::unique_ptr<Builder<Key>> builder)
    : builder_(std::move(builder)),
      expected_rows_(config.row_count),
      remaining_rows_(expected_rows_),
      with_positions_(config.with_positions) {
    if (!builder_)
        internal::InvalidState("Avocet backend returned a null builder");
    if (builder_->row_count != remaining_rows_ ||
        builder_->with_positions != with_positions_)
        internal::InvalidState(
            "Avocet backend changed the requested row domain");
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
            internal::InvalidState("Avocet writer is closed for input");
        internal::CheckCancelled(context);
        if (rows.length() < 0)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Negative Avocet Arrow batch length");
        if (static_cast<uint64_t>(rows.length()) > remaining_rows_)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet batch exceeds the declared document count");
        ValidateRows(
            rows, internal::ArrowKeyType<Key>(), with_positions_, context);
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
            internal::InvalidState("Avocet writer is closed for input");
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
            internal::InvalidState(
                "Avocet backend returned a null build result");
        validity_ = std::move(validity);
        built_ = std::move(built);
    });
}

template <ScalarKey Key>
void
Writer<Key>::CheckFinished() const {
    if (!built_)
        internal::InvalidState("Avocet writer has no finished build");
}

template <ScalarKey Key>
size_t
Writer<Key>::MemoryUsage() const noexcept {
    if (!built_)
        return 0;
    return built_->PayloadBytes() + (validity_ ? validity_->MemoryUsage() : 0);
}

template <ScalarKey Key>
Properties
BuildSerializer<Key>::Metadata(bool encrypted) const {
    const auto stats = writer_.built_->Describe();
    const auto& info = stats.info;
    const bool positioned = info.position_format.has_value();
    if (!stats.Valid() || !AcceptsPositions<Key>(positioned) ||
        writer_.with_positions_ != positioned ||
        info.row_count != writer_.expected_rows_)
        internal::InvalidState("Invalid Avocet build metadata");
    Properties m{
        {"avocet.family", "inverted"},
        {"avocet.file", encrypted ? "encrypted.v1" : "plain.v1"},
        {"avocet.version", "1"},
        {"avocet.key", internal::KeyName<Key>()},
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
        internal::InvalidState("Avocet serialization is already in progress");
}

template <ScalarKey Key>
BuildSerializer<Key>::~BuildSerializer() {
    writer_.writing_.clear();
}

template <ScalarKey Key>
void
BuildSerializer<Key>::Write(const ComponentSink& sink) const {
    if (writer_.validity_) {
        internal::WriteComponent(
            sink,
            ComponentKind::Validity,
            [&](milvus::OutputStream& output) {
                internal::EncodeValidity(
                    output, writer_.validity_->View(), context_);
            },
            context_);
    }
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
Result<WrittenDirectory>
Writer<Key>::WriteTo(WriteDirectory& directory,
                     milvus::OpContext* context) const noexcept {
    try {
        BuildSerializer<Key> serializer(*this, context);
        auto files =
            WriteFiles(directory, context, [&](const ComponentSink& sink) {
                serializer.Write(sink);
            });
        if (!files)
            return folly::makeUnexpected(std::move(files).error());
        internal::CheckCancelled(context);
        if (files->empty())
            internal::InvalidState("Avocet wrote an empty directory");
        // avocet.file describes the envelope shared by this publication.
        const bool encrypted = files->front().encrypted;
        for (const auto& file : *files) {
            if (file.encrypted != encrypted)
                internal::InvalidState("Inconsistent Avocet file envelopes");
        }
        return WrittenDirectory{std::move(*files),
                                serializer.Metadata(encrypted)};
    } catch (...) {
        return internal::CurrentFailure();
    }
}

template <ScalarKey Key>
Result<std::shared_ptr<InvertedIndex<Key>>>
Writer<Key>::IntoIndex(milvus::OpContext* context) && noexcept {
    return avocet::internal::Capture([&] {
        CheckFinished();
        internal::CheckCancelled(context);
        if (writing_.test())
            internal::InvalidState(
                "Cannot consume an Avocet build during serialization");
        auto built = std::move(built_);
        auto validity = std::move(validity_);
        return InvertedIndex<Key>::Impl::Wrap(
            std::move(*built).OpenBuilt(context),
            expected_rows_,
            std::move(validity));
    });
}

#define AVOCET_INSTANTIATE_WRITER(Key) \
    template class Writer<Key>;        \
    template class BuildSerializer<Key>

AVOCET_FOR_EACH_SCALAR_KEY(AVOCET_INSTANTIATE_WRITER);
#undef AVOCET_INSTANTIATE_WRITER

}  // namespace avocet::inverted
