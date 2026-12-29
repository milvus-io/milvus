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
#include "inverted/index_file.h"
#include "inverted/index_impl.h"
#include "row_validity.h"
#include "scalar_key.h"

namespace avocet {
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
InvertedIndexWriter<Key>::Impl::Impl(
    const Config& config, std::unique_ptr<inverted::Builder<Key>> encoder)
    : builder(std::move(encoder)),
      expected_rows(config.row_count),
      remaining_rows(expected_rows),
      with_positions(config.with_positions) {
    if (!builder)
        internal::InvalidState("Avocet backend returned a null builder");
    if (builder->row_count != remaining_rows ||
        builder->with_positions != with_positions)
        internal::InvalidState(
            "Avocet backend changed the requested row domain");
    if (config.store_validity)
        validity = std::make_unique<internal::RowValidity>(config.row_count);
}

template <ScalarKey Key>
InvertedIndexWriter<Key>::InvertedIndexWriter(
    std::unique_ptr<Impl> impl) noexcept
    : impl_(std::move(impl)) {
}

template <ScalarKey Key>
InvertedIndexWriter<Key>::~InvertedIndexWriter() = default;

template <ScalarKey Key>
bool
InvertedIndexWriter<Key>::IsUsable() const noexcept {
    return impl_->builder || impl_->built;
}

template <ScalarKey Key>
Result<void>
InvertedIndexWriter<Key>::AddRows(const arrow::Array& rows,
                                  milvus::OpContext* context) noexcept {
    return avocet::internal::Capture([&] {
        if (!impl_->builder)
            internal::InvalidState("Avocet writer is closed for input");
        internal::CheckCancelled(context);
        if (rows.length() < 0)
            throw milvus::SegcoreError(milvus::InvalidParameter,
                                       "Negative Avocet Arrow batch length");
        if (static_cast<uint64_t>(rows.length()) > impl_->remaining_rows)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet batch exceeds the declared document count");
        ValidateRows(rows,
                     internal::ArrowKeyType<Key>(),
                     impl_->with_positions,
                     context);
        internal::CheckCancelled(context);

        // A backend may have appended only a prefix when it throws.
        try {
            impl_->builder->AddRows(rows, context);
            if (impl_->validity)
                impl_->validity->Append(rows, impl_->remaining_rows);
            impl_->remaining_rows -= rows.length();
        } catch (...) {
            impl_->builder.reset();
            impl_->validity.reset();
            throw;
        }
    });
}

template <ScalarKey Key>
Result<void>
InvertedIndexWriter<Key>::Finish(milvus::OpContext* context) & noexcept {
    return avocet::internal::Capture([&] {
        if (!impl_->builder)
            internal::InvalidState("Avocet writer is closed for input");
        internal::CheckCancelled(context);
        if (impl_->remaining_rows != 0)
            throw milvus::SegcoreError(
                milvus::InvalidParameter,
                "Avocet build has not received the declared document count");

        // Consume the encoder only after preflight. A failed backend finish
        // releases the encoder and bitmap without publishing a partial build.
        auto builder = std::move(impl_->builder);
        auto validity = std::move(impl_->validity);
        auto built = std::move(*builder).Finish(context);
        if (!built)
            internal::InvalidState(
                "Avocet backend returned a null build result");
        impl_->validity = std::move(validity);
        impl_->built = std::move(built);
    });
}

template <ScalarKey Key>
void
InvertedIndexWriter<Key>::Impl::CheckFinished() const {
    if (!built)
        internal::InvalidState("Avocet writer has no finished build");
}

template <ScalarKey Key>
size_t
InvertedIndexWriter<Key>::MemoryUsage() const noexcept {
    if (!impl_->built)
        return 0;
    return impl_->built->PayloadBytes() +
           (impl_->validity ? impl_->validity->MemoryUsage() : 0);
}

template <ScalarKey Key>
Properties
InvertedIndexWriter<Key>::Impl::MakeMetadata(bool encrypted) const {
    const auto stats = built->Describe();
    const auto& info = stats.info;
    const bool positioned = info.position_format.has_value();
    if (!stats.Valid() || !inverted::AcceptsPositions<Key>(positioned) ||
        with_positions != positioned || info.row_count != expected_rows)
        internal::InvalidState("Invalid Avocet build metadata");
    Properties m{
        {"avocet.family", "inverted"},
        {"avocet.file", encrypted ? "encrypted.v1" : "plain.v1"},
        {"avocet.version", "1"},
        {"avocet.key", internal::KeyName<Key>()},
        {"avocet.rows", std::to_string(info.row_count)},
        {"avocet.validity", validity ? "true" : "false"},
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
void
InvertedIndexWriter<Key>::Impl::WriteComponents(
    const inverted::ComponentSink& sink, milvus::OpContext* context) const {
    if (validity) {
        internal::WriteComponent(
            sink,
            inverted::ComponentKind::Validity,
            [&](milvus::OutputStream& output) {
                internal::EncodeValidity(output, validity->View(), context);
            },
            context);
    }
    built->WritePayload(sink, context);
}

template <ScalarKey Key>
Result<WrittenIndex>
InvertedIndexWriter<Key>::WriteTo(milvus::OutputStream& output,
                                  milvus::OpContext* context,
                                  const FileKey* key) const noexcept {
    try {
        auto guard = impl_->BeginWrite(context);
        const auto bytes = inverted::WriteFile(
            output, context, key, [&](const inverted::ComponentSink& sink) {
                impl_->WriteComponents(sink, context);
            });
        // Numeric encoders only know their final sizes after serialization.
        auto metadata = impl_->MakeMetadata(key != nullptr);
        return WrittenIndex{bytes, key != nullptr, std::move(metadata)};
    } catch (...) {
        return avocet::internal::CurrentFailure();
    }
}

template <ScalarKey Key>
Result<WrittenDirectory>
InvertedIndexWriter<Key>::WriteTo(WriteDirectory& directory,
                                  milvus::OpContext* context) const noexcept {
    try {
        auto guard = impl_->BeginWrite(context);
        auto files = inverted::WriteFiles(
            directory, context, [&](const inverted::ComponentSink& sink) {
                impl_->WriteComponents(sink, context);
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
                                impl_->MakeMetadata(encrypted)};
    } catch (...) {
        return internal::CurrentFailure();
    }
}

template <ScalarKey Key>
Result<std::shared_ptr<InvertedIndex<Key>>>
InvertedIndexWriter<Key>::IntoIndex(milvus::OpContext* context) && noexcept {
    return avocet::internal::Capture([&] {
        impl_->CheckFinished();
        internal::CheckCancelled(context);
        if (impl_->writing.test())
            internal::InvalidState(
                "Cannot consume an Avocet build during serialization");
        auto built = std::move(impl_->built);
        auto validity = std::move(impl_->validity);
        return InvertedIndex<Key>::Impl::Wrap(
            std::move(*built).OpenBuilt(context),
            impl_->expected_rows,
            std::move(validity));
    });
}

#define AVOCET_INSTANTIATE_WRITER(Key) template class InvertedIndexWriter<Key>
AVOCET_FOR_EACH_SCALAR_KEY(AVOCET_INSTANTIATE_WRITER);
#undef AVOCET_INSTANTIATE_WRITER

}  // namespace avocet
