// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#include "engine/builtin_builder.h"
#include "posting/term_descriptor_codec.h"
#include "base/context.h"
#include "base/utf8.h"
#include "engine/built/int64_dictionary.h"
#include "engine/built/numeric_block_tree_dictionary.h"
#include "engine/built/byte_dictionary.h"
#include "build/numeric_build_input.h"
#include "build/byte_build_runs.h"
#include "build/byte_build_sort.h"

#include <algorithm>
#include <new>
#include <unordered_map>
#include <utility>
#include <vector>

namespace avocet {
namespace {
// These contracts are supplied by the host adapter, not user query contents.
[[noreturn]] void
InvalidState(const char* message) {
    throw milvus::SegcoreError(milvus::UnexpectedError, message);
}

template <class Key>
struct BuildRecords {
    explicit BuildRecords(const BuildSpec& spec)
        : read_policy(spec.read_policy),
          max_inline_bytes(spec.max_inline_dictionary_bytes) {
        if (spec.spill_input)
            runs =
                std::make_unique<detail::ByteBuildRuns>(spec.payload_directory,
                                                        sizeof(int64_t),
                                                        8,
                                                        spec.max_spill_bytes);
    }

    std::vector<detail::KeyDocument> records;
    std::unique_ptr<detail::ByteBuildRuns> runs;
    const ReadPolicy read_policy;
    const size_t max_inline_bytes;
};

template <ByteStringKey Key>
struct BuildRecords<Key> {
    explicit BuildRecords(const BuildSpec& spec)
        : max_block_bytes(spec.max_byte_block_bytes),
          max_inline_bytes(spec.max_inline_dictionary_bytes),
          with_positions(spec.with_positions),
          build_executor(spec.build_executor),
          build_concurrency(spec.build_concurrency),
          kind(spec.read_policy == ReadPolicy::Pinned
                   ? (spec.resident_byte_dictionary ==
                              ResidentByteDictionary::Fst
                          ? detail::DictionaryKind::Fst
                          : detail::DictionaryKind::BlockTree)
                   : detail::DictionaryKind::Sorted) {
        const size_t extra = with_positions ? 16 : 0;
        if (max_block_bytes < 33 + extra ||
            max_block_bytes > detail::kMaximumByteBlockBytes + extra * 512)
            InvalidState("Avocet byte dictionary block budget is invalid");

        if (spec.spill_input)
            runs = std::make_unique<detail::ByteBuildRuns>(
                spec.payload_directory,
                static_cast<uint32_t>(std::min<size_t>(
                    UINT32_MAX, max_block_bytes - KeyOverhead())),
                8,
                spec.max_spill_bytes);
    }

    std::vector<detail::ByteKeyOffsetDocument> records;
    std::vector<char> bytes;
    std::unique_ptr<detail::ByteBuildRuns> runs;
    const size_t max_block_bytes;
    const size_t max_inline_bytes;
    const bool with_positions;
    const std::shared_ptr<folly::Executor> build_executor;
    const size_t build_concurrency;
    const detail::DictionaryKind kind;

    size_t
    KeyOverhead() const noexcept {
        return 33 + (with_positions ? 16 : 0);
    }
};

// Only the first docID and whether a second exists affect descriptor size.
// Stop once the complete directory exceeds its budget; never materialize a large dictionary.
template <NumericKey Key>
bool
FitsInlineNumeric(std::span<const detail::KeyDocument> records,
                  size_t budget,
                  milvus::OpContext* context) {
    budget = std::min<uint64_t>(
        budget, uint64_t{UINT32_MAX} + detail::kDirectoryBaseHeaderBytes);
    size_t bytes = detail::kDirectoryBaseHeaderBytes;
    if (bytes > budget)
        return false;

    struct Seen {
        uint32_t first_document;
        bool multiple = false;
    };

    std::unordered_map<int64_t, Seen> terms;
    const auto single_bytes = sizeof(Key) + detail::DescriptorBytes(1);
    const auto multiple_extra =
        detail::DescriptorBytes(2) - detail::DescriptorBytes(1);
    terms.reserve(std::min(records.size(), (budget - bytes) / single_bytes));

    size_t visited = 0;
    for (const auto& record : records) {
        if (visited++ % 4096 == 0)
            detail::CheckCancelled(context);

        const auto existing = terms.find(record.key);
        if (existing == terms.end()) {
            if (single_bytes > budget - bytes)
                return false;
            terms.emplace(record.key, Seen{record.document});
            bytes += single_bytes;
        } else if (!existing->second.multiple &&
                   existing->second.first_document != record.document) {
            if (multiple_extra > budget - bytes)
                return false;
            existing->second.multiple = true;
            bytes += multiple_extra;
        }
    }
    detail::CheckCancelled(context);
    return true;
}

// A merged run is ordered, so inline sizing needs only the current term's state.
template <NumericKey Key>
bool
FitsInlineNumeric(detail::ByteBuildRuns& runs,
                  size_t budget,
                  milvus::OpContext* context) {
    budget = std::min<uint64_t>(
        budget, uint64_t{UINT32_MAX} + detail::kDirectoryBaseHeaderBytes);
    size_t bytes = detail::kDirectoryBaseHeaderBytes;
    if (bytes > budget)
        return false;

    std::optional<int64_t> previous;
    uint32_t first_document = 0;
    bool multiple = false;
    auto cursor = runs.Scan(context);
    while (const auto record = cursor.Next(context)) {
        const auto key = detail::DecodeNumericBuildKey(record->key);
        size_t added = 0;
        if (!previous || key != *previous) {
            added = sizeof(Key) + detail::DescriptorBytes(1);
            previous = key;
            first_document = record->document;
            multiple = false;
        } else if (!multiple && record->document != first_document) {
            added = detail::DescriptorBytes(2) - detail::DescriptorBytes(1);
            multiple = true;
        }

        if (added > budget - bytes)
            return false;
        bytes += added;
    }
    detail::CheckCancelled(context);
    return true;
}

template <class T>
size_t
AppendCapacity(const std::vector<T>& values, size_t count, bool geometric) {
    if (count > values.max_size() - values.size())
        throw milvus::SegcoreError(
            milvus::InsufficientResource,
            "Avocet build input exceeds buffer capacity");

    const auto required = values.size() + count;
    const auto capacity = values.capacity();
    if (required > capacity && geometric) {
        const auto growth = std::min(capacity, values.max_size() - capacity);
        return std::max(required, capacity + growth);
    }
    return std::max(required, capacity);
}

bool
FitsInputBudget(size_t limit,
                size_t old_records,
                size_t new_records,
                size_t old_bytes,
                size_t new_bytes) {
    if (old_bytes > limit || new_records > limit - old_bytes)
        return false;
    const auto remaining = limit - old_bytes - new_records;

    // Records grow first, then the byte arena: old buffers overlap separately.
    return (new_records == old_records || old_records <= remaining) &&
           (new_bytes == old_bytes || new_bytes <= remaining);
}
}  // namespace

namespace detail {
template <typename Key>
    requires EngineKey<Key>
struct BuiltinBuilder<Key>::Impl : BuildRecords<Key> {
    explicit Impl(const BuildSpec& spec)
        : BuildRecords<Key>(spec),
          document_count(spec.document_count),
          max_input_bytes(spec.max_input_bytes),
          payload_directory(spec.payload_directory) {
    }

    const uint64_t document_count;
    const size_t max_input_bytes;
    const std::string payload_directory;
    uint64_t documents_added{0};

    // Numeric staging is empty between batches; committed rows live in the run store.
    void
    SpillRecords(milvus::OpContext* context) requires NumericKey<Key> {
        if (this->records.empty())
            return;

        size_t comparisons = 0;
        std::sort(this->records.begin(),
                  this->records.end(),
                  [&](const auto& a, const auto& b) {
                      if (++comparisons % 4096 == 0)
                          detail::CheckCancelled(context);
                      return a.key < b.key ||
                             (a.key == b.key && a.document < b.document);
                  });
        this->runs->AppendSortedRun(this->records, context);
        this->records.clear();
    }

    // Roll back every run from this Add if allocation, sorting, writing or commit fails.
    void
    AddSpilled(const DocumentBatch<Key>& batch,
               milvus::OpContext* context) requires NumericKey<Key> {
        if (max_input_bytes < sizeof(detail::KeyDocument))
            throw milvus::SegcoreError(
                milvus::InsufficientResource,
                "Avocet numeric spill record exceeds input memory budget");
        try {
            auto transaction = this->runs->BeginBatch(context);
            const auto capacity =
                std::min(batch.keys.size(),
                         max_input_bytes / sizeof(detail::KeyDocument));
            if (this->records.capacity() < capacity) {
                // No staged rows survive a successful Add; release before growth to avoid overlap.
                std::vector<detail::KeyDocument>().swap(this->records);
                this->records.reserve(capacity);
            }

            for (size_t doc = 0; doc + 1 < batch.offsets.size(); ++doc) {
                if (doc % 4096 == 0)
                    detail::CheckCancelled(context);
                for (uint64_t index = batch.offsets[doc];
                     index < batch.offsets[doc + 1];
                     ++index) {
                    if (index % 4096 == 0)
                        detail::CheckCancelled(context);
                    if (this->records.size() == this->records.capacity())
                        SpillRecords(context);
                    this->records.push_back(
                        {detail::ToOrderKey(batch.keys[index]),
                         static_cast<uint32_t>(documents_added + doc)});
                }
            }
            SpillRecords(context);
            transaction.Commit(context);
        } catch (const std::bad_alloc&) {
            this->records.clear();
            throw milvus::SegcoreError(
                milvus::InsufficientResource,
                "Avocet spilled build input allocation failed");
        } catch (...) {
            this->records.clear();
            throw;
        }

        documents_added += batch.offsets.size() - 1;
    }

    // Borrow staging keys until the sorted run is fully written; caller owns rollback.
    void
    SpillRecords(milvus::OpContext* context) requires ByteStringKey<Key> {
        if (this->records.empty())
            return;

        detail::SortByteBuildRecords(
            std::span(this->records),
            [&](const auto& record) -> std::string_view {
                if (record.length == 0)
                    return {};
                return {this->bytes.data() + record.offset, record.length};
            },
            context,
            this->build_executor.get(),
            this->build_concurrency,
            document_count);
        this->runs->AppendSortedRun(this->records, this->bytes, context);
        this->records.clear();
        this->bytes.clear();
    }

    // One transaction owns all runs emitted by this already validated document batch.
    void
    AddSpilled(const DocumentBatch<Key>& batch,
               milvus::OpContext* context) requires ByteStringKey<Key> {
        try {
            auto transaction = this->runs->BeginBatch(context);

            for (size_t doc = 0; doc + 1 < batch.offsets.size(); ++doc) {
                if (doc % 4096 == 0)
                    detail::CheckCancelled(context);
                for (uint64_t index = batch.offsets[doc];
                     index < batch.offsets[doc + 1];
                     ++index) {
                    detail::CheckCancelled(context);
                    auto key = batch.keys[index];

                    size_t record_capacity = 0, byte_capacity = 0;
                    const auto plan = [&](bool geometric) {
                        record_capacity =
                            AppendCapacity(this->records, 1, geometric);
                        byte_capacity =
                            AppendCapacity(this->bytes, key.size(), geometric);
                        return FitsInputBudget(
                            max_input_bytes,
                            this->records.capacity() *
                                sizeof(detail::ByteKeyOffsetDocument),
                            record_capacity *
                                sizeof(detail::ByteKeyOffsetDocument),
                            this->bytes.capacity(),
                            byte_capacity);
                    };

                    if (!plan(true)) {
                        // Flush instead of repeated exact-size reallocations near the cap.
                        SpillRecords(context);
                        if (!plan(true) && !plan(false)) {
                            std::vector<detail::ByteKeyOffsetDocument>().swap(
                                this->records);
                            std::vector<char>().swap(this->bytes);
                            if (!plan(false))
                                InvalidState(
                                    "Avocet validated spill key exceeds "
                                    "staging budget");
                        }
                    }
                    this->records.reserve(record_capacity);
                    this->bytes.reserve(byte_capacity);
                    const auto offset = this->bytes.size();
                    const auto length = static_cast<uint32_t>(key.size());
                    while (!key.empty()) {
                        detail::CheckCancelled(context);
                        const auto count = std::min(key.size(), size_t{65536});
                        this->bytes.insert(this->bytes.end(),
                                           key.begin(),
                                           key.begin() + count);
                        key.remove_prefix(count);
                    }

                    uint32_t position = 0;
                    if constexpr (std::same_as<Key, Utf8>)
                        if (batch.positions)
                            position = (*batch.positions)[index];
                    this->records.push_back({.offset = offset,
                                             .length = length,
                                             .document = static_cast<uint32_t>(
                                                 documents_added + doc),
                                             .position = position});
                }
            }
            SpillRecords(context);
            transaction.Commit(context);
        } catch (const std::bad_alloc&) {
            this->records.clear();
            this->bytes.clear();
            throw milvus::SegcoreError(
                milvus::InsufficientResource,
                "Avocet spilled build input allocation failed");
        } catch (...) {
            this->records.clear();
            this->bytes.clear();
            throw;
        }

        documents_added += batch.offsets.size() - 1;
    }
};

template <typename Key>
    requires EngineKey<Key>
BuiltinBuilder<Key>::BuiltinBuilder(const BuildSpec& spec) {
    if constexpr (!std::same_as<Key, Utf8>) {
        if (spec.with_positions)
            InvalidState("Avocet token positions require Utf8 keys");
    }
    if (spec.read_policy != ReadPolicy::OnDemand &&
        spec.read_policy != ReadPolicy::Pinned)
        InvalidState("Avocet build mode is invalid");
    if (spec.resident_byte_dictionary != ResidentByteDictionary::BlockTree &&
        spec.resident_byte_dictionary != ResidentByteDictionary::Fst)
        InvalidState("Avocet Resident byte dictionary selection is invalid");
    if (spec.resident_byte_dictionary == ResidentByteDictionary::Fst &&
        (spec.read_policy != ReadPolicy::Pinned || !ByteStringKey<Key>))
        InvalidState("Avocet FST requires Resident Bytes/Utf8 keys");
    if (spec.spill_input) {
        if (spec.payload_directory.empty() || spec.max_input_bytes == SIZE_MAX)
            InvalidState(
                "Avocet input spilling requires a directory and finite input "
                "budget");
    }
    if (spec.document_count > (uint64_t{1} << 32)) {
        throw milvus::SegcoreError(milvus::Unsupported,
                                   "Avocet supports at most 2^32 documents");
    }

    impl_ = std::make_unique<Impl>(spec);
}

template <typename Key>
    requires EngineKey<Key>
BuiltinBuilder<Key>::~BuiltinBuilder() = default;
template <typename Key>
    requires EngineKey<Key>
BuiltinBuilder<Key>::BuiltinBuilder(BuiltinBuilder&&) noexcept = default;
template <typename Key>
    requires EngineKey<Key>
BuiltinBuilder<Key>&
BuiltinBuilder<Key>::operator=(BuiltinBuilder&&) noexcept = default;

template <typename Key>
    requires EngineKey<Key>
void
BuiltinBuilder<Key>::AddDocuments(const DocumentBatch<Key>& batch,
                                  milvus::OpContext* context) {
    if (!impl_) {
        InvalidState("Avocet builder has already been consumed");
    }
    detail::CheckCancelled(context);
    if constexpr (std::same_as<Key, Utf8>) {
        if (batch.positions.has_value() != impl_->with_positions ||
            (batch.positions && batch.positions->size() != batch.keys.size()))
            InvalidState(
                "Avocet token positions must match build capability and key "
                "count");
    }
    if (batch.offsets.empty() || batch.offsets.front() != 0 ||
        batch.offsets.back() != batch.keys.size()) {
        InvalidState("Avocet document offsets must cover the supplied keys");
    }

    const auto documents = batch.offsets.size() - 1;
    if (documents > impl_->document_count - impl_->documents_added) {
        InvalidState("Avocet batch exceeds the declared document count");
    }
    for (size_t i = 1; i < batch.offsets.size(); ++i) {
        if (i % 4096 == 0) {
            detail::CheckCancelled(context);
        }
        if (batch.offsets[i] < batch.offsets[i - 1]) {
            InvalidState("Avocet document offsets must be nondecreasing");
        }
    }
    if constexpr (NumericKey<Key>) {
        if (impl_->runs) {
            if (batch.keys.empty()) {
                detail::CheckCancelled(context);
                impl_->documents_added += documents;
            } else {
                impl_->AddSpilled(batch, context);
            }
            return;
        }
    }

    // Validate every byte key before appending so a rejected batch remains retryable.
    const auto previous_size = impl_->records.size();
    size_t append_bytes = 0;
    if constexpr (ByteStringKey<Key>) {
        size_t required = impl_->bytes.size();
        for (size_t i = 0; i < batch.keys.size(); ++i) {
            if (i % 4096 == 0)
                detail::CheckCancelled(context);
            const auto key = batch.keys[i];
            if (key.size() > UINT32_MAX ||
                key.size() > impl_->max_block_bytes - impl_->KeyOverhead())
                throw milvus::SegcoreError(
                    milvus::Unsupported,
                    "Avocet byte key exceeds the dictionary block budget");
            if (key.size() > impl_->bytes.max_size() - required)
                throw milvus::SegcoreError(
                    milvus::InsufficientResource,
                    "Avocet build input exceeds byte capacity");
            if constexpr (std::same_as<Key, Utf8>)
                detail::ValidateUtf8(key, milvus::UnexpectedError, context);
            if (impl_->runs &&
                (impl_->max_input_bytes <
                     sizeof(detail::ByteKeyOffsetDocument) ||
                 key.size() > impl_->max_input_bytes -
                                  sizeof(detail::ByteKeyOffsetDocument)))
                throw milvus::SegcoreError(
                    milvus::InsufficientResource,
                    "Avocet spill key exceeds input memory budget");
            required += key.size();
        }
        append_bytes = required - impl_->bytes.size();
        if (impl_->runs) {
            if (batch.keys.empty()) {
                detail::CheckCancelled(context);
                impl_->documents_added += documents;
            } else {
                impl_->AddSpilled(batch, context);
            }
            return;
        }
    }

    size_t record_capacity = 0, byte_capacity = 0;
    const auto plan = [&](bool geometric) {
        record_capacity =
            AppendCapacity(impl_->records, batch.keys.size(), geometric);
        size_t old_bytes = 0;
        if constexpr (ByteStringKey<Key>) {
            old_bytes = impl_->bytes.capacity();
            byte_capacity =
                AppendCapacity(impl_->bytes, append_bytes, geometric);
        }

        const auto record_bytes =
            sizeof(typename decltype(impl_->records)::value_type);
        return FitsInputBudget(impl_->max_input_bytes,
                               impl_->records.capacity() * record_bytes,
                               record_capacity * record_bytes,
                               old_bytes,
                               byte_capacity);
    };

    // Near the limit, omit spare capacity before rejecting a batch.
    if (!plan(true) && !plan(false))
        throw milvus::SegcoreError(milvus::InsufficientResource,
                                   "Avocet build input exceeds memory budget");
    try {
        impl_->records.reserve(record_capacity);
        if constexpr (ByteStringKey<Key>)
            impl_->bytes.reserve(byte_capacity);
    } catch (const std::bad_alloc&) {
        throw milvus::SegcoreError(milvus::InsufficientResource,
                                   "Avocet build input allocation failed");
    }
    try {
        for (size_t document = 0; document < documents; ++document) {
            if (document % 4096 == 0) {
                detail::CheckCancelled(context);
            }
            const auto id =
                static_cast<uint32_t>(impl_->documents_added + document);
            for (uint64_t key = batch.offsets[document];
                 key < batch.offsets[document + 1];
                 ++key) {
                if (key % 4096 == 0) {
                    detail::CheckCancelled(context);
                }
                if constexpr (NumericKey<Key>) {
                    impl_->records.push_back(
                        {detail::ToOrderKey(batch.keys[key]), id});
                } else {
                    auto bytes = batch.keys[key];
                    const auto start = impl_->bytes.size();
                    const auto length = static_cast<uint32_t>(bytes.size());
                    while (!bytes.empty()) {
                        detail::CheckCancelled(context);
                        const auto count =
                            std::min(bytes.size(), size_t{65536});
                        impl_->bytes.insert(impl_->bytes.end(),
                                            bytes.begin(),
                                            bytes.begin() + count);
                        bytes.remove_prefix(count);
                    }

                    uint32_t position = 0;
                    if constexpr (std::same_as<Key, Utf8>)
                        if (batch.positions)
                            position = (*batch.positions)[key];
                    impl_->records.push_back({.offset = start,
                                              .length = length,
                                              .document = id,
                                              .position = position});
                }
            }
        }
        detail::CheckCancelled(context);
    } catch (...) {
        impl_->records.resize(previous_size);
        if constexpr (ByteStringKey<Key>) {
            // The last committed record also marks the end of committed bytes.
            const auto end = previous_size == 0
                                 ? 0
                                 : impl_->records.back().offset +
                                       impl_->records.back().length;
            impl_->bytes.resize(end);
        }
        throw;
    }

    // Publish document IDs only after the entire batch has been appended.
    impl_->documents_added += documents;
}

template <typename Key>
    requires EngineKey<Key>
BuiltDictionary
BuiltinBuilder<Key>::Finish(milvus::OpContext* context) && {
    if (!impl_) {
        InvalidState("Avocet builder has already been consumed");
    }
    if (impl_->documents_added != impl_->document_count) {
        InvalidState(
            "Avocet build has not received the declared document count");
    }
    detail::CheckCancelled(context);

    // Validation is retryable; once encoding starts, Finish consumes the builder.
    auto state = std::move(impl_);
    if constexpr (NumericKey<Key>) {
        const auto finish = [&](auto&& input) -> BuiltDictionary {
            if (std::same_as<Key, bool> ||
                FitsInlineNumeric<Key>(
                    input, state->max_inline_bytes, context)) {
                auto dictionary = std::make_unique<detail::Int64Dictionary>(
                    std::forward<decltype(input)>(input),
                    state->document_count,
                    detail::KeyTypeFor<Key>(),
                    state->read_policy == ReadPolicy::Pinned
                        ? detail::DictionaryKind::InlineResident
                        : detail::DictionaryKind::Inline,
                    context,
                    state->payload_directory);
                detail::CheckCancelled(context);
                return BuiltDictionary(std::move(dictionary));
            }

            auto dictionary = std::make_unique<detail::Int64Dictionary>(
                std::forward<decltype(input)>(input),
                state->document_count,
                detail::KeyTypeFor<Key>(),
                state->read_policy == ReadPolicy::Pinned
                    ? detail::DictionaryKind::SortedResident
                    : detail::DictionaryKind::Sorted,
                context,
                state->payload_directory);
            detail::CheckCancelled(context);
            return BuiltDictionary(std::move(dictionary));
        };

        if (state->runs) {
            // Release staging before merge allocates its input windows.
            std::vector<detail::KeyDocument>().swap(state->records);
            state->runs->Merge(context);
            return finish(*state->runs);
        }
        return finish(std::move(state->records));
    } else {
        if (state->runs) {
            // The runs own all keys now; staging need not overlap with merge buffers.
            std::vector<detail::ByteKeyOffsetDocument>().swap(state->records);
            std::vector<char>().swap(state->bytes);
            state->runs->Merge(context);

            auto dictionary = std::make_unique<detail::ByteDictionary>(
                *state->runs,
                state->document_count,
                state->max_block_bytes,
                context,
                detail::ByteKeyTypeFor<Key>(),
                state->with_positions,
                state->kind,
                state->max_inline_bytes,
                state->payload_directory);
            detail::CheckCancelled(context);
            return BuiltDictionary(std::move(dictionary));
        }

        auto dictionary = std::make_unique<detail::ByteDictionary>(
            std::move(state->records),
            std::span<const char>(state->bytes),
            state->document_count,
            state->max_block_bytes,
            context,
            detail::ByteKeyTypeFor<Key>(),
            state->with_positions,
            state->kind,
            state->max_inline_bytes,
            state->payload_directory,
            state->build_executor.get(),
            state->build_concurrency);
        detail::CheckCancelled(context);
        return BuiltDictionary(std::move(dictionary));
    }
}

template class BuiltinBuilder<bool>;
template class BuiltinBuilder<int8_t>;
template class BuiltinBuilder<int16_t>;
template class BuiltinBuilder<int32_t>;
template class BuiltinBuilder<int64_t>;
template class BuiltinBuilder<double>;
template class BuiltinBuilder<float>;
template class BuiltinBuilder<Bytes>;
template class BuiltinBuilder<Utf8>;
}  // namespace detail
}  // namespace avocet
