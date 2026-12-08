// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
#include "engine/built/byte_dictionary.h"
#include "avocet/extension/fst_dictionary_builder.h"
#include "avocet/extension/term_payload_builder.h"
#include "posting/term_descriptor_codec.h"
#include "base/byte_codec.h"
#include "base/error.h"
#include "build/byte_build_input.h"
#include "build/byte_build_sort.h"
#include "storage/component_writer.h"
#include "base/context.h"
#include "base/utf8.h"
#include "posting/posting.h"
#include "posting/posting_list.h"
#include "position/document_positions.h"
#include <algorithm>
#include <array>

#include "engine/byte_query.h"

namespace avocet::detail {
ByteQueryExecutor::ByteQueryExecutor(const ByteDictionary& dictionary,
                                     milvus::OpContext* context,
                                     std::pmr::memory_resource* memory)
    : ByteQueryExecutor(dictionary.View(), context, memory) {
}

namespace {

void
ValidateBuildOptions(uint64_t documents,
                     size_t max_block_bytes,
                     milvus::OpContext* context,
                     ByteKeyType key_type,
                     bool with_positions,
                     DictionaryKind kind) {
    CheckCancelled(context);
    (void)NormalizePosting({}, documents);
    if (key_type != ByteKeyType::Bytes && key_type != ByteKeyType::Utf8)
        ThrowError(milvus::UnexpectedError, "Avocet byte key type is invalid");
    if (!IsSortedDictionary(kind) && kind != DictionaryKind::BlockTree &&
        kind != DictionaryKind::Fst)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte dictionary kind is invalid");
    if (kind != DictionaryKind::Sorted && with_positions &&
        key_type != ByteKeyType::Utf8)
        ThrowError(milvus::UnexpectedError,
                   "Avocet Resident byte positions require Utf8 keys");

    const size_t extra = with_positions ? 16 : 0;
    if ((IsSortedDictionary(kind) &&
         (max_block_bytes < 33 + extra ||
          max_block_bytes > kMaximumByteBlockBytes + extra * 512)) ||
        ((kind == DictionaryKind::BlockTree || kind == DictionaryKind::Fst) &&
         max_block_bytes < kBlockTreeBlockHeaderBytes))
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte dictionary block budget is invalid");
}

void
ValidateBuildKey(std::string_view key,
                 size_t max_block_bytes,
                 ByteKeyType key_type,
                 bool with_positions,
                 DictionaryKind kind,
                 milvus::OpContext* context) {
    const size_t extra = with_positions ? 16 : 0;
    if (key.size() > UINT32_MAX ||
        (IsSortedDictionary(kind) &&
         key.size() > max_block_bytes - 33 - extra) ||
        ((kind == DictionaryKind::BlockTree || kind == DictionaryKind::Fst) &&
         key.size() > max_block_bytes - kBlockTreeBlockHeaderBytes))
        ThrowError(milvus::Unsupported,
                   "Avocet byte key exceeds the dictionary block budget");
    if (key_type == ByteKeyType::Utf8)
        ValidateUtf8(key, milvus::UnexpectedError, context);
}
}  // namespace

ByteDictionary::ByteDictionary(std::vector<ByteKeyDocument> records,
                               uint64_t documents,
                               size_t max_block_bytes,
                               milvus::OpContext* context,
                               ByteKeyType key_type,
                               bool with_positions,
                               DictionaryKind kind,
                               size_t max_inline_bytes,
                               const std::string& payload_directory,
                               folly::Executor* build_executor,
                               size_t build_concurrency)
    : posting_bytes_(payload_directory, context),
      position_bytes_(with_positions ? payload_directory : std::string{},
                      context) {
    BuildRecords(
        std::move(records),
        [](const auto& record) { return record.key; },
        documents,
        max_block_bytes,
        context,
        key_type,
        with_positions,
        kind,
        max_inline_bytes,
        build_executor,
        build_concurrency,
        payload_directory);
}

ByteDictionary::ByteDictionary(std::vector<ByteKeyOffsetDocument> records,
                               std::span<const char> arena,
                               uint64_t documents,
                               size_t max_block_bytes,
                               milvus::OpContext* context,
                               ByteKeyType key_type,
                               bool with_positions,
                               DictionaryKind kind,
                               size_t max_inline_bytes,
                               const std::string& payload_directory,
                               folly::Executor* build_executor,
                               size_t build_concurrency)
    : posting_bytes_(payload_directory, context),
      position_bytes_(with_positions ? payload_directory : std::string{},
                      context) {
    CheckCancelled(context);
    for (size_t i = 0; i < records.size(); ++i) {
        if (i % 4096 == 0)
            CheckCancelled(context);
        const auto& record = records[i];
        if (record.offset > arena.size() ||
            record.length > arena.size() - record.offset)
            ThrowError(milvus::UnexpectedError,
                       "Avocet byte build key reference exceeds its arena");
    }

    BuildRecords(
        std::move(records),
        [arena](const auto& record) {
            return record.length == 0
                       ? std::string_view{}
                       : std::string_view{arena.data() + record.offset,
                                          record.length};
        },
        documents,
        max_block_bytes,
        context,
        key_type,
        with_positions,
        kind,
        max_inline_bytes,
        build_executor,
        build_concurrency,
        payload_directory);
}

ByteDictionary::ByteDictionary(ByteBuildRuns& records,
                               uint64_t documents,
                               size_t max_block_bytes,
                               milvus::OpContext* context,
                               ByteKeyType key_type,
                               bool with_positions,
                               DictionaryKind kind,
                               size_t max_inline_bytes,
                               const std::string& directory)
    : posting_bytes_(directory, context),
      position_bytes_(with_positions ? directory : std::string{}, context) {
    ValidateBuildOptions(
        documents, max_block_bytes, context, key_type, with_positions, kind);

    RunByteBuildInput input(
        records, directory, max_block_bytes, with_positions, context);
    BuildSortedInput(input,
                     documents,
                     max_block_bytes,
                     context,
                     key_type,
                     with_positions,
                     kind,
                     max_inline_bytes,
                     directory);
}

// Both input representations share validation, sorting, grouping and encoding.
template <class Record, class KeyOf>
void
ByteDictionary::BuildRecords(std::vector<Record> records,
                             KeyOf key_of,
                             uint64_t documents,
                             size_t max_block_bytes,
                             milvus::OpContext* context,
                             ByteKeyType key_type,
                             bool with_positions,
                             DictionaryKind kind,
                             size_t max_inline_bytes,
                             folly::Executor* build_executor,
                             size_t build_concurrency,
                             const std::string& payload_directory) {
    ValidateBuildOptions(
        documents, max_block_bytes, context, key_type, with_positions, kind);
    for (size_t i = 0; i < records.size(); ++i) {
        if (i % 4096 == 0)
            CheckCancelled(context);
        if (records[i].document >= documents)
            ThrowError(
                milvus::UnexpectedError,
                "Avocet byte builder produced an out-of-domain document");
        if (!with_positions && records[i].position != 0)
            ThrowError(milvus::UnexpectedError,
                       "Avocet unpositioned dictionary received a position");
        ValidateBuildKey(key_of(records[i]),
                         max_block_bytes,
                         key_type,
                         with_positions,
                         kind,
                         context);
    }

    // shortcut: vector entry points retain all input; use merged runs for budgeted builds.
    SortByteBuildRecords(std::span(records),
                         key_of,
                         context,
                         build_executor,
                         build_concurrency,
                         documents);

    MemoryByteBuildInput input(std::span<const Record>(records), key_of);
    BuildSortedInput(input,
                     documents,
                     max_block_bytes,
                     context,
                     key_type,
                     with_positions,
                     kind,
                     max_inline_bytes,
                     payload_directory);
}

// Planning and encoding share one implementation for memory and file-backed sorted input.
template <class Input>
void
ByteDictionary::BuildSortedInput(Input& input,
                                 uint64_t documents,
                                 size_t max_block_bytes,
                                 milvus::OpContext* context,
                                 ByteKeyType key_type,
                                 bool with_positions,
                                 DictionaryKind kind,
                                 size_t max_inline_bytes,
                                 const std::string& payload_directory) {
    auto& dictionary_bytes =
        std::get<std::vector<uint8_t>>(dictionary_storage_);
    const size_t extra = with_positions ? 16 : 0;
    const uint64_t inline_header =
        kDirectoryBaseHeaderBytes + (with_positions ? 8 : 0);
    const auto inline_limit =
        std::min<uint64_t>(max_inline_bytes, UINT32_MAX + inline_header);
    uint64_t inline_bytes = inline_header;
    bool fits_inline = inline_bytes <= inline_limit;
    bool oversized_term = false;
    size_t terms = 0, blocks = 0, planned_byte_limit = 0, block_terms = 0;
    uint64_t block_bytes = 14;
    std::array<std::string_view, 512> block_keys;
    size_t block_descriptor_bytes = 0;

    const auto plan_block = [&] {
        if (block_terms == 0)
            return;
        CheckCancelled(context);

        // Compact descriptors never exceed the legacy descriptor tail.
        const auto addition =
            PrefixByteKeysBuildSize(
                std::span(block_keys).first(block_terms), true, true) +
            2 * (block_terms + 1) + block_descriptor_bytes;
        if (addition > dictionary_bytes.max_size() - planned_byte_limit)
            ThrowError(milvus::InsufficientResource,
                       "Avocet byte dictionary exceeds buffer capacity");
        planned_byte_limit += static_cast<size_t>(addition);
        input.ResetPlanningKeys();
    };

    // Plan all terms before choosing inline storage; a late term can exceed its budget.
    input.ForEachTerm(
        false,
        context,
        [&](std::string_view key, const ByteBuildTermStats& stats, auto) {
            const auto df = stats.documents;
            if constexpr (!Input::kValidated) {
                if (stats.last_document >= documents)
                    ThrowError(milvus::UnexpectedError,
                               "Avocet byte builder produced an out-of-domain "
                               "document");
                if (!with_positions && stats.nonzero_position)
                    ThrowError(
                        milvus::UnexpectedError,
                        "Avocet unpositioned dictionary received a position");
                ValidateBuildKey(key,
                                 max_block_bytes,
                                 key_type,
                                 with_positions,
                                 kind,
                                 context);
            }

            input.RecordKey(key, stats, context);

            if (fits_inline) {
                const uint64_t cost =
                    4 + uint64_t{key.size()} + DescriptorBytes(df) + extra;
                if (cost > inline_limit - inline_bytes)
                    fits_inline = false;
                else
                    inline_bytes += cost;
            }

            if (IsSortedDictionary(kind)) {
                const uint64_t cost =
                    uint64_t{key.size()} + 6 + DescriptorBytes(df) + extra;
                oversized_term |= cost > max_block_bytes - 14;
                if (!oversized_term) {
                    const bool new_block = block_terms == 0 ||
                                           block_terms == 512 ||
                                           cost > max_block_bytes - block_bytes;
                    if (new_block) {
                        plan_block();
                        if (blocks == UINT32_MAX)
                            ThrowError(
                                milvus::Unsupported,
                                "Avocet byte dictionary has too many blocks");
                        ++blocks;
                        block_terms = 0;

                        block_bytes = 14;
                        block_descriptor_bytes = 0;
                    }
                    block_keys[block_terms] = input.PlanningKey(key, context);
                    block_descriptor_bytes += DescriptorBytes(df) + extra;
                    block_bytes += cost;
                    ++block_terms;
                }
            }
            ++terms;
        });

    if (fits_inline) {
        kind =
            (kind == DictionaryKind::BlockTree || kind == DictionaryKind::Fst ||
             kind == DictionaryKind::SortedResident)
                ? DictionaryKind::InlineResident
                : DictionaryKind::Inline;
        planned_byte_limit = blocks = 0;
    } else if (oversized_term) {
        ThrowError(milvus::Unsupported,
                   "Avocet byte term exceeds the dictionary block budget");
    } else {
        plan_block();
    }

    input.BeginEncoding(context);
    dictionary_bytes.reserve(planned_byte_limit);
    std::vector<ByteDictionaryBlock> directory_blocks;
    directory_blocks.reserve(blocks);
    std::vector<ByteTermDescriptor> pending;
    pending.reserve(
        fits_inline
            ? terms
            : (IsSortedDictionary(kind) ? std::min(terms, size_t{512}) : 0));
    std::vector<DictionaryTerm> tree_terms;
    if (kind == DictionaryKind::BlockTree || kind == DictionaryKind::Fst)
        tree_terms.reserve(terms);
    const auto position_size = [&]() -> std::optional<uint64_t> {
        return with_positions ? std::optional<uint64_t>(position_bytes_.Size())
                              : std::nullopt;
    };
    bool compact_descriptors = false, fixed_width_keys = false,
         narrow_offsets = false;

    const auto flush = [&] {
        if (pending.empty())
            return;
        CheckCancelled(context);
        const auto bytes = EncodeByteBlock(pending,
                                           documents,
                                           posting_bytes_.Size(),
                                           position_size(),
                                           true,
                                           true,
                                           true);
        compact_descriptors |=
            byte_codec::Read(bytes, PrefixByteKeysEncodedSize(bytes), 2) ==
            UINT16_MAX;
        const auto key_header =
            bytes[0] == 2 ? 8 + byte_codec::Read(bytes, 4, 4) : 0;
        fixed_width_keys |= bytes[key_header] == 3;
        narrow_offsets |= bytes[key_header] == 4;
        directory_blocks.push_back(
            {pending.front().key, {dictionary_bytes.size(), bytes.size()}});
        dictionary_bytes.insert(
            dictionary_bytes.end(), bytes.begin(), bytes.end());
        pending.clear();
        block_bytes = 14;
    };

    block_bytes = 14;

    extension::TermPayloadBuilder<Input> payload_builder;
    // Encode payloads first so each dictionary descriptor can reference final byte ranges.
    input.ForEachTerm(
        true,
        context,
        [&](std::string_view current_key,
            const ByteBuildTermStats& stats,
            auto visit) {
            if constexpr (!Input::kValidated)
                if (stats.last_document >= documents)
                    ThrowError(
                        milvus::DataFormatBroken,
                        "Avocet temporary term statistics exceed the document "
                        "domain");

            const auto key = input.KeepKey(current_key, context);
            const auto df = stats.documents;
            const auto payload = payload_builder.Append(input,
                                                        key,
                                                        stats,
                                                        visit,
                                                        posting_bytes_,
                                                        position_bytes_,
                                                        with_positions,
                                                        context);

            ByteTermDescriptor term{
                key, df, stats.first_document, stats.last_document, {0, 0}};
            const uint64_t cost = uint64_t{key.size()} + 6 +
                                  DescriptorBytes(term.document_frequency) +
                                  extra;
            if (IsSortedDictionary(kind) &&
                (pending.size() == 512 || cost > max_block_bytes - block_bytes))
                flush();
            term.positions = payload.positions;
            if (df > 1)
                term.posting = payload.posting;

            if (IsSortedDictionary(kind) || fits_inline) {
                pending.push_back(term);
                block_bytes += cost;
            } else {
                tree_terms.push_back(
                    {key,
                     {term.document_frequency,
                      payload.posting.offset,
                      term.document_frequency == 1
                          ? std::optional(term.min_docid)
                          : std::nullopt,
                      term.positions ? std::optional(term.positions->offset)
                                     : std::nullopt}});
            }
        });

    input.EndEncoding();

    // Finalize payload backing before the dictionary view borrows its bytes.
    posting_bytes_.Seal(context);
    position_bytes_.Seal(context);

    if (fits_inline) {
        directory_bytes_ = EncodeInlineByteDirectory(pending,
                                                     documents,
                                                     posting_bytes_.Size(),
                                                     key_type,
                                                     kind,
                                                     position_size(),
                                                     context);
        if (directory_bytes_.size() != inline_bytes)
            ThrowError(milvus::UnexpectedError,
                       "Avocet inline byte plan disagrees with encoding");

        view_.emplace(directory_bytes_,
                      dictionary_bytes,
                      posting_bytes_.Bytes(),
                      with_positions ? std::optional(position_bytes_.Bytes())
                                     : std::nullopt,
                      key_type,
                      context);
        return;
    }

    if (kind == DictionaryKind::Fst) {
        auto& payload = dictionary_storage_.emplace<BuildPayload>(
            payload_directory, context);
        const auto fst = extension::AppendFstDictionary(
            payload,
            tree_terms,
            {documents, posting_bytes_.Size(), position_size()},
            context);
        payload.Seal(context);
        directory_bytes_ = EncodeFstDirectory({documents,
                                               terms,
                                               fst.bytes.length,
                                               posting_bytes_.Size(),
                                               fst.metadata_bytes,
                                               key_type,
                                               position_size()},
                                              context);

        view_.emplace(directory_bytes_,
                      payload.Bytes(),
                      posting_bytes_.Bytes(),
                      with_positions ? std::optional(position_bytes_.Bytes())
                                     : std::nullopt,
                      key_type,
                      context);
        return;
    }

    if (kind == DictionaryKind::BlockTree) {
        auto tree =
            BuildBlockTree(tree_terms,
                           {documents, posting_bytes_.Size(), position_size()},
                           context,
                           std::pmr::get_default_resource(),
                           max_block_bytes);
        directory_bytes_ = EncodeBlockTreeDirectory({documents,
                                                     terms,
                                                     tree.bytes.size(),
                                                     posting_bytes_.Size(),
                                                     tree.terms_index,
                                                     key_type,
                                                     position_size()},
                                                    context);
        dictionary_bytes = std::move(tree.bytes);

        view_.emplace(directory_bytes_,
                      dictionary_bytes,
                      posting_bytes_.Bytes(),
                      with_positions ? std::optional(position_bytes_.Bytes())
                                     : std::nullopt,
                      key_type,
                      context);
        return;
    }
    flush();
    if (dictionary_bytes.size() > planned_byte_limit ||
        directory_blocks.size() != blocks)
        ThrowError(milvus::UnexpectedError,
                   "Avocet byte dictionary block plan disagrees with encoding");

    directory_bytes_ = EncodeByteDirectory({documents,
                                            terms,
                                            dictionary_bytes.size(),
                                            posting_bytes_.Size(),
                                            directory_blocks,
                                            key_type,
                                            position_size(),
                                            kind,
                                            compact_descriptors,
                                            fixed_width_keys,
                                            narrow_offsets},
                                           context);

    view_.emplace(
        directory_bytes_,
        dictionary_bytes,
        posting_bytes_.Bytes(),
        with_positions ? std::optional(position_bytes_.Bytes()) : std::nullopt,
        key_type,
        context);
}

ByteKeyType
ByteDictionary::KeyType() const noexcept {
    return view_->KeyType();
}

uint64_t
ByteDictionary::DocumentCount() const noexcept {
    return view_->DocumentCount();
}

bool
ByteDictionary::HasPositions() const noexcept {
    return view_->HasPositions();
}

uint64_t
ByteDictionary::TermCount() const noexcept {
    return view_->TermCount();
}

std::span<const uint8_t>
ByteDictionary::DirectoryData() const noexcept {
    return directory_bytes_;
}

// Account for vector capacity or all mapped payload pages, matching the owner.
size_t
ByteDictionary::DictionaryMemoryUsage() const noexcept {
    if (const auto* bytes =
            std::get_if<std::vector<uint8_t>>(&dictionary_storage_))
        return bytes->capacity();
    return std::get<BuildPayload>(dictionary_storage_).MemoryUsage();
}

std::span<const uint8_t>
ByteDictionary::DictionaryData() const noexcept {
    if (const auto* bytes =
            std::get_if<std::vector<uint8_t>>(&dictionary_storage_))
        return *bytes;
    return std::get<BuildPayload>(dictionary_storage_).Bytes();
}

std::span<const uint8_t>
ByteDictionary::PostingData() const noexcept {
    return posting_bytes_.Bytes();
}

std::span<const uint8_t>
ByteDictionary::PositionData() const noexcept {
    return position_bytes_.Bytes();
}

std::optional<ByteTermDescriptor>
ByteDictionary::Find(std::string_view key, milvus::OpContext* context) const {
    return view_->Find(key, context);
}

ByteDictionary::RangeCursor
ByteDictionary::Select(const avocet::Range<std::string_view>& range,
                       milvus::OpContext* context,
                       std::pmr::memory_resource* scratch) const {
    return view_->Select(range, context, scratch);
}

void
ByteDictionary::WriteComponents(ComponentSink& sink,
                                milvus::OpContext* context) const {
    ValidateComponentSink(sink, HasPositions());
    WriteComponents(ComponentSinkWriter(sink), context);
}

void
ByteDictionary::WriteComponents(const ComponentWriter& writer,
                                milvus::OpContext* context) const {
    if (HasPositions())
        WriteComponent(
            writer,
            ComponentKind::Positions,
            [&](milvus::OutputStream& output) {
                WriteBytes(output, PositionData(), context);
            },
            context);

    WriteComponent(
        writer,
        ComponentKind::Postings,
        [&](milvus::OutputStream& output) {
            WriteBytes(output, PostingData(), context);
        },
        context);

    WriteComponent(
        writer,
        ComponentKind::Dictionary,
        [&](milvus::OutputStream& output) {
            WriteBytes(output, DictionaryData(), context);
        },
        context);

    WriteComponent(
        writer,
        ComponentKind::IndexDirectory,
        [&](milvus::OutputStream& output) {
            WriteBytes(output, DirectoryData(), context);
        },
        context);
}
}  // namespace avocet::detail
