// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <concepts>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <variant>
#include <unordered_map>

#include "avocet/bitmap.h"
#include "avocet/key.h"
#include "avocet/components.h"
#include "avocet/range.h"
#include "avocet/pattern.h"
#include "avocet/numeric_range.h"
#include "folly/coro/Task.h"

namespace milvus {
struct OpContext;
}

namespace folly {
class Executor;
}

namespace avocet {

// Complete build/load/search strings; backends own their keys and validation.
// Do not put credentials or resource owners in this map.
using Properties = std::unordered_map<std::string, std::string>;

/** @brief Component residency contract, independent of registered backend IDs.
 * Legacy files encode this choice; shared builders preserve those numeric tags.
 * A registered backend chooses its own policy and concrete readers.
 */
enum class ReadPolicy { Pinned = 0, OnDemand = 1 };
enum class ResidentByteDictionary { BlockTree, Fst };

/** @brief Owned component wire-format identity; versions start at one. */
struct ComponentFormat {
    std::string id;
    uint32_t version = 0;

    bool
    operator==(const ComponentFormat&) const = default;
};

struct InvertedIndexInfo {
    ReadPolicy read_policy;
    uint64_t document_count;
    ComponentFormat dictionary_format;
    ComponentFormat posting_format;
    // Absence means no positions, including for empty indexes.
    std::optional<ComponentFormat> position_format;
    // Zero identifies the legacy directory; positive versions use an envelope.
    uint32_t envelope_version = 0;
};

/** @brief Inspect persisted mode/count and component formats before resource admission.
 * Reads a bounded directory prefix (legacy: 68 bytes; envelope v1: 849), checks
 * source bounds and declared component lengths, and never registers cache cells.
 * The host's stream may read larger encrypted slices. Sources/context are borrowed
 * for this call. This does not validate whole-component CRCs or backend metadata/payload contents;
 * OpenInvertedIndex must still validate the index before it can serve queries.
 */
InvertedIndexInfo
InspectInvertedIndex(const ComponentSource& source, milvus::OpContext* context);

/** @brief Await the same bounded inspection without synchronous source reads.
 * Owns the sources until completion; context is borrowed until the task finishes.
 * Explicit and inherited cancellation drain issued I/O before releasing buffers.
 * Host cipher callbacks and header validation still execute synchronously.
 * This does not validate full component CRCs or open the engine.
 */
folly::coro::Task<InvertedIndexInfo>
InspectInvertedIndexAsync(ComponentSource source, milvus::OpContext* context);

/** @brief Runtime cache choices; never override the dictionary's built format.
 * The host configures the shared common cache Manager before Open. Each Prepare
 * with on-demand readers pins at most max_batch_bytes; a posting/header batch can remain pinned alongside
 * one group-data batch. IN, Range and Match also retain a dictionary batch. Metadata is
 * separate. Phrase retains posting headers/groups for each clause, plus position
 * headers/groups for the current common document. All loads share common's budget.
 * A null executor runs loads inline. A supplied shared executor must not need the
 * blocked caller's worker to make progress; InputStreams have the same restriction.
 */
struct LoadConfig {
    CacheBacking backing = CacheBacking::Memory;
    std::string local_directory;
    uint64_t max_batch_bytes = 8 * 1024 * 1024;

    // Nonzero cap on external posting descriptors retained by IN/Range/Match batches.
    uint64_t max_range_terms_per_batch = 4096;
    std::shared_ptr<folly::Executor> read_executor;

    // Resident only, after metadata discovery: cap all pinned component bytes, each rounded
    // to the backing page size.
    // Includes metadata; common still independently admits cache/backing resources.
    uint64_t max_resident_bytes = UINT64_MAX;

    // Resident dictionary binding/validation scratch; also admitted by common's
    // shared loading budget. Excludes cache administration and allocator overhead.
    size_t max_open_scratch_bytes = SIZE_MAX;

    // Optional host scheduling for LocalFile cache writes; Memory stays inline.
    LocalFileIO local_file_io;

    // Complete host parameters, owned through asynchronous open.
    Properties options;
};

/** @brief Per-View scratch admission, independent of persisted format/cache choices.
 * Charges result bitmap capacity, Match counters, Phrase plans/cursor arrays,
 * Prefix bounds, Contains tables and Fuzzy matchers/decoded query scalars,
 * direct Match key sorting and cached dictionary/posting batch arrays.
 * Other query temporaries and cache management remain uncharged; not a total-memory cap.
 * The default preserves unlimited scratch; hosts should supply their request limit.
 * Zero permits no charged allocation. Retained capacity stays charged until freed.
 * The PMR default resource captured at View creation must outlive the View.
 */
struct QueryConfig {
    size_t max_scratch_bytes = SIZE_MAX;
};

/** @brief Immutable build choice and document domain, including empty documents.
 * Built components support direct queries, writing and reopening.
 * The facade selects a backend by string options; it owns the component read policy.
 * Positioned Utf8 additionally supports multi-term Phrase queries.
 * Pinned readers retain reopened components; large byte dictionaries use the selected
 * BlockTree/FST layout and numeric dictionaries retain their existing layout.
 * Small dictionaries live in metadata.
 * Built dictionaries retain their build memory;
 * reopened components use the host cache through LoadConfig.
 */
struct BuildSpec {
    ReadPolicy read_policy;
    uint64_t document_count;

    // Encoded block cap for Bytes/Utf8; numeric dictionaries use their format's
    // own block limits. Inline dictionaries have no blocks.
    // Byte key-size checks against this cap also apply before inline selection.
    // Minimum 33 bytes, or 49 with positions, for the conservative raw planning bound.
    // Not total build memory. LoadConfig cannot repartition blocks.
    size_t max_byte_block_bytes = 1024 * 1024;

    // Utf8 only: persist token positions, including for empty indexes.
    bool with_positions = false;

    // Non-persisted input vector capacity budget, including old/new buffers during
    // growth. Excludes caller inputs, allocator overhead and all Finish allocations.
    // Zero allows only empty documents; the default preserves unlimited input.
    size_t max_input_bytes = SIZE_MAX;

    // Complete encoded directory budget, including its header. Above this
    // size, retain the mode's block layout. Zero disables non-bool inline dictionaries;
    // bool always uses its fixed inline layout.
    size_t max_inline_dictionary_bytes = 4096;

    // Non-persisted storage for accumulated postings/positions. Empty uses heap;
    // otherwise require an existing absolute local directory supporting O_TMPFILE.
    // The built result/index owns anonymous files and read-only mappings; the host owns
    // the directory. By default input/sorting stay in heap; spill_input changes that.
    // Per-term scratch and final dictionary heap are not bounded by this setting.
    // This is not a total build memory cap and does not register cache cells.
    std::string payload_directory;

    // Non-persisted Bytes/Utf8 sorting only. Retained through Finish, not by its result.
    // Concurrency includes the caller; only the remaining workers use the executor.
    // Null executor, 0/1 concurrency or a tracked executor caller runs serially.
    std::shared_ptr<folly::Executor> build_executor;
    size_t build_concurrency = 1;

    // Sort input chunks into anonymous runs, then merge at Finish.
    // Requires payload_directory and a finite max_input_bytes. That budget bounds
    // staging record/key capacities including reserve overlap, not the fixed run
    // I/O buffers, <=64KiB rollback copy, merge workspace or final dictionary.
    // Byte keys plus their staging record must fit; numeric records require 16 bytes.
    // Numeric growth releases its empty old staging buffer before allocating a larger one.
    // AddDocuments remains retryable.
    bool spill_input = false;

    // Run files only, including merge output and conservatively reserved failed
    // append tails. Excludes distinct-key/final payload files; not a disk reservation.
    uint64_t max_spill_bytes = UINT64_MAX;

    // Bytes/Utf8 Resident only. Small dictionaries may still select inline;
    // max_inline_dictionary_bytes=0 forces the chosen layout for comparisons.
    // Actual kind is persisted; load configuration cannot override it.
    ResidentByteDictionary resident_byte_dictionary =
        ResidentByteDictionary::BlockTree;
};

/** @brief Borrow flat keys and per-document offsets through AddDocuments.
 * offsets starts at zero, is nondecreasing and ends at keys.size(). Equal
 * adjacent offsets preserve empty-document coordinates. At least one offset
 * is required; {0} describes a batch with no documents.
 */
template <typename Key>
struct DocumentBatch {
    std::span<const KeyValue<Key>> keys;
    std::span<const uint64_t> offsets;
};

/** @brief Utf8 token positions correspond one-to-one with keys, per document.
 * Presence must match BuildSpec.with_positions, including empty batches. Positions
 * are uint32 (zero and UINT32_MAX are valid). Input order is unrestricted;
 * sorting during build retains duplicates. All spans are borrowed through AddDocuments.
 * Tokens are already analyzed; the engine performs no tokenization or normalization.
 */
template <>
struct DocumentBatch<Utf8> {
    std::span<const std::string_view> keys;
    std::span<const uint64_t> offsets;
    std::optional<std::span<const uint32_t>> positions;
};

template <typename Key>
struct In {
    std::span<const KeyValue<Key>> values;
};

/** @brief Match at least minimum_should_match already-analyzed query clauses.
 * Borrow terms through Execute. Duplicates count as separate clauses; duplicate
 * indexed keys never increase a clause's contribution. Zero means one, an empty
 * list matches nothing, and a threshold greater than terms.size() matches nothing.
 */
struct Match {
    std::span<const std::string_view> terms;
    uint32_t minimum_should_match{1};
};

/** @brief OR already-analyzed Utf8 terms; no tokenization or normalization.
 * Borrow terms through Execute. Full-term Unicode scalar edit distance is 0..2;
 * adjacent swaps cost one. Zero uses exact IN. An empty term list matches no documents;
 * a list containing an empty string can match indexed keys within the distance.
 */
struct Fuzzy {
    std::span<const std::string_view> terms;
    uint32_t max_edit_distance;
};

/** @brief Boolean phrase over already-analyzed Utf8 terms and their query offsets.
 * Borrow both spans through Execute; their lengths must match. A match assigns
 * distinct increasing positions to repeated terms (ordered by query offset), with
 * adjusted position span <= slop. Different terms may occupy the same position.
 * Empty/single-term queries use IN without requiring stored positions. Multi-term
 * queries require BuildSpec.with_positions, even on an empty index/candidate set.
 * No tokenization, normalization, scoring or phrase-frequency computation.
 */
struct Phrase {
    std::span<const std::string_view> terms;
    std::span<const uint32_t> offsets;
    uint32_t slop{0};
};

/** @brief Query values borrow their input through synchronous Execute. */
template <typename Key>
using Query = std::conditional_t<
    NumericKey<Key>,
    std::variant<In<Key>, Range<Key>, NumericRange>,
    std::conditional_t<
        std::same_as<Key, Utf8>,
        std::variant<In<Key>, Range<Key>, Pattern, Fuzzy, Match, Phrase>,
        std::variant<In<Key>, Range<Key>, Pattern, PrefixedUtf8Pattern>>>;

}  // namespace avocet
