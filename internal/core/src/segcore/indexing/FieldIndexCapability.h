// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

#include "common/JsonCastType.h"
#include "common/Types_fwd.h"
#include "index/contracts/query/ReaderCaps.h"

// Segment-level collection of index capabilities, readable without pinning.
// Keep a list of per-entry descriptors rather than OR-ing all caps: exactness
// and query interfaces must describe the same index the consumer will select.

namespace milvus::segcore {

// Distinguishes indexes identified before segment construction from
// segment-local registrations without borrowing one integer namespace for
// both. The variant preserves the complete signed pre-built index id and
// unsigned segment-local registration id ranges.
class IndexIdentity {
 public:
    enum class Kind : uint8_t {
        PreBuiltIndex,
        SegmentLocal,
    };

    static IndexIdentity
    PreBuiltIndex(int64_t index_id);

    static IndexIdentity
    SegmentLocal(uint64_t registration_id);

    Kind
    kind() const;

    // Segment-local IDs live in a separate unsigned namespace.
    const int64_t*
    prebuilt_id() const {
        return std::get_if<int64_t>(&value_);
    }

    bool
    operator==(const IndexIdentity& other) const;

    bool
    operator<(const IndexIdentity& other) const;

    // The persisted index id when this identity names a pre-built index.
    std::optional<int64_t>
    pre_built_id() const;

    // Renders the identity for logs: the pre-built index id, or "local:<n>"
    // for a segment-local registration.
    std::string
    ToString() const;

 private:
    explicit IndexIdentity(std::variant<int64_t, uint64_t> value);

    std::variant<int64_t, uint64_t> value_;

    friend struct IndexKeyHash;
};

// Addresses one index inside the segment's inventory. JSON path is capability
// metadata, not identity: an ordinary catalog index keeps its index id, a
// file-backed TextMatch index uses its build id, and a segment-built/interim
// index receives a segment-local registration id.
struct IndexKey {
    FieldId field_id;
    IndexIdentity identity;

    bool
    operator==(const IndexKey& other) const {
        return field_id == other.field_id && identity == other.identity;
    }
};

struct IndexKeyHash {
    size_t
    operator()(const IndexKey& key) const;
};

// Index category available without initializing a lazy entry.
enum class IndexKind : uint8_t {
    Scalar,
    Vector,
    Text,
    Ngram,
};

// PK lookup index type carried by DataCoord-set pk_indexed segments. The
// implementation is fixed to STL_SORT. UNKNOWN (0) is reserved: user scalar
// indexes on the PK field never carry it, so HasPkIndex stays false for them.
enum class PkIndexType : uint8_t {
    UNKNOWN = 0,
    STL_SORT = 1,
};

// Runtime parameters of one scalar index, grouped by family.
struct ScalarIndexRuntimeParams {
    struct Ngram {
        // 0 means metadata did not carry the bound; selection defers min_gram
        // gating to the reader's post-pin check and skips exact-window ranking.
        size_t min_gram{0};
        size_t max_gram{0};
    } ngram;

    struct FmIndex {
        int64_t sa_sample_rate{8};
        int64_t block_bytes{64};
    } fmindex;
};

// Resolved metadata for one index, used to select and validate its reader.
struct IndexCapabilityEntry {
    IndexKey key;

    // Empty for whole-field indexes. For a per-path JSON cast index this is
    // the selected path; it never substitutes for the stable inventory key.
    std::string json_path;

    // Normalized JSON_CAST_TYPE. This distinguishes, for example, DOUBLE from
    // ARRAY_DOUBLE even though both readers expose DOUBLE as their value type.
    // Non-JSON entries keep UNKNOWN.
    JsonCastType json_cast_type{JsonCastType::UNKNOWN};

    // "inverted" / "bitmap" / "sort" / "marisa" / "fmindex" / "bsi" /
    // "text" / "ngram" / "rtree" ... — the canonical registry key.
    std::string family;

    // The value type indexed by the reader. ARRAY uses its element type; a JSON
    // per-path index uses its cast target, not the parent field type.
    DataType value_type{DataType::NONE};

    // Metadata-derived caps must equal the opened reader's Caps(); the inventory
    // checks that invariant after pinning.
    index::ReaderCaps caps;

    // PK lookup index type. Copied through for eager entries so
    // RegistrationFromCapability preserves the DataCoord-declared fact.
    PkIndexType pk_index_type{PkIndexType::UNKNOWN};

    // Pre-pin runtime parameters (e.g. NGRAM min_gram) consulted by selection.
    ScalarIndexRuntimeParams params;

    // Missing or unsupported validity evidence for predicates, not EXISTS.
    bool incompatible_json_projection_validity{false};

    // True when a typed JSON projection applies a cast function (e.g.
    // STRING_TO_DOUBLE) that changes predicate semantics relative to plain
    // casts or JsonStats on the same path.
    bool has_json_cast_function{false};
};

struct StaticIndexCapability {
    std::string family;
    DataType value_type{DataType::NONE};
    index::ReaderCaps caps;
    // False for an index that is not open yet.
    bool incompatible_json_projection_validity{false};
};

struct CapabilityResolveOption {
    // Target JSON path when selecting for a JSON expression; unrelated lazy
    // typed JSON path entries stay cold instead of inspecting remote metadata.
    std::optional<std::string_view> json_path;
};

struct IndexRegistration {
    IndexKey key;
    IndexKind kind{IndexKind::Scalar};
    std::string json_path;
    JsonCastType json_cast_type{JsonCastType::UNKNOWN};
    // Meaningful only when the registration is the DataCoord-declared PK lookup
    // index; otherwise UNKNOWN.
    PkIndexType pk_index_type{PkIndexType::UNKNOWN};
    ScalarIndexRuntimeParams params;
    // Set for scalar indexes (eager or lazy) that can serve raw column values.
    bool has_raw_data{false};
    // Registered family key when known without opening the artifact (e.g.
    // "inverted", "sort", "bitmap", "hybrid").
    std::string family;
    bool has_json_cast_function{false};

    bool
    IsInterimVector() const {
        return kind == IndexKind::Vector &&
               key.identity.kind() == IndexIdentity::Kind::SegmentLocal;
    }
};

// Copies registration metadata and classifies the resolved family.
IndexRegistration
RegistrationFromCapability(const IndexCapabilityEntry& entry);

class FieldIndexCapability {
 public:
    explicit FieldIndexCapability(
        FieldId field_id, std::vector<IndexCapabilityEntry> entries = {});

    FieldId
    field_id() const {
        return field_id_;
    }

    bool
    empty() const {
        return entries_->empty();
    }

    const std::vector<IndexCapabilityEntry>&
    entries() const {
        return *entries_;
    }

    // Returns the exact entry, or null when `key` names another field or is not
    // registered. Copies of this capability share one immutable entry snapshot,
    // so the pointer remains valid while any copy retaining that snapshot lives.
    const IndexCapabilityEntry*
    Find(const IndexKey& key) const;

 private:
    FieldId field_id_;
    std::shared_ptr<const std::vector<IndexCapabilityEntry>> entries_;
};

// Capability equality for the inventory's post-pin consistency check.
bool
SameCaps(const index::ReaderCaps& a, const index::ReaderCaps& b);

}  // namespace milvus::segcore
