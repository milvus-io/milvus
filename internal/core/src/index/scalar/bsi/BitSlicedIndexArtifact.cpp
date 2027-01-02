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

#include "index/scalar/bsi/BitSlicedIndexArtifact.h"

#include <algorithm>
#include <any>
#include <bit>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "common/EasyAssert.h"
#include "index/IndexLoadPlan.h"
#include "index/PackedIndexLoad.h"
#include "nlohmann/json.hpp"
#include "storage/IndexEntryFormat.h"
#include "storage/IndexEntryTarget.h"
#include "storage/IndexEntryWriter.h"
#include "storage/artifact/FileSink.h"

namespace milvus::index {

namespace bsi_format {

std::string
SliceEntryName(size_t index) {
    AssertInfo(
        index < 100, "bit-sliced index slice {} has no entry name", index);
    std::string name(kSlicePrefix);
    name.push_back(static_cast<char>('0' + index / 10));
    name.push_back(static_cast<char>('0' + index % 10));
    return name;
}

}  // namespace bsi_format

namespace {

using Word = uint64_t;
constexpr size_t kBsiArtifactWordBits = 64;
constexpr size_t kWordBytes = sizeof(Word);
static_assert(sizeof(size_t) >= sizeof(uint64_t),
              "persisted row counts must fit in size_t");
// Bitmap words are written and read as they are in memory.
static_assert(std::endian::native == std::endian::little,
              "the bit-sliced index layout is little-endian");

// Words needed for `rows` bits; rows <= BitSlicedIndex<T>::kMaxRows.
constexpr uint64_t
WordsFor(uint64_t rows) {
    return (rows + kBsiArtifactWordBits - 1) / kBsiArtifactWordBits;
}

// ---------------------------------------------------------------------------
// Metadata. Every key must be present and hold a JSON integer; anything else
// is a corrupt artifact. A value of the wrong range is reported by the caller
// with the meaning of the key.
// ---------------------------------------------------------------------------

const nlohmann::json&
RequireMeta(const nlohmann::json& metadata, std::string_view key) {
    const auto it = metadata.find(key);
    if (it == metadata.end()) {
        ThrowInfo(
            DataFormatBroken, "bit-sliced index metadata is missing {}", key);
    }
    return *it;
}

uint64_t
ReadUnsignedMeta(const nlohmann::json& metadata, std::string_view key) {
    const auto& value = RequireMeta(metadata, key);
    if (value.is_number_unsigned()) {
        return value.get<uint64_t>();
    }
    if (value.is_number_integer() && value.get<int64_t>() >= 0) {
        return static_cast<uint64_t>(value.get<int64_t>());
    }
    ThrowInfo(DataFormatBroken,
              "bit-sliced index metadata {} is not a non-negative integer: {}",
              key,
              value.dump());
}

int64_t
ReadSignedMeta(const nlohmann::json& metadata, std::string_view key) {
    const auto& value = RequireMeta(metadata, key);
    if (value.is_number_unsigned()) {
        const auto unsigned_value = value.get<uint64_t>();
        if (unsigned_value >
            static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
            ThrowInfo(DataFormatBroken,
                      "bit-sliced index metadata {} exceeds int64: {}",
                      key,
                      unsigned_value);
        }
        return static_cast<int64_t>(unsigned_value);
    }
    if (value.is_number_integer()) {
        return value.get<int64_t>();
    }
    ThrowInfo(DataFormatBroken,
              "bit-sliced index metadata {} is not an integer: {}",
              key,
              value.dump());
}

// The shape of the persisted index, as the metadata declares it and after
// every check that needs no payload.
template <BitSlicedIndexValue T>
struct Shape {
    size_t num_rows;
    uint32_t slice_count;
    T min;
    T max;
};

template <BitSlicedIndexValue T>
Shape<T>
DecodeMetadata(const nlohmann::json& metadata) {
    // The version is decoded before anything else, so that an artifact of
    // another version is reported as such whatever else its metadata holds.
    const auto version = ReadUnsignedMeta(metadata, bsi_format::kVersionMeta);
    if (version != bsi_format::kVersion) {
        ThrowInfo(Unsupported,
                  "unsupported bit-sliced index version {}, expected {}",
                  version,
                  bsi_format::kVersion);
    }
    const auto kind = ReadUnsignedMeta(metadata, bsi_format::kValueKindMeta);
    const auto bits = ReadUnsignedMeta(metadata, bsi_format::kValueBitsMeta);
    if (kind != bsi_format::kSignedInteger ||
        (bits != 8 && bits != 16 && bits != 32 && bits != 64)) {
        ThrowInfo(Unsupported,
                  "unsupported bit-sliced index value kind {} with {} bits",
                  kind,
                  bits);
    }
    // A width this build holds, but not the field's: the file was built for
    // a field of another type.
    constexpr uint64_t kValueBits = sizeof(T) * 8;
    if (bits != kValueBits) {
        ThrowInfo(DataFormatBroken,
                  "bit-sliced index holds {}-bit values, the field holds "
                  "{}-bit values",
                  bits,
                  kValueBits);
    }

    const auto num_rows = ReadUnsignedMeta(metadata, bsi_format::kNumRowsMeta);
    const auto slice_count =
        ReadUnsignedMeta(metadata, bsi_format::kSliceCountMeta);
    const auto min = ReadSignedMeta(metadata, bsi_format::kMinMeta);
    const auto max = ReadSignedMeta(metadata, bsi_format::kMaxMeta);

    if (num_rows > BitSlicedIndex<T>::kMaxRows) {
        ThrowInfo(DataFormatBroken,
                  "bit-sliced index declares {} rows, more than a bitmap "
                  "can hold",
                  num_rows);
    }
    // Both bounds must fit T in both directions before the cast: a bound past
    // T's range in the other direction would wrap to a value the payload is
    // consistent with, so FromState could not catch it.
    const auto fits = [](int64_t bound) {
        return bound >= std::numeric_limits<T>::min() &&
               bound <= std::numeric_limits<T>::max();
    };
    if (!fits(min) || !fits(max)) {
        ThrowInfo(DataFormatBroken,
                  "bit-sliced index bounds [{}, {}] exceed the {}-bit range",
                  min,
                  max,
                  kValueBits);
    }
    if (min > max) {
        ThrowInfo(DataFormatBroken,
                  "bit-sliced index bounds [{}, {}] are inverted",
                  min,
                  max);
    }
    // Bounds the row count alone rules out: no rows means no valid rows, so
    // both bounds are 0; one row holds at most one value.
    if (num_rows == 0 && (min != 0 || max != 0)) {
        ThrowInfo(DataFormatBroken,
                  "bit-sliced index has bounds [{}, {}] but no rows",
                  min,
                  max);
    }
    if (num_rows == 1 && min != max) {
        ThrowInfo(DataFormatBroken,
                  "bit-sliced index has bounds [{}, {}] but a single row",
                  min,
                  max);
    }
    // The slice count is a function of the bounds; a disagreement means the
    // metadata does not describe one index. This also caps it at kMaxSlices.
    // Subtracted as uint64_t: max - min overflows int64_t for a 64-bit column
    // whose bounds are more than INT64_MAX apart.
    const auto span = static_cast<uint64_t>(max) - static_cast<uint64_t>(min);
    const auto expected_slices = static_cast<uint64_t>(std::bit_width(span));
    if (slice_count != expected_slices) {
        ThrowInfo(DataFormatBroken,
                  "bit-sliced index declares {} slices for values in [{}, {}], "
                  "expected {}",
                  slice_count,
                  min,
                  max,
                  expected_slices);
    }
    return Shape<T>{.num_rows = static_cast<size_t>(num_rows),
                    .slice_count = static_cast<uint32_t>(slice_count),
                    .min = static_cast<T>(min),
                    .max = static_cast<T>(max)};
}

// ---------------------------------------------------------------------------
// Directory. Every bitmap entry must exist with exactly the size the metadata
// implies, and no bsi_* entry may exist that the metadata does not account
// for. Checked before any bitmap is allocated. The directory has already
// rejected duplicate names, so the expected names and the bsi_* entries
// match one to one once both checks pass.
// ---------------------------------------------------------------------------

// The entry names the metadata declares, in plan order: the existence bitmap,
// then slice 0 upwards.
std::vector<std::string>
DeclaredEntries(uint32_t slice_count) {
    std::vector<std::string> names;
    names.reserve(1 + slice_count);
    names.emplace_back(bsi_format::kExistenceEntry);
    for (uint32_t s = 0; s < slice_count; ++s) {
        names.push_back(bsi_format::SliceEntryName(s));
    }
    return names;
}

void
ValidateBsiEntries(const storage::IndexEntryDirectory& directory,
                   const std::vector<std::string>& declared,
                   uint64_t bitmap_bytes) {
    for (const auto& entry : directory.Entries()) {
        const std::string_view name = entry.name;
        if (name.starts_with(bsi_format::kEntryPrefix) &&
            std::find(declared.begin(), declared.end(), name) ==
                declared.end()) {
            ThrowInfo(DataFormatBroken,
                      "bit-sliced index has entry {} but the metadata "
                      "declares {} slices",
                      name,
                      declared.size() - 1);
        }
    }
    for (const auto& name : declared) {
        // At() reports a missing entry as DataFormatBroken.
        const auto size = directory.At(name).plaintext_size;
        if (size != bitmap_bytes) {
            ThrowInfo(DataFormatBroken,
                      "bit-sliced index entry {} has {} bytes, expected {}",
                      name,
                      size,
                      bitmap_bytes);
        }
    }
}

// ---------------------------------------------------------------------------
// Plan and finish, in the shape RunPackedIndexLoad takes (PackedPlanFn and
// PackedSyncFinish). The kernel's own State is the plan's load_context: Plan
// allocates its bitmaps and points one MemoryEntryTarget at each, the
// framework fills them, and Finish hands the State to FromState. The vector
// of slices is sized once before any target is taken, so the pointers stay
// valid while the entries are read.
// ---------------------------------------------------------------------------

template <BitSlicedIndexValue T>
using StatePtr = std::shared_ptr<typename BitSlicedIndex<T>::State>;

template <BitSlicedIndexValue T>
IndexLoadPlan
PlanBitSlicedIndexLoad(const storage::IndexEntryDirectory& directory,
                       const nlohmann::json& metadata,
                       const storage::LoadOptions& /*options*/) {
    const auto shape = DecodeMetadata<T>(metadata);
    const auto words = WordsFor(shape.num_rows);
    // words <= 2^58, so the byte count cannot overflow.
    const uint64_t bitmap_bytes = words * kWordBytes;
    const auto declared = DeclaredEntries(shape.slice_count);
    ValidateBsiEntries(directory, declared, bitmap_bytes);

    auto state = std::make_shared<typename BitSlicedIndex<T>::State>();
    state->num_rows = shape.num_rows;
    state->min = shape.min;
    state->max = shape.max;
    state->existence = TargetBitmap(shape.num_rows, false);
    AssertInfo(state->existence.size_in_elements() == words,
               "bit-sliced index bitmap has {} words, computed {}",
               state->existence.size_in_elements(),
               words);
    state->slices.reserve(shape.slice_count);
    for (uint32_t s = 0; s < shape.slice_count; ++s) {
        state->slices.emplace_back(shape.num_rows, false);
    }

    IndexLoadPlan plan;
    plan.load_context = state;
    plan.entries.reserve(declared.size());
    const auto target = [&](TargetBitmap& bitmap) {
        return storage::MemoryEntryTarget{
            state,
            reinterpret_cast<uint8_t*>(bitmap.data()),
            static_cast<size_t>(bitmap_bytes)};
    };
    plan.entries.push_back({declared[0], target(state->existence)});
    for (uint32_t s = 0; s < shape.slice_count; ++s) {
        plan.entries.push_back({declared[1 + s], target(state->slices[s])});
    }
    return plan;
}

template <BitSlicedIndexValue T>
std::unique_ptr<BitSlicedIndex<T>>
FinishBitSlicedIndexLoad(IndexLoadPlan& plan,
                         const storage::LoadOptions& /*options*/) {
    auto* state = std::any_cast<StatePtr<T>>(&plan.load_context);
    AssertInfo(state != nullptr && *state != nullptr,
               "bit-sliced index load has no plan state");
    return std::make_unique<BitSlicedIndex<T>>(
        BitSlicedIndex<T>::FromState(std::move(**state)));
}

}  // namespace

template <BitSlicedIndexValue T>
folly::coro::Task<std::unique_ptr<BitSlicedIndex<T>>>
LoadBitSlicedIndex(PackedIndexSource& source,
                   storage::LoadOptions options,
                   milvus::OpContext* context) {
    return RunPackedIndexLoad<std::unique_ptr<BitSlicedIndex<T>>>(
        source,
        std::move(options),
        &PlanBitSlicedIndexLoad<T>,
        &FinishBitSlicedIndexLoad<T>,
        context);
}

template <BitSlicedIndexValue T>
size_t
ValidateBitSlicedIndexSource(const PackedIndexSource& source) {
    const auto shape = DecodeMetadata<T>(source.Metadata());
    ValidateBsiEntries(source.Directory(),
                       DeclaredEntries(shape.slice_count),
                       WordsFor(shape.num_rows) * kWordBytes);
    return shape.num_rows;
}

// ---------------------------------------------------------------------------
// Serialize
// ---------------------------------------------------------------------------

template <BitSlicedIndexValue T>
BitSlicedIndexArtifact<T>::BitSlicedIndexArtifact(BitSlicedIndex<T> index)
    : index_(std::move(index)) {
}

template <BitSlicedIndexValue T>
void
BitSlicedIndexArtifact<T>::Serialize(storage::FileSink& /*sink*/) const {
    // A sink is chosen by the caller from the storage generation it builds
    // for; this family has no legacy representation, so reaching here is a
    // caller bug, reported as the FM-index reports it.
    ThrowInfo(UnexpectedError,
              "bit-sliced index has no V1/V2 artifact representation");
}

template <BitSlicedIndexValue T>
void
BitSlicedIndexArtifact<T>::Serialize(storage::IndexEntryWriter& writer) const {
    writer.PutMeta(std::string(bsi_format::kVersionMeta),
                   nlohmann::json(bsi_format::kVersion));
    writer.PutMeta(std::string(bsi_format::kValueKindMeta),
                   nlohmann::json(bsi_format::kSignedInteger));
    writer.PutMeta(std::string(bsi_format::kValueBitsMeta),
                   nlohmann::json(static_cast<uint32_t>(sizeof(T) * 8)));
    writer.PutMeta(std::string(bsi_format::kSliceCountMeta),
                   nlohmann::json(static_cast<uint64_t>(index_.SliceCount())));
    writer.PutMeta(std::string(bsi_format::kNumRowsMeta),
                   nlohmann::json(static_cast<uint64_t>(index_.Count())));
    writer.PutMeta(
        std::string(bsi_format::kMinMeta),
        nlohmann::json(static_cast<int64_t>(index_.Min().value_or(0))));
    writer.PutMeta(
        std::string(bsi_format::kMaxMeta),
        nlohmann::json(static_cast<int64_t>(index_.Max().value_or(0))));

    // Bitmaps are handed over as they are: no copy per entry.
    const auto existence = index_.ExistenceWords();
    writer.WriteEntry(std::string(bsi_format::kExistenceEntry),
                      existence.data(),
                      existence.size_bytes());
    for (size_t s = 0; s < index_.SliceCount(); ++s) {
        const auto slice = index_.SliceWords(s);
        writer.WriteEntry(
            bsi_format::SliceEntryName(s), slice.data(), slice.size_bytes());
    }
}

// The widths the kernel supports.
template class BitSlicedIndexArtifact<int8_t>;
template folly::coro::Task<std::unique_ptr<BitSlicedIndex<int8_t>>>
LoadBitSlicedIndex<int8_t>(PackedIndexSource& source,
                           storage::LoadOptions options,
                           milvus::OpContext* context);
template size_t
ValidateBitSlicedIndexSource<int8_t>(const PackedIndexSource& source);
template class BitSlicedIndexArtifact<int16_t>;
template folly::coro::Task<std::unique_ptr<BitSlicedIndex<int16_t>>>
LoadBitSlicedIndex<int16_t>(PackedIndexSource& source,
                            storage::LoadOptions options,
                            milvus::OpContext* context);
template size_t
ValidateBitSlicedIndexSource<int16_t>(const PackedIndexSource& source);
template class BitSlicedIndexArtifact<int32_t>;
template folly::coro::Task<std::unique_ptr<BitSlicedIndex<int32_t>>>
LoadBitSlicedIndex<int32_t>(PackedIndexSource& source,
                            storage::LoadOptions options,
                            milvus::OpContext* context);
template size_t
ValidateBitSlicedIndexSource<int32_t>(const PackedIndexSource& source);
template class BitSlicedIndexArtifact<int64_t>;
template folly::coro::Task<std::unique_ptr<BitSlicedIndex<int64_t>>>
LoadBitSlicedIndex<int64_t>(PackedIndexSource& source,
                            storage::LoadOptions options,
                            milvus::OpContext* context);
template size_t
ValidateBitSlicedIndexSource<int64_t>(const PackedIndexSource& source);

}  // namespace milvus::index
