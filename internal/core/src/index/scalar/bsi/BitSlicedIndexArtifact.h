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
#include <string>
#include <string_view>

#include "folly/coro/Task.h"
#include "index/IndexLoadInput.h"
#include "index/scalar/bsi/BitSlicedIndex.h"
#include "storage/artifact/Artifact.h"
#include "storage/artifact/LoadOptions.h"

// Persistence of BitSlicedIndex<T> in the packed V3 index file, through the
// framework the other V3-only scalar families use: storage::IndexEntryWriter
// to write, RunPackedIndexLoad to read. There is no V1/V2 representation.
//
// Layout, version 1. The format metadata goes into the file's metadata entry
// (IndexEntryWriter::PutMeta), where the directory and the metadata are
// available right after the file is opened, without payload I/O:
//   bsi_version      kVersion.
//   bsi_value_kind   kSignedInteger.
//   bsi_value_bits   Width in bits of the value type: 8, 16, 32 or 64.
//   bsi_slice_count  bit_width(max - min): 0 when there are no valid rows or
//                    every valid row holds one value.
//   bsi_num_rows     Rows, including NULL rows.
//   bsi_min, bsi_max Bounds over valid rows; both 0 when there are none.
// Every key is prefixed: the packed loader infers a family from otherwise
// unlabelled metadata by its key names (IndexTypeAdapter.cpp), and a bare
// "version" is the sorted family's key.
// The payload is 1 + slice_count entries:
//   bsi_existence  The existence bitmap: ceil(num_rows / 64) 64-bit words.
//   bsi_slice_NN   Slice NN (two decimal digits, 00 <= NN < slice_count), the
//                  same size as the existence bitmap. Any other entry named
//                  bsi_* is rejected; entries with other names belong to the
//                  envelope and are ignored.
// One entry per slice keeps both directions copy-free: Serialize hands each
// bitmap's words to the writer as they are, and the loader streams each entry
// straight into the bitmap it will become. Bitmap words are the kernel's
// in-memory words (row r is bit r % 64 of word r / 64; bits past num_rows in
// the last word are 0), in host byte order; Milvus only runs on little-endian
// hosts.
//
// Loading is bounded. Before any payload is read, the plan step validates the
// metadata (version first, then kind and width, bounds, row and slice counts)
// and the directory (the presence and exact declared size of every entry),
// and only then allocates the bitmaps, so a truncated, inflated or
// inconsistent artifact is rejected while nothing but the directory has been
// read. The framework then streams every entry into its bitmap and checks
// each entry's CRC; a stream that ends before an entry is complete fails
// there with FileReadFailed. Last, BitSlicedIndex<T>::FromState rejects a
// state that breaks the encoding invariants, bits past the last row
// included. An unknown version, value kind or width fails with Unsupported;
// every other defect fails with DataFormatBroken, a file whose width is not
// the field's included.

namespace milvus::index {

namespace bsi_format {

constexpr uint32_t kVersion = 1;

// bsi_value_kind. The kernel holds signed integers only; the tag keeps a
// future kind from being decoded as one.
constexpr uint32_t kSignedInteger = 1;

// Metadata keys.
constexpr std::string_view kVersionMeta = "bsi_version";
constexpr std::string_view kValueKindMeta = "bsi_value_kind";
constexpr std::string_view kValueBitsMeta = "bsi_value_bits";
constexpr std::string_view kSliceCountMeta = "bsi_slice_count";
constexpr std::string_view kNumRowsMeta = "bsi_num_rows";
constexpr std::string_view kMinMeta = "bsi_min";
constexpr std::string_view kMaxMeta = "bsi_max";

// Entry names.
constexpr std::string_view kEntryPrefix = "bsi_";
constexpr std::string_view kExistenceEntry = "bsi_existence";
constexpr std::string_view kSlicePrefix = "bsi_slice_";

// "bsi_slice_NN" for slice `index` (< BitSlicedIndex<T>::kMaxSlices <= 64).
std::string
SliceEntryName(size_t index);

}  // namespace bsi_format

// Build result of a bit-sliced index: owns the index and writes the layout
// above. The index can be queried through Index() until the artifact is
// destroyed.
template <BitSlicedIndexValue T>
class BitSlicedIndexArtifact final : public storage::Artifact {
 public:
    explicit BitSlicedIndexArtifact(BitSlicedIndex<T> index);
    ~BitSlicedIndexArtifact() override = default;

    // There is no V1/V2 representation; this always throws.
    void
    Serialize(storage::FileSink& sink) const override;

    void
    Serialize(storage::IndexEntryWriter& writer) const override;

    const BitSlicedIndex<T>&
    Index() const {
        return index_;
    }

 private:
    BitSlicedIndex<T> index_;
};

// Reloads an index that BitSlicedIndexArtifact<T>::Serialize wrote, through
// RunPackedIndexLoad: a plan step that validates the metadata and the
// directory as described above and returns one MemoryEntryTarget per bitmap,
// each backed by the bitmap the index will own, and a finish step that hands
// the filled state to BitSlicedIndex<T>::FromState. The source may hold
// either reader; with an AsyncIndexEntryReader the task must run on the async
// load executor, as RunPackedIndexLoad requires. The load options are not
// consulted: the index is always materialized on the heap. Peak memory is the
// index plus the few bitmap-sized temporaries FromState uses while it
// validates.
template <BitSlicedIndexValue T>
folly::coro::Task<std::unique_ptr<BitSlicedIndex<T>>>
LoadBitSlicedIndex(PackedIndexSource& source,
                   storage::LoadOptions options,
                   milvus::OpContext* context);

// The checks of that plan step alone: validates the metadata and the
// directory of `source` without reading payload or allocating bitmaps, and
// returns the row count the metadata declares.
template <BitSlicedIndexValue T>
size_t
ValidateBitSlicedIndexSource(const PackedIndexSource& source);

// Instantiated in BitSlicedIndexArtifact.cpp for the widths the kernel
// supports.
extern template class BitSlicedIndexArtifact<int8_t>;
extern template folly::coro::Task<std::unique_ptr<BitSlicedIndex<int8_t>>>
LoadBitSlicedIndex<int8_t>(PackedIndexSource& source,
                           storage::LoadOptions options,
                           milvus::OpContext* context);
extern template size_t
ValidateBitSlicedIndexSource<int8_t>(const PackedIndexSource& source);
extern template class BitSlicedIndexArtifact<int16_t>;
extern template folly::coro::Task<std::unique_ptr<BitSlicedIndex<int16_t>>>
LoadBitSlicedIndex<int16_t>(PackedIndexSource& source,
                            storage::LoadOptions options,
                            milvus::OpContext* context);
extern template size_t
ValidateBitSlicedIndexSource<int16_t>(const PackedIndexSource& source);
extern template class BitSlicedIndexArtifact<int32_t>;
extern template folly::coro::Task<std::unique_ptr<BitSlicedIndex<int32_t>>>
LoadBitSlicedIndex<int32_t>(PackedIndexSource& source,
                            storage::LoadOptions options,
                            milvus::OpContext* context);
extern template size_t
ValidateBitSlicedIndexSource<int32_t>(const PackedIndexSource& source);
extern template class BitSlicedIndexArtifact<int64_t>;
extern template folly::coro::Task<std::unique_ptr<BitSlicedIndex<int64_t>>>
LoadBitSlicedIndex<int64_t>(PackedIndexSource& source,
                            storage::LoadOptions options,
                            milvus::OpContext* context);
extern template size_t
ValidateBitSlicedIndexSource<int64_t>(const PackedIndexSource& source);

using BitSlicedIndexArtifactInt32 = BitSlicedIndexArtifact<int32_t>;

}  // namespace milvus::index
