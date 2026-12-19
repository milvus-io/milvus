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

#include <cstdint>
#include <unordered_map>

#include "common/resource_c.h"

namespace milvus {
enum class DataType;
class FieldMeta;
namespace proto::cgo {
class LoadIndexInfo;
}
namespace proto::schema {
class CollectionSchema;
class FieldSchema;
}  // namespace proto::schema
}  // namespace milvus

namespace milvus::segcore::load_resource {

// Reject negative metadata before converting it to an unsigned size.
uint64_t
Nonnegative(int64_t value);

// Use the array capacity for element-level text when available.
int64_t
TextDocumentCount(const FieldMeta& field, int64_t rows);

// Use the known element count if no per-parent bound is available.
int64_t
TextDocumentCount(const FieldMeta& field,
                  int64_t rows,
                  int64_t missing_capacity_docs);

// Round up and saturate. Invalid expansion factors leave the size unchanged.
uint64_t
ExpandBytes(uint64_t bytes, double expansion);

// Mapped artifacts require at least their encoded size.
uint64_t
ArtifactBytes(int64_t memory, int64_t encoded, double expansion, bool mmap);

// Per-value bytes when payload metadata is unavailable.
uint64_t
FallbackFieldWidth(const FieldMeta& field);

bool
IsVector(const proto::schema::FieldSchema& field);

bool
IsStringOrJSON(DataType type);

bool
HasOffsets(const proto::schema::FieldSchema& field);

// Fall back to one byte per vector when dimension or type is unknown.
uint64_t
VectorArrayElementWidth(const proto::schema::FieldSchema& field);

// Allow pointer capacity for twice the vector count. Width must be positive.
uint64_t
VectorArrayPointerBytes(uint64_t bytes, uint64_t width);

// Borrows fields, including struct-array children, from the supplied schema.
std::unordered_map<int64_t, const proto::schema::FieldSchema*>
FieldsById(const proto::schema::CollectionSchema& schema);

// Estimates from supplied metadata without opening index files.
LoadResourceRequest
EstimateIndexResourcesFromLoadInfo(const proto::cgo::LoadIndexInfo& info);

/// @brief Snapshot of worker limits and per-writer buffer size in bytes.
struct RuntimeLimits {
    uint64_t workers;
    uint64_t writer_buffer;
    bool async_load;
    uint64_t sync_workers;
    uint64_t async_writer_workers;
    uint64_t chunk_workers;
};

inline constexpr uint64_t kArrayReadOverheadFactor = 2;

// Zero slots means no admission cap. Async reads bypass the sync worker cap.
uint64_t
ReadWorkers(bool async_load, uint64_t sync_workers, uint64_t slots);

RuntimeLimits
GetRuntimeLimits(int64_t storage_version);

}  // namespace milvus::segcore::load_resource
