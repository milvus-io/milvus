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

#include <optional>
#include <vector>

#include "common/OpContext.h"
#include "common/Types.h"
#include "segcore/SegmentInterface.h"

namespace milvus::exec {

// Classifies eligible logical row offsets into groups, reading the source
// that served the phase-one group keys so both phases agree on every key.
// key_index is that source when it is an index (DataGetter::IndexReader()):
// one In per value group and one IsNull for the NULL group, and the raw
// column is never touched, as it may be registered only for lazy load.
// Without key_index, one pass over the raw column classifies every row; with
// a request-scoped sealed read snapshot, the scan reads the pinned column and
// chunk boundaries from the frozen published state. Returns nullopt when the
// source cannot answer (no raw column, or an index without the needed
// reader); strict search then keeps the original iterator.
template <typename T>
std::optional<std::vector<std::vector<int64_t>>>
BuildGroupOffsets(milvus::OpContext* op_ctx,
                  const segcore::SegmentInternalInterface& segment,
                  FieldId field_id,
                  int64_t row_count,
                  const std::vector<std::optional<T>>& groups,
                  const TargetBitmap* base_filter,
                  const index::IIndexReaderBase* key_index,
                  const segcore::SegmentReadSnapshot* snapshot = nullptr);

}  // namespace milvus::exec
