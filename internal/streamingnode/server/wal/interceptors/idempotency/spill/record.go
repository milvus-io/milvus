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

package spill

import (
	"math"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

// Record is the immutable cached response. The key and timestamp live in
// the metadata index; only CachedIdempotencyResult is serialized on spill.
type Record struct {
	IdempotencyKey string
	SourceTimeTick uint64
	*streamingpb.CachedIdempotencyResult
}

// Bound the allocation a single encoded count can request on read. Longer
// columns remain literal and are still eligible for spill.
const maxRunLength = 1 << 20

func consecutive[T int64 | uint32](v []T, maxValue T) bool {
	n := len(v)
	if n < 4 || n > maxRunLength || v[0] > maxValue-T(n-1) || v[n-1] != v[0]+T(n-1) {
		return false
	}
	for i, x := range v {
		if x != v[0]+T(i) {
			return false
		}
	}
	return true
}

// Pack borrows immutable literal columns and releases the cached reference to each packed column.
func Pack(src *idempotencyview.Record) Record {
	raw := src.InsertResult
	wire := &streamingpb.CachedIdempotencyResult{
		Id: src.SourceMessageID, LastConfirmedId: src.LastConfirmedMessageID, InsertResult: raw,
	}
	r := Record{IdempotencyKey: src.IdempotencyKey, SourceTimeTick: src.SourceTimeTick, CachedIdempotencyResult: wire}
	if raw == nil || len(raw.ProtoReflect().GetUnknown()) != 0 {
		return r
	}
	ids, offsets := raw.Ids, raw.RowOffsets
	ints := ids.GetIntId()
	if consecutive(ints.GetData(), int64(math.MaxInt64)) &&
		len(ids.ProtoReflect().GetUnknown()) == 0 && len(ints.ProtoReflect().GetUnknown()) == 0 {
		wire.FirstPk, wire.PkCount = ints.Data[0], uint32(len(ints.Data))
		ids = nil
	}
	if consecutive(offsets, uint32(math.MaxUint32)) {
		wire.FirstOffset, wire.OffsetCount = offsets[0], uint32(len(offsets))
		offsets = nil
	}
	if wire.PkCount != 0 || wire.OffsetCount != 0 {
		wire.InsertResult = nil
		if ids != nil || len(offsets) != 0 {
			wire.InsertResult = &messagespb.IdempotentInsertResult{Ids: ids, RowOffsets: offsets}
		}
	}
	return r
}

// Size charges literal data as before and the fixed-width start and count
// of each retained run. WALSummary continues to budget its own original data.
func (r Record) Size() int {
	n := len(r.IdempotencyKey) + 8 + proto.Size(r.Id) + proto.Size(r.LastConfirmedId) + proto.Size(r.InsertResult)
	if r.PkCount != 0 {
		n += 8 + 4
	}
	if r.OffsetCount != 0 {
		n += 4 + 4
	}
	return n
}

func validRun[T int64 | uint32](first T, count uint32, maxValue T, hasLiteral bool) bool {
	if count == 0 {
		return first == 0
	}
	return !hasLiteral && count <= maxRunLength && first <= maxValue-T(count-1)
}

func (r Record) valid() bool {
	return validRun(r.FirstPk, r.PkCount, int64(math.MaxInt64), r.InsertResult.GetIds() != nil) &&
		validRun(r.FirstOffset, r.OffsetCount, uint32(math.MaxUint32), len(r.InsertResult.GetRowOffsets()) != 0)
}

func expandRun[T int64 | uint32](first T, count uint32) []T {
	out := make([]T, count)
	for i := range out {
		out[i] = first + T(i)
	}
	return out
}

// Expand only at a retry boundary. Neither tier keeps the expanded slices.
func (r Record) Expand() *idempotencyview.Record {
	result := r.InsertResult
	if r.PkCount != 0 || r.OffsetCount != 0 {
		result = &messagespb.IdempotentInsertResult{Ids: result.GetIds(), RowOffsets: result.GetRowOffsets()}
		if r.PkCount != 0 {
			result.Ids = &schemapb.IDs{IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: expandRun(r.FirstPk, r.PkCount)},
			}}
		}
		if r.OffsetCount != 0 {
			result.RowOffsets = expandRun(r.FirstOffset, r.OffsetCount)
		}
	}
	return &idempotencyview.Record{
		IdempotencyKey: r.IdempotencyKey, SourceTimeTick: r.SourceTimeTick,
		SourceMessageID: r.Id, LastConfirmedMessageID: r.LastConfirmedId, InsertResult: result,
	}
}
