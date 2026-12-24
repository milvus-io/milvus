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
	"bytes"
	"sync"

	"github.com/golang/snappy"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Record is immutable. Only the response goes into the result KV.
type Record struct {
	IdempotencyKey string
	SourceTimeTick uint64
	*streamingpb.CachedIdempotencyResult
}

// Larger inputs can still spill as ordinary protobuf. Use the same limit on
// read before letting a stored Snappy length allocate a decode buffer.
const maxSnappyResultSize = 64 << 20

var encodeScratch = sync.Pool{New: func() any { return new([]byte) }}

func Pack(src *idempotencyview.Record) Record {
	wire := &streamingpb.CachedIdempotencyResult{Id: src.SourceMessageID, LastConfirmedId: src.LastConfirmedMessageID}
	r := Record{IdempotencyKey: src.IdempotencyKey, SourceTimeTick: src.SourceTimeTick, CachedIdempotencyResult: wire}
	if src.InsertResult == nil {
		return r
	}
	wire.Result = &streamingpb.CachedIdempotencyResult_InsertResult{InsertResult: src.InsertResult}
	if n := proto.Size(src.InsertResult); n == 0 || n > maxSnappyResultSize {
		return r
	}
	raw, err := proto.Marshal(src.InsertResult)
	if err != nil {
		// The append already committed. Keep its original response available
		// and let a later spill surface a serialization failure to the WAL.
		return r
	}
	scratch := encodeScratch.Get().(*[]byte)
	encoded := snappy.Encode(*scratch, raw)
	if len(encoded) < len(raw) {
		// Snappy reserves MaxEncodedLen. Retain only the bytes in the block.
		wire.Result = &streamingpb.CachedIdempotencyResult_SnappyInsertResult{SnappyInsertResult: bytes.Clone(encoded)}
	}
	if cap(encoded) <= 1<<20 {
		*scratch = encoded[:cap(encoded)]
		encodeScratch.Put(scratch)
	}
	return r
}

func (r Record) Size() int {
	return len(r.IdempotencyKey) + 8 + proto.Size(r.CachedIdempotencyResult)
}

// Expand is called only on a retry, outside the shared pchannel mutex.
func (r Record) Expand() (*idempotencyview.Record, error) {
	result := r.GetInsertResult()
	if block, ok := r.Result.(*streamingpb.CachedIdempotencyResult_SnappyInsertResult); ok {
		n, err := snappy.DecodedLen(block.SnappyInsertResult)
		if err != nil || n <= 0 || n > maxSnappyResultSize {
			return nil, merr.WrapErrDataIntegrityMsg("invalid cached Snappy result length")
		}
		raw, err := snappy.Decode(nil, block.SnappyInsertResult)
		if err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "decode cached Snappy result")
		}
		result = &messagespb.IdempotentInsertResult{}
		if err := proto.Unmarshal(raw, result); err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "unmarshal cached insert result")
		}
	}
	return &idempotencyview.Record{
		IdempotencyKey: r.IdempotencyKey, SourceTimeTick: r.SourceTimeTick,
		SourceMessageID: r.Id, LastConfirmedMessageID: r.LastConfirmedId, InsertResult: result,
	}, nil
}
