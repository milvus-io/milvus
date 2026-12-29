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

package reducestream

import (
	"context"
	"io"
	"slices"
	"sync"
	"unsafe"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/resource"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type ReduceStream = reduce.ReduceStream[*internalpb.SearchResults]

// orderedChildBuffer owns one Chunk and the cursor into its query-major hits.
// The same row numbering is used for scoring, PKs, and nullable field data.
type orderedChildBuffer struct {
	data        *schemapb.SearchResultData     // Data for the current Chunk.
	fields      *typeutil.FieldDataIdxComputer // Nullable field offsets for data.
	query       int                            // Current query vector.
	row         int64                          // Current row in data.
	queryEnd    int64                          // Exclusive end of the current query in data.
	first       bool                           // Whether the leader's metadata was received.
	groupValues []func(int) any                // Group columns in request order for the current Chunk.
	groupFields []*schemapb.FieldData          // Physical group columns for payload sizing, including the legacy singular form.
	groupSlots  [][]int                        // Logical-to-physical rows for compact group columns; nil for dense columns.
}

func (b *orderedChildBuffer) advanceQuery() {
	for b.query < len(b.data.GetTopks()) && b.row == b.queryEnd {
		b.query++
		if b.query < len(b.data.GetTopks()) {
			b.queryEnd += b.data.Topks[b.query]
		}
	}
	if b.query == len(b.data.GetTopks()) {
		b.data, b.fields, b.groupValues = nil, nil, nil
		b.groupFields, b.groupSlots = nil, nil
	}
}

func (b *orderedChildBuffer) accept(data *schemapb.SearchResultData) {
	b.data = data
	b.fields = typeutil.NewFieldDataIdxComputer(data.GetFieldsData())
	b.query, b.row, b.queryEnd = 0, 0, 0
	if len(data.GetTopks()) > 0 {
		b.queryEnd = data.Topks[0]
	}
	b.advanceQuery()
	if b.data != nil {
		b.groupFields = data.GetGroupByFieldValues()
		if len(b.groupFields) == 0 && data.GetGroupByFieldValue() != nil {
			b.groupFields = []*schemapb.FieldData{data.GetGroupByFieldValue()}
		}
		b.groupSlots = make([][]int, len(b.groupFields))
		for i, field := range b.groupFields {
			b.groupSlots[i] = compactScalarDataIndices(field)
		}
	}
}

func decodeChunk(chunk *internalpb.SearchResults, nq, topK int64) (*schemapb.SearchResultData, error) {
	data := chunk.GetResultData()
	if data == nil && len(chunk.GetSlicedBlob()) > 0 {
		data = &schemapb.SearchResultData{}
		if err := resource.UnmarshalSearchResultData(chunk.GetSlicedBlob(), data); err != nil {
			return nil, merr.Wrap(err, "decode Search Chunk")
		}
	}
	if data == nil {
		return nil, nil
	}
	if data.GetNumQueries() != nq || data.GetTopK() != topK {
		return nil, merr.WrapErrServiceInternalMsg("Search Chunk does not match request nq=%d topK=%d", nq, topK)
	}
	data, err := reduce.NormalizeSearchResultTopks(data, nq)
	if err != nil {
		return nil, err
	}
	hits := int64(typeutil.GetSizeOfIDs(data.GetIds()))
	remaining := hits
	for _, count := range data.GetTopks() {
		if count < 0 || count > remaining {
			return nil, merr.WrapErrServiceInternalMsg("invalid Search Chunk hit count %d", count)
		}
		remaining -= count
	}
	if remaining != 0 || int64(len(data.GetScores())) != hits {
		return nil, merr.WrapErrServiceInternalMsg("Search Chunk IDs, scores and Topks do not align")
	}
	if indices := data.GetElementIndices(); indices != nil && int64(len(indices.GetData())) != hits {
		return nil, merr.WrapErrServiceInternalMsg("Search Chunk element indices do not align with hits")
	}
	return data, nil
}

// reducibleByteSize counts the current hit's payload, not protobuf framing,
// field descriptors, or request metadata. decodeChunk validated IDs and scores.
func (b *orderedChildBuffer) reducibleByteSize(fieldIndexes []int64) (int, error) {
	pkBytes := 8
	if ids := b.data.GetIds().GetStrId(); ids != nil {
		pkBytes = len(ids.GetData()[b.row])
	}
	size := pkBytes + 4 // float32 score
	for i, field := range b.data.GetFieldsData() {
		fieldSize, err := reduce.FieldDataRowSize(field, b.row, fieldIndexes[i])
		if err != nil {
			return 0, err
		}
		size += fieldSize
	}
	for i, field := range b.groupFields {
		slot := b.row
		if valid := typeutil.GetFieldDataValidData(field); b.row < int64(len(valid)) && !valid[b.row] {
			slot = -1 // Ignore any string placeholder at a dense NULL slot.
		} else if slots := b.groupSlots[i]; b.row < int64(len(slots)) {
			slot = int64(slots[b.row])
		}
		fieldSize, err := reduce.FieldDataRowSize(field, b.row, slot)
		if err != nil {
			return 0, err
		}
		size += fieldSize
	}
	if b.data.GetElementIndices() != nil {
		size += 8
	}
	return size, nil
}

func newSearchData(nq, topK int64) *schemapb.SearchResultData {
	return &schemapb.SearchResultData{NumQueries: nq, TopK: topK, Topks: make([]int64, nq), Ids: &schemapb.IDs{}}
}

func reduceStreamPKRowBytes(ids *schemapb.IDs, row int64) int64 {
	if ids == nil || row < 0 {
		return 0
	}
	switch idField := ids.GetIdField().(type) {
	case *schemapb.IDs_IntId:
		if data := idField.IntId.GetData(); int(row) < len(data) {
			return 8
		}
	case *schemapb.IDs_StrId:
		if data := idField.StrId.GetData(); int(row) < len(data) {
			return int64(len(data[row]))
		}
	}
	return 0
}

func appendSearchHit(dst, src *schemapb.SearchResultData, query int, row int64, fieldIndexes []int64) int64 {
	if len(dst.FieldsData) == 0 && len(src.FieldsData) != 0 {
		dst.FieldsData = typeutil.PrepareResultFieldData(src.FieldsData, 0)
	}
	var size int64
	if len(dst.FieldsData) != 0 {
		size = typeutil.AppendFieldData(dst.FieldsData, src.FieldsData, row, fieldIndexes...)
	}
	typeutil.AppendPKs(dst.Ids, typeutil.GetPK(src.Ids, row))
	dst.Scores = append(dst.Scores, src.Scores[row])
	dst.Topks[query]++
	if indices := src.GetElementIndices(); indices != nil {
		if dst.ElementIndices == nil {
			dst.ElementIndices = &schemapb.LongArray{}
		}
		dst.ElementIndices.Data = append(dst.ElementIndices.Data, indices.Data[row])
	}
	return size
}

func newSearchDataForSlice(nq, topK int64, src *schemapb.SearchResultData, count int) *schemapb.SearchResultData {
	ids := &schemapb.IDs{}
	switch src.GetIds().GetIdField().(type) {
	case *schemapb.IDs_IntId:
		ids.IdField = &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: make([]int64, 0, count)}}
	case *schemapb.IDs_StrId:
		ids.IdField = &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: make([]string, 0, count)}}
	}
	chunk := &schemapb.SearchResultData{
		NumQueries: nq, TopK: topK, Topks: make([]int64, nq),
		Ids:    ids,
		Scores: make([]float32, 0, count),
	}
	if len(src.GetFieldsData()) != 0 {
		chunk.FieldsData = typeutil.PrepareResultFieldData(src.GetFieldsData(), int64(count))
	}
	if src.GetElementIndices() != nil {
		chunk.ElementIndices = &schemapb.LongArray{Data: make([]int64, 0, count)}
	}
	return chunk
}

// SplitSearchResult emits one Chunk at a time from the completed leader result.
// Leader metadata and AllSearchCount travel only on the first Chunk.
func SplitSearchResult(result *internalpb.SearchResults, nq, topK int64, chunkBytes int, send func(*internalpb.SearchResults) error) error {
	if chunkBytes <= 0 {
		return merr.WrapErrServiceInternalMsg("Search Chunk bytes must be positive")
	}
	// A compact int64 column expands at most 8x from 1-byte protobuf varints,
	// so a SlicedBlob strictly below chunkBytes/8 always fits in one Chunk
	// without decoding on the sender. The receiver still decodes and validates.
	if result.GetResultData() == nil && len(result.GetSlicedBlob()) > 0 && len(result.GetSlicedBlob()) < chunkBytes/8 {
		result.NumQueries, result.TopK = nq, topK
		return send(result)
	}
	data, err := decodeChunk(result, nq, topK)
	if err != nil {
		return err
	}
	if len(data.GetScores()) == 0 {
		return send(result)
	}

	var buffer orderedChildBuffer
	buffer.accept(data)
	// Sizing can read ahead of copying. Only allocate a copy cursor's field
	// indexes when a split is necessary; both cursors then move forward.
	copyCursor := buffer
	groupFields := append([]*schemapb.FieldData{}, data.GetGroupByFieldValues()...)
	singular := data.GetGroupByFieldValue() != nil
	if singular {
		groupFields = append(groupFields, data.GetGroupByFieldValue())
	}
	var groupValues []func(int) any
	start := 0
	emit := func(end int) error {
		if start == 0 && end == len(data.Scores) {
			for _, field := range groupFields {
				// Keep the same group-type validation as the copying path.
				if _, err := typeutil.NewFieldDataBuilder(field.GetType(), true, 0); err != nil {
					return err
				}
			}
			result.NumQueries, result.TopK = nq, topK
			return send(result) // Preserve the original ResultData or SlicedBlob.
		}
		if start == 0 {
			copyCursor.fields = typeutil.NewFieldDataIdxComputer(data.GetFieldsData())
			groupValues = make([]func(int) any, len(groupFields))
			for i, field := range groupFields {
				groupValues[i] = typeutil.GetDataIterator(field)
			}
		}
		chunk := newSearchDataForSlice(nq, topK, data, end-start)
		for copyCursor.row < int64(end) {
			appendSearchHit(chunk, data, copyCursor.query, copyCursor.row, copyCursor.fields.Compute(copyCursor.row))
			copyCursor.row++
			copyCursor.advanceQuery()
		}
		for i, field := range groupFields {
			builder, err := typeutil.NewFieldDataBuilder(field.GetType(), true, end-start)
			if err != nil {
				return err
			}
			for row := start; row < end; row++ {
				builder.Add(groupValues[i](row))
			}
			group := builder.Build()
			group.FieldId, group.FieldName = field.GetFieldId(), field.GetFieldName()
			// Retain a validity entry even for an all-valid slice of a
			// nullable column so neighboring chunks append consistently.
			if valid := typeutil.GetFieldDataValidData(field); len(valid) != 0 {
				typeutil.SetFieldDataValidData(group, valid[start:end:end])
			}
			if singular && i == len(groupFields)-1 {
				chunk.GroupByFieldValue = group
			} else {
				chunk.GroupByFieldValues = append(chunk.GroupByFieldValues, group)
			}
		}
		out := &internalpb.SearchResults{Status: result.Status, MetricType: result.MetricType, NumQueries: nq, TopK: topK}
		if start == 0 {
			out = result
			out.SlicedBlob, out.SlicedNumCount, out.SlicedOffset = nil, 0, 0
			// Multi-chunk splitting already decoded SlicedBlob into owned Go
			// data; drop any pinned native blob before streaming waits on send.
			resource.MsgPins.Release(result)
			chunk.AllSearchCount = data.AllSearchCount
		}
		out.ResultData = chunk
		out.NumQueries, out.TopK = nq, topK
		start = end
		return send(out)
	}

	size := 0
	for row := range data.Scores {
		buffer.row = int64(row)
		indexes := buffer.fields.Compute(buffer.row)
		bytes, err := buffer.reducibleByteSize(indexes)
		if err != nil {
			return err
		}
		if bytes > chunkBytes && size > 0 {
			if err := emit(row); err != nil {
				return err
			}
			size = 0
		}
		size += bytes
		if size >= chunkBytes || row == len(data.Scores)-1 {
			if err := emit(row + 1); err != nil {
				return err
			}
			size = 0
		}
	}
	return nil
}

// OrderedReduceStream merges query-major Search results using 3.0's Batch
// score/PK order. Each Recv resumes the merge and returns one output Chunk.
type OrderedReduceStream struct {
	recvMu                sync.Mutex                                      // Serializes Recv and Close cleanup.
	childStreams          *reduce.ChildStreams[*internalpb.SearchResults] // Receives and closes children.
	childBuffers          []orderedChildBuffer                            // One current Chunk per child.
	nq                    int64                                           // Number of query vectors.
	topK                  int64                                           // Candidate window per vector, in hits or distinct groups.
	groupByFieldIDs       []int64                                         // For grouped Search, topK counts distinct keys instead of hits.
	groupSize             int64                                           // Maximum accepted hits per group; one on the plain ANN path.
	groups                map[uint64][]*searchGroup                       // Per-vector group counts across Chunks; check key equality on hash collisions.
	groupCount            int64                                           // Number of distinct groups accepted for this vector.
	offset                int64                                           // Proxy pagination; leading hits do not count against the response quota.
	metricType            string                                          // Request metric type fallback when no child Chunk carries one.
	pkType                schemapb.DataType                               // Preserves typed IDs for empty Batch results.
	maxOutputBytes        int64                                           // Limit on cumulative output field bytes, independent of Chunk size.
	chargePrimaryKey      bool                                            // Charge accepted IDs when the plan omitted the redundant PK column.
	dedupByPK             bool                                            // Vchannel merge only: deduplicate PKs or (PK, element index).
	preserveCandidates    bool                                            // Grouped Hybrid at Proxy: forward vchannel candidates in Batch order until EOF.
	chunkBytes            int                                             // Output Chunk payload threshold.
	query                 int                                             // Vector currently being merged.
	emitted               int64                                           // Selected hits for this vector, including offset.
	seen                  map[hitKey]struct{}                             // Vchannel PK deduplication for this vector.
	numResults            int                                             // Number of data-bearing children, for Batch quota semantics.
	outputBytes           int64                                           // Cumulative returned field bytes across Chunks.
	elementLevel, haveHit bool                                            // Prevent mixing element and document hits.
	metadataSent          bool                                            // Even an empty stream reports metadata once.
	closed                bool                                            // Whether child streams and retained buffers were released.
	finished              bool                                            // Whether final output has already been read.
	closeErr              error                                           // Result of closing child streams.
}

type hitKey struct {
	pk      any
	element int64
}

type searchGroup struct {
	values []any
	count  int64
}

// Look up the group without changing its count. An oversized hit can belong
// to the next output Chunk, so only count it after the sizing check.
func (s *OrderedReduceStream) groupForHit(b *orderedChildBuffer, values []any) (*searchGroup, uint64) {
	for i, read := range b.groupValues {
		values[i] = reduce.NormalizeScalar(read(int(b.row)))
	}
	hash := reduce.HashGroupValues(values)
	for _, g := range s.groups[hash] {
		if reduce.EqualGroupValues(g.values, values) {
			if g.count == s.groupSize {
				return nil, hash
			}
			return g, hash
		}
	}
	if s.groupCount == s.topK {
		return nil, hash
	}
	return &searchGroup{values: slices.Clone(values)}, hash
}

// WindowFull includes the groups before the offset. Grouped Hybrid at Proxy
// has no cross-vchannel hit limit before fusion.
func (s *OrderedReduceStream) WindowFull(hits int64) bool {
	return !s.preserveCandidates && hits >= s.topK*s.groupSize
}

func NewReduceStream(request *internalpb.SearchRequest, streams []ReduceStream, pkType schemapb.DataType, maxOutputBytes int64, chunkBytes int) *OrderedReduceStream {
	s := &OrderedReduceStream{
		childStreams: reduce.NewChildStreams(streams), childBuffers: make([]orderedChildBuffer, len(streams)),
		nq: request.GetNq(), topK: request.GetTopk(), offset: request.GetOffset(), metricType: request.GetMetricType(), chunkBytes: chunkBytes, pkType: pkType, maxOutputBytes: maxOutputBytes, groupSize: 1,
	}
	info := reduce.NewReduceSearchResultInfo(s.nq, s.topK).WithGroupByFieldIdsFromProto(request.GetGroupByFieldId(), request.GetGroupByFieldIds())
	if s.groupByFieldIDs = info.GetGroupByFieldIds(); len(s.groupByFieldIDs) > 0 {
		s.groupSize = max(1, request.GetGroupSize())
		s.groups = make(map[uint64][]*searchGroup)
	}
	return s
}

func NewShardReduceStream(request *internalpb.SearchRequest, streams []ReduceStream, pkType schemapb.DataType, maxOutputBytes int64, chunkBytes int) *OrderedReduceStream {
	s := NewReduceStream(request, streams, pkType, maxOutputBytes, chunkBytes)
	s.dedupByPK = true
	s.offset = 0
	return s
}

func NewHybridGroupReduceStream(request *internalpb.SearchRequest, streams []ReduceStream, pkType schemapb.DataType, maxOutputBytes int64, chunkBytes int) *OrderedReduceStream {
	s := NewReduceStream(request, streams, pkType, maxOutputBytes, chunkBytes)
	s.preserveCandidates = true
	s.offset = 0   // Fusion receives every candidate, including the prefix before the offset.
	s.groups = nil // The vchannels have already applied their group limits.
	return s
}

func (s *OrderedReduceStream) WithChargePrimaryKey(v bool) *OrderedReduceStream {
	s.chargePrimaryKey = v
	return s
}

func (s *OrderedReduceStream) Recv() (*internalpb.SearchResults, error) {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	chunk, err := s.recvLocked()
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, s.fail(err)
	}
	return chunk, err
}

func (s *OrderedReduceStream) recvLocked() (*internalpb.SearchResults, error) {
	if s.finished {
		return nil, io.EOF
	}
	if s.closed {
		return nil, io.ErrClosedPipe
	}

	out := &internalpb.SearchResults{Status: merr.Success(), NumQueries: s.nq, TopK: s.topK}
	data := newSearchData(s.nq, s.topK)
	switch s.pkType {
	case schemapb.DataType_Int64:
		data.Ids.IdField = &schemapb.IDs_IntId{IntId: &schemapb.LongArray{}}
	case schemapb.DataType_VarChar:
		data.Ids.IdField = &schemapb.IDs_StrId{StrId: &schemapb.StringArray{}}
	}
	var chunkSize int
	var groupBuilders []*typeutil.FieldDataBuilder
	var groupNames []string
	groupKey := make([]any, len(s.groupByFieldIDs))
	var emptyResult *schemapb.SearchResultData
	accept := func(i int, chunk *internalpb.SearchResults) error {
		if !merr.Ok(chunk.GetStatus()) {
			return merr.Error(chunk.GetStatus())
		}
		decoded, err := decodeChunk(chunk, s.nq, s.topK)
		if err != nil {
			return err
		}
		if len(decoded.GetScores()) > 0 {
			isElement := decoded.GetElementIndices() != nil
			if s.haveHit && s.elementLevel != isElement {
				return merr.WrapErrServiceInternalMsg("Search streams mix row and element hits")
			}
			s.elementLevel, s.haveHit = isElement, true
		}
		b := &s.childBuffers[i]
		if !b.first {
			b.first = true
			// The delegator's Batch reducer discards worker responses without
			// a data payload; the Proxy reducer still needs leader metadata.
			if !s.dedupByPK || decoded != nil {
				mergeSearchMetadata(out, chunk)
			}
			if decoded != nil {
				s.numResults++
				if len(decoded.GetScores()) == 0 {
					emptyResult = decoded
				}
				data.AllSearchCount += decoded.AllSearchCount
				if len(data.FieldsData) == 0 && len(decoded.FieldsData) != 0 {
					data.FieldsData = typeutil.PrepareResultFieldData(decoded.FieldsData, 0)
				}
			}
		}
		b.accept(decoded)
		if b.data != nil && len(s.groupByFieldIDs) > 0 {
			b.groupValues = make([]func(int) any, len(s.groupByFieldIDs))
			for i, id := range s.groupByFieldIDs {
				field := reduce.FindGroupByFieldData(decoded, id, len(s.groupByFieldIDs) == 1)
				if field == nil {
					return merr.WrapErrParameterInvalidMsg("group-by field %d missing from Search Chunk", id)
				}
				b.groupValues[i] = typeutil.GetDataIterator(field)
			}
		}
		return nil
	}
merge:
	for ; s.query < int(s.nq); s.query++ {
		q := s.query
		hasUnit := func(i int) bool {
			b := &s.childBuffers[i]
			// Skip surplus hits for earlier query vectors before looking for
			// the next head. If this exhausts a Chunk, receive another one.
			for b.data != nil && b.query < q {
				b.row = b.queryEnd
				b.advanceQuery()
			}
			return b.data != nil
		}
		// Skip surplus hits to reach the next vector. For the final vector,
		// Proxy owns the stop decision; shard streams still bound their candidates.
		finalVector := !s.dedupByPK && q == int(s.nq)-1
		for !s.WindowFull(s.emitted) || (finalVector && s.groups == nil) {
			if err := s.childStreams.ReceiveUntilReady(hasUnit, accept); err != nil {
				return nil, err
			}
			best := -1
			for i := range s.childBuffers {
				b := &s.childBuffers[i]
				if b.data != nil && b.query == q && (best == -1 || b.precedes(&s.childBuffers[best])) {
					best = i
					if s.preserveCandidates {
						// Batch concatenates vchannels for this vector. Fusion
						// consumes that order, not a global score order.
						break
					}
				}
			}
			if best == -1 {
				break
			}
			b := &s.childBuffers[best]
			var key hitKey
			duplicate := false
			if s.dedupByPK && s.numResults > 1 {
				key = hitKey{pk: typeutil.GetPK(b.data.GetIds(), b.row)}
				if s.elementLevel {
					key.element = b.data.GetElementIndices().GetData()[b.row]
				}
				if s.seen == nil {
					s.seen = make(map[hitKey]struct{})
				}
				_, duplicate = s.seen[key]
			}
			if !duplicate {
				indexes := b.fields.Compute(b.row)
				bytes, err := b.reducibleByteSize(indexes)
				if err != nil {
					return nil, err
				}
				var group *searchGroup
				var hash uint64
				if s.groups != nil {
					group, hash = s.groupForHit(b, groupKey)
					if group == nil {
						b.row++
						b.advanceQuery()
						continue
					}
				}
				if chunkSize > 0 && bytes > s.chunkBytes {
					break merge
				}
				if group != nil {
					if group.count == 0 {
						s.groups[hash] = append(s.groups[hash], group)
						s.groupCount++
					}
					group.count++
				}
				if len(s.groupByFieldIDs) > 0 {
					if groupBuilders == nil {
						for _, id := range s.groupByFieldIDs {
							field := reduce.FindGroupByFieldData(b.data, id, len(s.groupByFieldIDs) == 1)
							builder, err := typeutil.NewFieldDataBuilder(field.GetType(), true, 0)
							if err != nil {
								return nil, err
							}
							groupBuilders = append(groupBuilders, builder)
							groupNames = append(groupNames, field.GetFieldName())
						}
					}
					for i, builder := range groupBuilders {
						builder.Add(b.groupValues[i](int(b.row)))
					}
				}
				if s.seen != nil {
					s.seen[key] = struct{}{}
				}
				size := appendSearchHit(data, b.data, q, b.row, indexes)
				if s.chargePrimaryKey && len(b.data.FieldsData) == 0 {
					size += reduceStreamPKRowBytes(b.data.GetIds(), b.row)
				}
				chunkSize += bytes
				s.emitted++
				// Keep the candidate window intact for the existing Proxy
				// pipeline, which applies the offset once.
				if s.emitted > s.offset {
					s.outputBytes += size
				}
			}
			b.row++
			b.advanceQuery()
			// Ordinary grouped Search checks quota after group OFFSET. Grouped Hybrid
			// checks below with the emitted group columns. Shards keep Batch's multi-worker check.
			if s.outputBytes > s.maxOutputBytes && ((!s.dedupByPK && len(s.groupByFieldIDs) == 0) ||
				(s.dedupByPK && s.numResults > 1)) {
				return nil, merr.WrapErrParameterInvalidMsg("search results exceed the maxOutputSize Limit %d", s.maxOutputBytes)
			}
			if chunkSize >= s.chunkBytes || (finalVector && !s.preserveCandidates && s.emitted == s.topK*s.groupSize) {
				break merge
			}
		}
		s.emitted, s.seen = 0, nil
		clear(s.groups)
		s.groupCount = 0
	}
	s.finished = s.query == int(s.nq)
	if s.metadataSent && len(data.Scores) == 0 {
		return nil, io.EOF
	}
	s.metadataSent = true
	for i, builder := range groupBuilders {
		field := builder.Build()
		if s.preserveCandidates {
			// Match AppendFieldData: count dense output slots, even for NULL keys.
			switch field.GetType() {
			case schemapb.DataType_Int8, schemapb.DataType_Int16:
				s.outputBytes += 4 * int64(len(field.GetScalars().GetIntData().GetData()))
			case schemapb.DataType_VarChar:
				s.outputBytes += int64(unsafe.Sizeof("")) * int64(len(field.GetScalars().GetStringData().GetData()))
			default:
				s.outputBytes += int64(typeutil.CalcScalarSize(field))
			}
		}
		field.FieldId, field.FieldName = s.groupByFieldIDs[i], groupNames[i]
		// A later Chunk can contain NULL even if this Chunk has only valid keys.
		if len(typeutil.GetFieldDataValidData(field)) == 0 {
			typeutil.SetFieldDataValidData(field, slices.Repeat([]bool{true}, len(data.Scores)))
		}
		data.GroupByFieldValues = append(data.GroupByFieldValues, field)
	}
	if s.preserveCandidates && s.outputBytes > s.maxOutputBytes {
		return nil, merr.WrapErrParameterInvalidMsg("search results exceed the maxOutputSize Limit %d", s.maxOutputBytes)
	}
	if s.numResults != 0 {
		out.ResultData = data
		if s.numResults == 1 && emptyResult != nil {
			// Batch passes a single data-bearing leader result through, even
			// if it contains no hits and no typed ID list.
			out.ResultData = emptyResult
		}
	}
	if out.MetricType == "" {
		out.MetricType = s.metricType
	}
	return out, nil
}

func (b *orderedChildBuffer) precedes(other *orderedChildBuffer) bool {
	score, otherScore := b.data.Scores[b.row], other.data.Scores[other.row]
	if score != otherScore {
		return score > otherScore
	}
	return compareSearchResultTieKey(b.data, b.row, other.data, other.row)
}

func compactScalarDataIndices(field *schemapb.FieldData) []int {
	valid := typeutil.GetFieldDataValidData(field)
	if len(valid) == 0 {
		return nil
	}
	var dataLen int
	switch field.GetType() {
	case schemapb.DataType_Bool:
		dataLen = len(field.GetScalars().GetBoolData().GetData())
	case schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32:
		dataLen = len(field.GetScalars().GetIntData().GetData())
	case schemapb.DataType_Int64:
		dataLen = len(field.GetScalars().GetLongData().GetData())
	case schemapb.DataType_Float:
		dataLen = len(field.GetScalars().GetFloatData().GetData())
	case schemapb.DataType_Double:
		dataLen = len(field.GetScalars().GetDoubleData().GetData())
	case schemapb.DataType_Timestamptz:
		dataLen = len(field.GetScalars().GetTimestamptzData().GetData())
	case schemapb.DataType_VarChar, schemapb.DataType_Text:
		dataLen = len(field.GetScalars().GetStringData().GetData())
	default:
		return nil
	}
	if dataLen == len(valid) {
		return nil
	}
	slots, _ := typeutil.BuildNullableVectorDataIndices(valid)
	return slots
}

func compareSearchResultTieKey(dataA *schemapb.SearchResultData, idxA int64, dataB *schemapb.SearchResultData, idxB int64) bool {
	pkA := typeutil.GetPK(dataA.GetIds(), idxA)
	pkB := typeutil.GetPK(dataB.GetIds(), idxB)
	if typeutil.ComparePK(pkA, pkB) {
		return true
	}
	if typeutil.ComparePK(pkB, pkA) {
		return false
	}
	elemsA := dataA.GetElementIndices().GetData()
	elemsB := dataB.GetElementIndices().GetData()
	if idxA >= 0 && int(idxA) < len(elemsA) && idxB >= 0 && int(idxB) < len(elemsB) {
		return elemsA[idxA] < elemsB[idxB]
	}
	return false
}

func mergeSearchMetadata(out, chunk *internalpb.SearchResults) {
	if out.MetricType == "" {
		out.MetricType = chunk.GetMetricType()
	}
	out.IsTopkReduce = out.IsTopkReduce || chunk.GetIsTopkReduce()
	out.IsRecallEvaluation = out.IsRecallEvaluation || chunk.GetIsRecallEvaluation()
	out.ScannedRemoteBytes += chunk.GetScannedRemoteBytes()
	out.ScannedTotalBytes += chunk.GetScannedTotalBytes()
	if cost := chunk.GetCostAggregation(); cost != nil {
		if out.CostAggregation == nil {
			out.CostAggregation = &internalpb.CostAggregation{
				ResponseTime: cost.GetResponseTime(),
				ServiceTime:  cost.GetServiceTime(),
				TotalNQ:      cost.GetTotalNQ(),
			}
		}
		out.CostAggregation.TotalRelatedDataSize += cost.GetTotalRelatedDataSize()
		if out.CostAggregation.GetResponseTime() < cost.GetResponseTime() {
			out.CostAggregation.ResponseTime = cost.GetResponseTime()
			out.CostAggregation.ServiceTime = cost.GetServiceTime()
			out.CostAggregation.TotalNQ = cost.GetTotalNQ()
		}
	}
	if len(chunk.GetChannelsMvcc()) > 0 && out.ChannelsMvcc == nil {
		out.ChannelsMvcc = make(map[string]uint64)
	}
	for ch, ts := range chunk.GetChannelsMvcc() {
		out.ChannelsMvcc[ch] = ts
	}
}

func (s *OrderedReduceStream) fail(err error) error {
	if closeErr := s.closeChildren(); closeErr != nil {
		mlog.Warn(context.Background(), "failed to close Search child streams", mlog.Err(closeErr))
	}
	return err
}

func (s *OrderedReduceStream) Close() error {
	s.childStreams.Cancel()
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	return s.closeChildren()
}

func (s *OrderedReduceStream) closeChildren() error {
	s.finished = true
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	s.closeErr = s.childStreams.Close()
	clear(s.childBuffers)
	s.groups, s.seen = nil, nil
	return s.closeErr
}

func (s *OrderedReduceStream) Interrupt() (*internalpb.SearchResults, error) {
	return nil, merr.ErrServiceUnimplemented
}
