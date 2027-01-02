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
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	commonpb "github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ReduceStream specializes the shared stream contract for Query results.
// The first Chunk carries HasMoreResult: whether matching rows exist beyond
// this stream's current result, not whether more Chunks will arrive. It is
// known before any rows are emitted and may be omitted from later Chunks.
type ReduceStream = reduce.ReduceStream[*internalpb.RetrieveResults]

// queryReduceUnit is one reducible Query row, retaining its fields and timestamp for ordering and deduplication.
type queryReduceUnit struct {
	result   *internalpb.RetrieveResults
	rowIndex int64
	byteSize int
}

func (u queryReduceUnit) pk() any {
	return typeutil.GetPK(u.result.GetIds(), u.rowIndex)
}

func (u queryReduceUnit) timestamp() int64 {
	timestamps := queryutil.ExtractTimestamps(u.result)
	if u.rowIndex >= int64(len(timestamps)) {
		return 0
	}
	return timestamps[u.rowIndex]
}

func (u queryReduceUnit) fieldData(fieldID int64) (*schemapb.FieldData, error) {
	for _, field := range u.result.GetFieldsData() {
		if field.GetFieldId() == fieldID {
			return field, nil
		}
	}
	return nil, merr.WrapErrServiceInternalMsg("Query ORDER BY field %d is missing from a child Chunk", fieldID)
}

func compareRetrieveUnits(left, right queryReduceUnit, orderByFields []*planpb.OrderByField) (int, error) {
	for _, orderByField := range orderByFields {
		leftField, err := left.fieldData(orderByField.GetFieldId())
		if err != nil {
			return 0, err
		}
		rightField, err := right.fieldData(orderByField.GetFieldId())
		if err != nil {
			return 0, err
		}
		if leftField.GetType() != rightField.GetType() {
			return 0, merr.WrapErrServiceInternalMsg(
				"Query ORDER BY field %d has inconsistent child types %s and %s",
				orderByField.GetFieldId(), leftField.GetType(), rightField.GetType())
		}
		comparison := queryutil.CompareFieldDataRows(
			leftField,
			int(left.rowIndex),
			rightField,
			int(right.rowIndex),
			leftField.GetType(),
			orderByField.GetAscending(),
			orderByField.GetNullsFirst(),
		)
		if comparison != 0 {
			return comparison, nil
		}
	}
	return queryutil.ComparePK(left.pk(), right.pk()), nil
}

type orderedChildBuffer struct {
	chunk         *internalpb.RetrieveResults
	cursor        int64
	hasMoreResult bool              // Retained from the first Chunk after its rows are consumed.
	sizeRow       func(int64) int64 // Sizes fields in the current source Chunk.
}

// reducibleByteSize counts a Unit's payload while its source Chunk is still buffered.
func (b *orderedChildBuffer) reducibleByteSize(u queryReduceUnit) (int, error) {
	if u.rowIndex < 0 || u.rowIndex >= int64(queryutil.GetRowCount(u.result)) {
		return 0, merr.WrapErrServiceInternalMsg("Query Unit row index %d is out of range", u.rowIndex)
	}
	idsSize, err := queryutil.IDsRowSize(u.result.GetIds(), u.rowIndex)
	if err != nil {
		return 0, err
	}
	size := idsSize + int(b.sizeRow(u.rowIndex))
	if indices := u.result.GetElementIndices(); u.result.GetElementLevel() && len(indices) > 0 {
		if u.rowIndex >= int64(len(indices)) {
			return 0, merr.WrapErrServiceInternalMsg("Query Unit element index %d is out of range", u.rowIndex)
		}
		size += 4 * len(indices[u.rowIndex].GetIndices())
	}
	return size, nil
}

func (b *orderedChildBuffer) hasUnit() bool {
	return b.chunk != nil && int(b.cursor) < typeutil.GetSizeOfIDs(b.chunk.GetIds())
}

func (b *orderedChildBuffer) front() queryReduceUnit {
	return queryReduceUnit{result: b.chunk, rowIndex: b.cursor}
}

func (b *orderedChildBuffer) pop() queryReduceUnit {
	unit := b.front()
	b.cursor++
	if !b.hasUnit() {
		b.chunk = nil
		b.cursor = 0
		b.sizeRow = nil
	}
	return unit
}

func (b *orderedChildBuffer) accept(chunk *internalpb.RetrieveResults) error {
	if b.hasUnit() {
		return merr.WrapErrServiceInternalMsg("Query child Buffer already contains Units")
	}
	if err := queryutil.ValidateElementLevelConsistency([]*internalpb.RetrieveResults{chunk}, nil); err != nil {
		return err
	}
	b.hasMoreResult = b.hasMoreResult || chunk.GetHasMoreResult()
	rowCount := typeutil.GetSizeOfIDs(chunk.GetIds())
	if rowCount > 0 && len(chunk.GetFieldsData()) == 0 {
		return merr.WrapErrServiceInternalMsg("Query Chunk contains %d IDs without field data", rowCount)
	}
	if rowCount == 0 {
		return nil
	}
	b.chunk = chunk
	b.cursor = 0
	b.sizeRow = queryutil.NewOrderedRowSizeCalculator(chunk.GetFieldsData(), chunk.GetComputedResults(), nil).RowSize
	return nil
}

// OrderedReduceStream merges Query rows in order until its input is exhausted or closed.
type OrderedReduceStream struct {
	recvMu       sync.Mutex                                        // Serializes Recv and cleanup after cancellation.
	childStreams *reduce.ChildStreams[*internalpb.RetrieveResults] // Receives and closes child streams.
	childBuffers []orderedChildBuffer                              // Holds each child's current Chunk and row cursor.

	chunkBytes     int                           // Reducible-payload byte threshold for output Chunks.
	reduceType     reduce.IReduceType            // Controls when drained child streams end reduction.
	orderByFields  []*planpb.OrderByField        // Query ORDER BY: columns and directions used for comparison.
	hasLastPK      bool                          // Whether lastPK has been initialized.
	lastPK         any                           // Last selected PK, used for ordering and duplicate checks.
	deduplicatePKs bool                          // Per-vchannel Query: resolve duplicate PK versions by timestamp.
	outputBuffer   []queryReduceUnit             // Holds an oversize Unit deferred to the next Chunk.
	seenPKs        map[any]struct{}              // Query ORDER BY: detect duplicate PKs across vchannels.
	hasLimit       bool                          // Enforces remaining on Proxy plain non-ORDER BY Query.
	remaining      int64                         // Positive candidate window (rows or elements) when hasLimit is true.
	orderByLimit   int64                         // Per-vchannel Query ORDER BY: candidate limit after deduplication.
	outputChunks   []*internalpb.RetrieveResults // Query ORDER BY: sorted Chunks prepared after draining workers.
	outputIndex    int                           // Index of the next prepared ORDER BY Chunk.

	elementLevel      bool                  // Element-level Query: whether input rows represent elements.
	elementLevelKnown bool                  // Whether an input Chunk established elementLevel.
	computedFields    []*schemapb.FieldData // QueryScan: empty computed-column templates, without input rows.
	computedKnown     bool                  // Whether input established the QueryScan computed-column layout.

	collectReadUsage  bool                        // Whether each child's first Chunk must report QueryReadUsage.
	childMetadataSeen []bool                      // Tracks first-Chunk metadata ingestion per child stream.
	unseenChildren    int                         // Number of child streams that have not yet delivered Chunk 0.
	readUsage         *internalpb.QueryReadUsage  // Summed QueryReadUsage across child first Chunks.
	metadata          *internalpb.RetrieveResults // Metadata accumulated from child Chunks.
	metadataEmitted   bool                        // Whether metadata has been attached to an output Chunk.
	closed            bool                        // Whether child streams and retained buffers were released.
	finished          bool                        // Whether subsequent Recv calls return EOF.
	closeErr          error                       // Result of closing child streams.
}

// NewReduceStream creates the Query ReduceStream selected by request semantics.
func NewReduceStream(
	ctx context.Context,
	request *internalpb.RetrieveRequest,
	schema *schemapb.CollectionSchema,
	childStreams []ReduceStream,
	chunkBytes int,
) (ReduceStream, error) {
	if request == nil {
		return nil, merr.WrapErrServiceInternalMsg("NewReduceStream requires a Query request")
	}
	if len(request.GetGroupByFieldIds()) > 0 || len(request.GetAggregates()) > 0 {
		if schema == nil {
			return nil, merr.WrapErrServiceInternalMsg("Query aggregation ReduceStream requires a collection schema")
		}
		return newUnOrderedReduceStream(ctx, request, schema, childStreams, chunkBytes)
	}
	if request.GetIsCount() {
		return nil, merr.WrapErrServiceUnimplemented(status.Error(codes.Unimplemented, "Query ReduceStream requires an aggregate plan for count"))
	}
	unlimited := request.GetLimit() == typeutil.Unlimited && len(request.GetOrderByFields()) == 0
	if request.GetLimit() <= 0 && !unlimited {
		return nil, merr.WrapErrServiceInternalMsg("invalid Query ReduceStream limit %d", request.GetLimit())
	}
	if chunkBytes <= 0 {
		return nil, merr.WrapErrServiceInternalMsg("Query ReduceStream requires positive Chunk bytes, got %d", chunkBytes)
	}
	for i, childStream := range childStreams {
		if childStream == nil {
			return nil, merr.WrapErrServiceInternalMsg("Query ReduceStream child stream %d is nil", i)
		}
	}

	stream := &OrderedReduceStream{
		childStreams:     reduce.NewChildStreams[*internalpb.RetrieveResults](childStreams),
		childBuffers:     make([]orderedChildBuffer, len(childStreams)),
		chunkBytes:       chunkBytes,
		reduceType:       reduce.ToReduceType(request.GetReduceType()),
		orderByFields:    request.GetOrderByFields(),
		collectReadUsage: request.GetCollectQueryReadUsage(),
	}
	if stream.collectReadUsage {
		stream.childMetadataSeen = make([]bool, len(childStreams))
		stream.unseenChildren = len(childStreams)
		stream.readUsage = &internalpb.QueryReadUsage{}
	}
	if len(stream.orderByFields) > 0 {
		stream.seenPKs = make(map[any]struct{})
	} else if request.GetLimit() > 0 {
		stream.hasLimit = true
		stream.remaining = request.GetLimit()
	}
	return stream, nil
}

// NewShardReduceStream resolves worker duplicate PKs by timestamp.
// ORDER BY drains workers before sorting because a later version can change rank.
func NewShardReduceStream(ctx context.Context, request *internalpb.RetrieveRequest, schema *schemapb.CollectionSchema, childStreams []ReduceStream, chunkBytes int) (ReduceStream, error) {
	stream, err := NewReduceStream(ctx, request, schema, childStreams, chunkBytes)
	if err != nil {
		return nil, err
	}
	if ordered, ok := stream.(*OrderedReduceStream); ok {
		ordered.hasLimit = false
		if len(ordered.orderByFields) == 0 {
			ordered.deduplicatePKs = true
		} else {
			ordered.orderByLimit = request.GetLimit()
			ordered.seenPKs = nil
		}
	}
	return stream, nil
}

func (s *OrderedReduceStream) Recv() (*internalpb.RetrieveResults, error) {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()

	if s.finished {
		return nil, io.EOF
	}
	if s.closed {
		return nil, io.ErrClosedPipe
	}
	if s.orderByLimit > 0 {
		return s.recvOrderBy()
	}

	outputBuffer := s.outputBuffer
	s.outputBuffer = nil
	outputBytes := 0
	for _, unit := range outputBuffer {
		outputBytes += unit.byteSize
	}
	for s.deduplicatePKs || (outputBytes < s.chunkBytes && (!s.hasLimit || s.remaining > 0)) {
		readyBuffers, err := s.getReadyBuffers()
		if err != nil {
			return nil, s.fail(err)
		}
		if len(readyBuffers) == 0 {
			break
		}

		var chunkReady bool
		outputBuffer, outputBytes, chunkReady, err = s.produceNextUnit(readyBuffers, outputBuffer, outputBytes)
		if err != nil {
			return nil, s.fail(err)
		}
		if chunkReady {
			break
		}
	}

	if len(outputBuffer) == 0 {
		s.finished = true
		if (s.metadata != nil || s.collectReadUsage) && !s.metadataEmitted {
			chunk := &internalpb.RetrieveResults{Status: merr.Success(), ComputedResults: s.computedFields}
			s.attachMetadata(chunk)
			if err := s.closeChildren(); err != nil {
				return nil, err
			}
			return chunk, nil
		}
		if err := s.closeChildren(); err != nil {
			return nil, err
		}
		return nil, io.EOF
	}

	last := len(outputBuffer) - 1
	if s.deduplicatePKs && last > 0 && outputBuffer[last].byteSize > s.chunkBytes {
		// A newer version can turn the trailing Unit into an oversized Unit.
		// Keep it for the next Recv so it is still emitted alone.
		s.outputBuffer = []queryReduceUnit{outputBuffer[last]}
		outputBuffer = outputBuffer[:last]
	}
	chunk, err := buildRetrieveChunk(outputBuffer)
	if err != nil {
		return nil, s.fail(err)
	}
	s.attachMetadata(chunk)
	return chunk, nil
}

// produceNextUnit appends a row or replaces the trailing row with a newer version.
// It returns the updated buffer, its byte size, and whether the Chunk is ready.
func (s *OrderedReduceStream) produceNextUnit(readyBuffers []*orderedChildBuffer, outputBuffer []queryReduceUnit, outputBytes int) ([]queryReduceUnit, int, bool, error) {
	winner := readyBuffers[0]
	duplicateWinnerPK := false
	for _, candidate := range readyBuffers[1:] {
		comparison, err := compareRetrieveUnits(candidate.front(), winner.front(), s.orderByFields)
		if err != nil {
			return outputBuffer, outputBytes, false, err
		}
		// Match Batch: select the newest available version before a child drains.
		if comparison < 0 {
			winner = candidate
			duplicateWinnerPK = false
		} else if comparison == 0 {
			if s.deduplicatePKs {
				if candidate.front().timestamp() > winner.front().timestamp() {
					winner = candidate
				}
			} else if s.seenPKs == nil {
				duplicateWinnerPK = true
			}
		}
	}

	selected := winner.front()
	// Resolve the trailing PK even after the byte threshold is reached.
	// Returning its Chunk first would make a newer row in the next input Chunk too late.
	if s.deduplicatePKs && len(outputBuffer) > 0 && queryutil.ComparePK(selected.pk(), s.lastPK) == 0 {
		last := len(outputBuffer) - 1
		if timestamp := selected.timestamp(); timestamp != 0 && timestamp > outputBuffer[last].timestamp() {
			unitBytes, err := winner.reducibleByteSize(selected)
			if err != nil {
				return outputBuffer, outputBytes, false, err
			}
			selected.byteSize = unitBytes
			outputBytes += unitBytes - outputBuffer[last].byteSize
			outputBuffer[last] = selected
		}
		winner.pop()
		return outputBuffer, outputBytes, false, nil
	}
	if outputBytes >= s.chunkBytes {
		return outputBuffer, outputBytes, true, nil
	}
	unitBytes, err := winner.reducibleByteSize(selected)
	if err != nil {
		return outputBuffer, outputBytes, false, err
	}
	if unitBytes > s.chunkBytes && len(outputBuffer) > 0 {
		return outputBuffer, outputBytes, true, nil
	}

	unit := winner.pop()
	unit.byteSize = unitBytes
	if s.seenPKs != nil {
		if _, exists := s.seenPKs[unit.pk()]; exists {
			return outputBuffer, outputBytes, false, merr.WrapErrDataIntegrityMsg("duplicate PK %v found across Query child streams", unit.pk())
		}
		s.seenPKs[unit.pk()] = struct{}{}
	}
	if s.hasLastPK {
		comparison := queryutil.ComparePK(unit.pk(), s.lastPK)
		if comparison == 0 {
			return outputBuffer, outputBytes, false, merr.WrapErrDataIntegrityMsg("duplicate PK %v found across Query child streams", unit.pk())
		}
		if len(s.orderByFields) == 0 && comparison < 0 {
			return outputBuffer, outputBytes, false, merr.WrapErrServiceInternalMsg("Query child streams are not ordered by primary key")
		}
	}
	if duplicateWinnerPK {
		// Plain cross-vchannel Query: a sibling vchannel head carried the same PK
		// during winner selection, so reject even if this row fills the LIMIT window.
		return outputBuffer, outputBytes, false, merr.WrapErrDataIntegrityMsg("duplicate PK %v found across Query child streams", unit.pk())
	}
	s.lastPK = unit.pk()
	s.hasLastPK = true
	if s.hasLimit {
		n := int64(1)
		if s.elementLevel {
			n = int64(len(unit.result.GetElementIndices()[unit.rowIndex].GetIndices()))
		}
		s.remaining -= n
		if s.remaining <= 0 {
			return append(outputBuffer, unit), outputBytes + unitBytes, true, nil
		}
	}
	return append(outputBuffer, unit), outputBytes + unitBytes, false, nil
}

func (s *OrderedReduceStream) getReadyBuffers() ([]*orderedChildBuffer, error) {
	// Every active child supplies its first Chunk before our first output, so
	// HasMoreResult can be forwarded then, even if that child reaches EOF later.
	err := s.childStreams.ReceiveUntilReady(
		func(childIndex int) bool {
			return s.childBuffers[childIndex].hasUnit()
		},
		func(childIndex int, chunk *internalpb.RetrieveResults) error {
			if chunk == nil {
				return merr.WrapErrServiceInternalMsg("Query child stream %d returned a nil Chunk", childIndex)
			}
			if !merr.Ok(chunk.GetStatus()) {
				return merr.Wrapf(merr.Error(chunk.GetStatus()), "Query child stream %d returned a failed Chunk", childIndex)
			}
			if err := s.acceptReadUsage(childIndex, chunk.GetCostAggregation().GetQueryReadUsage()); err != nil {
				return err
			}
			s.acceptMetadata(chunk)
			if err := s.childBuffers[childIndex].accept(chunk); err != nil {
				return merr.Wrapf(err, "Query child stream %d returned an invalid Chunk", childIndex)
			}
			if len(chunk.GetComputedResults()) > 0 || s.childBuffers[childIndex].hasUnit() {
				if s.computedKnown && len(chunk.GetComputedResults()) != len(s.computedFields) {
					return merr.WrapErrServiceInternalMsg("inconsistent computed column count")
				}
				// Validate each received payload once, even if its rows lose deduplication.
				computed, err := queryutil.PrepareComputedResults([]*internalpb.RetrieveResults{
					{ComputedResults: s.computedFields}, chunk,
				})
				if err != nil {
					return err
				}
				if !s.computedKnown {
					s.computedFields, s.computedKnown = computed, true
				}
			}
			if s.childBuffers[childIndex].hasUnit() || chunk.GetElementLevel() {
				if s.elementLevelKnown && s.elementLevel != chunk.GetElementLevel() {
					return merr.WrapErrServiceInternalMsg("Query child stream %d returned an inconsistent element-level flag", childIndex)
				}
				s.elementLevel, s.elementLevelKnown = chunk.GetElementLevel(), true
			}
			return nil
		},
	)
	if err != nil {
		return nil, err
	}

	if s.collectReadUsage && s.unseenChildren > 0 {
		for i := range s.childMetadataSeen {
			if s.childStreams.IsDrained(i) && !s.childMetadataSeen[i] {
				return nil, querymeter.WrapErrMissingReadUsage()
			}
		}
	}

	ready := make([]*orderedChildBuffer, 0, len(s.childBuffers))
	for i := range s.childBuffers {
		// EOF ends only this child's current result. Iterator reduction must
		// stop if matching rows remain outside it, rather than skip those rows.
		if len(s.orderByFields) == 0 && reduce.ShouldStopWhenDrained(s.reduceType) &&
			s.childStreams.IsDrained(i) && s.childBuffers[i].hasMoreResult {
			return nil, nil
		}
		if s.childBuffers[i].hasUnit() {
			ready = append(ready, &s.childBuffers[i])
		}
	}
	return ready, nil
}

func (s *OrderedReduceStream) acceptReadUsage(childIndex int, usage *internalpb.QueryReadUsage) error {
	if !s.collectReadUsage || s.childMetadataSeen[childIndex] {
		return nil
	}
	s.childMetadataSeen[childIndex] = true
	s.unseenChildren--
	return querymeter.AddReadUsage(s.readUsage, usage)
}

func (s *OrderedReduceStream) acceptMetadata(chunk *internalpb.RetrieveResults) {
	if s.metadataEmitted {
		return
	}
	if s.metadata == nil {
		s.metadata = &internalpb.RetrieveResults{Status: merr.Success(), ReqID: chunk.GetReqID()}
		if chunk.GetBase() != nil {
			s.metadata.Base = proto.Clone(chunk.GetBase()).(*commonpb.MsgBase)
		}
	}
	s.metadata.SealedSegmentIDsRetrieved = append(s.metadata.SealedSegmentIDsRetrieved, chunk.GetSealedSegmentIDsRetrieved()...)
	s.metadata.ChannelIDsRetrieved = append(s.metadata.ChannelIDsRetrieved, chunk.GetChannelIDsRetrieved()...)
	s.metadata.GlobalSealedSegmentIDs = append(s.metadata.GlobalSealedSegmentIDs, chunk.GetGlobalSealedSegmentIDs()...)
	s.metadata.AllRetrieveCount += chunk.GetAllRetrieveCount()
	s.metadata.HasMoreResult = s.metadata.GetHasMoreResult() || chunk.GetHasMoreResult()
	s.metadata.ScannedRemoteBytes += chunk.GetScannedRemoteBytes()
	s.metadata.ScannedTotalBytes += chunk.GetScannedTotalBytes()
	s.metadata.FeatureBits |= chunk.GetFeatureBits()
	s.metadata.MvccTimestamp = max(s.metadata.GetMvccTimestamp(), chunk.GetMvccTimestamp())
	s.metadata.CostAggregation = mergeQueryCost(s.metadata.GetCostAggregation(), chunk.GetCostAggregation())
}

func (s *OrderedReduceStream) attachMetadata(chunk *internalpb.RetrieveResults) {
	chunk.ElementLevel = s.elementLevel
	if s.metadataEmitted || (s.metadata == nil && !s.collectReadUsage) {
		return
	}
	if s.metadata != nil {
		metadata := s.metadata
		chunk.Base = metadata.GetBase()
		chunk.ReqID = metadata.GetReqID()
		chunk.SealedSegmentIDsRetrieved = append([]int64(nil), metadata.GetSealedSegmentIDsRetrieved()...)
		chunk.ChannelIDsRetrieved = append([]string(nil), metadata.GetChannelIDsRetrieved()...)
		chunk.GlobalSealedSegmentIDs = append([]int64(nil), metadata.GetGlobalSealedSegmentIDs()...)
		chunk.CostAggregation = metadata.GetCostAggregation()
		chunk.AllRetrieveCount = metadata.GetAllRetrieveCount()
		chunk.HasMoreResult = metadata.GetHasMoreResult()
		chunk.ScannedRemoteBytes = metadata.GetScannedRemoteBytes()
		chunk.ScannedTotalBytes = metadata.GetScannedTotalBytes()
		chunk.FeatureBits = metadata.GetFeatureBits()
		chunk.MvccTimestamp = metadata.GetMvccTimestamp()
	}
	if s.collectReadUsage {
		if chunk.CostAggregation == nil {
			chunk.CostAggregation = &internalpb.CostAggregation{}
		}
		chunk.CostAggregation.QueryReadUsage = s.readUsage
	}
	s.metadataEmitted = true
	s.metadata = nil
	s.readUsage = nil
}

func buildRetrieveChunk(units []queryReduceUnit) (*internalpb.RetrieveResults, error) {
	results := make([]*internalpb.RetrieveResults, 0, len(units))
	resultIndexes := make(map[*internalpb.RetrieveResults]int)
	rows := make([]queryutil.RowRef, len(units))
	for i, unit := range units {
		index, exists := resultIndexes[unit.result]
		if !exists {
			index = len(results)
			resultIndexes[unit.result] = index
			results = append(results, unit.result)
		}
		rows[i] = queryutil.NewRowRef(index, unit.rowIndex)
	}
	chunk, err := queryutil.BuildMergedRetrieveResults(results, rows, nil)
	if err != nil {
		return nil, err
	}
	chunk.Status = merr.Success()
	return chunk, nil
}

// UnOrderedReduceStream merges Query groups and aggregates without depending on child arrival order.
type UnOrderedReduceStream struct {
	ctx          context.Context
	cancel       context.CancelFunc
	recvMu       sync.Mutex                                        // Serializes Recv and cleanup after cancellation.
	childStreams *reduce.ChildStreams[*internalpb.RetrieveResults] // Receives and closes child streams.
	childBuffers []*internalpb.RetrieveResults                     // Holds available partial results, one Chunk per child.
	reducer      *agg.GroupAggReducer                              // Decodes, merges and encodes aggregate partials.
	outputBuffer *agg.GroupAggBuffer                               // Query Group By: accumulates partials by group; nil for global aggregation.
	chunkBytes   int                                               // Reducible-payload byte threshold for output Chunks.

	outputChunks      []*internalpb.RetrieveResults // Partial aggregate Chunks prepared after all children drain.
	outputIndex       int                           // Index of the next prepared Chunk.
	collectReadUsage  bool                          // Whether each child's first Chunk must report QueryReadUsage.
	childMetadataSeen []bool                        // Tracks first-Chunk metadata ingestion per child stream.
	unseenChildren    int                           // Number of child streams that have not yet delivered Chunk 0.
	readUsage         *internalpb.QueryReadUsage    // Summed QueryReadUsage across child first Chunks.
	metadata          *internalpb.RetrieveResults   // Metadata accumulated from child Chunks.
	closed            bool                          // Whether child streams and retained buffers were released.
	finished          bool                          // Whether subsequent Recv calls return EOF.
	closeErr          error                         // Result of closing child streams.
}

func newUnOrderedReduceStream(
	ctx context.Context,
	request *internalpb.RetrieveRequest,
	schema *schemapb.CollectionSchema,
	childStreams []ReduceStream,
	chunkBytes int,
) (ReduceStream, error) {
	if chunkBytes <= 0 {
		return nil, merr.WrapErrServiceInternalMsg("Query ReduceStream requires positive Chunk bytes, got %d", chunkBytes)
	}
	for i, childStream := range childStreams {
		if childStream == nil {
			return nil, merr.WrapErrServiceInternalMsg("Query ReduceStream child stream %d is nil", i)
		}
	}
	reducer := agg.NewGroupAggReducer(request.GetGroupByFieldIds(), request.GetAggregates(), typeutil.Unlimited, schema)
	var outputBuffer *agg.GroupAggBuffer
	if len(request.GetGroupByFieldIds()) > 0 {
		outputBuffer = reducer.NewBuffer()
	}
	ctx, cancel := context.WithCancel(ctx)
	stream := &UnOrderedReduceStream{
		ctx: ctx, cancel: cancel,
		childStreams:     reduce.NewChildStreams[*internalpb.RetrieveResults](childStreams),
		childBuffers:     make([]*internalpb.RetrieveResults, len(childStreams)),
		reducer:          reducer,
		outputBuffer:     outputBuffer,
		chunkBytes:       chunkBytes,
		collectReadUsage: request.GetCollectQueryReadUsage(),
	}
	if stream.collectReadUsage {
		stream.childMetadataSeen = make([]bool, len(childStreams))
		stream.unseenChildren = len(childStreams)
		stream.readUsage = &internalpb.QueryReadUsage{}
	}
	return stream, nil
}

func (s *UnOrderedReduceStream) Recv() (*internalpb.RetrieveResults, error) {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()

	if s.finished {
		return nil, io.EOF
	}
	if s.closed {
		return nil, io.ErrClosedPipe
	}

	if s.outputChunks == nil {
		// Global aggregation retains one mergeable partial, not a map of groups.
		reduced := &agg.PartialAggregationResult{}
		for {
			readyBuffers, err := s.getReadyBuffers()
			if err != nil {
				return nil, s.fail(err)
			}
			if len(readyBuffers) == 0 {
				break
			}

			partialResults := make([]*agg.PartialAggregationResult, len(readyBuffers))
			for i, readyBuffer := range readyBuffers {
				partial, err := s.reducer.DecodePartial(readyBuffer.GetFieldsData(), 0)
				if err != nil {
					return nil, s.fail(err)
				}
				partialResults[i] = partial
			}
			if s.outputBuffer != nil {
				// Group By retains earlier contributions in outputBuffer's group map.
				err = s.outputBuffer.Merge(s.ctx, partialResults)
			} else {
				// Global aggregation has no group map. Merge is stateless, so include
				// the partial accumulated from earlier Chunks.
				partialResults = append(partialResults, reduced)
				reduced, err = s.reducer.Merge(s.ctx, partialResults)
			}
			if err != nil {
				return nil, s.fail(err)
			}
			for i := range s.childBuffers {
				s.childBuffers[i] = nil
			}
		}

		if s.outputBuffer != nil {
			var err error
			reduced, err = s.outputBuffer.Drain()
			if err != nil {
				return nil, s.fail(err)
			}
		}
		result, err := s.reducer.EncodePartial(reduced)
		if err != nil {
			return nil, s.fail(err)
		}
		result.Status = merr.Success()
		s.attachMetadata(result)
		s.outputChunks = nil
		err = splitRetrieveResult(result, s.chunkBytes, true, func(chunk *internalpb.RetrieveResults) error {
			s.outputChunks = append(s.outputChunks, chunk)
			return nil
		})
		if err != nil {
			return nil, s.fail(err)
		}
		s.reducer = nil
		s.outputBuffer = nil
	}

	if s.outputIndex < len(s.outputChunks) {
		chunk := s.outputChunks[s.outputIndex]
		s.outputChunks[s.outputIndex] = nil
		s.outputIndex++
		return chunk, nil
	}

	s.finished = true
	if err := s.closeChildren(); err != nil {
		return nil, err
	}
	return nil, io.EOF
}

func (s *UnOrderedReduceStream) getReadyBuffers() ([]*internalpb.RetrieveResults, error) {
	err := s.childStreams.ReceiveAnyReady(
		func(childIndex int) bool {
			return s.childBuffers[childIndex] != nil
		},
		func(childIndex int, chunk *internalpb.RetrieveResults) error {
			if chunk == nil {
				return merr.WrapErrServiceInternalMsg("Query child stream %d returned a nil Chunk", childIndex)
			}
			if !merr.Ok(chunk.GetStatus()) {
				return merr.Wrapf(merr.Error(chunk.GetStatus()), "Query child stream %d returned a failed Chunk", childIndex)
			}
			if err := s.acceptReadUsage(childIndex, chunk.GetCostAggregation().GetQueryReadUsage()); err != nil {
				return err
			}
			s.acceptMetadata(chunk)
			s.childBuffers[childIndex] = chunk
			return nil
		},
	)
	if err != nil {
		return nil, err
	}

	if s.collectReadUsage && s.unseenChildren > 0 {
		for i := range s.childMetadataSeen {
			if s.childStreams.IsDrained(i) && !s.childMetadataSeen[i] {
				return nil, querymeter.WrapErrMissingReadUsage()
			}
		}
	}

	ready := make([]*internalpb.RetrieveResults, 0, len(s.childBuffers))
	for _, childBuffer := range s.childBuffers {
		if childBuffer != nil {
			ready = append(ready, childBuffer)
		}
	}
	return ready, nil
}

func (s *UnOrderedReduceStream) acceptReadUsage(childIndex int, usage *internalpb.QueryReadUsage) error {
	if !s.collectReadUsage || s.childMetadataSeen[childIndex] {
		return nil
	}
	s.childMetadataSeen[childIndex] = true
	s.unseenChildren--
	return querymeter.AddReadUsage(s.readUsage, usage)
}

func (s *UnOrderedReduceStream) acceptMetadata(chunk *internalpb.RetrieveResults) {
	if s.metadata == nil {
		s.metadata = &internalpb.RetrieveResults{Status: merr.Success(), ReqID: chunk.GetReqID()}
		if chunk.GetBase() != nil {
			s.metadata.Base = proto.Clone(chunk.GetBase()).(*commonpb.MsgBase)
		}
	}
	s.metadata.SealedSegmentIDsRetrieved = append(s.metadata.SealedSegmentIDsRetrieved, chunk.GetSealedSegmentIDsRetrieved()...)
	s.metadata.ChannelIDsRetrieved = append(s.metadata.ChannelIDsRetrieved, chunk.GetChannelIDsRetrieved()...)
	s.metadata.GlobalSealedSegmentIDs = append(s.metadata.GlobalSealedSegmentIDs, chunk.GetGlobalSealedSegmentIDs()...)
	s.metadata.AllRetrieveCount += chunk.GetAllRetrieveCount()
	s.metadata.HasMoreResult = s.metadata.GetHasMoreResult() || chunk.GetHasMoreResult()
	s.metadata.ScannedRemoteBytes += chunk.GetScannedRemoteBytes()
	s.metadata.ScannedTotalBytes += chunk.GetScannedTotalBytes()
	s.metadata.FeatureBits |= chunk.GetFeatureBits()
	s.metadata.MvccTimestamp = max(s.metadata.GetMvccTimestamp(), chunk.GetMvccTimestamp())
	s.metadata.CostAggregation = mergeQueryCost(s.metadata.GetCostAggregation(), chunk.GetCostAggregation())
}

func (s *UnOrderedReduceStream) attachMetadata(chunk *internalpb.RetrieveResults) {
	if s.metadata != nil {
		metadata := s.metadata
		chunk.Base = metadata.GetBase()
		chunk.ReqID = metadata.GetReqID()
		chunk.SealedSegmentIDsRetrieved = append([]int64(nil), metadata.GetSealedSegmentIDsRetrieved()...)
		chunk.ChannelIDsRetrieved = append([]string(nil), metadata.GetChannelIDsRetrieved()...)
		chunk.GlobalSealedSegmentIDs = append([]int64(nil), metadata.GetGlobalSealedSegmentIDs()...)
		chunk.CostAggregation = metadata.GetCostAggregation()
		chunk.AllRetrieveCount = metadata.GetAllRetrieveCount()
		chunk.HasMoreResult = metadata.GetHasMoreResult()
		chunk.ScannedRemoteBytes = metadata.GetScannedRemoteBytes()
		chunk.ScannedTotalBytes = metadata.GetScannedTotalBytes()
		chunk.FeatureBits = metadata.GetFeatureBits()
		chunk.MvccTimestamp = metadata.GetMvccTimestamp()
		s.metadata = nil
	}
	if s.collectReadUsage {
		if chunk.CostAggregation == nil {
			chunk.CostAggregation = &internalpb.CostAggregation{}
		}
		chunk.CostAggregation.QueryReadUsage = s.readUsage
		s.readUsage = nil
	}
}

func (s *UnOrderedReduceStream) fail(err error) error {
	if closeErr := s.closeChildren(); closeErr != nil {
		mlog.Warn(context.Background(), "failed to close Query child streams", mlog.Err(closeErr))
	}
	return err
}

func (s *UnOrderedReduceStream) Close() error {
	s.cancel()
	s.childStreams.Cancel()
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	return s.closeChildren()
}

// closeChildren runs with recvMu held, including on the Recv error path.
func (s *UnOrderedReduceStream) closeChildren() error {
	s.cancel()
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	s.closeErr = s.childStreams.Close()
	for i := range s.childBuffers {
		s.childBuffers[i] = nil
	}
	for i := range s.outputChunks {
		s.outputChunks[i] = nil
	}
	s.reducer = nil
	s.outputBuffer = nil
	s.metadata = nil
	s.readUsage = nil
	return s.closeErr
}

func (s *UnOrderedReduceStream) Interrupt() (*internalpb.RetrieveResults, error) {
	return nil, merr.WrapErrServiceUnimplemented(status.Error(codes.Unimplemented, "Query ReduceStream Interrupt is not implemented"))
}

// SplitRetrieveResult emits one materialized Query result as byte-threshold Chunks.
// A result that fits in one Chunk is forwarded unchanged, not copied.
// Multi-Chunk output uses zero-copy bounded sub-slicing suitable for immediate
// gRPC serialization; in-process streams that retain outputChunks call
// splitRetrieveResult(..., copyChunks=true) so consumed Chunks do not pin the
// full backing array.
func SplitRetrieveResult(result *internalpb.RetrieveResults, chunkBytes int, send func(*internalpb.RetrieveResults) error) error {
	return splitRetrieveResult(result, chunkBytes, false, send)
}

func splitRetrieveResult(result *internalpb.RetrieveResults, chunkBytes int, copyChunks bool, send func(*internalpb.RetrieveResults) error) error {
	if result == nil {
		return merr.WrapErrServiceInternalMsg("cannot split a nil Query result")
	}
	if !merr.Ok(result.GetStatus()) {
		return merr.Error(result.GetStatus())
	}
	if chunkBytes <= 0 {
		return merr.WrapErrServiceInternalMsg("Query Chunk bytes must be positive, got %d", chunkBytes)
	}
	if send == nil {
		return merr.WrapErrServiceInternalMsg("SplitRetrieveResult requires a send callback")
	}
	if _, err := queryutil.PrepareComputedResults([]*internalpb.RetrieveResults{result}); err != nil {
		return err
	}
	if err := queryutil.ValidateElementLevelConsistency([]*internalpb.RetrieveResults{result}, nil); err != nil {
		return err
	}
	rowCount := queryutil.GetRowCount(result)
	if rowCount == 0 {
		return send(result)
	}
	compactOffsets, err := queryutil.ValidateRetrieveResultBounds(result, rowCount)
	if err != nil {
		return err
	}

	first := true
	emit := func(start, end int) error {
		var chunk *internalpb.RetrieveResults
		var err error
		if copyChunks {
			rows := make([]queryutil.RowRef, end-start)
			for i := start; i < end; i++ {
				rows[i-start] = queryutil.NewRowRef(0, int64(i))
			}
			chunk, err = queryutil.BuildMergedRetrieveResults([]*internalpb.RetrieveResults{result}, rows, nil)
		} else {
			chunk, err = queryutil.RangeSliceRetrieveResults(result, start, end, compactOffsets)
		}
		if err != nil {
			return err
		}
		chunk.Status = merr.Success()
		if first {
			// Workers materialize the result before splitting it, so HasMoreResult is
			// already known. Carry it in the first Chunk, including an empty result.
			chunk.Base = result.GetBase()
			chunk.ReqID = result.GetReqID()
			chunk.SealedSegmentIDsRetrieved = append([]int64(nil), result.GetSealedSegmentIDsRetrieved()...)
			chunk.ChannelIDsRetrieved = append([]string(nil), result.GetChannelIDsRetrieved()...)
			chunk.GlobalSealedSegmentIDs = append([]int64(nil), result.GetGlobalSealedSegmentIDs()...)
			if result.GetCostAggregation() != nil {
				chunk.CostAggregation = proto.Clone(result.GetCostAggregation()).(*internalpb.CostAggregation)
			}
			chunk.AllRetrieveCount = result.GetAllRetrieveCount()
			chunk.HasMoreResult = result.GetHasMoreResult()
			chunk.ScannedRemoteBytes = result.GetScannedRemoteBytes()
			chunk.ScannedTotalBytes = result.GetScannedTotalBytes()
			chunk.FeatureBits = result.GetFeatureBits()
			chunk.MvccTimestamp = result.GetMvccTimestamp()
			first = false
		}
		return send(chunk)
	}

	start := 0
	accumulatedBytes := 0
	buffer := orderedChildBuffer{sizeRow: queryutil.NewOrderedRowSizeCalculator(result.GetFieldsData(), result.GetComputedResults(), nil).RowSize}
	for row := 0; row < rowCount; row++ {
		unitBytes, err := buffer.reducibleByteSize(queryReduceUnit{result: result, rowIndex: int64(row)})
		if err != nil {
			return err
		}
		if unitBytes > chunkBytes && row > start {
			if err := emit(start, row); err != nil {
				return err
			}
			start = row
			accumulatedBytes = 0
		}
		accumulatedBytes += unitBytes
		if first && row == rowCount-1 && (result.GetIds() == nil || result.GetIds().GetIdField() != nil) {
			// All Units fit one Chunk under the existing sizing rules. Forward
			// the original result unchanged instead of slicing.
			return send(result)
		}
		if accumulatedBytes < chunkBytes {
			continue
		}
		if err := emit(start, row+1); err != nil {
			return err
		}
		start = row + 1
		accumulatedBytes = 0
	}
	if start < rowCount {
		return emit(start, rowCount)
	}
	return nil
}

func mergeQueryCost(current, incoming *internalpb.CostAggregation) *internalpb.CostAggregation {
	if incoming == nil {
		return current
	}
	if current == nil {
		return &internalpb.CostAggregation{
			ResponseTime:         incoming.GetResponseTime(),
			ServiceTime:          incoming.GetServiceTime(),
			TotalNQ:              incoming.GetTotalNQ(),
			TotalRelatedDataSize: incoming.GetTotalRelatedDataSize(),
		}
	}
	totalRelatedDataSize := current.GetTotalRelatedDataSize() + incoming.GetTotalRelatedDataSize()
	if current.GetResponseTime() < incoming.GetResponseTime() {
		current = &internalpb.CostAggregation{
			ResponseTime: incoming.GetResponseTime(),
			ServiceTime:  incoming.GetServiceTime(),
			TotalNQ:      incoming.GetTotalNQ(),
		}
	}
	current.TotalRelatedDataSize = totalRelatedDataSize
	return current
}

func (s *OrderedReduceStream) fail(err error) error {
	if closeErr := s.closeChildren(); closeErr != nil {
		mlog.Warn(context.Background(), "failed to close Query child streams", mlog.Err(closeErr))
	}
	return err
}

func (s *OrderedReduceStream) Close() error {
	s.childStreams.Cancel()
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	return s.closeChildren()
}

// closeChildren runs with recvMu held, including on the Recv error path.
func (s *OrderedReduceStream) closeChildren() error {
	s.computedFields = nil
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	s.closeErr = s.childStreams.Close()
	for i := range s.childBuffers {
		s.childBuffers[i] = orderedChildBuffer{}
	}
	s.outputBuffer = nil
	s.outputChunks = nil
	s.seenPKs = nil
	s.metadata = nil
	s.readUsage = nil
	return s.closeErr
}

func (s *OrderedReduceStream) Interrupt() (*internalpb.RetrieveResults, error) {
	return nil, merr.WrapErrServiceUnimplemented(status.Error(codes.Unimplemented, "Query ReduceStream Interrupt is not implemented"))
}
