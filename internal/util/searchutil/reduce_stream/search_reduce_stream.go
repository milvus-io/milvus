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
	"math"
	"sync"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	commonpb "github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/searchutil/hitlocation"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/fastpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ReduceStream specializes the shared stream contract for Search results.
type ReduceStream = reduce.ReduceStream[*internalpb.SearchResults]

// searchReduceUnit is one reducible Search hit, retaining its score and query-vector index for ranking.
type searchReduceUnit struct {
	result     *internalpb.SearchResults  // Source Chunk retained while the Unit is buffered.
	data       *schemapb.SearchResultData // Decoded Search data for the source Chunk.
	queryIndex int64                      // Query vector to which the Unit belongs.
	rowIndex   int64                      // Row position in the source Search data.
	byteSize   int                        // Reducible-payload size of this Unit.
}

func (u searchReduceUnit) score() float32 {
	return u.data.GetScores()[u.rowIndex]
}

func (u searchReduceUnit) pk() any {
	return typeutil.GetPK(u.data.GetIds(), u.rowIndex)
}

type orderedOutputBuffer struct {
	units    []searchReduceUnit
	byteSize int
}

func (b *orderedOutputBuffer) isEmpty() bool {
	return len(b.units) == 0
}

type orderedChildBuffer struct {
	units    []searchReduceUnit
	cursor   int
	groupKey func(int) (uint64, []any)
	sizeRow  func(int64) int64 // Sizes fields and group keys in the current source Chunk.
}

// reducibleByteSize counts a Unit's payload while its source Chunk is still buffered.
func (b *orderedChildBuffer) reducibleByteSize(u searchReduceUnit) (int, error) {
	data, row := u.data, u.rowIndex
	if data == nil || row < 0 || row >= int64(len(data.GetScores())) {
		return 0, merr.WrapErrServiceInternalMsg("Search Unit row %d is out of range", row)
	}
	idsSize, err := queryutil.IDsRowSize(data.GetIds(), row)
	if err != nil {
		return 0, err
	}
	size := idsSize + 4 + int(b.sizeRow(row)) // Include one float32 score.
	if u.result.GetHitLocations() != nil {
		size += 16 // Segment ID and row offset.
		if len(u.result.HitLocations.SourceIndices) > 0 {
			size += 4
		}
	}
	if indices := data.GetElementIndices(); indices != nil {
		if row >= int64(len(indices.GetData())) {
			return 0, merr.WrapErrServiceInternalMsg("Search Unit element index %d is out of range", row)
		}
		size += 8
	}
	return size, nil
}

func (b *orderedChildBuffer) hasUnit() bool {
	return b.cursor < len(b.units)
}

func (b *orderedChildBuffer) front() searchReduceUnit {
	return b.units[b.cursor]
}

func (b *orderedChildBuffer) pop() searchReduceUnit {
	unit := b.front()
	b.cursor++
	if !b.hasUnit() {
		b.units = nil
		b.cursor = 0
		b.groupKey = nil
		b.sizeRow = nil
	}
	return unit
}

func (b *orderedChildBuffer) accept(chunk *internalpb.SearchResults, nq, topK int64) (*schemapb.SearchResultData, error) {
	data, err := decodeChunk(chunk, nq, topK)
	if err != nil {
		return nil, err
	}

	hitCount := typeutil.GetSizeOfIDs(data.GetIds())
	if err := hitlocation.Validate(chunk.GetHitLocations(), hitCount); err != nil {
		return nil, err
	}
	if len(data.GetScores()) != hitCount {
		return nil, merr.WrapErrServiceInternalMsg("Search Chunk score count %d does not match hit count %d", len(data.GetScores()), hitCount)
	}

	totalTopK := int64(0)
	for _, count := range data.GetTopks() {
		if count < 0 {
			return nil, merr.WrapErrServiceInternalMsg("Search Chunk contains a negative per-query hit count %d", count)
		}
		totalTopK += count
	}
	if totalTopK != int64(hitCount) {
		return nil, merr.WrapErrServiceInternalMsg("Search Chunk Topks total %d does not match hit count %d", totalTopK, hitCount)
	}

	b.units = make([]searchReduceUnit, 0, hitCount)
	b.cursor = 0
	if hitCount == 0 {
		return data, nil
	}
	groupFields := data.GetGroupByFieldValues()
	if len(groupFields) == 0 && data.GetGroupByFieldValue() != nil {
		groupFields = []*schemapb.FieldData{data.GetGroupByFieldValue()}
	}
	b.sizeRow = queryutil.NewOrderedRowSizeCalculator(data.GetFieldsData(), nil, groupFields).RowSize
	rowIndex := int64(0)
	for queryIndex, count := range data.GetTopks() {
		for i := int64(0); i < count; i++ {
			b.units = append(b.units, searchReduceUnit{
				result:     chunk,
				data:       data,
				queryIndex: int64(queryIndex),
				rowIndex:   rowIndex,
			})
			rowIndex++
		}
	}
	return data, nil
}

func decodeChunk(chunk *internalpb.SearchResults, nq, topK int64) (*schemapb.SearchResultData, error) {
	if chunk.GetNumQueries() != 0 && chunk.GetNumQueries() != nq {
		return nil, merr.WrapErrServiceInternalMsg("Search Chunk nq %d does not match request nq %d", chunk.GetNumQueries(), nq)
	}
	if chunk.GetTopK() != 0 && chunk.GetTopK() != topK {
		return nil, merr.WrapErrServiceInternalMsg("Search Chunk topK %d does not match request topK %d", chunk.GetTopK(), topK)
	}

	data := chunk.GetResultData()
	if data == nil && len(chunk.GetSlicedBlob()) > 0 {
		data = &schemapb.SearchResultData{}
		if err := fastpb.UnmarshalSearchResultData(chunk.GetSlicedBlob(), data); err != nil {
			return nil, merr.WrapErrServiceInternalErr(err, "decode Search Chunk")
		}
	}
	if data == nil {
		data = &schemapb.SearchResultData{
			NumQueries: nq,
			TopK:       topK,
			Topks:      make([]int64, nq),
		}
	}

	if data.GetNumQueries() != nq {
		return nil, merr.WrapErrServiceInternalMsg("Search Chunk data nq %d does not match request nq %d", data.GetNumQueries(), nq)
	}
	if data.GetTopK() != topK {
		return nil, merr.WrapErrServiceInternalMsg("Search Chunk data topK %d does not match request topK %d", data.GetTopK(), topK)
	}
	return reduce.NormalizeSearchResultTopks(data, nq)
}

// countIDsWire counts entries in a serialized schemapb.IDs message without
// allocating. Returns (_, false) on malformed or non-trivial wire layouts so
// callers fall back to full decoding.
func countIDsWire(b []byte) (int64, bool) {
	var hitCount int64
	var oneofNum protowire.Number
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return 0, false
		}
		b = b[n:]
		if typ != protowire.BytesType {
			return 0, false
		}
		v, m := protowire.ConsumeBytes(b)
		if m < 0 {
			return 0, false
		}
		b = b[m:]
		if (num != 1 && num != 2) || oneofNum != 0 {
			return 0, false
		}
		oneofNum = num
		var count int64
		for len(v) > 0 {
			fnum, ftyp, fn := protowire.ConsumeTag(v)
			if fn < 0 || fnum != 1 {
				return 0, false
			}
			v = v[fn:]
			switch num {
			case 1: // LongArray.data
				switch ftyp {
				case protowire.VarintType:
					_, vm := protowire.ConsumeVarint(v)
					if vm < 0 {
						return 0, false
					}
					v = v[vm:]
					count++
				case protowire.BytesType:
					packed, pm := protowire.ConsumeBytes(v)
					if pm < 0 {
						return 0, false
					}
					v = v[pm:]
					for len(packed) > 0 {
						_, vm := protowire.ConsumeVarint(packed)
						if vm < 0 {
							return 0, false
						}
						packed = packed[vm:]
						count++
					}
				default:
					return 0, false
				}
			case 2: // StringArray.data
				if ftyp != protowire.BytesType {
					return 0, false
				}
				_, sm := protowire.ConsumeBytes(v)
				if sm < 0 {
					return 0, false
				}
				v = v[sm:]
				count++
			}
		}
		hitCount = count
	}
	return hitCount, oneofNum != 0
}

// canForwardSmallSearchBlob checks top-level protobuf framing, dimensions,
// score/ID counts, and Topks consistency of a small SlicedBlob without
// unmarshaling it. Every reducible field expands by at most 8x from its wire
// encoding (packed int64 varint 0 = 1 byte -> 8 bytes), so a blob with
// len(blob) <= chunkBytes/8 is guaranteed to fit in one Chunk. Any mismatch or
// malformed encoding returns false so SplitSearchResult falls back to
// buffer.accept for authoritative validation and error reporting.
func canForwardSmallSearchBlob(blob []byte, nq, topK int64) bool {
	var blobNQ, blobTopK int64
	var scoreCount, hitCount, topkLen, topkSum int64
	var idsSeen bool
	for b := blob; len(b) > 0; {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return false
		}
		b = b[n:]
		switch num {
		case 1: // SearchResultData.num_queries
			if typ != protowire.VarintType {
				return false
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return false
			}
			blobNQ = int64(v)
			b = b[m:]
		case 2: // SearchResultData.top_k
			if typ != protowire.VarintType {
				return false
			}
			v, m := protowire.ConsumeVarint(b)
			if m < 0 {
				return false
			}
			blobTopK = int64(v)
			b = b[m:]
		case 4: // SearchResultData.scores
			switch typ {
			case protowire.BytesType:
				v, m := protowire.ConsumeBytes(b)
				if m < 0 || len(v)%4 != 0 {
					return false
				}
				scoreCount += int64(len(v) / 4)
				b = b[m:]
			case protowire.Fixed32Type:
				_, m := protowire.ConsumeFixed32(b)
				if m < 0 {
					return false
				}
				scoreCount++
				b = b[m:]
			default:
				return false
			}
		case 5: // SearchResultData.ids
			if idsSeen || typ != protowire.BytesType {
				return false
			}
			v, m := protowire.ConsumeBytes(b)
			if m < 0 {
				return false
			}
			c, ok := countIDsWire(v)
			if !ok {
				return false
			}
			hitCount = c
			idsSeen = true
			b = b[m:]
		case 6: // SearchResultData.topks
			switch typ {
			case protowire.BytesType:
				packed, m := protowire.ConsumeBytes(b)
				if m < 0 {
					return false
				}
				b = b[m:]
				for len(packed) > 0 {
					v, vm := protowire.ConsumeVarint(packed)
					if vm < 0 || int64(v) < 0 || int64(v) > math.MaxInt64-topkSum {
						return false
					}
					packed = packed[vm:]
					topkLen++
					topkSum += int64(v)
				}
			case protowire.VarintType:
				v, m := protowire.ConsumeVarint(b)
				if m < 0 || int64(v) < 0 || int64(v) > math.MaxInt64-topkSum {
					return false
				}
				b = b[m:]
				topkLen++
				topkSum += int64(v)
			default:
				return false
			}
		case 15: // SearchResultData.element_indices
			// Fall back so buffer.accept / reducibleByteSize validates element index count.
			return false
		default:
			m := protowire.ConsumeFieldValue(num, typ, b)
			if m < 0 {
				return false
			}
			b = b[m:]
		}
	}
	return blobNQ == nq && blobTopK == topK &&
		scoreCount > 0 && idsSeen && hitCount == scoreCount &&
		topkLen == nq && topkSum == scoreCount
}

// SplitSearchResult emits one complete Search result as query-major Chunks.
// A nonempty result that needs only one Chunk is forwarded unchanged, not copied.
func SplitSearchResult(result *internalpb.SearchResults, chunkBytes int, send func(*internalpb.SearchResults) error) error {
	if result == nil {
		return merr.WrapErrServiceInternalMsg("SplitSearchResult requires a Search result")
	}
	if !merr.Ok(result.GetStatus()) {
		return merr.Error(result.GetStatus())
	}
	if result.GetNumQueries() <= 0 {
		return merr.WrapErrServiceInternalMsg("SplitSearchResult requires a positive nq, got %d", result.GetNumQueries())
	}
	if result.GetTopK() <= 0 {
		return merr.WrapErrServiceInternalMsg("SplitSearchResult requires a positive topK, got %d", result.GetTopK())
	}
	if chunkBytes <= 0 {
		return merr.WrapErrServiceInternalMsg("SplitSearchResult requires positive Chunk bytes, got %d", chunkBytes)
	}
	if send == nil {
		return merr.WrapErrServiceInternalMsg("SplitSearchResult requires a send callback")
	}

	if blob := result.GetSlicedBlob(); result.GetResultData() == nil && result.GetHitLocations() == nil && len(blob) > 0 && len(blob) <= chunkBytes/8 {
		if canForwardSmallSearchBlob(blob, result.GetNumQueries(), result.GetTopK()) {
			return send(result)
		}
	}

	buffer := &orderedChildBuffer{}
	data, err := buffer.accept(result, result.GetNumQueries(), result.GetTopK())
	if err != nil {
		return err
	}
	if !buffer.hasUnit() {
		if len(result.GetSlicedBlob()) == 0 && data == result.GetResultData() {
			return send(result)
		}
		chunk := proto.Clone(result).(*internalpb.SearchResults)
		chunk.SlicedBlob = nil
		chunk.SlicedNumCount = 0
		chunk.SlicedOffset = 0
		chunk.ResultData = proto.Clone(data).(*schemapb.SearchResultData)
		return send(chunk)
	}

	// Copy consecutive rows without restarting the validity scan at each Chunk.
	// Sizing has its own cursor because it can advance ahead of copying.
	copyFieldIndexComputers := make(map[*schemapb.SearchResultData]*typeutil.FieldDataIdxComputer)
	first := true
	emit := func(units []searchReduceUnit) error {
		chunk, err := buildSearchChunk(
			units,
			result.GetNumQueries(),
			result.GetTopK(),
			result.GetMetricType(),
			result.GetIsTopkReduce(),
			result.GetIsRecallEvaluation(),
			copyFieldIndexComputers,
		)
		if err != nil {
			return err
		}
		if first {
			chunk.SealedSegmentIDsSearched = append([]int64(nil), result.GetSealedSegmentIDsSearched()...)
			chunk.ChannelIDsSearched = append([]string(nil), result.GetChannelIDsSearched()...)
			chunk.GlobalSealedSegmentIDs = append([]int64(nil), result.GetGlobalSealedSegmentIDs()...)
			if result.GetCostAggregation() != nil {
				chunk.CostAggregation = proto.Clone(result.GetCostAggregation()).(*internalpb.CostAggregation)
			}
			if len(result.GetChannelsMvcc()) > 0 {
				chunk.ChannelsMvcc = make(map[string]uint64, len(result.GetChannelsMvcc()))
				for channel, timestamp := range result.GetChannelsMvcc() {
					chunk.ChannelsMvcc[channel] = timestamp
				}
			}
			chunk.ScannedRemoteBytes = result.GetScannedRemoteBytes()
			chunk.ScannedTotalBytes = result.GetScannedTotalBytes()
			chunk.FeatureBits = result.GetFeatureBits()
			chunk.FilterValidCounts = append([]int64(nil), result.GetFilterValidCounts()...)
			if result.GetSearchReadUsage() != nil {
				chunk.SearchReadUsage = proto.Clone(result.GetSearchReadUsage()).(*internalpb.QueryReadUsage)
			}
			chunk.ResultData.AllSearchCount = data.GetAllSearchCount()
			first = false
		}
		return send(chunk)
	}

	start := 0
	accumulatedBytes := 0
	for end, unit := range buffer.units {
		unitBytes, err := buffer.reducibleByteSize(unit)
		if err != nil {
			return err
		}
		if unitBytes > chunkBytes && accumulatedBytes > 0 {
			if err := emit(buffer.units[start:end]); err != nil {
				return err
			}
			start = end
			accumulatedBytes = 0
		}
		accumulatedBytes += unitBytes
		if start == 0 && end == len(buffer.units)-1 {
			// All Units fit one Chunk under the existing sizing rules. Forward the
			// original payload (including SlicedBlob) instead of rebuilding every hit.
			return send(result)
		}
		if accumulatedBytes < chunkBytes {
			continue
		}
		if err := emit(buffer.units[start : end+1]); err != nil {
			return err
		}
		start = end + 1
		accumulatedBytes = 0
	}
	if start < len(buffer.units) {
		return emit(buffer.units[start:])
	}
	return nil
}

type searchGroup struct {
	values  []any
	count   int64
	skipped bool
}

// OrderedReduceStream merges ANN Search child Chunks by score, with optional group limits.
type OrderedReduceStream struct {
	recvMu       sync.Mutex                                      // Serializes Recv and cleanup after cancellation.
	childStreams *reduce.ChildStreams[*internalpb.SearchResults] // Receives and closes child streams.
	childBuffers []orderedChildBuffer                            // Holds each child's current Chunk and Unit cursor.

	nq                 int64                      // Number of query vectors in the request.
	topK               int64                      // Requested candidate window, or group count for Search Group By.
	chunkBytes         int                        // Reducible-payload byte threshold for output Chunks.
	metricType         string                     // Search metric carried by child and output Chunks.
	currentQuery       int64                      // Query vector currently being reduced.
	emittedPerQuery    []int64                    // Number of Units emitted for each query vector.
	seenPKs            map[any]struct{}           // Per-vchannel Search: deduplicate PKs, including element indexes when present.
	groupByFieldIDs    []int64                    // Search Group By: field IDs identifying a group.
	groupSize          int64                      // Search Group By: maximum accepted members per group.
	groupOffset        int64                      // Search Group By: number of leading groups skipped.
	groups             map[uint64][]*searchGroup  // Search Group By: accepted and skipped groups for the current vector.
	groupCount         int64                      // Search Group By: number of groups encountered for the current vector.
	preserveCandidates bool                       // Forward all vchannel candidates in order for Hybrid Group By fusion.
	isTopKReduce       bool                       // OR of the IsTopkReduce flags received from children.
	isRecallEval       bool                       // OR of the IsRecallEvaluation flags received from children.
	collectReadUsage   bool                       // Whether each child's first Chunk must report SearchReadUsage.
	childMetadataSeen  []bool                     // Tracks first-Chunk metadata ingestion per child stream.
	unseenChildren     int                        // Number of child streams that have not yet delivered Chunk 0.
	readUsage          *internalpb.QueryReadUsage // Summed SearchReadUsage across child first Chunks.
	metadata           *internalpb.SearchResults  // Metadata accumulated from child Chunks.
	metadataEmitted    bool                       // Metadata has already been attached to an output Chunk.

	closed   bool  // Child streams have been closed and buffers released.
	finished bool  // Reduction reached EOF; subsequent Recv calls return EOF.
	closeErr error // Result of closing child streams.
}

// NewReduceStream creates the ANN Search or Search Group By OrderedReduceStream implementation.
func NewReduceStream(request *internalpb.SearchRequest, childStreams []ReduceStream, chunkBytes int) (ReduceStream, error) {
	if request == nil {
		return nil, merr.WrapErrServiceInternalMsg("NewReduceStream requires a Search request")
	}
	if request.GetNq() <= 0 {
		return nil, merr.WrapErrServiceInternalMsg("NewReduceStream requires a positive nq, got %d", request.GetNq())
	}
	if request.GetTopk() <= 0 {
		return nil, merr.WrapErrServiceInternalMsg("NewReduceStream requires a positive topK, got %d", request.GetTopk())
	}
	if request.GetIsAdvanced() || len(request.GetSubReqs()) > 0 {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "NewReduceStream supports Plain ANN Search and Search Group By only")
	}
	if chunkBytes <= 0 {
		return nil, merr.WrapErrServiceInternalMsg("NewReduceStream requires positive Chunk bytes, got %d", chunkBytes)
	}
	for i, childStream := range childStreams {
		if childStream == nil {
			return nil, merr.WrapErrServiceInternalMsg("NewReduceStream child stream %d is nil", i)
		}
	}

	stream := &OrderedReduceStream{
		childStreams:     reduce.NewChildStreams[*internalpb.SearchResults](childStreams),
		childBuffers:     make([]orderedChildBuffer, len(childStreams)),
		nq:               request.GetNq(),
		topK:             request.GetTopk(),
		chunkBytes:       chunkBytes,
		metricType:       request.GetMetricType(),
		emittedPerQuery:  make([]int64, request.GetNq()),
		groupByFieldIDs:  append([]int64(nil), request.GetGroupByFieldIds()...),
		groupSize:        1,
		collectReadUsage: request.GetCollectSearchReadUsage(),
	}
	if stream.collectReadUsage {
		stream.childMetadataSeen = make([]bool, len(childStreams))
		stream.unseenChildren = len(childStreams)
		stream.readUsage = &internalpb.QueryReadUsage{}
	}
	if len(stream.groupByFieldIDs) == 0 && request.GetGroupByFieldId() > 0 {
		stream.groupByFieldIDs = []int64{request.GetGroupByFieldId()}
	}
	if len(stream.groupByFieldIDs) > 0 {
		if request.GetOffset() < 0 || request.GetOffset() >= request.GetTopk() {
			return nil, merr.WrapErrServiceInternalMsg("Search Group By requires offset in [0, topK)")
		}
		stream.groupSize = max(1, request.GetGroupSize())
		stream.groupOffset = request.GetOffset()
		stream.groups = make(map[uint64][]*searchGroup)
	}
	return stream, nil
}

// NewShardReduceStream merges worker results within one vchannel, deduplicating hits per query.
func NewShardReduceStream(request *internalpb.SearchRequest, childStreams []ReduceStream, chunkBytes int) (ReduceStream, error) {
	stream, err := NewReduceStream(request, childStreams, chunkBytes)
	if err != nil {
		return nil, err
	}
	stream.(*OrderedReduceStream).seenPKs = make(map[any]struct{})
	stream.(*OrderedReduceStream).groupOffset = 0
	return stream, nil
}

// NewHybridGroupReduceStream preserves each vchannel's candidates for Hybrid fusion.
func NewHybridGroupReduceStream(request *internalpb.SearchRequest, childStreams []ReduceStream, chunkBytes int) (ReduceStream, error) {
	stream, err := NewReduceStream(request, childStreams, chunkBytes)
	if err != nil {
		return nil, err
	}
	stream.(*OrderedReduceStream).preserveCandidates = true
	return stream, nil
}

// Recv returns the next ordered Search Chunk.
func (s *OrderedReduceStream) Recv() (*internalpb.SearchResults, error) {
	s.recvMu.Lock()
	defer s.recvMu.Unlock()

	if s.finished {
		return nil, io.EOF
	}
	if s.closed {
		return nil, io.ErrClosedPipe
	}

	outputBuffer := s.allocBuffer()

	for !s.isChunkReady(outputBuffer) {
		readyBuffers, err := s.getReadyBuffers()
		if err != nil {
			return nil, s.fail(err)
		}

		oneReduceResult, chunkReady, err := s.produceNextUnit(readyBuffers, outputBuffer.byteSize)
		if err != nil {
			return nil, s.fail(err)
		}
		s.merge(outputBuffer, oneReduceResult)
		if chunkReady {
			break
		}
	}

	if outputBuffer.isEmpty() {
		s.finished = true
		if (s.metadata != nil || s.collectReadUsage) && !s.metadataEmitted {
			chunk, err := s.createOutputChunk(outputBuffer)
			if err != nil {
				return nil, s.fail(err)
			}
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

	chunk, err := s.createOutputChunk(outputBuffer)
	if err != nil {
		return nil, s.fail(err)
	}
	s.attachMetadata(chunk)
	return chunk, nil
}

func (s *OrderedReduceStream) allocBuffer() *orderedOutputBuffer {
	return &orderedOutputBuffer{}
}

func (s *OrderedReduceStream) isChunkReady(outputBuffer *orderedOutputBuffer) bool {
	return outputBuffer.byteSize >= s.chunkBytes || s.currentQuery >= s.nq
}

func (s *OrderedReduceStream) getReadyBuffers() ([]*orderedChildBuffer, error) {
	err := s.childStreams.ReceiveUntilReady(
		func(childIndex int) bool {
			return s.childBuffers[childIndex].hasUnit()
		},
		func(childIndex int, chunk *internalpb.SearchResults) error {
			if chunk == nil {
				return merr.WrapErrServiceInternalMsg("child stream %d returned a nil Chunk", childIndex)
			}
			if !merr.Ok(chunk.GetStatus()) {
				return merr.Wrapf(merr.Error(chunk.GetStatus()), "child stream %d returned a failed Chunk", childIndex)
			}
			if s.metricType == "" {
				s.metricType = chunk.GetMetricType()
			}
			if chunk.GetMetricType() != "" && s.metricType != chunk.GetMetricType() {
				return merr.WrapErrServiceInternalMsg("child stream %d metric %q does not match %q", childIndex, chunk.GetMetricType(), s.metricType)
			}
			s.isTopKReduce = s.isTopKReduce || chunk.GetIsTopkReduce()
			s.isRecallEval = s.isRecallEval || chunk.GetIsRecallEvaluation()
			data, err := s.childBuffers[childIndex].accept(chunk, s.nq, s.topK)
			if err != nil {
				return merr.Wrapf(err, "child stream %d returned an invalid Chunk", childIndex)
			}
			if len(s.groupByFieldIDs) > 0 && s.childBuffers[childIndex].hasUnit() {
				iters := make([]func(int) any, len(s.groupByFieldIDs))
				fields := make([]*schemapb.FieldData, len(s.groupByFieldIDs))
				for i, fieldID := range s.groupByFieldIDs {
					field := reduce.FindGroupByFieldData(data, fieldID, len(s.groupByFieldIDs) == 1)
					if field == nil {
						return merr.WrapErrServiceInternalMsg("child stream %d is missing group-by field %d", childIndex, fieldID)
					}
					if field.GetFieldId() != fieldID {
						field = proto.Clone(field).(*schemapb.FieldData)
						field.FieldId = fieldID
					}
					fields[i] = field
					iters[i] = typeutil.GetDataIterator(field)
				}
				data.GroupByFieldValues = fields
				data.GroupByFieldValue = nil
				s.childBuffers[childIndex].groupKey = reduce.MakeCompositeKeyExtractor(iters)
			}
			if err := s.acceptReadUsage(childIndex, chunk.GetSearchReadUsage()); err != nil {
				return err
			}
			s.acceptMetadata(chunk, data)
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

	readyBuffers := make([]*orderedChildBuffer, 0, len(s.childBuffers))
	for i := range s.childBuffers {
		if s.childBuffers[i].hasUnit() {
			readyBuffers = append(readyBuffers, &s.childBuffers[i])
		}
	}
	return readyBuffers, nil
}

func (s *OrderedReduceStream) acceptReadUsage(childIndex int, usage *internalpb.QueryReadUsage) error {
	if !s.collectReadUsage || s.childMetadataSeen[childIndex] {
		return nil
	}
	s.childMetadataSeen[childIndex] = true
	s.unseenChildren--
	return querymeter.AddReadUsage(s.readUsage, usage)
}

func (s *OrderedReduceStream) acceptMetadata(chunk *internalpb.SearchResults, data *schemapb.SearchResultData) {
	if s.metadataEmitted {
		return
	}
	if s.metadata == nil {
		emptyData := proto.Clone(data).(*schemapb.SearchResultData)
		emptyData.Scores = nil
		emptyData.Topks = make([]int64, s.nq)
		emptyData.FieldsData = typeutil.PrepareResultFieldData(data.GetFieldsData(), 0)
		emptyData.AllSearchCount = 0
		emptyData.Distances = nil
		emptyData.SearchIteratorV2Results = nil
		emptyData.Recalls = nil
		emptyData.HighlightResults = nil
		emptyData.GroupByFieldValue = nil
		emptyData.GroupByFieldValues = nil
		emptyData.AggBuckets = nil
		emptyData.AggTopks = nil
		if data.GetElementIndices() != nil {
			emptyData.ElementIndices = &schemapb.LongArray{}
		}
		switch data.GetIds().GetIdField().(type) {
		case *schemapb.IDs_IntId:
			emptyData.Ids = &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{}}}
		case *schemapb.IDs_StrId:
			emptyData.Ids = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{}}}
		default:
			emptyData.Ids = &schemapb.IDs{}
		}

		s.metadata = &internalpb.SearchResults{
			Status:     merr.Success(),
			ReqID:      chunk.GetReqID(),
			MetricType: s.metricType,
			NumQueries: s.nq,
			TopK:       s.topK,
			ResultData: emptyData,
		}
		if chunk.GetBase() != nil {
			s.metadata.Base = proto.Clone(chunk.GetBase()).(*commonpb.MsgBase)
		}
	}

	s.metadata.SealedSegmentIDsSearched = append(s.metadata.SealedSegmentIDsSearched, chunk.GetSealedSegmentIDsSearched()...)
	s.metadata.ChannelIDsSearched = append(s.metadata.ChannelIDsSearched, chunk.GetChannelIDsSearched()...)
	s.metadata.GlobalSealedSegmentIDs = append(s.metadata.GlobalSealedSegmentIDs, chunk.GetGlobalSealedSegmentIDs()...)
	s.metadata.FilterValidCounts = append(s.metadata.FilterValidCounts, chunk.GetFilterValidCounts()...)

	if cost := chunk.GetCostAggregation(); cost != nil {
		totalRelatedDataSize := s.metadata.GetCostAggregation().GetTotalRelatedDataSize() + cost.GetTotalRelatedDataSize()
		if s.metadata.GetCostAggregation() == nil || s.metadata.GetCostAggregation().GetResponseTime() < cost.GetResponseTime() {
			s.metadata.CostAggregation = proto.Clone(cost).(*internalpb.CostAggregation)
		}
		s.metadata.CostAggregation.TotalRelatedDataSize = totalRelatedDataSize
	}

	if len(chunk.GetChannelsMvcc()) > 0 {
		if s.metadata.ChannelsMvcc == nil {
			s.metadata.ChannelsMvcc = make(map[string]uint64)
		}
		for channel, timestamp := range chunk.GetChannelsMvcc() {
			s.metadata.ChannelsMvcc[channel] = timestamp
		}
	}
	s.metadata.ScannedRemoteBytes += chunk.GetScannedRemoteBytes()
	s.metadata.ScannedTotalBytes += chunk.GetScannedTotalBytes()
	s.metadata.FeatureBits |= chunk.GetFeatureBits()
	s.metadata.ResultData.AllSearchCount += data.GetAllSearchCount()
}

func (s *OrderedReduceStream) produceNextUnit(readyBuffers []*orderedChildBuffer, outputBytes int) (*searchReduceUnit, bool, error) {
	hitLimit := (s.topK - s.groupOffset) * s.groupSize
	for s.currentQuery < s.nq {
		if !s.preserveCandidates && s.currentQuery < s.nq-1 && s.emittedPerQuery[s.currentQuery] >= hitLimit {
			for _, buffer := range readyBuffers {
				s.discardQuery(buffer, s.currentQuery)
			}
			for i := range s.childBuffers {
				if !s.childStreams.IsDrained(i) && !s.childBuffers[i].hasUnit() {
					return nil, false, nil
				}
			}
			s.currentQuery++
			clear(s.seenPKs)
			clear(s.groups)
			s.groupCount = 0
			continue
		}

		winner := -1
		for i, buffer := range readyBuffers {
			if !buffer.hasUnit() {
				continue
			}
			candidate := buffer.front()
			if candidate.queryIndex < s.currentQuery {
				return nil, false, merr.WrapErrServiceInternalMsg("child buffer returned query %d after query %d started", candidate.queryIndex, s.currentQuery)
			}
			if candidate.queryIndex > s.currentQuery {
				continue
			}
			if winner == -1 {
				winner = i
				continue
			}
			if s.preserveCandidates {
				continue
			}

			selected := readyBuffers[winner].front()
			if candidate.score() > selected.score() ||
				(candidate.score() == selected.score() && typeutil.CompareSearchResultTieKey(candidate.data, candidate.rowIndex, selected.data, selected.rowIndex)) {
				winner = i
			}
		}

		if winner == -1 {
			s.currentQuery++
			clear(s.seenPKs)
			clear(s.groups)
			s.groupCount = 0
			continue
		}

		selected := readyBuffers[winner].front()
		key := selected.pk()
		if s.seenPKs != nil {
			if elements := selected.data.GetElementIndices(); elements != nil {
				if selected.rowIndex >= int64(len(elements.GetData())) {
					return nil, false, merr.WrapErrServiceInternalMsg("Search hit is missing its element index")
				}
				key = struct {
					pk           any
					elementIndex int64
				}{key, elements.GetData()[selected.rowIndex]}
			}
			if _, exists := s.seenPKs[key]; exists {
				s.pop(readyBuffers[winner])
				// Refill an emptied child before selecting another merge candidate.
				return nil, false, nil
			}
		}
		var group *searchGroup
		var groupHash uint64
		if len(s.groupByFieldIDs) > 0 && !s.preserveCandidates {
			var values []any
			groupHash, values = readyBuffers[winner].groupKey(int(selected.rowIndex))
			for _, candidate := range s.groups[groupHash] {
				if reduce.EqualGroupValues(candidate.values, values) {
					group = candidate
					break
				}
			}
			if group == nil {
				if s.groupCount >= s.topK {
					s.pop(readyBuffers[winner])
					return nil, false, nil
				}
				group = &searchGroup{values: values, skipped: s.groupCount < s.groupOffset}
			}
			if group.skipped || group.count >= s.groupSize {
				if group.skipped && group.count == 0 {
					group.count = 1
					s.groups[groupHash] = append(s.groups[groupHash], group)
					s.groupCount++
				}
				s.pop(readyBuffers[winner])
				return nil, false, nil
			}
		}
		unitBytes, err := readyBuffers[winner].reducibleByteSize(selected)
		if err != nil {
			return nil, false, err
		}
		if unitBytes > s.chunkBytes && outputBytes > 0 {
			return nil, true, nil
		}

		oneReduceResult := s.pop(readyBuffers[winner])
		oneReduceResult.byteSize = unitBytes
		if s.seenPKs != nil {
			s.seenPKs[key] = struct{}{}
		}
		if group != nil {
			if group.count == 0 {
				s.groups[groupHash] = append(s.groups[groupHash], group)
				s.groupCount++
			}
			group.count++
		}
		s.emittedPerQuery[s.currentQuery]++
		// Yield the last vector's window before fetching more input. Only the caller ends the pull.
		chunkReady := !s.preserveCandidates && s.currentQuery == s.nq-1 && s.emittedPerQuery[s.currentQuery] == hitLimit
		return &oneReduceResult, chunkReady, nil
	}
	return nil, false, nil
}

func (s *OrderedReduceStream) merge(outputBuffer *orderedOutputBuffer, oneReduceResult *searchReduceUnit) {
	if oneReduceResult != nil {
		outputBuffer.units = append(outputBuffer.units, *oneReduceResult)
		outputBuffer.byteSize += oneReduceResult.byteSize
	}
}

func (s *OrderedReduceStream) pop(buffer *orderedChildBuffer) searchReduceUnit {
	return buffer.pop()
}

func (s *OrderedReduceStream) discardQuery(buffer *orderedChildBuffer, queryIndex int64) {
	for buffer.hasUnit() && buffer.front().queryIndex == queryIndex {
		s.pop(buffer)
	}
}

func (s *OrderedReduceStream) createOutputChunk(outputBuffer *orderedOutputBuffer) (*internalpb.SearchResults, error) {
	if outputBuffer.isEmpty() {
		data := &schemapb.SearchResultData{
			NumQueries: s.nq,
			TopK:       s.topK,
			Topks:      make([]int64, s.nq),
			Ids:        &schemapb.IDs{},
		}
		if s.metadata != nil && s.metadata.GetResultData() != nil {
			data = proto.Clone(s.metadata.GetResultData()).(*schemapb.SearchResultData)
		}
		return &internalpb.SearchResults{
			Status:             merr.Success(),
			MetricType:         s.metricType,
			NumQueries:         s.nq,
			TopK:               s.topK,
			ResultData:         data,
			IsTopkReduce:       s.isTopKReduce,
			IsRecallEvaluation: s.isRecallEval,
		}, nil
	}
	return buildSearchChunk(
		outputBuffer.units,
		s.nq,
		s.topK,
		s.metricType,
		s.isTopKReduce,
		s.isRecallEval,
		nil,
	)
}

func (s *OrderedReduceStream) attachMetadata(chunk *internalpb.SearchResults) {
	if s.metadataEmitted || (s.metadata == nil && !s.collectReadUsage) {
		return
	}

	if s.metadata != nil {
		if s.metadata.GetBase() != nil {
			chunk.Base = proto.Clone(s.metadata.GetBase()).(*commonpb.MsgBase)
		}
		chunk.ReqID = s.metadata.GetReqID()
		chunk.SealedSegmentIDsSearched = append([]int64(nil), s.metadata.GetSealedSegmentIDsSearched()...)
		chunk.ChannelIDsSearched = append([]string(nil), s.metadata.GetChannelIDsSearched()...)
		chunk.GlobalSealedSegmentIDs = append([]int64(nil), s.metadata.GetGlobalSealedSegmentIDs()...)
		if s.metadata.GetCostAggregation() != nil {
			chunk.CostAggregation = proto.Clone(s.metadata.GetCostAggregation()).(*internalpb.CostAggregation)
		}
		if len(s.metadata.GetChannelsMvcc()) > 0 {
			chunk.ChannelsMvcc = make(map[string]uint64, len(s.metadata.GetChannelsMvcc()))
			for channel, timestamp := range s.metadata.GetChannelsMvcc() {
				chunk.ChannelsMvcc[channel] = timestamp
			}
		}
		chunk.ScannedRemoteBytes = s.metadata.GetScannedRemoteBytes()
		chunk.ScannedTotalBytes = s.metadata.GetScannedTotalBytes()
		chunk.FeatureBits = s.metadata.GetFeatureBits()
		chunk.FilterValidCounts = append([]int64(nil), s.metadata.GetFilterValidCounts()...)
		chunk.ResultData.AllSearchCount = s.metadata.GetResultData().GetAllSearchCount()
	}
	if s.collectReadUsage {
		chunk.SearchReadUsage = s.readUsage
	}
	s.metadataEmitted = true
	s.metadata = nil
	s.readUsage = nil
}

func buildSearchChunk(
	units []searchReduceUnit,
	nq int64,
	topK int64,
	metricType string,
	isTopKReduce bool,
	isRecallEvaluation bool,
	fieldIndexComputers map[*schemapb.SearchResultData]*typeutil.FieldDataIdxComputer,
) (*internalpb.SearchResults, error) {
	var selected hitlocation.Builder
	first := units[0]
	templateFields := first.data.GetFieldsData()
	for _, unit := range units {
		if len(unit.data.GetFieldsData()) > 0 {
			templateFields = unit.data.GetFieldsData()
			break
		}
	}

	data := &schemapb.SearchResultData{
		NumQueries:       nq,
		TopK:             topK,
		FieldsData:       typeutil.PrepareResultFieldData(templateFields, int64(len(units))),
		Scores:           make([]float32, 0, len(units)),
		Ids:              &schemapb.IDs{},
		Topks:            make([]int64, nq),
		OutputFields:     append([]string(nil), first.data.GetOutputFields()...),
		PrimaryFieldName: first.data.GetPrimaryFieldName(),
	}
	if fieldIndexComputers == nil {
		fieldIndexComputers = make(map[*schemapb.SearchResultData]*typeutil.FieldDataIdxComputer)
	}
	groupFields := first.data.GetGroupByFieldValues()
	legacyGroupField := len(groupFields) == 0 && first.data.GetGroupByFieldValue() != nil
	if legacyGroupField {
		groupFields = []*schemapb.FieldData{first.data.GetGroupByFieldValue()}
	}
	groupFieldIDs := make([]int64, len(groupFields))
	for i, field := range groupFields {
		groupFieldIDs[i] = field.GetFieldId()
	}
	var groupRows []reduce.RowRef
	var groupSources []*schemapb.SearchResultData
	groupSourceIndexes := make(map[*schemapb.SearchResultData]int)

	for _, unit := range units {
		if len(groupFieldIDs) > 0 {
			index, exists := groupSourceIndexes[unit.data]
			if !exists {
				index = len(groupSources)
				groupSourceIndexes[unit.data] = index
				groupSources = append(groupSources, unit.data)
			}
			groupRows = append(groupRows, reduce.RowRef{ResultIdx: index, RowIdx: unit.rowIndex})
		}
		if len(data.FieldsData) > 0 {
			if len(unit.data.GetFieldsData()) != len(data.FieldsData) {
				return nil, merr.WrapErrServiceInternalMsg("Search Chunk field count %d does not match output field count %d", len(unit.data.GetFieldsData()), len(data.FieldsData))
			}
			computer := fieldIndexComputers[unit.data]
			if computer == nil {
				computer = typeutil.NewFieldDataIdxComputer(unit.data.GetFieldsData())
				fieldIndexComputers[unit.data] = computer
			}
			fieldIndexes := computer.Compute(unit.rowIndex)
			typeutil.AppendFieldData(data.FieldsData, unit.data.GetFieldsData(), unit.rowIndex, fieldIndexes...)
		}

		selected.Append(unit.result.HitLocations, unit.rowIndex)
		typeutil.AppendPKs(data.Ids, unit.pk())
		data.Scores = append(data.Scores, unit.score())
		data.Topks[unit.queryIndex]++
		if unit.data.GetElementIndices() != nil {
			if data.ElementIndices == nil {
				data.ElementIndices = &schemapb.LongArray{Data: make([]int64, 0, len(units))}
			}
			data.ElementIndices.Data = append(data.ElementIndices.Data, unit.data.GetElementIndices().GetData()[unit.rowIndex])
		}
	}
	if err := reduce.WriteGroupByFieldValues(data, groupRows, groupSources, groupFieldIDs); err != nil {
		return nil, merr.Wrap(err, "copy Search Chunk group-by fields")
	}
	if legacyGroupField {
		data.GroupByFieldValue = data.GroupByFieldValues[0]
		data.GroupByFieldValues = nil
	}

	return &internalpb.SearchResults{
		HitLocations:       selected.Locations(),
		Base:               first.result.GetBase(),
		Status:             merr.Success(),
		ReqID:              first.result.GetReqID(),
		MetricType:         metricType,
		NumQueries:         nq,
		TopK:               topK,
		ResultData:         data,
		IsTopkReduce:       isTopKReduce,
		IsRecallEvaluation: isRecallEvaluation,
	}, nil
}

func (s *OrderedReduceStream) fail(err error) error {
	if closeErr := s.closeChildren(); closeErr != nil {
		mlog.Warn(context.Background(), "failed to close Search child streams", mlog.Err(closeErr))
	}
	return err
}

// Close idempotently closes every child stream and releases retained Chunks.
func (s *OrderedReduceStream) Close() error {
	// Wake a Recv waiting for child input before acquiring its state lock.
	s.childStreams.Cancel()
	s.recvMu.Lock()
	defer s.recvMu.Unlock()
	return s.closeChildren()
}

// closeChildren runs with recvMu held, including on the Recv error path.
func (s *OrderedReduceStream) closeChildren() error {
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	s.closeErr = s.childStreams.Close()
	for i := range s.childBuffers {
		s.childBuffers[i] = orderedChildBuffer{}
	}
	s.metadata = nil
	s.readUsage = nil
	s.seenPKs = nil
	s.groups = nil
	return s.closeErr
}

// Interrupt is reserved for the bidirectional gRPC integration.
func (s *OrderedReduceStream) Interrupt() (*internalpb.SearchResults, error) {
	return nil, merr.Wrap(merr.ErrServiceUnimplemented, "OrderedReduceStream Interrupt is not implemented")
}
