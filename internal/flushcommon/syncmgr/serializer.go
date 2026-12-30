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

package syncmgr

import (
	"context"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Serializer is the interface for storage/storageV2 implementation to encoding
// WriteBuffer into sync task.
type Serializer interface {
	EncodeBuffer(ctx context.Context, pack *SyncPack) (Task, error)
}

// SyncPack is the struct contains buffer sync data.
type SyncPack struct {
	pluginContext *indexcgopb.StoragePluginContext
	mutationDelta *storage.MutationDelta
	metacache     metacache.MetaCache
	metawriter    MetaWriter
	// data
	insertData    []*storage.InsertData
	insertRecords insertRecords
	deltaBatch    storage.OutputBatch
	deltaData     *storage.DeleteData
	streamingL0   *streamingL0Output
	bm25Stats     map[int64]*storage.BM25Stats

	// statistics
	tsFrom        typeutil.Timestamp
	tsTo          typeutil.Timestamp
	startPosition *msgpb.MsgPosition
	checkpoint    *msgpb.MsgPosition
	batchRows     int64 // batchRows is the row number of this sync task,not the total num of rows of segment
	dataSource    string
	isFlush       bool
	isDrop        bool
	// metadata
	collectionID int64
	partitionID  int64
	segmentID    int64
	channelName  string
	level        datapb.SegmentLevel
	// error handler function
	errHandler func(err error)
}

func (p *SyncPack) WithPluginContext(context *indexcgopb.StoragePluginContext) *SyncPack {
	p.pluginContext = context
	return p
}

func (p *SyncPack) hasInserts() bool {
	if len(p.insertRecords) > 0 {
		return p.batchRows > 0
	}
	return len(p.insertData) != 0
}

// Import owns these records until the sync future resolves, including retries.
func (p *SyncPack) WithInsertRecords(records []storage.Record) *SyncPack {
	p.insertRecords = records
	p.batchRows = 0
	for _, record := range records {
		p.batchRows += int64(record.Len())
	}
	return p
}

// L0 imports use the legacy deltalog writer even for packed collections.
func (p *SyncPack) WithDeleteBatch(batch storage.OutputBatch) *SyncPack {
	p.deltaBatch = batch
	return p
}

func (p *SyncPack) WithInsertData(insertData []*storage.InsertData) *SyncPack {
	p.insertData = lo.Filter(insertData, func(inData *storage.InsertData, _ int) bool {
		return inData != nil
	})
	return p
}

func (p *SyncPack) WithDeleteData(deltaData *storage.DeleteData) *SyncPack {
	p.deltaData = deltaData
	return p
}

func (p *SyncPack) WithBM25Stats(stats map[int64]*storage.BM25Stats) *SyncPack {
	p.bm25Stats = stats
	return p
}

// BM25Stats returns the BM25 stats attached to this pack, or nil when the
// pack carries none. Used by tests and diagnostics to assert that stats
// collected at insert preparation reach the writer.
func (p *SyncPack) BM25Stats() map[int64]*storage.BM25Stats {
	return p.bm25Stats
}

func (p *SyncPack) WithStartPosition(start *msgpb.MsgPosition) *SyncPack {
	p.startPosition = start
	return p
}

func (p *SyncPack) WithCheckpoint(cp *msgpb.MsgPosition) *SyncPack {
	p.checkpoint = cp
	return p
}

func (p *SyncPack) WithCollectionID(collID int64) *SyncPack {
	p.collectionID = collID
	return p
}

func (p *SyncPack) WithPartitionID(partID int64) *SyncPack {
	p.partitionID = partID
	return p
}

func (p *SyncPack) WithSegmentID(segID int64) *SyncPack {
	p.segmentID = segID
	return p
}

func (p *SyncPack) WithChannelName(chanName string) *SyncPack {
	p.channelName = chanName
	return p
}

func (p *SyncPack) WithTimeRange(from, to typeutil.Timestamp) *SyncPack {
	p.tsFrom, p.tsTo = from, to
	return p
}

func (p *SyncPack) WithFlush() *SyncPack {
	p.isFlush = true
	return p
}

func (p *SyncPack) WithDrop() *SyncPack {
	p.isDrop = true
	return p
}

func (p *SyncPack) WithBatchRows(batchRows int64) *SyncPack {
	p.batchRows = batchRows
	return p
}

func (p *SyncPack) WithLevel(level datapb.SegmentLevel) *SyncPack {
	p.level = level
	return p
}

func (p *SyncPack) WithErrorHandler(handler func(err error)) *SyncPack {
	p.errHandler = handler
	return p
}

func (p *SyncPack) WithDataSource(source string) *SyncPack {
	p.dataSource = source
	return p
}

func (p *SyncPack) WithMutationDelta(delta *storage.MutationDelta) *SyncPack {
	p.mutationDelta = delta
	return p
}

func (p *SyncPack) validateMutationDelta(version int64) error {
	if p.mutationDelta == nil {
		return nil
	}
	if version != storage.StorageV2 || p.level != datapb.SegmentLevel_L0 {
		return merr.WrapErrServiceInternalMsg("UPDATE delta requires a V2 L0 sync pack, got version %d level %s", version, p.level)
	}
	if p.deltaData != nil || p.deltaBatch.Rows != 0 || len(p.deltaBatch.Records) != 0 || p.hasInserts() {
		return merr.WrapErrServiceInternalMsg("UPDATE delta cannot share a sync pack with DELETE or INSERT data")
	}
	return nil
}

func (p *SyncPack) ReleaseData() {
	p.mutationDelta = nil
	p.insertData = nil
	p.insertRecords = nil
	p.deltaBatch = storage.OutputBatch{}
	p.deltaData = nil
	p.bm25Stats = nil
}
