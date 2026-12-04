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

package importv2

import (
	"sync"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type HashedData [][]*storage.InsertData // [vchannelIndex][partitionIndex]*storage.InsertData

func HashData(task Task, rows *storage.InsertData) (HashedData, error) {
	return HashDataBySchema(typeutil.AppendSystemFields(task.GetSchema()), task.GetVchannels(), task.GetPartitionIDs(), rows)
}

// HashDataBySchema applies the same vchannel/partition hashing used by the
// legacy ImportTask, but does not require a concrete V2 task object.  V3 uses
// this adapter while keeping the old hash functions and field semantics as the
// single source of truth.
func HashDataBySchema(schema *schemapb.CollectionSchema, vchannels []string, partitionIDs []int64, rows *storage.InsertData) (HashedData, error) {
	var (
		channelNum   = len(vchannels)
		partitionNum = len(partitionIDs)
	)
	if schema == nil || rows == nil || channelNum == 0 || partitionNum == 0 {
		return nil, merr.WrapErrServiceInternalMsg("invalid hash input")
	}

	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}
	partKeyField, _ := typeutil.GetPartitionKeyFieldSchema(schema)

	pkColumn := rows.Data[pkField.GetFieldID()]
	partColumn := rows.Data[partKeyField.GetFieldID()]
	hashPK := hashByVChannel(int64(channelNum), pkField)
	hashPartition := hashByPartition(int64(partitionNum), partKeyField)

	rowNum := rows.GetRowNum()
	rowsHint := rowNum / (channelNum * partitionNum)
	selections := buildRowSelections(pkColumn, partColumn, hashPK, hashPartition, rowNum, channelNum, partitionNum, rowsHint)
	return gatherHashRows(schema, rows, selections)
}

// buildRowSelections groups source row indices by vchannel and partition,
// preserving source order within each bucket. Missing columns pass nil to
// their hash functions. rowsHint only controls initial bucket capacity;
// no source data is copied or modified.
func buildRowSelections(pkColumn, partColumn storage.FieldData,
	hashPK, hashPartition func(any) int64,
	rowNum, channelNum, partitionNum, rowsHint int,
) [][][]int {
	return buildRowSelectionsInRange(pkColumn, partColumn, hashPK, hashPartition, 0, rowNum, channelNum, partitionNum, rowsHint)
}

func buildRowSelectionsInRange(pkColumn, partColumn storage.FieldData,
	hashPK, hashPartition func(any) int64,
	begin, end, channelNum, partitionNum, rowsHint int,
) [][][]int {
	// make space for selections
	selections := make([][][]int, channelNum)
	for c := range selections {
		selections[c] = make([][]int, partitionNum)
		for p := range selections[c] {
			selections[c][p] = make([]int, 0, rowsHint)
		}
	}
	// hash data and record line number
	for i := begin; i < end; i++ {
		var pk, partKey any
		if pkColumn != nil {
			pk = pkColumn.GetRow(i)
		}
		if partColumn != nil {
			partKey = partColumn.GetRow(i)
		}
		c, p := hashPK(pk), hashPartition(partKey)
		selections[c][p] = append(selections[c][p], i)
	}
	return selections
}

// gatherHashRows allocates each bucket using its routed row count and copies the selected rows using InsertData.CopyFrom.
func gatherHashRows(schema *schemapb.CollectionSchema, src *storage.InsertData, selections [][][]int) (HashedData, error) {
	res := make(HashedData, len(selections))
	for c, partitions := range selections {
		res[c] = make([]*storage.InsertData, len(partitions))
		for p, indices := range partitions {
			data, err := storage.NewInsertDataBuilder(schema).WithCapacity(len(indices)).WithFunctionOutputFields().Build()
			if err != nil {
				return nil, err
			}
			if err := data.CopyFrom(src, indices); err != nil {
				return nil, err
			}
			res[c][p] = data
		}
	}
	return res, nil
}

// HashWorkers assigns each bucket to one worker for the life of a Reshard task.
type HashWorkers struct {
	jobs []chan func()
	done sync.WaitGroup
}

func NewHashWorkers(count int) *HashWorkers {
	if count <= 0 {
		count = 1
	}
	workers := &HashWorkers{jobs: make([]chan func(), count)}
	for i := range workers.jobs {
		jobs := make(chan func(), 1)
		workers.jobs[i] = jobs
		workers.done.Add(1)
		go func() {
			defer workers.done.Done()
			for job := range jobs {
				job()
			}
		}()
	}
	return workers
}

func (w *HashWorkers) Close() {
	for _, jobs := range w.jobs {
		close(jobs)
	}
	w.done.Wait()
}

func (w *HashWorkers) run(count int, work func(int) error) error {
	var pending sync.WaitGroup
	pending.Add(count)
	errors := make([]error, count)
	for worker := range count {
		w.jobs[worker] <- func() {
			defer pending.Done()
			errors[worker] = work(worker)
		}
	}
	pending.Wait()
	for _, err := range errors {
		if err != nil {
			return err
		}
	}
	return nil
}

// RouteHashRows groups source rows, then visits each bucket on its owning worker.
func RouteHashRows(schema *schemapb.CollectionSchema, vchannels []string, partitionIDs []int64,
	rows *storage.InsertData, pool *HashWorkers, visit func(channel, partition int, rows []int) error,
) error {
	channelNum, partitionNum := len(vchannels), len(partitionIDs)
	if schema == nil || rows == nil || channelNum == 0 || partitionNum == 0 {
		return merr.WrapErrServiceInternalMsg("invalid hash input")
	}
	if pool == nil || len(pool.jobs) == 0 {
		return merr.WrapErrServiceInternalMsg("invalid hash worker pool")
	}
	workers := len(pool.jobs)
	pk, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return err
	}
	partitionKey, _ := typeutil.GetPartitionKeyFieldSchema(schema)
	pkColumn, partColumn := rows.Data[pk.GetFieldID()], rows.Data[partitionKey.GetFieldID()]
	hashPK := hashByVChannel(int64(channelNum), pk)
	hashPartition := hashByPartition(int64(partitionNum), partitionKey)
	rowNum := rows.GetRowNum()
	activeWorkers := min(workers, rowNum)
	if activeWorkers == 0 {
		return nil
	}

	parts := make([][][][]int, activeWorkers)
	if err := pool.run(activeWorkers, func(worker int) error {
		begin, end := rowNum*worker/activeWorkers, rowNum*(worker+1)/activeWorkers
		parts[worker] = buildRowSelectionsInRange(pkColumn, partColumn, hashPK, hashPartition,
			begin, end, channelNum, partitionNum, (end-begin)/(channelNum*partitionNum))
		return nil
	}); err != nil {
		return err
	}

	return pool.run(min(workers, channelNum*partitionNum), func(worker int) error {
		for bin := worker; bin < channelNum*partitionNum; bin += workers {
			channel, partition := bin/partitionNum, bin%partitionNum
			total := 0
			for _, part := range parts {
				total += len(part[channel][partition])
			}
			indices := make([]int, 0, total)
			for _, part := range parts {
				indices = append(indices, part[channel][partition]...)
			}
			if len(indices) > 0 {
				if err := visit(channel, partition, indices); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func HashDeleteData(task Task, delData *storage.DeleteData) ([]*storage.DeleteData, error) {
	var (
		schema     = typeutil.AppendSystemFields(task.GetSchema())
		channelNum = len(task.GetVchannels())
	)

	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}

	f1 := hashByVChannel(int64(channelNum), pkField)

	res := make([]*storage.DeleteData, channelNum)
	for i := 0; i < channelNum; i++ {
		res[i] = storage.NewDeleteData(nil, nil)
	}

	for i := 0; i < int(delData.RowCount); i++ {
		pk := delData.Pks[i]
		ts := delData.Tss[i]
		p := f1(pk.GetValue())
		res[p].Append(pk, ts)
	}
	return res, nil
}

// this method is only for GetRowsStats() to get a row from storage.InsertData
// the GetRowsStats() is called by PreImportTask, some of nullable/default_value fields in the storage.InsertData could be zero row
func getRowFromInsertData(rows *storage.InsertData, i int) map[int64]interface{} {
	res := make(map[int64]interface{})
	for field, data := range rows.Data {
		if data.RowNum() > i {
			res[field] = data.GetRow(i)
		}
	}
	return res
}

// this method is only for GetRowsStats() to get a row from storage.InsertData
// the GetRowsStats() is called by PreImportTask, some of nullable/default_value fields in the storage.InsertData could be zero row
func getRowSizeFromInsertData(rows *storage.InsertData, i int) int {
	size := 0
	for _, data := range rows.Data {
		if data.RowNum() > i {
			size += data.GetRowSize(i)
		}
	}
	return size
}

func GetRowsStats(task Task, rows *storage.InsertData) (map[string]*datapb.PartitionImportStats, error) {
	var (
		schema       = task.GetSchema()
		channelNum   = len(task.GetVchannels())
		partitionNum = len(task.GetPartitionIDs())
	)

	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}
	partKeyField, _ := typeutil.GetPartitionKeyFieldSchema(schema)

	id1 := pkField.GetFieldID()
	id2 := partKeyField.GetFieldID()

	hashRowsCount := make([][]int, channelNum)
	hashDataSize := make([][]int, channelNum)
	for i := 0; i < channelNum; i++ {
		hashRowsCount[i] = make([]int, partitionNum)
		hashDataSize[i] = make([]int, partitionNum)
	}

	rowNum, _ := GetInsertDataRowCount(rows, schema)
	if partitionNum > 1 && partKeyField.GetDefaultValue() != nil {
		// Snapshot/backup readers may omit a target-only column with a default.
		// PreImport needs its partition key before hashing, whereas Import fills
		// defaults before HashData. Reuse that rule for just the routing column;
		// single-partition imports and unrelated optional columns stay unchanged.
		partitionSchema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{partKeyField}}
		if err := AppendNullableDefaultFieldsData(partitionSchema, rows, rowNum); err != nil {
			return nil, err
		}
	}
	if pkField.GetAutoID() {
		fn := hashByPartition(int64(partitionNum), partKeyField)
		rows.Data = lo.PickBy(rows.Data, func(fieldID int64, _ storage.FieldData) bool {
			return fieldID != pkField.GetFieldID()
		})
		hashByPartRowsCount := make([]int, partitionNum)
		hashByPartDataSize := make([]int, partitionNum)
		for i := 0; i < rowNum; i++ {
			row := getRowFromInsertData(rows, i)
			p := fn(row[id2])
			hashByPartRowsCount[p]++
			hashByPartDataSize[p] += getRowSizeFromInsertData(rows, i)
		}
		// When autoID is enabled, the generated IDs will be evenly hashed across all channels.
		// Therefore, here we just assign an average number of rows to each channel.
		for i := 0; i < channelNum; i++ {
			for j := 0; j < partitionNum; j++ {
				hashRowsCount[i][j] = hashByPartRowsCount[j] / channelNum
				hashDataSize[i][j] = hashByPartDataSize[j] / channelNum
			}
		}
	} else {
		f1 := hashByVChannel(int64(channelNum), pkField)
		f2 := hashByPartition(int64(partitionNum), partKeyField)
		for i := 0; i < rowNum; i++ {
			row := getRowFromInsertData(rows, i)
			p1, p2 := f1(row[id1]), f2(row[id2])
			hashRowsCount[p1][p2]++
			hashDataSize[p1][p2] += getRowSizeFromInsertData(rows, i)
		}
	}

	res := make(map[string]*datapb.PartitionImportStats)
	for _, channel := range task.GetVchannels() {
		res[channel] = &datapb.PartitionImportStats{
			PartitionRows:     make(map[int64]int64),
			PartitionDataSize: make(map[int64]int64),
		}
	}
	for i := range hashRowsCount {
		channel := task.GetVchannels()[i]
		for j := range hashRowsCount[i] {
			partition := task.GetPartitionIDs()[j]
			res[channel].PartitionRows[partition] = int64(hashRowsCount[i][j])
			res[channel].PartitionDataSize[partition] = int64(hashDataSize[i][j])
		}
	}
	return res, nil
}

func GetDeleteStats(task Task, delData *storage.DeleteData) (map[string]*datapb.PartitionImportStats, error) {
	var (
		schema     = typeutil.AppendSystemFields(task.GetSchema())
		channelNum = len(task.GetVchannels())
	)

	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}

	f1 := hashByVChannel(int64(channelNum), pkField)

	hashRowsCount := make([][]int, channelNum)
	hashDataSize := make([][]int, channelNum)
	for i := 0; i < channelNum; i++ {
		hashRowsCount[i] = make([]int, 1)
		hashDataSize[i] = make([]int, 1)
	}

	for i := 0; i < int(delData.RowCount); i++ {
		pk := delData.Pks[i]
		p := f1(pk.GetValue())
		hashRowsCount[p][0]++
		hashDataSize[p][0] += int(pk.Size()) + 8 // pk + ts
	}

	res := make(map[string]*datapb.PartitionImportStats)
	for i := range hashRowsCount {
		channel := task.GetVchannels()[i]
		partition := task.GetPartitionIDs()[0]
		res[channel] = &datapb.PartitionImportStats{
			PartitionRows:     make(map[int64]int64),
			PartitionDataSize: make(map[int64]int64),
		}
		res[channel].PartitionRows[partition] = int64(hashRowsCount[i][0])
		res[channel].PartitionDataSize[partition] = int64(hashDataSize[i][0])
	}

	return res, nil
}

func hashByVChannel(channelNum int64, pkField *schemapb.FieldSchema) func(pk any) int64 {
	if channelNum == 1 || pkField == nil {
		return func(_ any) int64 {
			return 0
		}
	}
	switch pkField.GetDataType() {
	case schemapb.DataType_Int64:
		return func(pk any) int64 {
			hash, _ := typeutil.Hash32Int64(pk.(int64))
			return int64(hash) % channelNum
		}
	case schemapb.DataType_VarChar:
		return func(pk any) int64 {
			hash := typeutil.HashString2Uint32(pk.(string))
			return int64(hash) % channelNum
		}
	default:
		return nil
	}
}

func hashByPartition(partitionNum int64, partField *schemapb.FieldSchema) func(key any) int64 {
	if partitionNum == 1 {
		return func(_ any) int64 {
			return 0
		}
	}
	switch partField.GetDataType() {
	case schemapb.DataType_Int64:
		return func(key any) int64 {
			hash, _ := typeutil.Hash32Int64(key.(int64))
			return int64(hash) % partitionNum
		}
	case schemapb.DataType_VarChar:
		return func(key any) int64 {
			hash := typeutil.HashString2Uint32(key.(string))
			return int64(hash) % partitionNum
		}
	default:
		return nil
	}
}

func hashByID() func(id int64, shardNum int64) int64 {
	return func(id int64, shardNum int64) int64 {
		hash, _ := typeutil.Hash32Int64(id)
		return int64(hash) % shardNum
	}
}

func MergeHashedStats(src, dst map[string]*datapb.PartitionImportStats) {
	for channel, partitionStats := range src {
		for partitionID := range partitionStats.GetPartitionRows() {
			if dst[channel] == nil {
				dst[channel] = &datapb.PartitionImportStats{
					PartitionRows:     make(map[int64]int64),
					PartitionDataSize: make(map[int64]int64),
				}
			}
			dst[channel].PartitionRows[partitionID] += partitionStats.GetPartitionRows()[partitionID]
			dst[channel].PartitionDataSize[partitionID] += partitionStats.GetPartitionDataSize()[partitionID]
		}
	}
}
