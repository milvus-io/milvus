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
	"maps"
	"slices"
	"sync"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	importcommon "github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// RowBatch shares a source batch across destinations without copying rows
// until the destination has space. The source is immutable during routing.
type RowBatch struct {
	schema *schemapb.CollectionSchema
	data   *storage.InsertData
	fields []storage.FieldData
}

func NewRowBatch(schema *schemapb.CollectionSchema, data *storage.InsertData) *RowBatch {
	b := &RowBatch{schema: schema, data: data}
	for _, field := range data.Data {
		b.fields = append(b.fields, field)
	}
	return b
}

// Select returns a prefix in source order without copying the source. One
// indivisible row always makes progress, even at the end of a fragment.
func (b *RowBatch) Select(rows []int, limit int64) ([]int, int64) {
	return b.SelectWithSizes(rows, limit, nil)
}

// SelectWithSizes reports logical widths of the selected rows without
// gathering them or walking their fields a second time.
func (b *RowBatch) SelectWithSizes(rows []int, limit int64, visit func(int64)) ([]int, int64) {
	var size int64
	for i, row := range rows {
		var width int64
		for _, field := range b.fields {
			width += int64(field.GetRowSize(row))
			if field.GetNullable() {
				width++
			}
		}
		if i > 0 && size+width > limit {
			return rows[:i], size
		}
		if visit != nil {
			visit(width)
		}
		size += width
	}
	return rows, size
}

// Record gathers the selected rows into their final Arrow representation.
func (b *RowBatch) Record(rows []int, fieldIDs bool) (storage.Record, error) {
	return storage.NewSelectedRecord(b.data, b.schema, rows, fieldIDs)
}

// HashWorkers reuses workers across Reshard batches. Each bucket has one writer per batch.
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
	if count == 1 {
		return work(0)
	}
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

// RouteHashRows visits nonempty destinations in source row order. Import V2
// routes on the calling goroutine. Reshard can distribute dense batches over workers.
func RouteHashRows(schema *schemapb.CollectionSchema, vchannels []string, partitionIDs []int64,
	rows *storage.InsertData, pool *HashWorkers, visit func(channel, partition int, rows []int) error,
) error {
	return RouteHashRowsWithRouting(schema, vchannels, partitionIDs, rows, nil, pool, visit)
}

func RouteHashRowsWithRouting(schema *schemapb.CollectionSchema, vchannels []string, partitionIDs []int64,
	rows *storage.InsertData, shardRouting *internalpb.ImportShardRouting, pool *HashWorkers, visit func(channel, partition int, rows []int) error,
) error {
	channels, partitions := len(vchannels), len(partitionIDs)
	if schema == nil || rows == nil || channels == 0 || partitions == 0 {
		return merr.WrapErrServiceInternalMsg("invalid hash input")
	}
	pk, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return err
	}
	part, _ := typeutil.GetPartitionKeyFieldSchema(schema)
	pkColumn, partColumn := rows.Data[pk.GetFieldID()], rows.Data[part.GetFieldID()]
	hashPK, err := importPKHash(vchannels, pk, shardRouting)
	if err != nil {
		return err
	}
	hashPartition := hashByPartition(int64(partitions), part)
	bucketFor := func(i int) int {
		return int(hashPK(routingValue(pkColumn, i)))*partitions + int(hashPartition(routingValue(partColumn, i)))
	}

	n, buckets := rows.GetRowNum(), channels*partitions
	if n == 0 {
		return nil
	}
	// Sparse batches only allocate entries for destinations that receive rows.
	// No other routing phase runs while this batch is being visited.
	if n < buckets {
		selected := make(map[int][]int)
		for i := range n {
			bin := bucketFor(i)
			selected[bin] = append(selected[bin], i)
		}
		for _, bin := range slices.Sorted(maps.Keys(selected)) {
			if err := visit(bin/partitions, bin%partitions, selected[bin]); err != nil {
				return err
			}
		}
		return nil
	}

	// Hash disjoint ranges in parallel. Cap the number of bucket tables so
	// their combined size is at most the number of input rows.
	parallelism := 1
	if pool != nil {
		parallelism = max(1, len(pool.jobs))
	}
	workers := min(parallelism, n/buckets)
	parts := make([][][]int, workers)
	selectRows := func(worker int) error {
		begin, end := n*worker/workers, n*(worker+1)/workers
		selected := make([][]int, buckets)
		for i := begin; i < end; i++ {
			bin := bucketFor(i)
			if selected[bin] == nil {
				selected[bin] = make([]int, 0, (end-begin)/buckets)
			}
			selected[bin] = append(selected[bin], i)
		}
		parts[worker] = selected
		return nil
	}
	if err := pool.run(workers, selectRows); err != nil {
		return err
	}
	owners := min(parallelism, buckets)
	route := func(owner int) error {
		for bin := owner; bin < buckets; bin += owners {
			indices := parts[0][bin]
			if workers > 1 {
				total := 0
				for _, part := range parts {
					total += len(part[bin])
				}
				indices = make([]int, 0, total)
				for _, part := range parts {
					indices = append(indices, part[bin]...)
				}
			}
			if len(indices) > 0 {
				if err := visit(bin/partitions, bin%partitions, indices); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return pool.run(owners, route)
}

func HashDeleteData(task Task, delData *storage.DeleteData) ([]*storage.DeleteData, error) {
	return HashDeleteDataWithRouting(task, delData, nil)
}

func HashDeleteDataWithRouting(task Task, delData *storage.DeleteData, route *internalpb.ImportShardRouting) ([]*storage.DeleteData, error) {
	var (
		schema     = typeutil.AppendSystemFields(task.GetSchema())
		channelNum = len(task.GetVchannels())
	)

	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}

	f1, err := importPKHash(task.GetVchannels(), pkField, route)
	if err != nil {
		return nil, err
	}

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

// PreImport may omit optional fields. Only borrow the keys used for routing,
// never materialize a map of every column for each row.
func routingValue(column storage.FieldData, row int) any {
	if column == nil || row >= column.RowNum() {
		return nil
	}
	return column.GetRow(row)
}

// Skip unpopulated optional columns. GetRowsStats adds generated columns separately.
func getRowSizeFromInsertData(rows *storage.InsertData, i int) int {
	size := 0
	for _, data := range rows.Data {
		if data.RowNum() > i {
			size += data.GetRowSize(i)
		}
	}
	return size
}

// GetRowsStats uses the same decoded columns for segment planning and the
// task's I/O basis, including function outputs generated during import.
func GetRowsStats(task Task, rows *storage.InsertData) (map[string]*datapb.PartitionImportStats, int, error) {
	return GetRowsStatsWithRouting(task, rows, nil)
}

func GetRowsStatsWithRouting(task Task, rows *storage.InsertData, route *internalpb.ImportShardRouting) (map[string]*datapb.PartitionImportStats, int, error) {
	var (
		schema       = task.GetSchema()
		channelNum   = len(task.GetVchannels())
		partitionNum = len(task.GetPartitionIDs())
	)

	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, 0, err
	}
	generated, err := importcommon.FunctionOutputBytesPerRow(schema, rows)
	if err != nil {
		return nil, 0, err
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
		// defaults before routing. Reuse that rule for just the routing column;
		// single-partition imports and unrelated optional columns stay unchanged.
		partitionSchema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{partKeyField}}
		if err := AppendNullableDefaultFieldsData(partitionSchema, rows, rowNum); err != nil {
			return nil, 0, err
		}
	}
	partColumn := rows.Data[id2]
	pkColumn := rows.Data[id1]
	allowInsertAutoID, _ := common.IsAllowInsertAutoID(schema.GetProperties()...)
	if pkField.GetAutoID() && (pkColumn == nil || pkColumn.RowNum() == 0 || !allowInsertAutoID) {
		fn := hashByPartition(int64(partitionNum), partKeyField)
		rows.Data = lo.PickBy(rows.Data, func(fieldID int64, _ storage.FieldData) bool {
			return fieldID != pkField.GetFieldID()
		})
		hashByPartRowsCount := make([]int, partitionNum)
		hashByPartDataSize := make([]int, partitionNum)
		for i := 0; i < rowNum; i++ {
			p := fn(routingValue(partColumn, i))
			hashByPartRowsCount[p]++
			hashByPartDataSize[p] += getRowSizeFromInsertData(rows, i) + generated
		}
		// The IDs do not exist yet. Estimate each logical bucket by its share
		// of residues; a sibling can own more than a freshly split child.
		weights := make([]int, channelNum)
		denominator := channelNum
		if route == nil {
			for i := range weights {
				weights[i] = 1
			}
		} else {
			if err := routing.ValidateImportImage(route); err != nil {
				return nil, 0, err
			}
			if !slices.Equal(task.GetVchannels(), route.LogicalVchannels) {
				return nil, 0, merr.WrapErrDataIntegrityMsg("import worker channel order differs from job routing")
			}
			denominator = len(route.ResidueToLogical)
			for _, idx := range route.ResidueToLogical {
				weights[idx]++
			}
		}
		for i := 0; i < channelNum; i++ {
			for j := 0; j < partitionNum; j++ {
				hashRowsCount[i][j] = hashByPartRowsCount[j] * weights[i] / denominator
				hashDataSize[i][j] = hashByPartDataSize[j] * weights[i] / denominator
			}
		}
	} else {
		f1, err := importPKHash(task.GetVchannels(), pkField, route)
		if err != nil {
			return nil, 0, err
		}
		f2 := hashByPartition(int64(partitionNum), partKeyField)
		for i := 0; i < rowNum; i++ {
			p1, p2 := f1(routingValue(pkColumn, i)), f2(routingValue(partColumn, i))
			hashRowsCount[p1][p2]++
			hashDataSize[p1][p2] += getRowSizeFromInsertData(rows, i) + generated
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
	return res, rows.GetMemorySize() + rowNum*generated, nil
}

func GetDeleteStats(task Task, delData *storage.DeleteData) (map[string]*datapb.PartitionImportStats, error) {
	return GetDeleteStatsWithRouting(task, delData, nil)
}

func GetDeleteStatsWithRouting(task Task, delData *storage.DeleteData, route *internalpb.ImportShardRouting) (map[string]*datapb.PartitionImportStats, error) {
	var (
		schema     = typeutil.AppendSystemFields(task.GetSchema())
		channelNum = len(task.GetVchannels())
	)

	pkField, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}

	f1, err := importPKHash(task.GetVchannels(), pkField, route)
	if err != nil {
		return nil, err
	}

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

// importPKHash uses the existing typed PK hash, then resolves the residue
// against the same published bucket order that reserved the segment IDs.
func importPKHash(channels []string, pk *schemapb.FieldSchema, route *internalpb.ImportShardRouting) (func(any) int64, error) {
	if route == nil {
		return hashByVChannel(int64(len(channels)), pk), nil
	}
	if err := routing.ValidateImportImage(route); err != nil {
		return nil, err
	}
	if !slices.Equal(channels, route.LogicalVchannels) {
		return nil, merr.WrapErrDataIntegrityMsg("import worker channel order differs from the job routing generation")
	}
	residue := hashByVChannel(int64(len(route.ResidueToLogical)), pk)
	return func(value any) int64 { return int64(route.ResidueToLogical[residue(value)]) }, nil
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
