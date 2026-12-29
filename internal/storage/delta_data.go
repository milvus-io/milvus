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

package storage

import (
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory/mallocator"
	"github.com/samber/lo"
	"github.com/tidwall/gjson"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// DeltaData stores delta data
// currently only delete tuples are stored
type DeltaData struct {
	pkType schemapb.DataType
	// delete tuples
	deletePks        PrimaryKeys
	deleteTimestamps []Timestamp

	// stats
	delRowCount int64

	initCap      int64
	typeInitOnce sync.Once
}

func (dd *DeltaData) initPkType(pkType schemapb.DataType) error {
	var err error
	dd.typeInitOnce.Do(func() {
		switch pkType {
		case schemapb.DataType_Int64:
			dd.deletePks = NewInt64PrimaryKeys(dd.initCap)
		case schemapb.DataType_VarChar:
			dd.deletePks = NewVarcharPrimaryKeys(dd.initCap)
		default:
			err = merr.WrapErrServiceInternal("unsupported pk type", pkType.String())
		}
		dd.pkType = pkType
	})
	return err
}

func (dd *DeltaData) PkType() schemapb.DataType {
	return dd.pkType
}

func (dd *DeltaData) DeletePks() PrimaryKeys {
	return dd.deletePks
}

func (dd *DeltaData) DeleteTimestamps() []Timestamp {
	return dd.deleteTimestamps
}

func (dd *DeltaData) Append(pk PrimaryKey, ts Timestamp) error {
	dd.initPkType(pk.Type())
	err := dd.deletePks.Append(pk)
	if err != nil {
		return err
	}
	dd.deleteTimestamps = append(dd.deleteTimestamps, ts)
	dd.delRowCount++
	return nil
}

func (dd *DeltaData) DeleteRowCount() int64 {
	return dd.delRowCount
}

func (dd *DeltaData) MemSize() int64 {
	var result int64
	if dd.deletePks != nil {
		result += dd.deletePks.Size()
	}
	result += int64(len(dd.deleteTimestamps) * 8)
	return result
}

func (dd *DeltaData) Reset() {
	dd.deletePks.Reset()
	dd.deleteTimestamps = dd.deleteTimestamps[:0]
	dd.delRowCount = 0
}

func NewDeltaData(cap int64) *DeltaData {
	return &DeltaData{
		deleteTimestamps: make([]Timestamp, 0, cap),
		initCap:          cap,
	}
}

func NewDeltaDataWithPkType(cap int64, pkType schemapb.DataType) (*DeltaData, error) {
	result := NewDeltaData(cap)
	err := result.initPkType(pkType)
	if err != nil {
		return nil, err
	}
	return result, nil
}

func NewDeltaDataWithData(pks PrimaryKeys, tss []uint64) (*DeltaData, error) {
	if pks.Len() != len(tss) {
		return nil, merr.WrapErrStorageMsg("length of pks and tss not equal: pks=%d tss=%d", pks.Len(), len(tss))
	}
	dd := &DeltaData{
		deletePks:        pks,
		deleteTimestamps: tss,
		delRowCount:      int64(pks.Len()),
	}

	dd.typeInitOnce.Do(func() {
		dd.pkType = pks.Type()
	})

	return dd, nil
}

type DeleteLog struct {
	Pk     PrimaryKey `json:"pk"`
	Ts     uint64     `json:"ts"`
	PkType int64      `json:"pkType"`
}

func NewDeleteLog(pk PrimaryKey, ts Timestamp) *DeleteLog {
	pkType := pk.Type()

	return &DeleteLog{
		Pk:     pk,
		Ts:     ts,
		PkType: int64(pkType),
	}
}

// Parse tries to parse string format delete log
// it try json first then use "," split int,ts format
func (dl *DeleteLog) Parse(val string) error {
	return dl.parse(val, nil)
}

// A batch decoder supplies stable slots for integer keys.
func (dl *DeleteLog) parse(val string, key *Int64PrimaryKey) error {
	// Parse numeric fields exactly. Coercion can change which row is deleted.
	result := gjson.Parse(val)
	if result.Type == gjson.JSON {
		tsRes := result.Get("ts")
		pkRes := result.Get("pk")
		pkTypeRes := result.Get("pkType")
		if !tsRes.Exists() || !pkRes.Exists() || !pkTypeRes.Exists() {
			return merr.WrapErrDataIntegrityMsg("invalid delete log json: missing required fields in %s", val)
		}
		ts, tsErr := strconv.ParseUint(tsRes.Raw, 10, 64)
		pkType, typeErr := strconv.ParseInt(pkTypeRes.Raw, 10, 64)
		if tsErr != nil || typeErr != nil || !gjson.Valid(val) {
			return merr.WrapErrDataIntegrityMsg("invalid delete log timestamp, key type or JSON encoding")
		}
		dl.Ts = ts
		dl.PkType = pkType
		switch dl.PkType {
		case int64(schemapb.DataType_Int64):
			pk, err := strconv.ParseInt(pkRes.Raw, 10, 64)
			if err != nil {
				return merr.WrapErrDataIntegrity(err, "invalid Int64 delete key")
			}
			dl.setInt64Key(key, pk)
		case int64(schemapb.DataType_VarChar):
			if pkRes.Type != gjson.String {
				return merr.WrapErrDataIntegrityMsg("invalid delete log: pkType is VarChar but pk is not a string in %s", val)
			}
			// gjson may return a substring of the current Arrow batch.
			dl.Pk = NewVarCharPrimaryKey(pkRes.String())
		default:
			return merr.WrapErrDataIntegrityMsg("invalid delete log: unsupported pkType %d in %s", dl.PkType, val)
		}
		return nil
	}

	// compatible with versions that only support int64 type primary keys
	// compatible with fmt.Sprintf("%d,%d", pk, ts)
	splits := strings.Split(val, ",")
	if len(splits) != 2 {
		return merr.WrapErrDataIntegrityMsg("the format of delta log is incorrect, %v can not be split", val)
	}
	pk, err := strconv.ParseInt(splits[0], 10, 64)
	if err != nil {
		return merr.WrapErrDataIntegrity(err, "invalid legacy delete key")
	}
	dl.setInt64Key(key, pk)
	dl.PkType = int64(schemapb.DataType_Int64)
	dl.Ts, err = strconv.ParseUint(splits[1], 10, 64)
	if err != nil {
		return merr.WrapErrDataIntegrity(err, "invalid legacy delete timestamp")
	}
	return nil
}

func (dl *DeleteLog) setInt64Key(key *Int64PrimaryKey, value int64) {
	if key == nil {
		key = &Int64PrimaryKey{}
	}
	key.Value = value
	dl.Pk = key
}

func (dl *DeleteLog) UnmarshalJSON(data []byte) error {
	var messageMap map[string]*json.RawMessage
	var err error
	if err = json.Unmarshal(data, &messageMap); err != nil {
		return err
	}

	if err = json.Unmarshal(*messageMap["pkType"], &dl.PkType); err != nil {
		return err
	}

	switch schemapb.DataType(dl.PkType) {
	case schemapb.DataType_Int64:
		dl.Pk = &Int64PrimaryKey{}
	case schemapb.DataType_VarChar:
		dl.Pk = &VarCharPrimaryKey{}
	default:
		return merr.WrapErrDataIntegrityMsg("unsupported primary key type: %v", schemapb.DataType(dl.PkType))
	}

	if err = json.Unmarshal(*messageMap["pk"], dl.Pk); err != nil {
		return err
	}

	if err = json.Unmarshal(*messageMap["ts"], &dl.Ts); err != nil {
		return err
	}

	return nil
}

// DeleteData saves each entity delete message represented as <primarykey,timestamp> map.
// timestamp represents the time when this instance was deleted
type DeleteData struct {
	Pks      []PrimaryKey // primary keys
	Tss      []Timestamp  // timestamps
	RowCount int64
	memSize  int64
}

func NewDeleteData(pks []PrimaryKey, tss []Timestamp) *DeleteData {
	return &DeleteData{
		Pks:      pks,
		Tss:      tss,
		RowCount: int64(len(pks)),
		memSize:  lo.SumBy(pks, func(pk PrimaryKey) int64 { return pk.Size() }) + int64(len(tss)*8),
	}
}

// Append append 1 pk&ts pair to DeleteData
func (data *DeleteData) Append(pk PrimaryKey, ts Timestamp) {
	data.Pks = append(data.Pks, pk)
	data.Tss = append(data.Tss, ts)
	data.RowCount++
	data.memSize += pk.Size() + int64(8)
}

// Append append 1 pk&ts pair to DeleteData
func (data *DeleteData) AppendBatch(pks []PrimaryKey, tss []Timestamp) {
	data.Pks = append(data.Pks, pks...)
	data.Tss = append(data.Tss, tss...)
	data.RowCount += int64(len(pks))
	data.memSize += lo.SumBy(pks, func(pk PrimaryKey) int64 { return pk.Size() }) + int64(len(tss)*8)
}

func (data *DeleteData) Merge(other *DeleteData) {
	data.Pks = append(data.Pks, other.Pks...)
	data.Tss = append(data.Tss, other.Tss...)
	data.RowCount += other.RowCount
	data.memSize += other.Size()

	other.Pks = nil
	other.Tss = nil
	other.RowCount = 0
	other.memSize = 0
}

func (data *DeleteData) Size() int64 {
	return data.memSize
}

// DeleteBatchSize returns the prefix fitting the write buffer and its size,
// including timestamps. One oversized row still makes progress.
func DeleteBatchSize(pks []PrimaryKey, selected []int, limit int64) (rows int, bytes int64) {
	n := len(pks)
	if selected != nil {
		n = len(selected)
	}
	for i := range n {
		row := i
		if selected != nil {
			row = selected[i]
		}
		size := pks[row].Size() + 8
		if rows > 0 && size > limit-bytes {
			break
		}
		rows++
		bytes += size
	}
	return rows, bytes
}

// BuildDeleteRecord builds an Arrow Record from primary keys and timestamps
func BuildDeleteRecord(pks []PrimaryKey, tss []Timestamp) (r Record, tsFrom uint64, tsTo uint64, err error) {
	return buildDeleteRecord(pks, tss, nil, nil)
}

func buildDeleteRecord(pks []PrimaryKey, tss []Timestamp, rows []int, raw *array.String) (r Record, tsFrom uint64, tsTo uint64, err error) {
	n := len(pks)
	if rows != nil {
		n = len(rows)
	}
	rowAt := func(i int) int {
		if rows != nil {
			return rows[i]
		}
		return i
	}
	tsFrom = math.MaxUint64
	tsTo = 0

	if n == 0 {
		return nil, 0, 0, merr.WrapErrServiceInternalMsg("empty primary keys")
	}
	if len(pks) != len(tss) {
		return nil, 0, 0, merr.WrapErrServiceInternalMsg("length of pks and tss must be equal")
	}

	allocator := mallocator.NewMallocator()
	var pkArray arrow.Array

	// Determine pk type from first element
	switch pks[0].(type) {
	case *Int64PrimaryKey:
		builder := array.NewInt64Builder(allocator)
		defer builder.Release()
		builder.Reserve(n)
		for i := range n {
			pk := pks[rowAt(i)]
			builder.Append(pk.(*Int64PrimaryKey).Value)
		}
		pkArray = builder.NewArray()
	case *VarCharPrimaryKey:
		builder := array.NewStringBuilder(allocator)
		defer builder.Release()
		builder.Reserve(n)
		for i := range n {
			pk := pks[rowAt(i)]
			builder.Append(pk.(*VarCharPrimaryKey).Value)
		}
		pkArray = builder.NewArray()
	default:
		return nil, 0, 0, merr.WrapErrStorageMsg("unsupported primary key type %T", pks[0])
	}

	// Build timestamp array
	tsBuilder := array.NewInt64Builder(allocator)
	defer tsBuilder.Release()
	tsBuilder.Reserve(n)
	for i := range n {
		ts := tss[rowAt(i)]
		if ts < tsFrom {
			tsFrom = ts
		}
		if ts > tsTo {
			tsTo = ts
		}
		tsBuilder.Append(int64(ts))
	}
	tsArray := tsBuilder.NewArray()

	// Create schema
	pkArrowType := pkArray.DataType()
	fields := []arrow.Field{
		{Name: "pk", Type: pkArrowType, Nullable: false},
		{Name: "ts", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}
	columns := []arrow.Array{pkArray, tsArray}
	field2Col := map[FieldID]int{0: 0, 1: 1}
	if raw != nil {
		fields = append(fields, arrow.Field{Name: "json", Type: raw.DataType(), Nullable: true})
		field2Col[deleteJSONField] = len(columns)
		columns = append(columns, raw)
	}
	record := array.NewRecord(arrow.NewSchema(fields, nil), columns, int64(n))
	pkArray.Release()
	tsArray.Release()

	return NewSimpleArrowRecord(record, field2Col), tsFrom, tsTo, nil
}

// Private to the local IPC file. Only pk and ts are part of the packed schema.
const deleteJSONField FieldID = -1

// SelectRecord owns the matches after the scan advances. All staged deletes
// share one IPC schema, including mixed packed and legacy targets. Only
// legacy destinations need a copy of the original JSON for replay.
func (b *DeleteBatch) SelectRecord(rows []int, legacy bool) (Record, error) {
	builder := array.NewStringBuilder(mallocator.NewMallocator())
	defer builder.Release()
	builder.Reserve(len(rows))
	if legacy && b.raw != nil {
		for _, row := range rows {
			builder.Append(b.raw.Value(row))
		}
	} else {
		builder.AppendNulls(len(rows))
	}
	raw := builder.NewStringArray()
	defer raw.Release()
	record, _, _, err := buildDeleteRecord(b.Pks, b.Tss, rows, raw)
	return record, err
}

// WriteDeletes streams the pieces of one deltalog without rebuilding the
// primary keys or combining the pieces in a second allocation.
func (b *OutputBatch) WriteDeletes(writer RecordWriter) (uint64, uint64, error) {
	from, to := uint64(math.MaxUint64), uint64(0)
	for _, record := range b.Records {
		for _, ts := range record.Column(1).(*array.Int64).Int64Values() {
			from = min(from, uint64(ts))
			to = max(to, uint64(ts))
		}
		if err := writer.Write(record); err != nil {
			return 0, 0, err
		}
	}
	return from, to, nil
}
