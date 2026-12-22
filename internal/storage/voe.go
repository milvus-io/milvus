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
	"path"
	"slices"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/bitutil"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const voeFileTarget = 256 << 20

// VoeWriter writes one group in the order of its physical column writer.
type VoeWriter struct {
	flushErr         error // A failed pressure flush must also prevent publication on Close.
	rows             int
	columns          []voeColumn
	fields           []FieldID
	streams          []*packed.VoeStream
	binaryArraySizes map[FieldID]*datapb.FieldLogicalSize

	base         string
	config       *indexpb.StorageConfig
	plugin       *indexcgopb.StoragePluginContext
	files        []string
	target, used int
	allocated    int // Slice capacities, including the carried offset after a flush.
}

type voeColumn struct {
	field  *schemapb.FieldSchema
	levels []voeLevel
	// A sibling owns the outer List. Only its children contribute new streams.
	shared *schemapb.FieldSchema
}

type voeLevel struct {
	validity *packed.VoeStream
	offsets  *packed.VoeStream
}

func newSegmentVoeWriter(schema *schemapb.CollectionSchema) (*VoeWriter, error) {
	return newVoeWriter(schema, nil)
}

// NewBackfillVoeWriter restricts output to materialized columns. An existing
// Struct already owns the outer List, even when its segment predates VOE.
func NewBackfillVoeWriter(schema *schemapb.CollectionSchema, outputs []*schemapb.FieldSchema, base string, cfg *indexpb.StorageConfig, plugin *indexcgopb.StoragePluginContext) (*VoeWriter, error) {
	selected := make(map[FieldID]bool, len(outputs))
	for _, field := range outputs {
		selected[field.GetFieldID()] = true
	}
	w, err := newVoeWriter(schema, selected)
	if w != nil {
		w.base, w.config, w.plugin = base, cfg, plugin
	}
	return w, err
}

func newVoeWriter(schema *schemapb.CollectionSchema, selected map[FieldID]bool) (*VoeWriter, error) {
	w := &VoeWriter{target: voeFileTarget}
	for _, field := range schema.GetFields() {
		if selected != nil && !selected[field.GetFieldID()] {
			continue
		}
		if err := w.addColumn(field, nil, nil); err != nil {
			return nil, err
		}
	}
	for _, parent := range schema.GetStructArrayFields() {
		if selected != nil {
			var children []*schemapb.FieldSchema
			for _, child := range parent.GetFields() {
				if selected[child.GetFieldID()] {
					children = append(children, child)
				}
			}
			if len(children) != len(parent.GetFields()) {
				// Only a full set of siblings can own the outer List.
				for _, child := range children {
					if err := w.addColumn(child, parent, nil); err != nil {
						return nil, err
					}
				}
				continue
			}
		}
		source := pickStructSibling(parent, func(int64) bool { return true })
		if source == nil {
			return nil, merr.WrapErrServiceInternalMsg("struct array %d has no physical column", parent.GetFieldID())
		}
		if err := w.addColumn(source, parent, source); err != nil {
			return nil, err
		}
		for _, child := range parent.GetFields() {
			if child != source {
				if err := w.addColumn(child, parent, source); err != nil {
					return nil, err
				}
			}
		}
	}
	if len(w.columns) == 0 {
		return nil, nil
	}
	return w, nil
}

func (w *VoeWriter) addColumn(field *schemapb.FieldSchema, parent *schemapb.StructArrayFieldSchema, source *schemapb.FieldSchema) error {
	depth := 0
	if field.GetDataType() == schemapb.DataType_Array || field.GetDataType() == schemapb.DataType_ArrayOfVector {
		var err error
		_, _, depth, err = typeutil.GetFieldArrayLeaf(field)
		if err != nil {
			return merr.WrapErrServiceInternalMsg("invalid VOE Array schema for field %d", field.GetFieldID())
		}
	} else if parent != nil {
		return merr.WrapErrServiceInternalMsg("invalid VOE struct child %d", field.GetFieldID())
	}
	col := voeColumn{field: field, levels: make([]voeLevel, depth+1)}
	ownsOuter := parent == nil || source == field
	if ownsOuter && depth == 1 && !typeutil.IsNativeListArrayField(field) && w.binaryArraySizes == nil {
		w.binaryArraySizes = make(map[FieldID]*datapb.FieldLogicalSize)
	}
	if !ownsOuter {
		col.shared = source
	}
	node := field.GetTypeSchema()
	for i := range col.levels {
		id, suffix, nullable := field.GetFieldID(), i, node.GetNullable()
		switch i {
		case 0:
			nullable = field.GetNullable()
		case 1:
			nullable = field.GetElementNullable()
		}
		node = node.GetArrayElement()
		if parent != nil {
			if i == 0 {
				if !ownsOuter {
					continue
				}
				id, nullable = parent.GetFieldID(), parent.GetNullable()
			} else {
				// The first List item is the named child, not an anonymous item.
				suffix--
			}
		}
		if nullable {
			stream := &packed.VoeStream{FieldID: id, Depth: suffix}
			col.levels[i].validity = stream
			w.streams = append(w.streams, stream)
		}
		if i < depth {
			stream := &packed.VoeStream{FieldID: id, Depth: suffix, Offsets: []int64{0}}
			col.levels[i].offsets = stream
			w.used += 8
			w.allocated += 8
			w.streams = append(w.streams, stream)
		}
	}
	if col.levels[depth] == (voeLevel{}) {
		col.levels = col.levels[:depth]
	}
	if len(col.levels) == 0 || !ownsOuter && len(col.levels) == 1 {
		return nil
	}
	if ownsOuter || source == nil {
		id := field.GetFieldID()
		if parent != nil && ownsOuter {
			id = parent.GetFieldID()
		}
		w.fields = append(w.fields, id)
	}
	w.columns = append(w.columns, col)
	return nil
}

func (w *VoeWriter) Append(r Record) error {
	if w == nil || r.Len() == 0 {
		return nil
	}
	if w.flushErr != nil {
		return w.flushErr
	}
	n := r.Len()
	if n < 0 || n > math.MaxInt-7-w.rows {
		return merr.WrapErrServiceInternalMsg("invalid VOE row count %d + %d", w.rows, n)
	}
	clear(w.binaryArraySizes)
	for _, col := range w.columns {
		id := col.field.GetFieldID()
		a, ok := TryRecordColumn(r, id)
		if !ok || a == nil || a.Len() != n {
			return merr.WrapErrServiceInternalMsg("VOE column %d does not cover %d output rows", id, n)
		}
		var shared *array.List
		if col.shared != nil {
			// The corresponding VOE entries may already have been uploaded.
			source, _ := TryRecordColumn(r, col.shared.GetFieldID())
			shared, _ = source.(*array.List)
			if shared == nil || shared.Len() != n {
				return merr.WrapErrDataIntegrityMsg("invalid VOE struct source %d", col.shared.GetFieldID())
			}
		}
		var size *datapb.FieldLogicalSize
		if _, binary := a.(*array.Binary); binary && col.levels[0].offsets != nil && w.binaryArraySizes != nil {
			// The batch writer only needs the aggregate after decoding.
			size = &datapb.FieldLogicalSize{}
			w.binaryArraySizes[id] = size
		}
		if err := w.appendLevel(&col, 0, a, shared, size); err != nil {
			return err
		}
	}
	w.rows += n
	return nil
}

func (w *VoeWriter) appendLevel(c *voeColumn, depth int, a arrow.Array, shared *array.List, size *datapb.FieldLogicalSize) error {
	level := c.levels[depth]
	for start := 0; start < a.Len() && level != (voeLevel{}); {
		// A nullable array needs 65 bits per row. Credit unused bits in
		// the last bitmap byte before rounding down.
		free := w.target - w.used
		n := a.Len() - start
		if level.offsets != nil {
			n = min(n, free/8)
			if v := level.validity; v != nil {
				n = min(n, (free*8+len(v.Bitmap)*8-v.BitCount)/65)
			}
		} else {
			v := level.validity
			n = min(n, free*8+len(v.Bitmap)*8-v.BitCount)
		}
		if n <= 0 {
			if err := w.writeFile(); err != nil {
				return err
			}
			continue
		}
		if v := level.validity; v != nil {
			extra := (v.BitCount+n+7)/8 - len(v.Bitmap)
			before := cap(v.Bitmap)
			v.Bitmap = append(v.Bitmap, make([]byte, extra)...)
			w.allocated += cap(v.Bitmap) - before
			if src := a.NullBitmapBytes(); len(src) != 0 {
				bitutil.CopyBitmap(src, a.Data().Offset()+start, n, v.Bitmap, v.BitCount)
			} else {
				bitutil.SetBitsTo(v.Bitmap, int64(v.BitCount), int64(n), a.NullN() == 0)
			}
			v.BitCount += n
			w.used += extra
		}
		if o := level.offsets; o != nil {
			offsets, err := appendVoeOffsets(o.Offsets, c.field, a, size, start, start+n)
			if err != nil {
				return err
			}
			w.allocated += 8 * (cap(offsets) - cap(o.Offsets))
			o.Offsets = offsets
			w.used += n * 8
		}
		start += n
	}
	if depth+1 == len(c.levels) {
		return nil
	}

	// The writer normalizes nested and element-nullable arrays to List. Process
	// contiguous runs together, excluding physical spans behind NULL parents.
	list, ok := a.(*array.List)
	if !ok {
		return merr.WrapErrDataIntegrityMsg("expected VOE List for field %d level %d", c.field.GetFieldID(), depth)
	}
	values := list.ListValues()
	appendSpan := func(lo, hi int64) error {
		if lo == hi {
			return nil
		}
		span := array.NewSlice(values, lo, hi)
		defer span.Release()
		return w.appendLevel(c, depth+1, span, nil, nil)
	}
	var start, end int64
	for i := 0; i < list.Len(); i++ {
		lo, hi := list.ValueOffsets(i)
		if lo < 0 || hi < lo || hi > int64(values.Len()) {
			return merr.WrapErrDataIntegrityMsg("invalid VOE child range [%d,%d) for field %d", lo, hi, c.field.GetFieldID())
		}
		if shared != nil {
			prev, next := shared.ValueOffsets(i)
			if list.IsValid(i) != shared.IsValid(i) || list.IsValid(i) && next-prev != hi-lo {
				return merr.WrapErrDataIntegrityMsg("inconsistent VOE struct field %d row %d", c.field.GetFieldID(), w.rows+i)
			}
		}
		if list.IsNull(i) || lo == hi {
			continue
		}
		if lo != end {
			if err := appendSpan(start, end); err != nil {
				return err
			}
			start = lo
		}
		end = hi
	}
	return appendSpan(start, end)
}

// appendVoeOffsets extends one level of logical boundaries. Only the first
// batch contributes a leading zero, even when the Arrow input is sliced.
func appendVoeOffsets(dst []int64, field *schemapb.FieldSchema, col arrow.Array, size *datapb.FieldLogicalSize, start, end int) ([]int64, error) {
	list, _ := col.(*array.List)
	binary, _ := col.(*array.Binary)
	var t logicalValueType
	if binary != nil {
		t = logicalTypeForField(field, field.GetNullable())
		if size == nil {
			size = &datapb.FieldLogicalSize{}
		}
	}
	if list == nil && (binary == nil || t.kind != schemapb.DataType_Array || t.element == nil) ||
		list != nil && field.GetDataType() != schemapb.DataType_Array && field.GetDataType() != schemapb.DataType_ArrayOfVector {
		return nil, merr.WrapErrDataIntegrityMsg("invalid VOE array column %d of type %T", field.GetFieldID(), col)
	}
	if len(dst) == 0 {
		dst = make([]int64, 1, end-start+1)
	} else {
		dst = slices.Grow(dst, end-start)
	}
	total := dst[len(dst)-1]
	for i := start; i < end; i++ {
		if col.IsNull(i) {
			dst = append(dst, total)
			continue
		}
		var length int64
		if list != nil {
			lo, hi := list.ValueOffsets(i)
			if lo < 0 || hi < lo || hi > int64(list.ListValues().Len()) {
				return nil, merr.WrapErrDataIntegrityMsg("invalid VOE list range [%d, %d) for field %d row %d", lo, hi, field.GetFieldID(), i)
			}
			length = hi - lo
		} else {
			var row schemapb.ScalarField
			if err := proto.Unmarshal(binary.Value(i), &row); err != nil {
				return nil, merr.WrapErrDataIntegrity(err, "decode VOE Array field %d row %d", field.GetFieldID(), i)
			}
			if !t.element.addProtoElements(size, &row, &length) {
				return nil, merr.WrapErrDataIntegrityMsg("invalid VOE Array field %d row %d", field.GetFieldID(), i)
			}
		}
		if length > math.MaxInt64-total {
			return nil, merr.WrapErrDataIntegrityMsg("VOE offsets overflow for field %d row %d", field.GetFieldID(), i)
		}
		total += length
		dst = append(dst, total)
	}
	return dst, nil
}

// Offsets retain the last boundary as a carry for the next append. It is
// already in the previous file, so only new boundaries go on the wire.
func (w *VoeWriter) writeFile() error {
	inputs := make([]*packed.VoeStream, 0, len(w.streams))
	for _, stream := range w.streams {
		part := *stream
		if part.Begin > 0 && len(part.Offsets) > 0 {
			part.Offsets = part.Offsets[1:]
		}
		if part.Bytes() > 0 {
			inputs = append(inputs, &part)
		}
	}
	if len(inputs) == 0 {
		return merr.WrapErrServiceInternalMsg("empty VOE file at %d buffered bytes", w.used)
	}
	file := path.Join(w.base, "_voe", uuid.NewString())
	if err := packed.WriteVoeFile(w.config, w.plugin, file, inputs); err != nil {
		return merr.Wrap(err, "write VOE")
	}
	w.files = append(w.files, file)
	w.allocated = 0
	for _, s := range w.streams {
		if n := len(s.Offsets); n > 0 {
			if s.Begin > 0 {
				s.Begin--
			}
			s.Begin += int64(n)
			s.Offsets = []int64{s.Offsets[n-1]}
			w.allocated += 8
		} else {
			s.Begin += int64(s.BitCount)
			s.Bitmap, s.BitCount = nil, 0
		}
	}
	w.used = 0
	return nil
}

func (w *VoeWriter) Flush(rows int64) ([]packed.VoeGroup, error) {
	if w == nil {
		return nil, nil
	}
	if w.flushErr != nil {
		return nil, w.flushErr
	}
	if int64(w.rows) != rows {
		return nil, merr.WrapErrServiceInternalMsg("VOE row count %d differs from data row count %d", w.rows, rows)
	}
	if w.rows == 0 {
		return nil, nil
	}
	if w.used > 0 {
		if err := w.writeFile(); err != nil {
			return nil, err
		}
	}
	if len(w.files) == 0 {
		return nil, nil
	}
	// Backfilled children with zero positions may have no entry.
	written := make(map[FieldID]bool, len(w.fields))
	for _, stream := range w.streams {
		if stream.Begin > 0 {
			written[stream.FieldID] = true
		}
	}
	fields := slices.DeleteFunc(w.fields, func(id FieldID) bool { return !written[id] })
	return []packed.VoeGroup{{Fields: fields, Files: w.files}}, nil
}
