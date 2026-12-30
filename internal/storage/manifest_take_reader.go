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
	"context"

	"github.com/apache/arrow/go/v17/arrow"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ManifestTakeReader extracts specific global row indices from a StorageV3 manifest
// via Loon's Take API without scanning full segments.
type ManifestTakeReader struct {
	reader    *packed.FFITakeReader
	field2Col map[FieldID]int
	fill      []*schemapb.FieldSchema
	structs   map[FieldID]*schemapb.StructArrayFieldSchema
	present   map[FieldID]struct{}
}

// NewManifestTakeReader opens a point-lookup Take reader for an internal StorageV3 manifest.
// Returns merr.ErrServiceUnimplemented when CMEK encryption is active so callers can fall back
// to the streaming manifest reader.
func NewManifestTakeReader(
	_ context.Context,
	manifestPath string,
	neededSchema *schemapb.CollectionSchema,
	option ...RwOption,
) (*ManifestTakeReader, error) {
	rwOptions := DefaultReaderOptions()
	rwOptions.version = StorageV3
	for _, opt := range option {
		opt(rwOptions)
	}
	if err := rwOptions.validate(); err != nil {
		return nil, err
	}
	_, hasSchemaEz := hookutil.ParseEzIDFromProperties(neededSchema.GetProperties())
	if rwOptions.pluginContext != nil || hasSchemaEz {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "ManifestTakeReader does not support CMEK")
	}
	if rwOptions.resolveTextLob {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "ManifestTakeReader does not support WithResolveTextLob")
	}
	if rwOptions.storageConfig == nil {
		return nil, merr.WrapErrStorageMsg("storageConfig is required for ManifestTakeReader")
	}

	present := rwOptions.presentFields
	if present == nil {
		var err error
		present, err = packed.GetManifestFieldIDs(manifestPath, rwOptions.storageConfig)
		if err != nil {
			return nil, err
		}
	}
	presentSchema, err := filterSchemaToPresentFields(neededSchema, present)
	if err != nil {
		return nil, err
	}

	fill := make([]*schemapb.FieldSchema, 0)
	structs := make(map[FieldID]*schemapb.StructArrayFieldSchema)
	for _, st := range neededSchema.GetStructArrayFields() {
		for _, child := range st.GetFields() {
			structs[child.GetFieldID()] = st
		}
	}
	for _, f := range typeutil.GetAllFieldSchemas(neededSchema) {
		if _, ok := present[f.GetFieldID()]; ok {
			continue
		}
		fill = append(fill, f)
	}

	columnResolver := typeutil.NewStorageColumnResolver(
		presentSchema,
		typeutil.WithStorageColumnExternalSpec(rwOptions.externalReader.Spec),
	)
	arrowSchema, err := ConvertToArrowSchemaWithNameResolver(
		presentSchema,
		true,
		columnResolver.ManifestStoredColumnName,
	)
	if err != nil {
		return nil, merr.WrapErrSerializationFailed(err, "convert collection schema [%s] to arrow schema", presentSchema.GetName())
	}
	if !typeutil.IsExternalCollection(presentSchema) || columnResolver.IsMilvusTable() {
		arrowSchema = overrideTextFieldsToBinaryByFields(
			columnResolver.ManifestStoredFields(),
			arrowSchema,
		)
	}

	allFields := typeutil.GetAllFieldSchemas(presentSchema)
	field2Col := make(map[FieldID]int, len(allFields))
	neededColumns := make([]string, 0, len(allFields))
	for _, field := range allFields {
		colName, ok := columnResolver.ManifestStoredColumnName(field)
		if !ok {
			continue
		}
		field2Col[field.FieldID] = len(neededColumns)
		neededColumns = append(neededColumns, colName)
	}
	if len(neededColumns) == 0 {
		return nil, merr.Wrap(merr.ErrServiceUnimplemented, "ManifestTakeReader requires at least one physically present column")
	}

	takeReader, err := packed.NewFFITakeReader(
		manifestPath,
		arrowSchema,
		neededColumns,
		rwOptions.storageConfig,
		rwOptions.externalReader,
	)
	if err != nil {
		return nil, err
	}
	return &ManifestTakeReader{
		reader:    takeReader,
		field2Col: field2Col,
		fill:      fill,
		structs:   structs,
		present:   present,
	}, nil
}

// Take reads the sorted, unique global rowIndices and returns storage.Record batches
// in the exact order of rowIndices. Callers must Release() every returned Record.
func (r *ManifestTakeReader) Take(rowIndices []int64, parallelism int) ([]Record, error) {
	if r == nil || r.reader == nil {
		return nil, merr.WrapErrStorageMsg("ManifestTakeReader is closed")
	}
	if len(rowIndices) == 0 {
		return nil, nil
	}
	prev := int64(-1)
	for _, idx := range rowIndices {
		if idx < 0 || idx <= prev {
			return nil, merr.WrapErrDataIntegrityMsg("ManifestTakeReader.Take requires non-negative strictly increasing rowIndices")
		}
		prev = idx
	}
	arrowRecs, err := r.reader.Take(rowIndices, parallelism)
	if err != nil {
		return nil, err
	}
	out := make([]Record, 0, len(arrowRecs))
	for i, ar := range arrowRecs {
		base := NewSimpleArrowRecord(ar, r.field2Col)
		if len(r.fill) == 0 {
			out = append(out, base)
			continue
		}
		computed := make(map[FieldID]arrow.Array, len(r.fill))
		var genErr error
		for _, f := range r.fill {
			var arr arrow.Array
			if st := r.structs[f.GetFieldID()]; st != nil {
				sibling := pickStructSibling(st, func(id int64) bool {
					_, ok := r.present[id]
					return ok
				})
				switch {
				case sibling != nil && f.GetElementNullable():
					arr, genErr = GenerateNullElementsArrayFromSibling(f, base.Column(sibling.GetFieldID()), sibling, base.Len())
				case sibling == nil:
					genErr = checkStructProviderNotDropped(st, f, r.present)
				}
			}
			if arr == nil && genErr == nil {
				arr, genErr = GenerateEmptyArrayFromSchema(f, base.Len())
			}
			if genErr != nil {
				for _, a := range computed {
					a.Release()
				}
				base.Release()
				for _, prev := range out {
					prev.Release()
				}
				for _, rem := range arrowRecs[i+1:] {
					rem.Release()
				}
				return nil, genErr
			}
			computed[f.GetFieldID()] = arr
		}
		out = append(out, &absentFilledRecord{base: base, computed: computed})
	}
	return out, nil
}

// Close releases the underlying FFI reader handle.
func (r *ManifestTakeReader) Close() error {
	if r == nil || r.reader == nil {
		return nil
	}
	err := r.reader.Close()
	r.reader = nil
	return err
}
