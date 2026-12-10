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

package lance

import (
	"context"
	"io"
	"path"
	"strings"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/cockroachdb/errors"
	"github.com/google/uuid"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/importutilv2/common"
	pkgcommon "github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// exploreCleanupTimeout bounds the removal of the explore manifest, so a slow
// object store cannot block the import task.
const exploreCleanupTimeout = 30 * time.Second

// reader imports one fixed version of a Lance dataset. It reads the dataset
// through milvus-storage's lance-table format, which opens the pinned
// version, skips deleted rows and streams record batches; no data is staged
// in a temporary file.
type reader struct {
	ctx         context.Context
	cm          storage.ChunkManager
	schema      *schemapb.CollectionSchema
	datasetPath string
	bufferSize  int
	fields      []*schemapb.FieldSchema // Milvus fields read from Lance columns of the same name

	// inner is nil when the pinned version has no live rows.
	inner    *packed.FFIPackedReader
	fileSize *atomic.Int64
}

// NewReader opens the Lance dataset directory datasetDir, pinned to version.
// The dataset is read with storageConfig, the credentials of the storage
// that holds the import files.
func NewReader(
	ctx context.Context,
	cm storage.ChunkManager,
	schema *schemapb.CollectionSchema,
	datasetDir string,
	version uint64,
	bufferSize int,
	storageConfig *indexpb.StorageConfig,
) (*reader, error) {
	fields, err := readFields(schema)
	if err != nil {
		return nil, err
	}
	columns := make([]string, 0, len(fields))
	for _, field := range fields {
		columns = append(columns, field.GetName())
	}
	datasetPath := strings.TrimRight(datasetDir, "/")

	exploreDir := exploreDirForChunkManager(cm, uuid.NewString())
	fragments, err := packed.ExploreLanceDataset(ctx, columns, datasetPath, version, exploreDir, storageConfig)
	// The fragments carry everything the reader needs, so the explore
	// manifest is removed right away, on success and on failure.
	removeExploreDir(ctx, cm, exploreDir)
	if err != nil {
		return nil, err
	}
	mlog.Info(ctx, "explored lance dataset",
		mlog.String("path", datasetPath),
		mlog.Uint64("version", version),
		mlog.Int("fragments", len(fragments)))

	r := &reader{
		ctx:         ctx,
		cm:          cm,
		schema:      schema,
		datasetPath: datasetPath,
		bufferSize:  bufferSize,
		fields:      fields,
		fileSize:    atomic.NewInt64(0),
	}
	if len(fragments) == 0 {
		return r, nil
	}
	// A nil Arrow schema makes milvus-storage return Lance's native column
	// types; appendRecord checks them against the Milvus schema.
	r.inner, err = packed.NewFFIPackedReaderWithFragments(
		columns,
		specutil.FormatLanceTable,
		fragments,
		nil,
		columns,
		int64(bufferSize),
		storageConfig,
		nil,
		packed.ExternalSpecContext{},
	)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// readFields returns the fields a Lance dataset must provide, one column per
// field with the field's name. Auto-ID primary keys, the dynamic field and
// function outputs are produced by Milvus, so they are not read.
func readFields(schema *schemapb.CollectionSchema) ([]*schemapb.FieldSchema, error) {
	if schema == nil {
		return nil, merr.WrapErrServiceInternalMsg("lance import: collection schema is nil")
	}
	if len(schema.GetStructArrayFields()) > 0 {
		return nil, merr.WrapErrImportFailedMsg("lance import does not support struct array fields yet")
	}
	fields := make([]*schemapb.FieldSchema, 0, len(schema.GetFields()))
	for _, field := range schema.GetFields() {
		if field.GetIsPrimaryKey() && field.GetAutoID() {
			continue
		}
		if field.GetIsDynamic() || field.GetIsFunctionOutput() {
			continue
		}
		if !isSupportedType(field.GetDataType()) {
			return nil, merr.WrapErrImportFailedMsg(
				"lance import does not support data type %s of field '%s' yet",
				field.GetDataType().String(), field.GetName())
		}
		fields = append(fields, field)
	}
	if len(fields) == 0 {
		return nil, merr.WrapErrImportFailedMsg("lance import: the collection has no field to read")
	}
	return fields, nil
}

// exploreDirForChunkManager returns a unique explore directory as a complete
// chunk manager key. Explore writes through milvus-storage, whose filesystem
// is rooted at the bucket for remote storage and at "/" for local storage,
// so on local storage the key is placed under the chunk manager root. This is
// the same convention DataCoord uses for external collection explore.
func exploreDirForChunkManager(cm storage.ChunkManager, id string) string {
	dir := path.Join(pkgcommon.ExploreTempRootPath, "lance_import", id)
	if _, local := cm.(*storage.LocalChunkManager); local {
		return path.Join(cm.RootPath(), dir)
	}
	return dir
}

// removeExploreDir removes the explore manifest. RemoveWithPrefix deletes the
// objects; Remove drops the directory itself on local storage.
func removeExploreDir(ctx context.Context, cm storage.ChunkManager, dir string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), exploreCleanupTimeout)
	defer cancel()
	if err := cm.RemoveWithPrefix(ctx, dir+"/"); err != nil {
		mlog.Warn(ctx, "failed to remove lance explore files", mlog.String("dir", dir), mlog.Err(err))
	}
	if err := cm.Remove(ctx, dir); err != nil {
		mlog.Warn(ctx, "failed to remove lance explore dir", mlog.String("dir", dir), mlog.Err(err))
	}
}

// Read returns the next rows, about bufferSize bytes, or io.EOF when every
// row of the pinned version has been read.
func (r *reader) Read() (*storage.InsertData, error) {
	if r.inner == nil {
		return nil, io.EOF
	}
	insertData, err := storage.NewInsertDataBuilder(r.schema).WithFunctionOutputFields().Build()
	if err != nil {
		return nil, err
	}
	rows := 0
	for {
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
		rec, err := r.inner.ReadNext()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		// rec is owned by the stream and released on the next ReadNext, so
		// appendRecord copies every value out of it.
		if err := appendRecord(insertData, r.fields, rec); err != nil {
			return nil, err
		}
		rows += int(rec.NumRows())
		if insertData.GetMemorySize() >= r.bufferSize {
			break
		}
	}
	if rows == 0 {
		return nil, io.EOF
	}
	common.RemoveUnpopulatedFunctionOutputFields(r.schema, insertData)
	return insertData, nil
}

// Size returns the size of the dataset's data files. It covers the data files
// of every version, so it can overestimate the pinned version.
func (r *reader) Size() (int64, error) {
	if size := r.fileSize.Load(); size != 0 {
		return size, nil
	}
	paths, _, err := storage.ListAllChunkWithPrefix(r.ctx, r.cm, r.datasetPath+"/data/", true)
	if err != nil {
		return 0, err
	}
	size, err := storage.GetFilesSize(r.ctx, paths, r.cm)
	if err != nil {
		return 0, err
	}
	r.fileSize.Store(size)
	return size, nil
}

func (r *reader) Close() {
	if r.inner == nil {
		return
	}
	if err := r.inner.Close(); err != nil {
		mlog.Warn(r.ctx, "close lance reader failed", mlog.String("path", r.datasetPath), mlog.Err(err))
	}
	r.inner = nil
}

// columnIndex finds the Lance column of field in rec.
func columnIndex(rec arrow.Record, field *schemapb.FieldSchema) (int, error) {
	indices := rec.Schema().FieldIndices(field.GetName())
	if len(indices) != 1 {
		return 0, merr.WrapErrImportFailedMsg(
			"lance dataset must have exactly one column named '%s', found %d", field.GetName(), len(indices))
	}
	return indices[0], nil
}
