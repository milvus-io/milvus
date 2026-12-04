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
	"io"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ReadMutationDelta visits owned UPDATE batches using the file's column layout.
// The native window is a batching target; one oversized row group is indivisible.
func ReadMutationDelta(ctx context.Context, path string, scope deltacodec.Layout, taskSchema *schemapb.CollectionSchema, cfg *indexpb.StorageConfig, plugin *indexcgopb.StoragePluginContext, visit func(MutationDelta) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := scope.ValidateIdentity(); err != nil {
		return err
	}
	if taskSchema == nil || cfg == nil {
		return merr.WrapErrServiceInternalMsg("UPDATE delta reader requires task schema and storage config")
	}
	r, err := packed.NewPackedReader([]string{path}, nil, deltaWriteBufferSize, cfg, plugin)
	if err != nil {
		return err
	}
	defer r.Close()
	layout, err := deltacodec.ReadLayout(scope, r.Schema(), taskSchema)
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec, err := r.ReadNext()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		rows, err := deltacodec.Decode(layout, rec)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			continue
		}
		if err := visit(MutationDelta{Layout: layout, Rows: rows}); err != nil {
			return err
		}
	}
}
