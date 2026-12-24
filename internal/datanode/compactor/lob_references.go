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

package compactor

import (
	"cmp"
	"maps"
	"path"
	"slices"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/google/uuid"

	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Each reused TEXT field has a partition-local file namespace. Several source
// manifests can refer to disjoint rows of the same immutable file.
type reusedLOBField struct {
	files  map[string]packed.LobFileInfo
	counts map[uuid.UUID]int64 // current output only
}

type reusedLOBs map[int64]reusedLOBField

func newReusedLOBs(lob *compaction.LOBCompactionContext) reusedLOBs {
	fields := lob.GetReuseAllFieldIDs()
	if len(fields) == 0 {
		return nil
	}
	refs := make(reusedLOBs, len(fields))
	for _, id := range fields {
		refs[id] = reusedLOBField{files: make(map[string]packed.LobFileInfo), counts: make(map[uuid.UUID]int64)}
	}
	for _, files := range lob.AllLobFiles {
		for _, file := range files {
			if field, ok := refs[file.FieldID]; ok {
				field.files[path.Base(file.Path)] = file
			}
		}
	}
	return refs
}

// Count the exact batch accepted by the segment writer. milvus-storage's
// lob_reference.h encodes inline data with tag 0 and external references as
// tag 1, three padding bytes, a binary UUID and a four-byte row offset.
func (refs reusedLOBs) count(r storage.Record) error {
	for id, field := range refs {
		col := r.Column(id)
		if col != nil && col.NullN() == col.Len() {
			continue // a missing nullable TEXT column can be all-null UTF8
		}
		binary, ok := col.(*array.Binary)
		if !ok {
			return merr.WrapErrServiceInternalMsg("expected binary TEXT references for field %d, got %T", id, col)
		}
		for i := range r.Len() {
			if binary.IsNull(i) {
				continue
			}
			ref := binary.Value(i)
			if len(ref) > 0 && ref[0] == 0 {
				continue
			}
			if len(ref) != 24 || ref[0] != 1 {
				return merr.WrapErrDataIntegrityMsg("invalid TEXT LOB reference for field %d at row %d", id, i)
			}
			field.counts[uuid.UUID(ref[4:20])]++
		}
	}
	return nil
}

// Resolve once per distinct file, preserving the source path and physical
// metadata. A missing entry would leave live data unprotected from LOB GC.
func (refs reusedLOBs) takeFiles() ([]packed.LobFileInfo, error) {
	var files []packed.LobFileInfo
	for id, field := range refs {
		for fileID, rows := range field.counts {
			file, ok := field.files[fileID.String()+".vx"]
			if !ok {
				return nil, merr.WrapErrDataIntegrityMsg("missing TEXT LOB file %s for field %d in source manifests", fileID, id)
			}
			file.ValidRows = rows
			// Each output owns its metadata while it is finalized asynchronously.
			file.Properties = maps.Clone(file.Properties)
			files = append(files, file)
		}
		clear(field.counts)
	}
	slices.SortFunc(files, func(a, b packed.LobFileInfo) int {
		return cmp.Or(cmp.Compare(a.FieldID, b.FieldID), cmp.Compare(a.Path, b.Path))
	})
	return files, nil
}
