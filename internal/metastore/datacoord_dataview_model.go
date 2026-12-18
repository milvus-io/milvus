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

package metastore

import (
	"context"
	"reflect"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// dataViewVersions is the fixed second component of a DataView key.
const dataViewVersions = "versions"

// DataViewType is the model type of DataView snapshots, values of
// *viewpb.DataViewOfCollection stored at
// coord/dv/{collectionID}/versions/{streamingVersion}/{compactVersion}. The
// key of a version is immutable: a new version writes a new key.
//
// List skips a value that does not decode, with a warning, as the typed
// list method did: one corrupt snapshot must not block coordinator startup.
var DataViewType = RegisterModelType(ModelType{
	Root:   "coord/dv",
	Depth:  4,
	GoType: reflect.TypeOf((*viewpb.DataViewOfCollection)(nil)),
	Coordinate: func(v any) []string {
		dv := v.(*viewpb.DataViewOfCollection)
		return []string{
			id(dv.GetCollectionId()), dataViewVersions,
			id(dv.GetDataVersion().GetStreamingVersion()), id(dv.GetDataVersion().GetCompactVersion()),
		}
	},
	Marshal: func(v any) ([]byte, error) {
		dv := v.(*viewpb.DataViewOfCollection)
		if dv.GetDataVersion() == nil {
			return nil, merr.WrapErrServiceInternalMsg("DataView of collection %d has no DataVersion", dv.GetCollectionId())
		}
		return proto.Marshal(dv)
	},
	Unmarshal: func(_ []string, value []byte) (any, error) {
		dv := &viewpb.DataViewOfCollection{}
		if err := proto.Unmarshal(value, dv); err != nil {
			return nil, err
		}
		return dv, nil
	},
	SkipUndecodable: true,
})

// SaveDataView returns an UpdateAction that saves dataView under its
// version. A publication writes it in its final UpdateAtomic, with
// the segment records it publishes.
func SaveDataView(dataView *viewpb.DataViewOfCollection) UpdateAction {
	return save(dataView)
}

// DropDataView returns an UpdateAction that removes the DataView of
// collectionID at version.
func DropDataView(collectionID int64, version *viewpb.DataVersion) UpdateAction {
	return drop(&viewpb.DataViewOfCollection{CollectionId: collectionID, DataVersion: version})
}

// DropDataViews returns an UpdateAction that removes every DataView of
// collectionID.
func DropDataViews(collectionID int64) UpdateAction {
	return dropSubtree(DataViewType, id(collectionID), dataViewVersions)
}

// ListDataViews returns the stored DataViews, skipping those that do not
// decode.
func ListDataViews(ctx context.Context, c GenericCatalog) ([]*viewpb.DataViewOfCollection, error) {
	return ListValues[*viewpb.DataViewOfCollection](ctx, c, DataViewType, nil)
}
