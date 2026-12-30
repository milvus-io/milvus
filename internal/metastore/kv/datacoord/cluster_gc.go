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

package datacoord

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (kc *Catalog) listClusterRecoveryDataViewsByPrefix(ctx context.Context, prefix string) ([]*viewpb.DataViewOfCollection, error) {
	dataViews := make([]*viewpb.DataViewOfCollection, 0)
	err := kc.MetaKv.WalkWithPrefix(ctx, prefix, kc.paginationSize, func(_ []byte, value []byte) error {
		dataView := &viewpb.DataViewOfCollection{}
		if err := proto.Unmarshal(value, dataView); err != nil {
			return merr.WrapErrDataIntegrity(err, "corrupt DataView in cluster recovery read")
		}
		dataViews = append(dataViews, dataView)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return dataViews, nil
}

// ListAllClusterRecoveryDataViews returns all persisted DataViews across all collections
// in strict unmarshal mode (failing closed on corrupt records unlike startup ListDataViews)
// so cluster snapshot GC never deletes snapshots referenced by an unreadable DataView.
func (kc *Catalog) ListAllClusterRecoveryDataViews(ctx context.Context) ([]*viewpb.DataViewOfCollection, error) {
	return kc.listClusterRecoveryDataViewsByPrefix(ctx, metastore.DataViewType.Root+"/")
}

// ListClusterRecoveryDataViewsByCollection returns all persisted DataViews for one collection
// in strict unmarshal mode so recovery fails closed on corrupt DataViews.
func (kc *Catalog) ListClusterRecoveryDataViewsByCollection(ctx context.Context, collectionID int64) ([]*viewpb.DataViewOfCollection, error) {
	return kc.listClusterRecoveryDataViewsByPrefix(ctx, fmt.Sprintf("%s/%d/", metastore.DataViewType.Root, collectionID))
}
