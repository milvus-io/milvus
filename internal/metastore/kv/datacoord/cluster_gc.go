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

	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Read the same durable QueryViews the registry will re-pin after restart.
func (kc *Catalog) ListClusterRecoveryQueryViews(ctx context.Context) ([]*viewpb.QueryViewOfShard, error) {
	return queryview.NewQueryViewCatalog(kc.MetaKv, "coord").ListQueryViews(ctx)
}

// Old/imported bindings can outlive every publication receipt of their
// collection. Include their persistent DataViews before reclaiming shared files.
func (kc *Catalog) ListAllClusterRecoveryDataViews(ctx context.Context) ([]*viewpb.DataViewOfCollection, error) {
	return kc.listDataViewsWithPrefix(ctx, DataViewPrefix+"/", true)
}
