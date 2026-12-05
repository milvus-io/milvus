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
	"net/url"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore/kv/queryview"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const ClusterGroupHealthPrefix = "datacoord-meta/cluster-group-health"

func clusterGroupHealthKey(scope *clusteringpb.ClusterScope) string {
	return fmt.Sprintf("%s/%d/%d/%s/%d",
		ClusterGroupHealthPrefix,
		scope.GetCollectionId(),
		scope.GetPartitionId(),
		url.PathEscape(scope.GetChannel()),
		scope.GetFieldId(),
	)
}

// SaveClusterGroupHealth persists the lightweight per-scope clusterScore health record in etcd.
func (kc *Catalog) SaveClusterGroupHealth(ctx context.Context, health *clusteringpb.ClusterGroupHealth) error {
	if health == nil || health.GetScope() == nil {
		return merr.WrapErrParameterInvalidMsg("missing cluster group health scope")
	}
	raw, err := proto.Marshal(health)
	if err != nil {
		return err
	}
	return kc.MetaKv.Save(ctx, clusterGroupHealthKey(health.GetScope()), string(raw))
}

// ListClusterGroupHealth loads all persisted ClusterGroupHealth records on coordinator recovery.
func (kc *Catalog) ListClusterGroupHealth(ctx context.Context) ([]*clusteringpb.ClusterGroupHealth, error) {
	_, values, err := kc.MetaKv.LoadWithPrefix(ctx, ClusterGroupHealthPrefix+"/")
	if err != nil {
		return nil, err
	}
	out := make([]*clusteringpb.ClusterGroupHealth, 0, len(values))
	for _, v := range values {
		h := &clusteringpb.ClusterGroupHealth{}
		if err := proto.Unmarshal([]byte(v), h); err != nil {
			return nil, err
		}
		out = append(out, h)
	}
	return out, nil
}

// DropClusterGroupHealth removes a dropped scope's health record from etcd.
func (kc *Catalog) DropClusterGroupHealth(ctx context.Context, scope *clusteringpb.ClusterScope) error {
	if scope == nil {
		return nil
	}
	return kc.MetaKv.Remove(ctx, clusterGroupHealthKey(scope))
}

// Read the same durable QueryViews the registry will re-pin after restart.
func (kc *Catalog) ListClusterRecoveryQueryViews(ctx context.Context) ([]*viewpb.QueryViewOfShard, error) {
	return queryview.NewQueryViewCatalog(kc.MetaKv, "coord").ListQueryViews(ctx)
}

// Old/imported bindings can outlive every publication receipt of their
// collection. Include their persistent DataViews before reclaiming shared files.
func (kc *Catalog) ListAllClusterRecoveryDataViews(ctx context.Context) ([]*viewpb.DataViewOfCollection, error) {
	return kc.listDataViewsWithPrefix(ctx, DataViewPrefix+"/", true)
}
