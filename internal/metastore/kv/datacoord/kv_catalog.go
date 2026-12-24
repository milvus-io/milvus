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

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Catalog is the DataCoord catalog over a meta KV: the generic catalog of
// the registered model types (model.go). metaRootpath is the KV's root, which
// keys read back from it carry.
type Catalog struct {
	MetaKv kv.MetaKv

	paginationSize int
	metaRootpath   string
}

func NewCatalog(MetaKv kv.MetaKv, metaRootpath string) *Catalog {
	return &Catalog{
		MetaKv:         MetaKv,
		paginationSize: paramtable.Get().MetaStoreCfg.PaginationSize.GetAsInt(),
		metaRootpath:   metaRootpath,
	}
}

// ListClusterRecoveryDataViews must never select an older snapshot by
// silently skipping a corrupt record during an interrupted publication.
func (kc *Catalog) ListClusterRecoveryDataViews(ctx context.Context, collectionID int64) ([]*viewpb.DataViewOfCollection, error) {
	return kc.listDataViewsWithPrefix(ctx, buildDataViewVersionPrefix(collectionID), true)
}

func (kc *Catalog) listDataViewsWithPrefix(ctx context.Context, prefix string, strict bool) ([]*viewpb.DataViewOfCollection, error) {
	dataViews := make([]*viewpb.DataViewOfCollection, 0)
	applyFn := func(key []byte, value []byte) error {
		dataView := &viewpb.DataViewOfCollection{}
		if err := proto.Unmarshal(value, dataView); err != nil {
			if strict {
				return merr.WrapErrDataIntegrity(err, "corrupt DataView in cluster publication recovery")
			}
			mlog.Warn(context.TODO(), "skip unmarshalable DataView key during ListAllDataViews",
				mlog.String("key", string(key)),
				mlog.Err(err))
			return nil
		}
		dataViews = append(dataViews, dataView)
		return nil
	}

	if err := kc.MetaKv.WalkWithPrefix(ctx, prefix, kc.paginationSize, applyFn); err != nil {
		return nil, err
	}
	return dataViews, nil
}

// PersistedClusterDeltaLedger pairs a decoded ClusterDeltaLedgerProto with its ClusterScope key.
type PersistedClusterDeltaLedger struct {
	Scope  *clusteringpb.ClusterScope
	Ledger *clusteringpb.ClusterDeltaLedgerProto
}

// GetClusterDeltaLedger loads one ClusterScope's persisted ClusterDeltaLedgerProto from Etcd.
// Returns (nil, false, nil) when no ledger key exists for scope.
func (kc *Catalog) GetClusterDeltaLedger(ctx context.Context, scope *clusteringpb.ClusterScope) (*clusteringpb.ClusterDeltaLedgerProto, bool, error) {
	key, err := buildClusterDeltaLedgerKey(scope)
	if err != nil {
		return nil, false, err
	}
	val, err := kc.MetaKv.Load(ctx, key)
	if err != nil {
		if errors.Is(err, merr.ErrIoKeyNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	ledger := &clusteringpb.ClusterDeltaLedgerProto{}
	if err := proto.Unmarshal([]byte(val), ledger); err != nil {
		return nil, false, merr.WrapErrDataIntegrity(err, "corrupt cluster delta ledger at key %s", key)
	}
	return ledger, true, nil
}

// ListClusterDeltaLedgers loads all persisted ClusterDeltaLedgerProto records from Etcd on DataCoord startup.
func (kc *Catalog) ListClusterDeltaLedgers(ctx context.Context) ([]PersistedClusterDeltaLedger, error) {
	var out []PersistedClusterDeltaLedger
	err := kc.MetaKv.WalkWithPrefix(ctx, ClusterDeltaLedgerPrefix+"/", kc.paginationSize, func(key, value []byte) error {
		scope, err := parseClusterDeltaLedgerKey(kc.metaRootpath, string(key))
		if err != nil {
			return err
		}
		ledger := &clusteringpb.ClusterDeltaLedgerProto{}
		if err := proto.Unmarshal(value, ledger); err != nil {
			return merr.WrapErrDataIntegrity(err, "corrupt cluster delta ledger at key %s", string(key))
		}
		out = append(out, PersistedClusterDeltaLedger{Scope: scope, Ledger: ledger})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
