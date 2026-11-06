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

package meta

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type Collection struct {
	*querypb.CollectionLoadInfo
}

type Partition struct {
	*querypb.PartitionLoadInfo
}

type CollectionManager struct {
	metaView metacache.MetaView
}

func NewCollectionManager(metaView metacache.MetaView) *CollectionManager {
	return &CollectionManager{metaView: metaView}
}

// GetCollectionSchema proxies the shared metacache. QueryCoord keeps no schema
// copy of its own -- that is the point: a second copy per loaded collection is
// exactly the duplication this store exists to remove. The store reads
// RootCoord's MetaTable, which publishes every DDL as its ack applies it, so a
// miss means RootCoord has no such collection. The schema is shared and must
// not be modified.
func (m *CollectionManager) GetCollectionSchema(ctx context.Context, collectionID typeutil.UniqueID) *schemapb.CollectionSchema {
	info, ok := m.metaView.GetCollection(collectionID)
	if !ok {
		return nil
	}
	return info.Schema
}

// GetCollectionInfo returns RootCoord's view of a Created collection, with a
// miss or a Dropping collection reported as ErrCollectionNotFound. Restoring
// is retriable so a following replicated Load cannot be acknowledged as a drop.
// The returned info is shared and must not be
// modified.
func (m *CollectionManager) GetCollectionInfo(collectionID typeutil.UniqueID) (*metacache.CollectionInfo, error) {
	info, _ := m.metaView.GetCollection(collectionID)
	if info.IsRestoring() {
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d is being restored", collectionID)
	}
	if !info.IsCreated() {
		return nil, merr.WrapErrCollectionNotFound(collectionID)
	}
	return info, nil
}

// GetDatabaseInfo returns RootCoord's view of database dbName, with a miss
// reported as ErrDatabaseNotFound. The returned info is shared and must not
// be modified.
func (m *CollectionManager) GetDatabaseInfo(dbName string) (*metacache.DatabaseInfo, error) {
	return metacache.GetDatabaseOrNotFound(m.metaView, dbName)
}

// GetCollectionLoadInfo returns the configured resource groups and replica
// number of a collection, falling back from the collection's properties to
// its database's and then to the cluster level.
func (m *CollectionManager) GetCollectionLoadInfo(ctx context.Context, collectionID typeutil.UniqueID) ([]string, int64, error) {
	collectionInfo, err := m.GetCollectionInfo(collectionID)
	if err != nil {
		return nil, 0, err
	}
	replicaNum, err := common.CollectionLevelReplicaNumber(collectionInfo.Properties)
	if err != nil {
		mlog.Debug(ctx, "failed to get collection level load info", mlog.Int64("collectionID", collectionID), mlog.Err(err))
	} else if replicaNum > 0 {
		mlog.Info(ctx, "get collection level load info", mlog.Int64("collectionID", collectionID), mlog.Int64("replica_num", replicaNum))
	}

	rgs, err := common.CollectionLevelResourceGroups(collectionInfo.Properties)
	if err != nil {
		mlog.Debug(ctx, "failed to get collection level load info", mlog.Int64("collectionID", collectionID), mlog.Err(err))
	} else if len(rgs) > 0 {
		mlog.Info(ctx, "get collection level load info", mlog.Int64("collectionID", collectionID), mlog.Strings("resource_groups", rgs))
	}

	if replicaNum <= 0 || len(rgs) == 0 {
		dbInfo, err := m.GetDatabaseInfo(collectionInfo.DatabaseName)
		if err != nil {
			return nil, 0, err
		}

		if replicaNum <= 0 {
			replicaNum, err = common.DatabaseLevelReplicaNumber(dbInfo.Properties)
			if err != nil {
				mlog.Debug(ctx, "failed to get database level load info", mlog.Int64("collectionID", collectionID), mlog.Err(err))
			} else if replicaNum > 0 {
				mlog.Info(ctx, "get database level load info", mlog.Int64("collectionID", collectionID), mlog.Int64("replica_num", replicaNum))
			}
		}

		if len(rgs) == 0 {
			rgs, err = common.DatabaseLevelResourceGroups(dbInfo.Properties)
			if err != nil {
				mlog.Debug(ctx, "failed to get database level load info", mlog.Int64("collectionID", collectionID), mlog.Err(err))
			} else if len(rgs) > 0 {
				mlog.Info(ctx, "get database level load info", mlog.Int64("collectionID", collectionID), mlog.Strings("resource_groups", rgs))
			}
		}
	}

	if replicaNum <= 0 || len(rgs) == 0 {
		if replicaNum <= 0 {
			replicaNum = paramtable.Get().QueryCoordCfg.ClusterLevelLoadReplicaNumber.GetAsInt64()
			if replicaNum > 0 {
				mlog.Info(ctx, "get cluster level load info", mlog.Int64("collectionID", collectionID), mlog.Int64("replica_num", replicaNum))
			}
		}

		if len(rgs) == 0 {
			rgs = paramtable.Get().QueryCoordCfg.ClusterLevelLoadResourceGroups.GetAsStrings()
			if len(rgs) > 0 {
				mlog.Info(ctx, "get cluster level load info", mlog.Int64("collectionID", collectionID), mlog.Strings("resource_groups", rgs))
			}
		}
	}

	return rgs, replicaNum, nil
}
