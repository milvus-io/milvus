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

package metacache

import (
	"context"

	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// CheckRestoreDDL runs before any callback side effects. A permanent local
// failure must release the collection lock so a subsequent drop can run.
func CheckRestoreDDL(ctx context.Context, collectionID int64, state etcdpb.CollectionState, msgType message.MessageType) (skip bool, err error) {
	switch state {
	case etcdpb.CollectionState_CollectionRestoring:
		return false, merr.WrapErrServiceNotReadyMsg("collection %d is restoring", collectionID)
	case etcdpb.CollectionState_CollectionRestoreFailed:
		mlog.Error(ctx, "skipping DDL after permanent local restore failure",
			mlog.FieldCollectionID(collectionID), mlog.String("msgType", msgType.String()))
		metrics.RestoreFailedDDLSkipped.Inc()
		return true, nil
	default:
		return false, nil
	}
}

// CheckRestoreDDL leaves missing collections to the callback's replay policy.
func (c *CollectionInfo) CheckRestoreDDL(ctx context.Context, msgType message.MessageType) (bool, error) {
	if c == nil {
		return false, nil
	}
	return CheckRestoreDDL(ctx, c.ID, c.State, msgType)
}
