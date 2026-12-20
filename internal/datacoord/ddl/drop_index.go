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

package ddl

import (
	"context"

	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (c *Callbacks) dropIndexV2Callback(ctx context.Context, result message.BroadcastResultDropIndexMessageV2) error {
	header := result.Message.Header()
	collectionID := header.GetCollectionId()
	// DropCollection clears all indexes, including those of an unpublished target.
	if len(header.GetIndexIds()) > 0 && c.Meta.GetCollection(collectionID).IsRestoring() {
		return merr.WrapErrServiceNotReadyMsg("collection %d is restoring", collectionID)
	}
	if err := c.IndexMeta.MarkIndexAsDeleted(ctx, collectionID, header.GetIndexIds()); err != nil {
		return err
	}
	c.Meta.RecomputeDataView(ctx, collectionID)
	return qvresource.PublishIndexes(ctx, collectionID)
}
