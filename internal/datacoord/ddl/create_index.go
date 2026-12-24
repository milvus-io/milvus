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

	"github.com/milvus-io/milvus/internal/metastore/model"
	qvresource "github.com/milvus-io/milvus/internal/views/coord/resource"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func (c *Callbacks) createIndexV2AckCallback(ctx context.Context, result message.BroadcastResultCreateIndexMessageV2) error {
	index := result.Message.MustBody().FieldIndex
	if err := c.IndexMeta.CreateIndex(ctx, model.UnmarshalIndexModel(index)); err != nil {
		return err
	}
	if err := qvresource.PublishIndexes(ctx, index.IndexInfo.CollectionID); err != nil {
		return err
	}
	select {
	case c.NotifyIndexChan <- index.IndexInfo.CollectionID:
	default:
	}
	if c.Meta != nil {
		c.Meta.NotifyClusterMaintenance(index.IndexInfo.CollectionID)
	}
	return nil
}
