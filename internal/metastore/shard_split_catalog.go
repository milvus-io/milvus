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

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// DataCoordMetadataPageBytes leaves room for etcd keys and transaction framing.
const DataCoordMetadataPageBytes = 512 << 10

// ShardSplitSeedGC records which local WALs can still need a seed object.
// DropTicks contains only acknowledgements from this cluster's Drop broadcast.
type ShardSplitSeedGC struct {
	CollectionID int64             `json:"collection_id"`
	TaskID       int64             `json:"task_id"`
	Source       string            `json:"source"`
	Targets      []string          `json:"targets"`
	Switch       uint64            `json:"switch,omitempty"`
	Dropped      bool              `json:"dropped,omitempty"`
	DropTicks    map[string]uint64 `json:"drop_ticks,omitempty"`
}

// ShardSplitCatalog is the optional DataCoord catalog capability that persists
// shard split tasks and seed GC records alongside the GenericCatalog store.
type ShardSplitCatalog interface {
	ListShardSplitSeedGC(context.Context, int64) ([]*ShardSplitSeedGC, error)
	RecordDroppedShardSplitSeeds(context.Context, int64, *datapb.ShardSplitTaskInfo, map[string]uint64) error
	FinishShardSplitSeedGC(context.Context, *ShardSplitSeedGC) error
	DropShardSplitTask(context.Context, *datapb.ShardSplitTaskInfo) error
	ActiveShardSplit(context.Context, int64) (*datapb.ShardSplitTaskInfo, error)
	ListShardSplitTasks(context.Context) ([]*datapb.ShardSplitTaskInfo, error)
	SaveShardSplitTask(ctx context.Context, previous, next *datapb.ShardSplitTaskInfo, view *viewpb.DataViewOfCollection) error
}
