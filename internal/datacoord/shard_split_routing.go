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
	"slices"

	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func newSplitTask(id, collection int64, source string, targets []string, c *metacache.CollectionInfo) (*datapb.ShardSplitTaskInfo, error) {
	if len(targets) != 2 {
		return nil, merr.WrapErrDataIntegrityMsg("split %d has no target pair", id)
	}
	_, _, _, _, changed, err := routing.ApplyPrepare(
		c.VChannelNames, c.PChannelNames, c.ShardInfos, c.ShardModulus,
		source, [2]string{targets[0], targets[1]},
	)
	if err != nil {
		return nil, err
	}
	if !changed {
		return nil, merr.WrapErrServiceNotReadyMsg("collection %d already prepared targets %v", collection, targets)
	}
	return &datapb.ShardSplitTaskInfo{
		TaskId:          id,
		CollectionId:    collection,
		SourceVchannel:  source,
		TargetVchannels: slices.Clone(targets),
		State:           datapb.ShardSplitTaskState_ShardSplitPreparing,
	}, nil
}

func validateSplitRouting(c *metacache.CollectionInfo, t *datapb.ShardSplitTaskInfo) error {
	targets := t.GetTargetVchannels()
	if len(targets) != 2 {
		return merr.WrapErrDataIntegrityMsg("split %d has no target pair", t.GetTaskId())
	}
	vcs, pcs, infos, mod := c.VChannelNames, c.PChannelNames, c.ShardInfos, c.ShardModulus
	if !slices.Contains(vcs, targets[0]) && !slices.Contains(vcs, targets[1]) {
		if _, err := routing.NextVChannelIndex(vcs); err != nil {
			return err
		}
	}
	_, _, _, _, _, err := routing.ApplyPrepare(vcs, pcs, infos, mod, t.GetSourceVchannel(), [2]string{targets[0], targets[1]})
	return err
}
