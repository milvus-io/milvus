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
	"math"
	"slices"

	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func nextSplitChannelIndex(vchannels []string) (uint32, error) {
	first, err := routing.NextVChannelIndex(vchannels)
	if err != nil {
		return 0, err
	}
	if first > math.MaxUint32-2 {
		return 0, merr.WrapErrParameterInvalidMsg("split virtual channel index exhausted")
	}
	return first, nil
}

func newSplitTask(id, collection int64, source string, targets []string, c *metacache.CollectionInfo) (*datapb.ShardSplitTaskInfo, error) {
	if len(targets) != 2 || len(c.VChannelNames) != len(c.PChannelNames) {
		return nil, merr.WrapErrDataIntegrityMsg("split %d has inconsistent physical channels", id)
	}
	if funcutil.ToPhysicalChannel(targets[0]) == funcutil.ToPhysicalChannel(targets[1]) {
		return nil, merr.WrapErrServiceNotReadyMsg("split requires distinct ready target pchannels")
	}
	rt, err := routing.Compile(c.VChannelNames, c.ShardInfos, c.ShardModulus)
	if err != nil {
		return nil, err
	}
	if _, _, err := rt.SplitResidues(source, [2]string{targets[0], targets[1]}); err != nil {
		return nil, err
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
	pair := [2]string{targets[0], targets[1]}
	vcs, pcs, infos, mod := c.VChannelNames, c.PChannelNames, c.ShardInfos, c.ShardModulus
	if !slices.Contains(vcs, targets[0]) && !slices.Contains(vcs, targets[1]) {
		if _, err := nextSplitChannelIndex(vcs); err != nil {
			return err
		}
	}
	_, _, _, _, _, err := routing.ApplyPrepare(vcs, pcs, infos, mod, t.GetSourceVchannel(), pair)
	return err
}
