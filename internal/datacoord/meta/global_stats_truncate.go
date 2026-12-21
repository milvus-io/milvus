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
	"math"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The cutoff and the retirement of the affected segments commit together.
func (m *Meta) prepareGlobalStatsTruncate(collectionID int64, channel string, tt uint64, dropped ...*datapb.SegmentInfo) ([]*model.GlobalStatsInfo, []metastore.UpdateAction, error) {
	var infos []*model.GlobalStatsInfo
	var actions []metastore.UpdateAction
	if m.globalStats == nil {
		return nil, nil, nil
	}
	for info := range m.globalStats.fields(collectionID).all() {
		if info.Key.VChannel != channel || tt <= info.TruncateTT {
			continue
		}
		if info.Version == math.MaxInt64 {
			return nil, nil, merr.WrapErrServiceInternalMsg("global stats version exhausted")
		}
		next := *info
		for _, segment := range dropped {
			id := segment.GetID()
			if info.CompleteVersion == 0 && m.globalStats.isMerged(info, id) {
				actions = append(actions, metastore.DropGlobalStatsMerged(info.Key, id))
			}
		}
		next.TruncateTT = tt
		next.Version++

		infos = append(infos, &next)
		actions = append(actions, metastore.SaveGlobalStatsVersion(model.GlobalStatsRef{Key: info.Key, Version: next.Version}), metastore.SaveGlobalStatsTruncate(info.Key, tt))
	}
	return infos, actions, nil
}
