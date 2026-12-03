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

package gc

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// RecycleOrphanClusterDriftPartials runs on the slower orphan schedule. A
// DataNode disconnected from the scheduler can finish uploading drift_partial
// after its receipt was retired. Registered plans are skipped at the top-level
// delimiter; snapshot artifacts (centroids/head/cluster_counts) are owned by DataCoord.
func (gc *GarbageCollector) RecycleOrphanClusterDriftPartials(ctx context.Context) {
	registered := make(map[int64]bool)
	for _, g := range gc.Meta.ClusterGCReceipts() {
		registered[g.SourceJobID] = true
	}
	cli := gc.Option.Cli
	prefix := metautil.ClusterAttemptsPrefix(cli.RootPath())
	var orphanPlans []int64
	err := cli.WalkWithPrefix(ctx, prefix, false, func(o *storage.ChunkObjectInfo) bool {
		name := strings.TrimSuffix(strings.TrimPrefix(o.FilePath, prefix), "/")
		id, err := strconv.ParseInt(name, 10, 64)
		if err == nil && id > 0 && name == strconv.FormatInt(id, 10) && !registered[id] {
			orphanPlans = append(orphanPlans, id)
		}
		return ctx.Err() == nil
	})
	if err != nil {
		mlog.Warn(ctx, "failed to list cluster attempts for orphan drift partials", mlog.Err(err))
		return
	}
	for _, plan := range orphanPlans {
		if ctx.Err() != nil {
			return
		}
		planPrefix := prefix + strconv.FormatInt(plan, 10) + "/"
		err := cli.WalkWithPrefix(ctx, planPrefix, true, func(o *storage.ChunkObjectInfo) bool {
			if o.ModifyTime.IsZero() || time.Since(o.ModifyTime) < gc.Option.MissingTolerance {
				return true
			}
			fields := strings.Split(strings.TrimPrefix(o.FilePath, planPrefix), "/")
			if len(fields) != 2 || fields[1] != "drift_partial" {
				return true
			}
			attempt, err := strconv.ParseInt(fields[0], 10, 64)
			if err != nil || attempt <= 0 {
				return true
			}
			key := metautil.BuildClusterDriftPartialPath(cli.RootPath(), plan, attempt)
			if key != o.FilePath || gc.Meta.ClusterPlanRegistered(plan) {
				return true
			}
			if err := cli.Remove(ctx, key); err != nil {
				mlog.Warn(ctx, "failed to remove orphan cluster drift partial", mlog.String("key", key), mlog.Err(err))
			}
			return ctx.Err() == nil
		})
		if err != nil {
			mlog.Warn(ctx, "failed to list orphan cluster drift partials", mlog.Int64("planID", plan), mlog.Err(err))
		}
	}

	// Also sweep orphan MCDP delta objects under <root>/cluster_delta/ that are
	// neither referenced by any live DataView/receipt/task nor within MissingTolerance.
	groups := gc.Meta.ClusterGCReceipts()
	refs, refErr := gc.clusterReferences(ctx, groups)
	if refErr != nil {
		return
	}
	deltaPrefix := metautil.ClusterDeltasPrefix(cli.RootPath())
	_ = cli.WalkWithPrefix(ctx, deltaPrefix, true, func(o *storage.ChunkObjectInfo) bool {
		if o.ModifyTime.IsZero() || time.Since(o.ModifyTime) < gc.Option.MissingTolerance {
			return true
		}
		_, deltaID, _, ok := metautil.ParseClusterDeltaPath(cli.RootPath(), o.FilePath)
		if !ok || refs.deltaPaths[o.FilePath] || refs.plans[deltaID] || gc.Meta.ClusterPlanRegistered(deltaID) {
			return true
		}
		if err := cli.Remove(ctx, o.FilePath); err != nil {
			mlog.Warn(ctx, "failed to remove orphan cluster delta", mlog.String("key", o.FilePath), mlog.Err(err))
		}
		return ctx.Err() == nil
	})
}
