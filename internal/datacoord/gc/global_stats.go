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
	"encoding/base64"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/milvus-io/milvus/internal/datacoord/copysegment"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
)

func (gc *GarbageCollector) recycleGlobalStats(ctx context.Context, signal <-chan gcCmd) {
	if gc.Option.ActiveGlobalStats == nil || gc.Meta.DataViewManager == nil {
		return
	}
	paused := func(id int64) bool {
		gc.ackSignal(signal)
		return gc.IsPaused(id)
	}
	if err := gc.Meta.GCGlobalStatsCoverage(ctx, paused); err != nil {
		mlog.Warn(ctx, "recycle BM25 segment coverage", mlog.Err(err))
		return
	}
	retired := gc.Meta.RetiredGlobalStats(ctx)
	if len(retired) == 0 {
		return
	}
	active := gc.Option.ActiveGlobalStats()
	pinned := make(map[model.GlobalStatsKey]bool)
	for _, info := range gc.Meta.DataViewManager.ReferencedGlobalStats() {
		pinned[model.GlobalStatsRefFromProto(info.GetRef()).Key] = true
	}
	for _, key := range retired {
		if ctx.Err() != nil {
			return
		}
		if paused(key.CollectionID) || pinned[key] || active[key] != nil {
			continue
		}
		// Only the mains are private to this instance. Shared diffs age out in the orphan sweep.
		prefix := storage.GlobalBM25MainPrefix(gc.Option.Cli.RootPath(), key.CollectionID, key.VChannel, key.FieldID, key.GlobalID)
		if err := gc.Option.Cli.RemoveWithPrefix(ctx, prefix); err != nil && !copysegment.IsAbsentLocalPrefix(gc.Option.Cli, prefix, err) {
			mlog.Warn(ctx, "remove retired BM25 mains", mlog.String("prefix", prefix), mlog.Err(err))
			continue
		}
		if err := gc.Meta.DropGlobalStatsInstance(ctx, key); err != nil {
			mlog.Warn(ctx, "remove retired BM25 metadata", mlog.Err(err))
		}
	}
}

// Ignore unknown layouts, including future formats, even under the stats prefix.
func parseGlobalStatsPath(prefix, file string) (model.GlobalStatsKey, int64, bool) {
	var key model.GlobalStatsKey
	rel, ok := strings.CutPrefix(file, prefix)
	parts := strings.Split(rel, "/")
	if !ok || len(parts) != 4 && len(parts) != 5 {
		return key, 0, false
	}
	channel, err := base64.RawURLEncoding.Strict().DecodeString(parts[1])
	if err != nil || len(channel) == 0 {
		return key, 0, false
	}
	key.VChannel = string(channel)
	var id int64
	for i, part := range parts {
		if i == 1 {
			continue
		}
		n, err := strconv.ParseInt(part, 10, 64)
		if err != nil || n <= 0 || strconv.FormatInt(n, 10) != part {
			return key, 0, false
		}
		switch i {
		case 0:
			key.CollectionID = n
		case 2:
			key.FieldID = n
		case len(parts) - 1:
			id = n
		default:
			key.GlobalID = n
		}
	}
	return key, id, true
}

// Bound both retained paths and the deletion futures allocated by RemoveObjectFiles.
const globalStatsGCBatchSize = 8192

type globalStatsCandidate struct {
	path string
	key  model.GlobalStatsKey
	id   int64
}

func (gc *GarbageCollector) recycleGlobalStatsOrphans(ctx context.Context) {
	if gc.Option.ActiveGlobalStats == nil || gc.Meta.DataViewManager == nil {
		return
	}
	prefix := path.Join(gc.Option.Cli.RootPath(), common.GlobalStatsPath) + "/"
	cutoff := time.Now().Add(-gc.Option.MissingTolerance)
	var batch []globalStatsCandidate
	var live map[int64]struct{}
	err := gc.Option.Cli.WalkWithPrefix(ctx, prefix, true, func(object *storage.ChunkObjectInfo) bool {
		if object.ModifyTime.Before(cutoff) {
			key, id, known := parseGlobalStatsPath(prefix, object.FilePath)
			// A previous snapshot may skip a live file, never authorize a deletion.
			if _, used := live[id]; known && !used {
				batch = append(batch, globalStatsCandidate{object.FilePath, key, id})
				if len(batch) == globalStatsGCBatchSize {
					live = gc.removeOrphanGlobalStatsBatch(ctx, batch)
					batch = batch[:0]
				}
			}
		}
		return ctx.Err() == nil
	})
	if err != nil {
		if !copysegment.IsAbsentLocalPrefix(gc.Option.Cli, prefix, err) {
			mlog.Warn(ctx, "list BM25 files", mlog.Err(err))
		}
		return
	}
	gc.removeOrphanGlobalStatsBatch(ctx, batch)
}

func (gc *GarbageCollector) removeOrphanGlobalStatsBatch(ctx context.Context, batch []globalStatsCandidate) map[int64]struct{} {
	if len(batch) == 0 || ctx.Err() != nil {
		return nil
	}
	// Take references after listing. A consolidation can publish its main while the walk runs.
	active := gc.Option.ActiveGlobalStats()
	live := gc.Meta.GlobalStatsFileIDs()
	// A partially published plan may still need files no longer present in the current head.
	for _, record := range active {
		for _, partition := range record.GetGlobalStatsCompaction().GetPartitions() {
			for _, diff := range partition.GetInputDiffs() {
				for _, id := range diff.GetFileIds() {
					live[id] = struct{}{}
				}
			}
		}
	}
	files := make(map[string]struct{})
	for _, file := range batch {
		if _, used := live[file.id]; !used && active[file.key] == nil && !gc.IsPaused(file.key.CollectionID) {
			files[file.path] = struct{}{}
		}
	}
	if len(files) != 0 {
		if err := gc.RemoveObjectFiles(ctx, files, nil); err != nil {
			mlog.Warn(ctx, "remove orphan BM25 files", mlog.Err(err))
		}
	}
	return live
}
