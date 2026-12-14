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

package task

import (
	"context"
	"fmt"
	"path"
	"strconv"
	"time"

	"github.com/milvus-io/milvus/internal/datacoord/task"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

type CompactionTask interface {
	task.Task
	// Process performs the task's state machine
	//
	// Returns:
	//   - <bool>:  whether the task state machine ends.
	//
	// Notes:
	//
	//	`end` doesn't mean the task completed, its state may be completed or failed or timeout.
	Process() bool
	// Clean performs clean logic for a fail/timeout task
	Clean() bool
	BuildCompactionRequest() (*datapb.CompactionPlan, error)
	GetSlotUsage() int64
	GetLabel() string

	SetTask(*datapb.CompactionTask)
	GetTaskProto() *datapb.CompactionTask
	ShadowClone(opts ...compactionTaskOpt) *datapb.CompactionTask

	SetNodeID(UniqueID) error
	NeedReAssignNodeID() bool
	SaveTaskMeta() error
}

type compactionTaskOpt func(task *datapb.CompactionTask)

func SetNodeID(nodeID int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.NodeID = nodeID
	}
}

// compactionFailReason renders the typed failure a worker carried back in
// CompactionPlanResult.FailStatus into a persistable fail_reason. Before the
// worker carried a status, every failure was reduced to a bare `failed` state
// with no code or reason to diagnose from.
func compactionFailReason(result *datapb.CompactionPlanResult) string {
	st := result.GetFailStatus()
	if st == nil {
		return "compaction failed in datanode"
	}
	return fmt.Sprintf("compaction failed in datanode: code=%d, retriable=%t, %s",
		st.GetCode(), st.GetRetriable(), st.GetReason())
}

func setFailReason(reason string) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.FailReason = reason
	}
}

func setEndTime(endTime int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.EndTime = endTime
	}
}

func setResultSegments(segments []int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.ResultSegments = segments
	}
}

func setTmpSegments(segments []int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.TmpSegments = segments
	}
}

func setInputSegments(segments []int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.InputSegments = segments
	}
}

func SetState(state datapb.CompactionTaskState) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		if isCompactionTerminalOutcome(state) &&
			task.GetTerminalState() == datapb.CompactionTaskState_unknown {
			task.TerminalState = state
		} else if state == datapb.CompactionTaskState_cleaned &&
			task.GetTerminalState() == datapb.CompactionTaskState_unknown &&
			isCompactionTerminalOutcome(task.GetState()) {
			// Tasks persisted before terminal_state was introduced still retain
			// their outcome until the first cleanup transition after upgrade.
			task.TerminalState = task.GetState()
		}
		task.State = state
		if task.FailReason != "" {
			return
		}
		switch state {
		case datapb.CompactionTaskState_failed:
			task.FailReason = "compaction task failed"
		case datapb.CompactionTaskState_timeout:
			task.FailReason = "compaction task timed out"
		}
	}
}

func isCompactionTerminalOutcome(state datapb.CompactionTaskState) bool {
	return state == datapb.CompactionTaskState_completed ||
		state == datapb.CompactionTaskState_failed ||
		state == datapb.CompactionTaskState_timeout
}

func SetStartTime(startTime int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.StartTime = startTime
	}
}

func SetCreateTs(createTS uint64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.CreateTs = createTS
	}
}

func setRetryTimes(retryTimes int32) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.RetryTimes = retryTimes
	}
}

func setLastStateStartTime(lastStateStartTime int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.LastStateStartTime = lastStateStartTime
	}
}

func setAnalyzeTaskID(id int64) compactionTaskOpt {
	return func(task *datapb.CompactionTask) {
		task.AnalyzeTaskID = id
	}
}

// isCompactionTaskFinished returns true if the task has reached a terminal state
// (timeout, completed, cleaned, or unknown) and requires no further processing.
func isCompactionTaskFinished(t *datapb.CompactionTask) bool {
	switch t.GetState() {
	case datapb.CompactionTaskState_timeout,
		datapb.CompactionTaskState_completed,
		datapb.CompactionTaskState_cleaned,
		datapb.CompactionTaskState_unknown:
		return true
	default:
		return false
	}
}

// isCompactionTaskCleaned returns true if the task has been cleaned
// (cleaned, or unknown) and requires no further processing.
func IsCompactionTaskCleaned(t *datapb.CompactionTask) bool {
	switch t.GetState() {
	case datapb.CompactionTaskState_cleaned,
		datapb.CompactionTaskState_unknown:
		return true
	default:
		return false
	}
}

func getPartitionStatsSnapshot(ctx context.Context, t *datapb.CompactionTask, version int64, cli storage.ChunkManager) (*storage.PartitionStatsSnapshot, string, error) {
	partitionStatsFile := path.Join(cli.RootPath(), common.PartitionStatsPath,
		metautil.JoinIDPath(t.GetCollectionID(), t.GetPartitionID()), t.GetChannel(),
		strconv.FormatInt(version, 10))
	value, err := cli.Read(ctx, partitionStatsFile)
	if err != nil {
		mlog.Warn(context.TODO(), "read partition stats file failed", mlog.Int64("planID", t.GetPlanID()), mlog.Err(err))
		return nil, "", err
	}

	partitionStats, err := storage.DeserializePartitionsStatsSnapshot(value)
	if err != nil {
		mlog.Warn(context.TODO(), "deserialize partition stats failed", mlog.Int64("planID", t.GetPlanID()), mlog.Err(err))
		return nil, "", err
	}
	return partitionStats, partitionStatsFile, nil
}

// this is just a temporary solution. A more long-term solution should be for the datanode
// to regenerate the clustering information corresponding to each segment and merge them at the vshard level.
func regeneratePartitionStats(t *datapb.CompactionTask, version int64, tmpToResultSegments map[int64][]int64, increaseVersion bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	chunkManagerFactory := storage.NewChunkManagerFactoryWithParam(Params)
	cli, err := chunkManagerFactory.NewPersistentStorageChunkManager(ctx)
	if err != nil {
		mlog.Error(context.TODO(), "chunk manager init failed", mlog.Err(err))
		return err
	}

	partitionStats, partitionStatsFile, err := getPartitionStatsSnapshot(ctx, t, version, cli)
	if err != nil {
		mlog.Warn(context.TODO(), "deserialize partition stats failed", mlog.Int64("version", version), mlog.Err(err))
		return err
	}
	for from, to := range tmpToResultSegments {
		stats := partitionStats.SegmentStats[from]
		// stats task only one to
		for _, toID := range to {
			partitionStats.SegmentStats[toID] = stats
		}
		delete(partitionStats.SegmentStats, from)
	}
	if increaseVersion {
		partitionStats.Version++
		partitionStatsFile = path.Join(cli.RootPath(), common.PartitionStatsPath,
			metautil.JoinIDPath(t.GetCollectionID(), t.GetPartitionID()), t.GetChannel(),
			strconv.FormatInt(version+1, 10))
	}
	partitionStatsBytes, err := storage.SerializePartitionStatsSnapshot(partitionStats)
	if err != nil {
		mlog.Warn(context.TODO(), "serialize partition stats failed", mlog.Int64("planID", t.GetPlanID()), mlog.Err(err))
		return err
	}
	err = cli.Write(ctx, partitionStatsFile, partitionStatsBytes)
	if err != nil {
		mlog.Warn(context.TODO(), "save partition stats file failed", mlog.Int64("planID", t.GetPlanID()),
			mlog.String("path", partitionStatsFile), mlog.Err(err))
		return err
	}
	return nil
}
