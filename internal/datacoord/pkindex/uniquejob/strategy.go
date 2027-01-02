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

package uniquejob

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
)

// ModeStrategy encapsulates mode-specific lifecycle steps shared by the single
// Controller state machine (Backfill in PR 2, Dedup in PR 3).
type ModeStrategy interface {
	PrepareBroadcast(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) error
	OnZeroSegments(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) (pkindexpb.PKJobState, error)
	OnMergeCompleted(ctx context.Context, job *pkindexpb.PKUniqueJobMeta, tasks []*pkindexpb.PKTaskMeta) (pkindexpb.PKJobState, error)
	StepPostMerge(ctx context.Context, job *pkindexpb.PKUniqueJobMeta) (next pkindexpb.PKJobState, done bool, err error)
	CleanupOnFail(ctx context.Context, job *pkindexpb.PKUniqueJobMeta, tasks []*pkindexpb.PKTaskMeta) error
}

// SplitPlan holds the RAM-only deterministic split boundaries computed by
// PKPlanSplitTask for one vchannel. It is never persisted to etcd.
type SplitPlan struct {
	SplitKeys         [][]byte
	EffectiveReducers int32
}

// VChannelPrepareAck carries the AckBarrier-pinned per-vchannel checkpoint
// observed inside PreparePKIndexBackfillV2AckCallback.
type VChannelPrepareAck struct {
	VChannel       string
	CutTimestamp   uint64
	CutMessageID   []byte
	AckDataVersion *viewpb.DataVersion
}

// BackfillPrewarmClient is the unary StreamingNode RPC surface for prewarming
// an installed R_base manifest and replaying WAL (T_cut, live].
type BackfillPrewarmClient interface {
	StartBackfillPrewarm(ctx context.Context, req *streamingpb.StartBackfillPrewarmRequest) (*streamingpb.StartBackfillPrewarmResponse, error)
	QueryBackfillPrewarmState(ctx context.Context, req *streamingpb.QueryBackfillPrewarmStateRequest) (*streamingpb.QueryBackfillPrewarmStateResponse, error)
}

// ManifestInstaller installs the initial Backfill base sorted run (Version=1).
type ManifestInstaller interface {
	InstallBase(ctx context.Context, req manifest.BaseManifestInstall) (*pkindexpb.Manifest, error)
}

// BackfillBroadcaster issues PreparePKIndexBackfill and ActivatePKIndex
// broadcasts on the Primary cluster.
type BackfillBroadcaster interface {
	BroadcastPreparePKIndexBackfill(ctx context.Context, collectionID, fieldID, indexID, jobID int64) error
	BroadcastActivatePKIndex(ctx context.Context, collectionID, fieldID, indexID, jobID int64) error
}

// CompactionDrainer aborts and checks drain completion for in-flight
// compactions on a collection while PKUniqueJobFence blocks new ones.
type CompactionDrainer interface {
	AbortCollectionCompactions(ctx context.Context, collectionID int64) (drained bool, err error)
}

// StagingCleaner performs best-effort object storage prefix cleanup for
// _staging/<collectionID>/<jobID>.
type StagingCleaner interface {
	RemoveWithPrefix(ctx context.Context, prefix string) error
}

// IDAllocator allocates unique IDs and contiguous ID ranges.
type IDAllocator interface {
	AllocID(ctx context.Context) (int64, error)
	AllocN(ctx context.Context, n int64) (begin, end int64, err error)
}

// PluginContextProvider resolves the CMEK encryption zone ID and storage plugin
// context for a collection.
type PluginContextProvider func(ctx context.Context, collectionID int64) (ezID int64, pluginCtx []*commonpb.KeyValuePair, err error)

// Deps aggregates all external collaborators required by Controller and
// backfillMode. Keeping every collaborator as a narrow interface or function
// keeps unit and fault-injection tests fast and deterministic.
type Deps struct {
	RootPath        string
	Config          func() Config
	DataViewManager dataview.Manager
	Allocator       IDAllocator
	PluginContextOf PluginContextProvider

	GetCollection       func(collectionID int64) *meta.CollectionInfo
	IsCollectionCreated func(collectionID int64) bool
	GetSegment          func(ctx context.Context, segmentID int64) *meta.SegmentInfo
	SelectSegments      func(ctx context.Context, collectionID int64, vchannel string) []*meta.SegmentInfo
	// CheckPendingPreconditions verifies StorageV3 and DDL mutex preconditions
	// before advancing PENDING -> PREPARING. Returning ErrServiceNotReady
	// retries on the next reconcile tick; returning ErrOperationNotSupported
	// fails the job immediately.
	CheckPendingPreconditions func(ctx context.Context, collectionID int64) error
	CompactionDrainer         CompactionDrainer
	StagingCleaner            StagingCleaner

	// Backfill-specific collaborators.
	ManifestInstaller  ManifestInstaller
	PrewarmClient      func() BackfillPrewarmClient
	Broadcaster        BackfillBroadcaster
	GetReplicationRole func(ctx context.Context) (replicateutil.Role, bool, error)
	IsIndexLive        func(collectionID, indexID int64) bool
	MarkIndexFailed    func(ctx context.Context, collectionID, indexID int64, reason string) error
	NotifyPKIndexFail  func(ctx context.Context, collectionID, indexID int64)
}
