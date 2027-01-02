// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package meta

import (
	"context"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	metastoremocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// A re-report of the current revision in another spelling (sorted keys, extra
// fields) must not rewrite the pointer: exact-text comparisons downstream
// would see a phantom manifest change.
func TestUpdateManifestKeepsPointerForSameRevision(t *testing.T) {
	const segmentID = 230
	basePath := "/tmp/milvus/insert_log/1/10/230"
	current := packed.MarshalManifestPath(basePath, 4)
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:             segmentID,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   current,
	})))

	respelled := `{"base_path":"/tmp/milvus/insert_log/1/10/230","size":1024,"ver":4}`
	require.NoError(t, meta.UpdateSegmentsInfo(context.Background(), UpdateManifest(segmentID, respelled)))
	require.Equal(t, current, meta.GetSegment(context.Background(), segmentID).GetManifestPath())

	next := packed.MarshalManifestPath(basePath, 5)
	require.NoError(t, meta.UpdateSegmentsInfo(context.Background(), UpdateManifest(segmentID, next)))
	require.Equal(t, next, meta.GetSegment(context.Background(), segmentID).GetManifestPath())
}

// The Noop CAS pins a revision, so a caller holding another spelling of the
// current revision still publishes.
func TestCommitSegmentManifestMatchesExpectedManifestByRevision(t *testing.T) {
	const segmentID = 231
	basePath := "/tmp/milvus/insert_log/1/10/231"
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:             segmentID,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath(basePath, 4),
	})))

	next := packed.MarshalManifestPath(basePath, 5)
	require.NoError(t, meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
		SegmentID:        segmentID,
		ExpectedManifest: `{"base_path":"/tmp/milvus/insert_log/1/10/231","ver":4}`,
		Mutation: ManifestMutation{
			Type:         ManifestMutationNoop,
			ManifestPath: next,
		},
	}))
	require.Equal(t, next, meta.GetSegment(context.Background(), segmentID).GetManifestPath())
}

func TestCommitSegmentManifestPublishesOnlyAfterCatalogSuccess(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/200"
	oldManifest := packed.MarshalManifestPath(basePath, 7)
	newManifest := packed.MarshalManifestPath(basePath, 8)
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID: 200, State: commonpb.SegmentState_Flushed, StorageVersion: storage.StorageV3, NumOfRows: 12,
		ManifestPath: oldManifest, FieldLogicalSizesManifest: oldManifest,
		Stats: &datapb.Statistics{FieldLogicalSizes: &datapb.FieldLogicalSizes{Version: 1, RowCount: 12, Fields: map[int64]*datapb.FieldLogicalSize{101: {}}}},
	})))

	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, updates *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			require.Equal(t, oldManifest, baseManifest)
			require.Len(t, updates.DeltaLogs, 1)
			return MockManifestUpdateResult(newManifest, updates), nil
		},
	).Build()
	defer commit.UnPatch()

	err = meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
		SegmentID:     200,
		StorageConfig: &indexpb.StorageConfig{},
		Mutation: ManifestMutation{
			Type: ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{DeltaLogs: []packed.DeltaLogEntry{{
				Path:       basePath + "/_delta/9001",
				NumEntries: 3,
			}}},
		},
		CatalogMutation: SegmentCatalogMutation{Operators: []UpdateOperator{AddL0DeltalogsOperator(200, []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{LogID: 9001, LogPath: basePath + "/_delta/9001", EntriesNum: 3, MemorySize: 128}},
		}})}},
	})
	require.NoError(t, err)

	updated := meta.GetSegment(context.Background(), 200)
	require.Equal(t, newManifest, updated.GetManifestPath())
	require.Empty(t, updated.GetFieldLogicalSizesManifest())  //nolint:staticcheck
	require.Nil(t, updated.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
	require.EqualValues(t, 3, updated.GetStats().GetDeleteNumRows())
	require.Empty(t, updated.GetDeltalogs()[0].GetBinlogs()[0].GetLogPath())
	manifest9 := packed.MarshalManifestPath(basePath, 9)
	require.NoError(t, meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
		SegmentID:        200,
		ExpectedManifest: newManifest,
		Mutation: ManifestMutation{
			Type:         ManifestMutationNoop,
			ManifestPath: manifest9,
		},
		CatalogMutation: SegmentCatalogMutation{Operators: []UpdateOperator{
			UpdateIsImporting(200, true),
		}},
	}))
	require.Equal(t, manifest9, meta.GetSegment(context.Background(), 200).GetManifestPath())
	require.True(t, meta.GetSegment(context.Background(), 200).GetIsImporting())

	// The stale caller must not publish a later transaction on the old base.
	err = meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
		SegmentID:        200,
		ExpectedManifest: oldManifest,
		Mutation: ManifestMutation{
			Type:         ManifestMutationNoop,
			ManifestPath: packed.MarshalManifestPath(basePath, 10),
		},
	})
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.ErrorIs(t, err, ErrSegmentManifestStale)
	require.Equal(t, manifest9, meta.GetSegment(context.Background(), 200).GetManifestPath())

	err = meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
		SegmentID:        200,
		ExpectedManifest: manifest9,
		Mutation: ManifestMutation{
			Type:         ManifestMutationNoop,
			ManifestPath: newManifest,
		},
	})
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.ErrorIs(t, err, ErrSegmentManifestStale)
	require.Equal(t, manifest9, meta.GetSegment(context.Background(), 200).GetManifestPath())
}

func TestCommitSegmentManifestAllowsOmittedExpectedManifest(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/209"
	manifest7 := packed.MarshalManifestPath(basePath, 7)
	manifest8 := packed.MarshalManifestPath(basePath, 8)
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:             209,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   manifest7,
	})))

	// No ExpectedManifest means this caller deliberately opts out of pointer
	// CAS, while the per-segment transaction lock still serializes publication.
	require.NoError(t, meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
		SegmentID: 209,
		Mutation: ManifestMutation{
			Type:         ManifestMutationNoop,
			ManifestPath: manifest8,
		},
	}))
	require.Equal(t, manifest8, meta.GetSegment(context.Background(), 209).GetManifestPath())

	manifest9 := packed.MarshalManifestPath(basePath, 9)
	require.NoError(t, meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
		SegmentID: 209,
		Mutation: ManifestMutation{
			Type:         ManifestMutationNoop,
			ManifestPath: manifest9,
		},
		CatalogMutation: SegmentCatalogMutation{Operators: []UpdateOperator{
			UpdateIsImporting(209, true),
		}},
	}))
	updated := meta.GetSegment(context.Background(), 209)
	require.Equal(t, manifest9, updated.GetManifestPath())
	require.True(t, updated.GetIsImporting())
}

func TestCommitSegmentManifestCreatesSegmentWithInitialPointer(t *testing.T) {
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	manifest := packed.MarshalManifestPath("/tmp/milvus/insert_log/1/10/210", 1)

	require.NoError(t, meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
		SegmentID: 210,
		Mutation: ManifestMutation{
			Type:         ManifestMutationNoop,
			ManifestPath: manifest,
		},
		CatalogMutation: SegmentCatalogMutation{NewSegment: &datapb.SegmentInfo{
			ID:             210,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
		}},
	}))

	segment := meta.GetSegment(context.Background(), 210)
	require.NotNil(t, segment)
	require.Equal(t, manifest, segment.GetManifestPath())
	require.Equal(t, storage.StorageV3, segment.GetStorageVersion())
}

func TestCommitSegmentManifestLeavesMemoryUntouchedOnCatalogFailure(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/201"
	oldManifest := packed.MarshalManifestPath(basePath, 7)
	newManifest := packed.MarshalManifestPath(basePath, 8)
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:             201,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   oldManifest,
	})))
	catalog := metastoremocks.NewGenericCatalog(t)
	catalog.EXPECT().UpdateAtomic(mock.Anything, mock.Anything).Return(merr.WrapErrServiceUnavailableMsg("catalog unavailable")).Once()
	meta.Catalog = catalog

	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).Return(MockManifestUpdateResult(newManifest, nil), nil).Build()
	defer commit.UnPatch()

	err = meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
		SegmentID:     201,
		StorageConfig: &indexpb.StorageConfig{},
		Mutation: ManifestMutation{
			Type:    ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{DeltaLogs: []packed.DeltaLogEntry{{Path: basePath + "/_delta/9001", NumEntries: 1}}},
		},
	})
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, oldManifest, meta.GetSegment(context.Background(), 201).GetManifestPath())
}

func TestCommitSegmentManifestDoesNotSerializeDifferentSegmentsDuringManifestIO(t *testing.T) {
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	basePaths := map[int64]string{
		202: "/tmp/milvus/insert_log/1/10/202",
		203: "/tmp/milvus/insert_log/1/10/203",
	}
	for segmentID, basePath := range basePaths {
		require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
			ID:             segmentID,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 1),
		})))
	}

	entered := make(chan string, 2)
	release := make(chan struct{})
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, _ *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			entered <- baseManifest
			<-release
			published, err := AdvanceManifest(baseManifest, 1)
			return MockManifestUpdateResult(published, nil), err
		},
	).Build()
	defer commit.UnPatch()

	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for segmentID, basePath := range basePaths {
		wg.Add(1)
		go func(segmentID int64, basePath string) {
			defer wg.Done()
			errs <- meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
				SegmentID:     segmentID,
				StorageConfig: &indexpb.StorageConfig{},
				Mutation: ManifestMutation{
					Type:    ManifestMutationCommitUpdates,
					Updates: &packed.ManifestUpdates{DeltaLogs: []packed.DeltaLogEntry{{Path: basePath + "/_delta/1", NumEntries: 1}}},
				},
			})
		}(segmentID, basePath)
	}

	for range basePaths {
		select {
		case <-entered:
		case <-time.After(time.Second):
			require.FailNow(t, "different segments blocked before manifest I/O")
		}
	}
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

func TestCommitSegmentManifestRebasesCatalogMutationAfterManifestIO(t *testing.T) {
	const segmentID = 208
	basePath := "/tmp/milvus/insert_log/1/10/208"
	oldManifest := packed.MarshalManifestPath(basePath, 1)
	newManifest := packed.MarshalManifestPath(basePath, 2)
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:             segmentID,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   oldManifest,
	})))

	entered := make(chan struct{})
	release := make(chan struct{})
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig, *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			close(entered)
			<-release
			return MockManifestUpdateResult(newManifest, nil), nil
		},
	).Build()
	defer commit.UnPatch()

	result := make(chan error, 1)
	go func() {
		result <- meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
			SegmentID:     segmentID,
			StorageConfig: &indexpb.StorageConfig{},
			Mutation: ManifestMutation{
				Type:    ManifestMutationCommitUpdates,
				Updates: &packed.ManifestUpdates{},
			},
		})
	}()

	<-entered
	require.NoError(t, meta.UpdateSegmentsInfo(context.Background(), UpdateIsImporting(segmentID, true)))
	close(release)
	require.NoError(t, <-result)

	updated := meta.GetSegment(context.Background(), segmentID)
	require.Equal(t, newManifest, updated.GetManifestPath())
	require.True(t, updated.GetIsImporting())
}

// A CAS-free commit (the stats path) whose manifest pointer is advanced mid-I/O by
// an out-of-lock writer (the DDL/backfill ack adopting an externally minted version)
// must fail stale instead of publishing: the loon transaction does not merge the
// concurrent revision, and the prepared version (base+2 here, loon skips past the
// concurrent one) passes the monotonic guard, so only the base-stability check
// stands between publication and silently dropping the concurrent revision.
func TestCommitSegmentManifestFailsStaleWhenPointerAdvancesDuringManifestIO(t *testing.T) {
	const segmentID = 212
	basePath := "/tmp/milvus/insert_log/1/10/212"
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:             segmentID,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath(basePath, 7),
	})))

	entered := make(chan struct{})
	release := make(chan struct{})
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, _ *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			close(entered)
			<-release
			published, err := AdvanceManifest(baseManifest, 2)
			return MockManifestUpdateResult(published, nil), err
		},
	).Build()
	defer commit.UnPatch()

	result := make(chan error, 1)
	go func() {
		// A structured commit (the stats shape) carries no CAS by contract, so the
		// base-stability check is the only guard against the mid-I/O movement.
		result <- meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
			SegmentID:     segmentID,
			StorageConfig: &indexpb.StorageConfig{},
			Mutation: ManifestMutation{
				Type:    ManifestMutationCommitUpdates,
				Updates: &packed.ManifestUpdates{},
			},
			CatalogMutation: SegmentCatalogMutation{Operators: []UpdateOperator{
				UpdateIsImporting(segmentID, true),
			}},
		})
	}()

	<-entered
	// The real out-of-lock writer: the batch-update-manifest ack adopting v8.
	require.NoError(t, meta.UpdateSegmentsInfo(context.Background(), UpdateManifestVersion(segmentID, 8)))
	close(release)

	err = <-result
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.ErrorIs(t, err, ErrSegmentManifestStale)

	// The ack's pointer survives and nothing from the aborted commit leaks out.
	updated := meta.GetSegment(context.Background(), segmentID)
	require.Equal(t, packed.MarshalManifestPath(basePath, 8), updated.GetManifestPath())
	require.False(t, updated.GetIsImporting())
}

func TestCommitSegmentManifestWritesDifferentSegmentsInParallel(t *testing.T) {
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	basePaths := map[int64]string{
		206: "/tmp/milvus/insert_log/1/10/206",
		207: "/tmp/milvus/insert_log/1/10/207",
	}
	for segmentID, basePath := range basePaths {
		require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
			ID:             segmentID,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			ManifestPath:   packed.MarshalManifestPath(basePath, 1),
		})))
	}

	entered := make(chan struct{}, len(basePaths))
	release := make(chan struct{})
	meta.Catalog = &BlockingManifestCatalog{
		Entered: entered,
		Release: release,
	}

	errs := make(chan error, len(basePaths))
	for segmentID, basePath := range basePaths {
		go func(segmentID int64, basePath string) {
			errs <- meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
				SegmentID:        segmentID,
				ExpectedManifest: packed.MarshalManifestPath(basePath, 1),
				Mutation: ManifestMutation{
					Type:         ManifestMutationNoop,
					ManifestPath: packed.MarshalManifestPath(basePath, 2),
				},
			})
		}(segmentID, basePath)
	}

	// Each commit holds only its own segment's writer lock, so the catalog
	// write of one segment does not wait for another's.
	for range basePaths {
		select {
		case <-entered:
		case <-time.After(time.Second):
			require.FailNow(t, "a catalog write waited for the write of a different segment")
		}
	}
	close(release)
	for range basePaths {
		require.NoError(t, <-errs)
	}
}

// Two structured commits for the same segment are serialized by the per-segment
// manifest lock, and the queued one is generated from the pointer the first
// published — the in-lock base is the sole authority, so a queued CommitUpdates
// caller rebases instead of failing a caller-pinned CAS.
func TestCommitSegmentManifestSerializesSameSegment(t *testing.T) {
	const segmentID = 204
	basePath := "/tmp/milvus/insert_log/1/10/204"
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:             segmentID,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   packed.MarshalManifestPath(basePath, 1),
	})))

	versions := make(chan int64, 2)
	firstEntered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	commit := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
		func(_ context.Context, _ *packed.ManifestIOContext, baseManifest string, _ *indexpb.StorageConfig, _ *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
			_, version, err := packed.UnmarshalManifestPath(baseManifest)
			if err != nil {
				return packed.ManifestUpdateResult{}, err
			}
			versions <- version
			once.Do(func() {
				close(firstEntered)
				<-release
			})
			published, err := AdvanceManifest(baseManifest, 1)
			return MockManifestUpdateResult(published, nil), err
		},
	).Build()
	defer commit.UnPatch()

	request := SegmentManifestCommit{
		SegmentID:     segmentID,
		StorageConfig: &indexpb.StorageConfig{},
		Mutation: ManifestMutation{
			Type:    ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{},
		},
	}
	results := make(chan error, 2)
	go func() { results <- meta.CommitSegmentManifest(context.Background(), request) }()
	<-firstEntered
	go func() { results <- meta.CommitSegmentManifest(context.Background(), request) }()
	close(release)

	require.NoError(t, <-results)
	require.NoError(t, <-results)
	// The queued transaction saw the first's published pointer as its base — it
	// was serialized behind the lock, not run against the stale snapshot.
	require.Equal(t, int64(1), <-versions)
	require.Equal(t, int64(2), <-versions)
	require.Equal(t, packed.MarshalManifestPath(basePath, 3), meta.GetSegment(context.Background(), segmentID).GetManifestPath())
}

// A structured mutation must not pin ExpectedManifest: its base is whatever is
// current under the commit lock, so a caller-pinned pointer is rejected outright
// rather than silently honored as a CAS.
func TestCommitSegmentManifestRejectsExpectedManifestOnStructuredMutation(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/213"
	manifest7 := packed.MarshalManifestPath(basePath, 7)
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:             213,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   manifest7,
	})))

	err = meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
		SegmentID:        213,
		ExpectedManifest: manifest7,
		StorageConfig:    &indexpb.StorageConfig{},
		Mutation: ManifestMutation{
			Type:    ManifestMutationCommitUpdates,
			Updates: &packed.ManifestUpdates{},
		},
	})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Equal(t, manifest7, meta.GetSegment(context.Background(), 213).GetManifestPath())
}

// A StorageV3 segment's manifest is advanced inline via UpdateManifest by its
// single-writer flush path (SaveBinlogPaths, serialized by the segment's single
// WAL owner). There is no concurrent writer, so UpdateManifest does not reject
// the advancement and no CommitSegmentManifest serialization is required.
func TestUpdateManifestAllowsStorageV3Advancement(t *testing.T) {
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	oldManifest := packed.MarshalManifestPath("/tmp/milvus/insert_log/1/10/205", 1)
	newManifest := packed.MarshalManifestPath("/tmp/milvus/insert_log/1/10/205", 2)
	require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:             205,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		ManifestPath:   oldManifest,
	})))

	err = meta.UpdateSegmentsInfo(context.Background(), UpdateManifest(205, newManifest))
	require.NoError(t, err)
	require.Equal(t, newManifest, meta.GetSegment(context.Background(), 205).GetManifestPath())
}

// A fresh StorageV3 segment (copy/import target) has no manifest yet; its first
// publication carries a complete worker-produced pointer with no DataCoord-side
// manifest I/O, so UpdateManifest sets it inline without CommitSegmentManifest.
func TestUpdateManifestAllowsStorageV3FirstPublication(t *testing.T) {
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	firstManifest := packed.MarshalManifestPath("/tmp/milvus/insert_log/1/10/206", 1)
	require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:             206,
		State:          commonpb.SegmentState_Flushed,
		StorageVersion: storage.StorageV3,
		// No ManifestPath: this is the segment's first publication.
	})))

	err = meta.UpdateSegmentsInfo(context.Background(), UpdateManifest(206, firstManifest))
	require.NoError(t, err)
	require.Equal(t, firstManifest, meta.GetSegment(context.Background(), 206).GetManifestPath())
}

// A segment retired by compaction while its stats task was still running is
// still present in meta (not yet GC'd) but Dropped. Publication must not advance
// its pointer, and the rejection must be ErrSegmentNotFound (terminal, not
// retriable) rather than an unclassified internal error, so the stats caller
// discards the obsolete worker result instead of re-polling the task forever.
func TestCommitSegmentManifestRejectsDroppedSegmentAsNotFound(t *testing.T) {
	basePath := "/tmp/milvus/insert_log/1/10/230"
	manifest7 := packed.MarshalManifestPath(basePath, 7)
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, meta.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID:             230,
		State:          commonpb.SegmentState_Dropped,
		StorageVersion: storage.StorageV3,
		ManifestPath:   manifest7,
	})))

	err = meta.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
		SegmentID:        230,
		ExpectedManifest: manifest7,
		Mutation: ManifestMutation{
			Type:         ManifestMutationNoop,
			ManifestPath: packed.MarshalManifestPath(basePath, 8),
		},
	})
	require.ErrorIs(t, err, merr.ErrSegmentNotFound)
	require.Equal(t, manifest7, meta.GetSegment(context.Background(), 230).GetManifestPath())
}

// The batch path publishes through UpdateSegmentsInfo, which writes segment
// records only. It cannot stage the SegmentIndex action alongside them the way
// the single-segment commit does, so accepting a SegmentIndex mutation there
// would advance the manifest pointer while silently dropping the index record
// change. Reject it up front instead.
func TestCommitSegmentManifestsRejectsSegmentIndexMutation(t *testing.T) {
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	commit := CommitUpdates(213, "/tmp/milvus/insert_log/1/10/213")
	commit.CatalogMutation.SegmentIndexes = []SegmentIndexMutation{{
		Type:    SegmentIndexUpsert,
		BuildID: 1,
		FinishedTask: &workerpb.IndexTaskInfo{
			BuildID: 1,
			State:   commonpb.IndexState_Finished,
		},
	}}
	err = meta.CommitSegmentManifests(context.Background(), []SegmentManifestCommit{commit})
	require.Error(t, err)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestCommitSegmentManifestsRejectsManifestIndexEntry(t *testing.T) {
	meta, err := NewMemoryMeta(t)
	require.NoError(t, err)
	commit := CommitUpdates(215, "/tmp/milvus/insert_log/1/10/215")
	commit.Mutation.Updates.Indexes = []packed.ManifestIndexInfo{{IndexID: 1, BuildID: 2}}
	err = meta.CommitSegmentManifests(context.Background(), []SegmentManifestCommit{commit})
	require.Error(t, err)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestCommitSegmentManifestRejectsAmbiguousSegmentIndexBatchBeforeManifestIO(t *testing.T) {
	cases := []struct {
		name      string
		updates   *packed.ManifestUpdates
		mutations []SegmentIndexMutation
	}{
		{
			name: "duplicate build ID",
			updates: &packed.ManifestUpdates{DropIndexes: []packed.DropIndexEntry{
				{IndexID: 10, ExpectedBuildID: 1},
			}},
			mutations: []SegmentIndexMutation{
				{Type: SegmentIndexRemove, BuildID: 1},
				{Type: SegmentIndexRemove, BuildID: 1},
			},
		},
		{
			name: "multiple upserts",
			updates: &packed.ManifestUpdates{Indexes: []packed.ManifestIndexInfo{
				{IndexID: 10, BuildID: 1},
				{IndexID: 11, BuildID: 2},
			}},
			mutations: []SegmentIndexMutation{
				{Type: SegmentIndexUpsert, BuildID: 1},
				{Type: SegmentIndexUpsert, BuildID: 2},
			},
		},
		{
			name: "mixed upsert and removal",
			updates: &packed.ManifestUpdates{
				Indexes:     []packed.ManifestIndexInfo{{IndexID: 10, BuildID: 1}},
				DropIndexes: []packed.DropIndexEntry{{IndexID: 11, ExpectedBuildID: 2}},
			},
			mutations: []SegmentIndexMutation{
				{Type: SegmentIndexUpsert, BuildID: 1},
				{Type: SegmentIndexRemove, BuildID: 2},
			},
		},
		{
			name:      "removal without matching retraction",
			updates:   &packed.ManifestUpdates{},
			mutations: []SegmentIndexMutation{{Type: SegmentIndexRemove, BuildID: 1}},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m, err := NewMemoryMeta(t)
			require.NoError(t, err)
			manifestCalls := 0
			commitManifest := mockey.Mock(packed.CommitManifestUpdatesWithResultAsync).To(
				func(context.Context, *packed.ManifestIOContext, string, *indexpb.StorageConfig, *packed.ManifestUpdates) (packed.ManifestUpdateResult, error) {
					manifestCalls++
					return MockManifestUpdateResult("", nil), nil
				}).Build()
			defer commitManifest.UnPatch()

			err = m.CommitSegmentManifest(context.Background(), SegmentManifestCommit{
				SegmentID:     216,
				StorageConfig: &indexpb.StorageConfig{},
				Mutation: ManifestMutation{
					Type:    ManifestMutationCommitUpdates,
					Updates: tc.updates,
				},
				CatalogMutation: SegmentCatalogMutation{SegmentIndexes: tc.mutations},
			})
			require.Error(t, err)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			assert.Zero(t, manifestCalls)
		})
	}
}

func TestBackfillBatchRejectsMixedOrUnmatchedMutations(t *testing.T) {
	for _, shape := range []string{"foreground", "removal", "extra entry", "retraction", "duplicate index"} {
		t.Run(shape, func(t *testing.T) {
			commit := SegmentManifestCommit{
				SegmentID: RestartSegID,
				Mutation: ManifestMutation{Type: ManifestMutationCommitUpdates, Updates: &packed.ManifestUpdates{
					Indexes: []packed.ManifestIndexInfo{{IndexID: 1, BuildID: 10}, {IndexID: 2, BuildID: 20}},
				}},
				CatalogMutation: SegmentCatalogMutation{SegmentIndexes: []SegmentIndexMutation{
					{Type: SegmentIndexBackfill, BuildID: 10}, {Type: SegmentIndexBackfill, BuildID: 20},
				}},
			}
			_, err := validateSegmentIndexMutations(commit)
			require.NoError(t, err)
			switch shape {
			case "foreground":
				commit.CatalogMutation.SegmentIndexes[1].Type = SegmentIndexUpsert
			case "removal":
				commit.CatalogMutation.SegmentIndexes[1].Type = SegmentIndexRemove
				commit.Mutation.Updates.DropIndexes = []packed.DropIndexEntry{{IndexID: 2, ExpectedBuildID: 20}}
			case "extra entry":
				commit.Mutation.Updates.Indexes = append(commit.Mutation.Updates.Indexes, packed.ManifestIndexInfo{IndexID: 3, BuildID: 30})
			case "retraction":
				commit.Mutation.Updates.DropIndexes = []packed.DropIndexEntry{{IndexID: 3, ExpectedBuildID: 30}}
			case "duplicate index":
				commit.Mutation.Updates.Indexes[1].IndexID = 1
			}
			_, err = validateSegmentIndexMutations(commit)
			require.Error(t, err)
		})
	}
}

func TestApplySegmentCatalogTypedFields_V3ClearsFilesWithoutMutatingInput(t *testing.T) {
	inText := &datapb.TextIndexStats{
		FieldID: 100, Version: 2, BuildID: 10, LogSize: 123, MemorySize: 456, CurrentScalarIndexVersion: 5,
		Files: []string{"files/insert_log/1/2/3/_stats/text_index.100/index.bin"},
	}
	inJSON := &datapb.JsonKeyStats{
		FieldID: 101, Version: 3, BuildID: 20, LogSize: 789, MemorySize: 1011, JsonKeyStatsDataFormat: 3,
		Files: []string{"shared_key_index/.managed.json_0"},
	}
	mutation := SegmentCatalogMutation{
		TextStats:    map[int64]*datapb.TextIndexStats{100: inText},
		JSONKeyStats: map[int64]*datapb.JsonKeyStats{101: inJSON},
	}

	t.Run("V3 clears Files and preserves scalars", func(t *testing.T) {
		seg := &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID: 1, StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath("files/insert_log/1/2/3", 1),
			},
		}
		applySegmentCatalogTypedFields(seg, mutation)

		require.Contains(t, seg.TextStatsLogs, int64(100))
		assert.Nil(t, seg.TextStatsLogs[100].Files)
		assert.EqualValues(t, 10, seg.TextStatsLogs[100].GetBuildID())
		assert.EqualValues(t, 2, seg.TextStatsLogs[100].GetVersion())
		assert.EqualValues(t, 123, seg.TextStatsLogs[100].GetLogSize())
		assert.EqualValues(t, 456, seg.TextStatsLogs[100].GetMemorySize())
		assert.EqualValues(t, 5, seg.TextStatsLogs[100].GetCurrentScalarIndexVersion())

		require.Contains(t, seg.JsonKeyStats, int64(101))
		assert.Nil(t, seg.JsonKeyStats[101].Files)
		assert.EqualValues(t, 20, seg.JsonKeyStats[101].GetBuildID())
		assert.EqualValues(t, 3, seg.JsonKeyStats[101].GetVersion())
		assert.EqualValues(t, 789, seg.JsonKeyStats[101].GetLogSize())
		assert.EqualValues(t, 1011, seg.JsonKeyStats[101].GetMemorySize())
		assert.EqualValues(t, 3, seg.JsonKeyStats[101].GetJsonKeyStatsDataFormat())

		// Caller's shared mutation structs must remain untouched.
		assert.Equal(t, []string{"files/insert_log/1/2/3/_stats/text_index.100/index.bin"}, inText.Files)
		assert.Equal(t, []string{"shared_key_index/.managed.json_0"}, inJSON.Files)
	})

	t.Run("V3 ManifestEarliest preserves Files", func(t *testing.T) {
		seg := &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID: 3, StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath("files/insert_log/1/2/3", packed.ManifestEarliest),
			},
		}
		applySegmentCatalogTypedFields(seg, mutation)
		assert.Equal(t, inText.Files, seg.TextStatsLogs[100].GetFiles())
		assert.Equal(t, inJSON.Files, seg.JsonKeyStats[101].GetFiles())
	})

	t.Run("V2 preserves Files", func(t *testing.T) {
		seg := &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{ID: 2, StorageVersion: storage.StorageV2},
		}
		applySegmentCatalogTypedFields(seg, mutation)
		assert.Equal(t, inText.Files, seg.TextStatsLogs[100].GetFiles())
		assert.Equal(t, inJSON.Files, seg.JsonKeyStats[101].GetFiles())
	})

	t.Run("V3 preserves legacy external non-manifest Files", func(t *testing.T) {
		seg := &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID: 4, StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath("files/insert_log/1/2/4", 2),
			},
		}
		legacyMutation := SegmentCatalogMutation{
			TextStats: map[int64]*datapb.TextIndexStats{
				100: {FieldID: 100, BuildID: 10, Files: []string{"files/text_log/10/1/1/2/4/100/index.bin"}},
				102: {FieldID: 102, BuildID: 12, Files: []string{"files/insert_log/1/2/4/_stats/text_index.102/index.bin"}},
			},
			JSONKeyStats: map[int64]*datapb.JsonKeyStats{
				101: {FieldID: 101, BuildID: 20, Files: []string{"files/json_stats/3/20/1/1/2/4/101/meta.json"}},
				103: {FieldID: 103, BuildID: 23, Files: []string{"shared_key_index/0"}},
			},
		}
		applySegmentCatalogTypedFields(seg, legacyMutation)
		assert.Equal(t, []string{"files/text_log/10/1/1/2/4/100/index.bin"}, seg.TextStatsLogs[100].GetFiles())
		assert.Nil(t, seg.TextStatsLogs[102].GetFiles())
		assert.Equal(t, []string{"files/json_stats/3/20/1/1/2/4/101/meta.json"}, seg.JsonKeyStats[101].GetFiles())
		assert.Nil(t, seg.JsonKeyStats[103].GetFiles())
	})

	t.Run("pure deletes and empty-Files entries perform zero manifest JSON decodes", func(t *testing.T) {
		var decodeCalls atomic.Int32
		patch := mockey.Mock(storagev2.CommittedManifestBasePath).To(func(desc string) (string, bool) {
			decodeCalls.Add(1)
			return "files/insert_log/1/2/5", true
		}).Build()
		defer patch.UnPatch()

		seg := &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID: 5, StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath("files/insert_log/1/2/5", 2),
				TextStatsLogs: map[int64]*datapb.TextIndexStats{100: {FieldID: 100, BuildID: 10}},
				JsonKeyStats:  map[int64]*datapb.JsonKeyStats{101: {FieldID: 101, BuildID: 20}},
			},
		}
		applySegmentCatalogTypedFields(seg, SegmentCatalogMutation{
			TextStats:    map[int64]*datapb.TextIndexStats{100: nil, 102: {FieldID: 102, BuildID: 12}},
			JSONKeyStats: map[int64]*datapb.JsonKeyStats{101: nil, 103: {FieldID: 103, BuildID: 23}},
		})
		assert.EqualValues(t, 0, decodeCalls.Load(), "pure deletes and empty-Files mutations must not decode manifest JSON")
		assert.NotContains(t, seg.TextStatsLogs, int64(100))
		assert.NotContains(t, seg.JsonKeyStats, int64(101))
		assert.Contains(t, seg.TextStatsLogs, int64(102))
		assert.Contains(t, seg.JsonKeyStats, int64(103))
	})

	t.Run("multiple Files mutations and malformed manifest decode at most once", func(t *testing.T) {
		var decodeCalls atomic.Int32
		patch := mockey.Mock(storagev2.CommittedManifestBasePath).To(func(desc string) (string, bool) {
			decodeCalls.Add(1)
			base, ver, err := storagev2.UnmarshalManifestPath(desc)
			if err != nil || strings.TrimSpace(base) == "" || ver <= storagev2.ManifestEarliest {
				return "", false
			}
			return base, true
		}).Build()
		defer patch.UnPatch()

		// Valid V3 manifest with multiple TextStats + JSONKeyStats Files entries decodes once.
		base := "files/insert_log/1/2/6"
		segValid := &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID: 6, StorageVersion: storage.StorageV3, ManifestPath: packed.MarshalManifestPath(base, 2),
			},
		}
		applySegmentCatalogTypedFields(segValid, SegmentCatalogMutation{
			TextStats: map[int64]*datapb.TextIndexStats{
				100: {FieldID: 100, BuildID: 10, Files: []string{base + "/_stats/text_index.100/a.bin"}},
				101: {FieldID: 101, BuildID: 11, Files: []string{base + "/_stats/text_index.101/b.bin"}},
			},
			JSONKeyStats: map[int64]*datapb.JsonKeyStats{
				102: {FieldID: 102, BuildID: 20, Files: []string{"shared_key_index/0"}},
				103: {FieldID: 103, BuildID: 21, Files: []string{"shredding_data/0"}},
			},
		})
		assert.EqualValues(t, 1, decodeCalls.Load(), "valid manifest with multiple Files entries must decode at most once")
		assert.Nil(t, segValid.TextStatsLogs[100].GetFiles())
		assert.Nil(t, segValid.TextStatsLogs[101].GetFiles())
		assert.Nil(t, segValid.JsonKeyStats[102].GetFiles())
		assert.Nil(t, segValid.JsonKeyStats[103].GetFiles())

		// Malformed manifest with multiple Files entries also decodes at most once and preserves Files.
		decodeCalls.Store(0)
		segBad := &SegmentInfo{
			SegmentInfo: &datapb.SegmentInfo{
				ID: 7, StorageVersion: storage.StorageV3, ManifestPath: "{malformed",
			},
		}
		applySegmentCatalogTypedFields(segBad, SegmentCatalogMutation{
			TextStats: map[int64]*datapb.TextIndexStats{
				100: {FieldID: 100, BuildID: 10, Files: []string{base + "/_stats/text_index.100/a.bin"}},
				101: {FieldID: 101, BuildID: 11, Files: []string{base + "/_stats/text_index.101/b.bin"}},
			},
			JSONKeyStats: map[int64]*datapb.JsonKeyStats{
				102: {FieldID: 102, BuildID: 20, Files: []string{"shared_key_index/0"}},
			},
		})
		assert.EqualValues(t, 1, decodeCalls.Load(), "malformed manifest with multiple Files entries must decode at most once")
		assert.Equal(t, []string{base + "/_stats/text_index.100/a.bin"}, segBad.TextStatsLogs[100].GetFiles())
		assert.Equal(t, []string{base + "/_stats/text_index.101/b.bin"}, segBad.TextStatsLogs[101].GetFiles())
		assert.Equal(t, []string{"shared_key_index/0"}, segBad.JsonKeyStats[102].GetFiles())
	})
}

func newLocalManifestStorageConfig(t *testing.T) *indexpb.StorageConfig {
	t.Helper()
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})
	return &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
}

func TestCommitSegmentManifests_V3RestartDeltaLogIdempotency(t *testing.T) {
	ctx := context.Background()
	cfg := newLocalManifestStorageConfig(t)

	simulateRestart := func(m *Meta, segID int64) {
		cur := m.GetSegment(ctx, segID).Clone()
		// StorageV3 AlterSegments skips persisting per-FieldBinlog KVs, so after
		// DataCoord restarts only ManifestPath and persisted Stats survive.
		cur.Deltalogs = nil
		m.Segments.SetSegment(segID, cur)
	}

	t.Run("batch CommitSegmentManifests", func(t *testing.T) {
		const segID int64 = 5001
		basePath := path.Join(cfg.RootPath, "insert_log", "1", "10", "5001")
		initialManifest, err := packed.CommitManifestUpdates(
			packed.MarshalManifestPath(basePath, packed.ManifestEarliest),
			cfg,
			&packed.ManifestUpdates{
				ColumnGroups: []packed.ColumnGroupEntry{{
					Columns: []string{"100"},
					Format:  "parquet",
					Files:   []packed.ColumnGroupFileEntry{{Path: path.Join(basePath, "_data", "100.parquet"), EndIndex: 100}},
				}},
			},
		)
		require.NoError(t, err)

		m, err := NewMemoryMeta(t)
		require.NoError(t, err)
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID:             segID,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			NumOfRows:      100,
			ManifestPath:   initialManifest,
		})))

		delta1Path := path.Join(basePath, "_delta", "9001")
		delta2Path := path.Join(basePath, "_delta", "9002")

		// Attempt 1: commit delta1 (50 rows).
		deltalogs1 := []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{LogID: 9001, LogPath: delta1Path, EntriesNum: 50, MemorySize: 1024}},
		}}
		entries1, err := BuildL0V3DeltaLogEntries(segID, deltalogs1)
		require.NoError(t, err)
		require.NoError(t, m.CommitSegmentManifests(ctx, []SegmentManifestCommit{{
			SegmentID:     segID,
			StorageConfig: cfg,
			Mutation: ManifestMutation{
				Type:    ManifestMutationCommitUpdates,
				Updates: &packed.ManifestUpdates{DeltaLogs: entries1},
			},
			CatalogMutation: SegmentCatalogMutation{
				Deltalogs: deltalogs1,
			},
		}}))

		afterFirst := m.GetSegment(ctx, segID)
		require.NotEqual(t, initialManifest, afterFirst.GetManifestPath())
		require.EqualValues(t, 50, afterFirst.GetStats().GetDeleteNumRows())
		require.EqualValues(t, 1, afterFirst.GetStats().GetDeltaBinlogCount())
		require.EqualValues(t, 1024, afterFirst.GetStats().GetDeltaBinlogSize())
		// Caller's LogPath must remain intact even after commit succeeds.
		require.Equal(t, delta1Path, deltalogs1[0].GetBinlogs()[0].GetLogPath())

		manifestAfterFirst := afterFirst.GetManifestPath()
		paths, err := packed.GetDeltaLogPathsFromManifest(manifestAfterFirst, cfg)
		require.NoError(t, err)
		require.Equal(t, []string{delta1Path}, paths)

		// Simulate DataCoord restart: in-memory Deltalogs cleared, Stats & ManifestPath preserved.
		simulateRestart(m, segID)

		// Retry 1 with [delta1]: no new manifest revision and zero double-counting of Stats.
		require.NoError(t, m.CommitSegmentManifests(ctx, []SegmentManifestCommit{{
			SegmentID:     segID,
			StorageConfig: cfg,
			Mutation: ManifestMutation{
				Type:    ManifestMutationCommitUpdates,
				Updates: &packed.ManifestUpdates{DeltaLogs: entries1},
			},
			CatalogMutation: SegmentCatalogMutation{
				Deltalogs: deltalogs1,
			},
		}}))

		afterRetry1 := m.GetSegment(ctx, segID)
		require.Equal(t, manifestAfterFirst, afterRetry1.GetManifestPath(), "retry of existing delta must not create a new revision")
		require.EqualValues(t, 50, afterRetry1.GetStats().GetDeleteNumRows())
		require.EqualValues(t, 1, afterRetry1.GetStats().GetDeltaBinlogCount())
		require.EqualValues(t, 1024, afterRetry1.GetStats().GetDeltaBinlogSize())

		paths, err = packed.GetDeltaLogPathsFromManifest(afterRetry1.GetManifestPath(), cfg)
		require.NoError(t, err)
		require.Equal(t, []string{delta1Path}, paths)

		// Simulate another restart and retry with partial overlap [delta1, delta2 (30 rows), delta2 (dup)].
		simulateRestart(m, segID)
		deltalogsMixed := []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{
				{LogID: 9001, LogPath: delta1Path, EntriesNum: 50, MemorySize: 1024},
				{LogID: 9002, LogPath: delta2Path, EntriesNum: 30, MemorySize: 512},
				{LogID: 9002, LogPath: delta2Path, EntriesNum: 30, MemorySize: 512},
			},
		}}
		entriesMixed, err := BuildL0V3DeltaLogEntries(segID, deltalogsMixed)
		require.NoError(t, err)
		require.NoError(t, m.CommitSegmentManifests(ctx, []SegmentManifestCommit{{
			SegmentID:     segID,
			StorageConfig: cfg,
			Mutation: ManifestMutation{
				Type:    ManifestMutationCommitUpdates,
				Updates: &packed.ManifestUpdates{DeltaLogs: entriesMixed},
			},
			CatalogMutation: SegmentCatalogMutation{
				Deltalogs: deltalogsMixed,
			},
		}}))

		afterRetry2 := m.GetSegment(ctx, segID)
		require.NotEqual(t, manifestAfterFirst, afterRetry2.GetManifestPath())
		require.EqualValues(t, 80, afterRetry2.GetStats().GetDeleteNumRows())
		require.EqualValues(t, 2, afterRetry2.GetStats().GetDeltaBinlogCount())
		require.EqualValues(t, 1536, afterRetry2.GetStats().GetDeltaBinlogSize())

		paths, err = packed.GetDeltaLogPathsFromManifest(afterRetry2.GetManifestPath(), cfg)
		require.NoError(t, err)
		require.Equal(t, []string{delta1Path, delta2Path}, paths)
	})

	t.Run("single-segment CommitSegmentManifest", func(t *testing.T) {
		const segID int64 = 5002
		basePath := path.Join(cfg.RootPath, "insert_log", "1", "10", "5002")
		initialManifest, err := packed.CommitManifestUpdates(
			packed.MarshalManifestPath(basePath, packed.ManifestEarliest),
			cfg,
			&packed.ManifestUpdates{
				ColumnGroups: []packed.ColumnGroupEntry{{
					Columns: []string{"100"},
					Format:  "parquet",
					Files:   []packed.ColumnGroupFileEntry{{Path: path.Join(basePath, "_data", "100.parquet"), EndIndex: 100}},
				}},
			},
		)
		require.NoError(t, err)

		m, err := NewMemoryMeta(t)
		require.NoError(t, err)
		require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
			ID:             segID,
			State:          commonpb.SegmentState_Flushed,
			StorageVersion: storage.StorageV3,
			NumOfRows:      100,
			ManifestPath:   initialManifest,
		})))

		delta1Path := path.Join(basePath, "_delta", "9101")
		delta2Path := path.Join(basePath, "_delta", "9102")
		deltalogs1 := []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{{LogID: 9101, LogPath: delta1Path, EntriesNum: 50, MemorySize: 1024}},
		}}
		entries1, err := BuildL0V3DeltaLogEntries(segID, deltalogs1)
		require.NoError(t, err)
		require.NoError(t, m.CommitSegmentManifest(ctx, SegmentManifestCommit{
			SegmentID:     segID,
			StorageConfig: cfg,
			Mutation: ManifestMutation{
				Type:    ManifestMutationCommitUpdates,
				Updates: &packed.ManifestUpdates{DeltaLogs: entries1},
			},
			CatalogMutation: SegmentCatalogMutation{Deltalogs: deltalogs1},
		}))

		manifest1 := m.GetSegment(ctx, segID).GetManifestPath()
		simulateRestart(m, segID)

		// Replay [delta1, delta2] via single-segment CommitSegmentManifest.
		deltalogs2 := []*datapb.FieldBinlog{{
			Binlogs: []*datapb.Binlog{
				{LogID: 9101, LogPath: delta1Path, EntriesNum: 50, MemorySize: 1024},
				{LogID: 9102, LogPath: delta2Path, EntriesNum: 30, MemorySize: 512},
			},
		}}
		entries2, err := BuildL0V3DeltaLogEntries(segID, deltalogs2)
		require.NoError(t, err)
		require.NoError(t, m.CommitSegmentManifest(ctx, SegmentManifestCommit{
			SegmentID:     segID,
			StorageConfig: cfg,
			Mutation: ManifestMutation{
				Type:    ManifestMutationCommitUpdates,
				Updates: &packed.ManifestUpdates{DeltaLogs: entries2},
			},
			CatalogMutation: SegmentCatalogMutation{Deltalogs: deltalogs2},
		}))

		updated := m.GetSegment(ctx, segID)
		require.NotEqual(t, manifest1, updated.GetManifestPath())
		require.EqualValues(t, 80, updated.GetStats().GetDeleteNumRows())
		require.EqualValues(t, 2, updated.GetStats().GetDeltaBinlogCount())
		paths, err := packed.GetDeltaLogPathsFromManifest(updated.GetManifestPath(), cfg)
		require.NoError(t, err)
		require.Equal(t, []string{delta1Path, delta2Path}, paths)
	})
}

func TestCommitSegmentManifests_CallerDeltalogPathsUnmutatedOnRetry(t *testing.T) {
	ctx := context.Background()
	cfg := newLocalManifestStorageConfig(t)

	for _, tc := range []struct {
		name  string
		segID int64
		batch bool
	}{
		{name: "single_segment_UpdateAtomic_retry", segID: 5010, batch: false},
		{name: "batch_Update_retry", segID: 5011, batch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			basePath := path.Join(cfg.RootPath, "insert_log", "1", "10", tc.name)
			initialManifest, err := packed.CommitManifestUpdates(
				packed.MarshalManifestPath(basePath, packed.ManifestEarliest),
				cfg,
				&packed.ManifestUpdates{
					ColumnGroups: []packed.ColumnGroupEntry{{
						Columns: []string{"100"},
						Format:  "parquet",
						Files:   []packed.ColumnGroupFileEntry{{Path: path.Join(basePath, "_data", "100.parquet"), EndIndex: 50}},
					}},
				},
			)
			require.NoError(t, err)

			m, err := NewMemoryMeta(t)
			require.NoError(t, err)
			require.NoError(t, m.AddSegment(ctx, NewSegmentInfo(&datapb.SegmentInfo{
				ID:             tc.segID,
				State:          commonpb.SegmentState_Flushed,
				StorageVersion: storage.StorageV3,
				NumOfRows:      50,
				ManifestPath:   initialManifest,
			})))

			deltaPath := path.Join(basePath, "_delta", "9201")
			callerDeltalogs := []*datapb.FieldBinlog{{
				Binlogs: []*datapb.Binlog{{LogID: 9201, LogPath: deltaPath, EntriesNum: 20, MemorySize: 256}},
			}}
			entries, err := BuildL0V3DeltaLogEntries(tc.segID, callerDeltalogs)
			require.NoError(t, err)

			commit := SegmentManifestCommit{
				SegmentID:     tc.segID,
				StorageConfig: cfg,
				Mutation: ManifestMutation{
					Type:    ManifestMutationCommitUpdates,
					Updates: &packed.ManifestUpdates{DeltaLogs: entries},
				},
				CatalogMutation: SegmentCatalogMutation{
					Deltalogs: callerDeltalogs,
				},
			}

			// Attempt 1: inject catalog write failure.
			injectedErr := merr.WrapErrServiceUnavailableMsg("injected catalog failure")
			methodName := "UpdateAtomic"
			if tc.batch {
				methodName = "Update"
			}
			failPatch := mockey.Mock(mockey.GetMethod(m.Catalog, methodName)).Return(injectedErr).Build()
			if tc.batch {
				err = m.CommitSegmentManifests(ctx, []SegmentManifestCommit{commit})
			} else {
				err = m.CommitSegmentManifest(ctx, commit)
			}
			failPatch.UnPatch()
			require.ErrorIs(t, err, injectedErr)

			// Caller's LogPath must NOT have been zeroed by applyL0Deltalogs's clearBinlogPaths.
			require.Equal(t, deltaPath, callerDeltalogs[0].GetBinlogs()[0].GetLogPath())
			require.Equal(t, initialManifest, m.GetSegment(ctx, tc.segID).GetManifestPath())
			require.EqualValues(t, 0, m.GetSegment(ctx, tc.segID).GetStats().GetDeleteNumRows())

			// Attempt 2 with the exact same caller slice succeeds cleanly.
			if tc.batch {
				err = m.CommitSegmentManifests(ctx, []SegmentManifestCommit{commit})
			} else {
				err = m.CommitSegmentManifest(ctx, commit)
			}
			require.NoError(t, err)
			require.Equal(t, deltaPath, callerDeltalogs[0].GetBinlogs()[0].GetLogPath(), "caller LogPath must remain intact after retry success")

			updated := m.GetSegment(ctx, tc.segID)
			require.NotEqual(t, initialManifest, updated.GetManifestPath())
			require.EqualValues(t, 20, updated.GetStats().GetDeleteNumRows())
			require.EqualValues(t, 1, updated.GetStats().GetDeltaBinlogCount())
			require.Empty(t, updated.GetDeltalogs()[0].GetBinlogs()[0].GetLogPath(), "internal segment copy still elides LogPath")
		})
	}
}
