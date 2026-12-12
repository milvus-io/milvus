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

//go:build test

package externalrefresh

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func ApplySegmentUpdateWithGroupForTest(ctx context.Context, mt *meta.Meta, collectionID, jobID int64, baseline, kept []int64, updated []*datapb.SegmentInfo) error {
	return applyExternalCollectionSegmentUpdateWithGroup(ctx, mt, collectionID, jobID, baseline, kept, updated)
}

// drainBuildIndexCh empties the build-acceleration channel and returns what it
// held, so a test can assert on exactly what one call pushed.
func drainBuildIndexCh() []int64 {
	ch := meta.GetBuildIndexChSingleton()
	out := make([]int64, 0)
	for {
		select {
		case id := <-ch:
			out = append(out, id)
		default:
			return out
		}
	}
}

// stubCatalog is a simple stub implementation of GenericCatalog for testing
type StubCatalog struct {
	metastore.GenericCatalog
	jobs            []*datapb.ExternalCollectionRefreshJob
	tasks           []*datapb.ExternalCollectionRefreshTask
	alterSegmentErr error
	alteredSegments []*datapb.SegmentInfo

	updateErr     error
	updateActions [][]metastore.UpdateAction
}

// Update fails every write with updateErr when it is set. A write of
// segment records records them in alteredSegments and fails with
// alterSegmentErr. Otherwise it sends a single refresh job or task save to
// SaveExternalCollectionRefreshJob/Task, which tests patch, as the typed
// catalog methods were called, and records any other write (so tests can
// assert on the composite write a caller issued).
func (s *StubCatalog) Update(ctx context.Context, actions ...metastore.UpdateAction) error {
	if s.updateErr != nil {
		s.updateActions = append(s.updateActions, actions)
		return s.updateErr
	}
	if metastore.Writes(actions, metastore.SegmentType) {
		s.alteredSegments = nil
		for _, action := range actions {
			if segment, ok := action.Entry.(*datapb.SegmentInfo); ok {
				s.alteredSegments = append(s.alteredSegments, segment)
			}
		}
		return s.alterSegmentErr
	}
	if len(actions) == 1 && actions[0].Type != metastore.ActionDelete {
		switch v := actions[0].Entry.(type) {
		case *datapb.ExternalCollectionRefreshJob:
			return s.SaveExternalCollectionRefreshJob(ctx, v)
		case *datapb.ExternalCollectionRefreshTask:
			return s.SaveExternalCollectionRefreshTask(ctx, v)
		}
	}
	s.updateActions = append(s.updateActions, actions)
	return nil
}

// UpdateAtomic routes through Update; the stub has no txn limit.
func (s *StubCatalog) UpdateAtomic(ctx context.Context, actions ...metastore.UpdateAction) error {
	return s.Update(ctx, actions...)
}

// List lists refresh jobs and tasks through ListExternalCollectionRefreshJobs/
// Tasks, which tests patch; other types are empty.
func (s *StubCatalog) List(ctx context.Context, t *metastore.ModelType, _ []string, _ metastore.ListOptions) (metastore.ListResult, error) {
	var res metastore.ListResult
	switch t {
	case metastore.RefreshJobType:
		jobs, err := s.ListExternalCollectionRefreshJobs(ctx)
		if err != nil {
			return res, err
		}
		for _, job := range jobs {
			res.Values = append(res.Values, job)
		}
	case metastore.RefreshTaskType:
		tasks, err := s.ListExternalCollectionRefreshTasks(ctx)
		if err != nil {
			return res, err
		}
		for _, task := range tasks {
			res.Values = append(res.Values, task)
		}
	}
	return res, nil
}

func (s *StubCatalog) ListExternalCollectionRefreshJobs(ctx context.Context) ([]*datapb.ExternalCollectionRefreshJob, error) {
	return s.jobs, nil
}

func (s *StubCatalog) ListExternalCollectionRefreshTasks(ctx context.Context) ([]*datapb.ExternalCollectionRefreshTask, error) {
	return s.tasks, nil
}

func (s *StubCatalog) SaveExternalCollectionRefreshJob(ctx context.Context, job *datapb.ExternalCollectionRefreshJob) error {
	// Append gives the body enough instructions for mockey to patch (a bare
	// `return nil` compiles to a single ret and cannot be patched).
	s.jobs = append(s.jobs, job)
	return nil
}

func (s *StubCatalog) SaveExternalCollectionRefreshTask(ctx context.Context, task *datapb.ExternalCollectionRefreshTask) error {
	// Append gives the body enough instructions for mockey to patch (a bare
	// `return nil` compiles to a single ret and cannot be patched).
	s.tasks = append(s.tasks, task)
	return nil
}

func ExternalRefreshIndexSchema(source, spec string) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:           "external_collection",
		ExternalSource: source,
		ExternalSpec:   spec,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
		},
	}
}
