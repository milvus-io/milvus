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

package segments

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/segcorepb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type CollectionManagerSuite struct {
	suite.Suite
	cm *collectionManager
}

func (s *CollectionManagerSuite) SetupSuite() {
	paramtable.Init()
	initcore.InitLocalChunkManager("CollectionManagerSuite")
	initcore.InitMmapManager(paramtable.Get(), 1)
}

func (s *CollectionManagerSuite) SetupTest() {
	s.cm = NewCollectionManager()
	schema := mock_segcore.GenTestCollectionSchema("collection_1", schemapb.DataType_Int64, false)
	err := s.cm.PutOrRef(1, schema, mock_segcore.GenTestIndexMeta(1, schema), &querypb.LoadMetaInfo{
		LoadType: querypb.LoadType_LoadCollection,
	})
	s.Require().NoError(err)
}

func (s *CollectionManagerSuite) newSimpleRetrieveRequest(collection *Collection) *querypb.QueryRequest {
	pkField, err := typeutil.GetPrimaryFieldSchema(collection.Schema())
	s.Require().NoError(err)

	planNode := &planpb.PlanNode{
		Node: &planpb.PlanNode_Predicates{
			Predicates: &planpb.Expr{
				Expr: &planpb.Expr_TermExpr{
					TermExpr: &planpb.TermExpr{
						ColumnInfo: &planpb.ColumnInfo{
							FieldId:  pkField.GetFieldID(),
							DataType: pkField.GetDataType(),
						},
						Values: []*planpb.GenericValue{
							{
								Val: &planpb.GenericValue_Int64Val{
									Int64Val: 1,
								},
							},
						},
					},
				},
			},
		},
		OutputFieldIds: []int64{pkField.GetFieldID()},
	}
	planBytes, err := proto.Marshal(planNode)
	s.Require().NoError(err)

	return &querypb.QueryRequest{
		Req: &internalpb.RetrieveRequest{
			Base: &commonpb.MsgBase{
				MsgType: commonpb.MsgType_Retrieve,
				MsgID:   100,
			},
			CollectionID:       collection.ID(),
			SerializedExprPlan: planBytes,
			MvccTimestamp:      1000,
		},
	}
}

func (s *CollectionManagerSuite) TestPutOrRefSchemaVersions() {
	s.Run("stale_schema_version_with_larger_timestamp", func() {
		cm := NewCollectionManager()
		baseSchema := mock_segcore.GenTestCollectionSchema("collection_v7", schemapb.DataType_Int64, false)
		baseSchema.Version = 7
		err := cm.PutOrRef(10, baseSchema, mock_segcore.GenTestIndexMeta(10, baseSchema), &querypb.LoadMetaInfo{
			LoadType:        querypb.LoadType_LoadCollection,
			SchemaBarrierTs: 50,
		})
		s.Require().NoError(err)
		defer cm.Unref(10, 1)

		schemaV8 := mock_segcore.GenTestCollectionSchema("collection_v8", schemapb.DataType_Int64, false)
		schemaV8.Version = 8
		schemaV8.Fields = append(schemaV8.Fields, &schemapb.FieldSchema{
			FieldID:  common.StartOfUserFieldID + int64(len(schemaV8.Fields)),
			Name:     "field_v8",
			DataType: schemapb.DataType_Bool,
			Nullable: true,
		})

		err = cm.PutOrRef(10, schemaV8, nil, &querypb.LoadMetaInfo{SchemaBarrierTs: 8})
		s.Require().NoError(err)
		defer cm.Unref(10, 1)
		s.Equal(uint64(8), cm.Get(10).SchemaVersion())

		schemaV7 := mock_segcore.GenTestCollectionSchema("collection_v7", schemapb.DataType_Int64, false)
		schemaV7.Version = 7

		err = cm.PutOrRef(10, schemaV7, nil, &querypb.LoadMetaInfo{SchemaBarrierTs: 200})
		s.Require().NoError(err)
		defer cm.Unref(10, 1)

		updatedSchema, updatedVersion := cm.Get(10).SchemaAndVersion()
		s.Equal(uint64(8), updatedVersion)
		s.Same(schemaV8, updatedSchema)
	})

	s.Run("same_schema_version_with_newer_barrier_updates_properties", func() {
		cm := NewCollectionManager()
		baseSchema := mock_segcore.GenTestCollectionSchema("collection_v0", schemapb.DataType_Int64, false)
		err := cm.PutOrRef(10, baseSchema, mock_segcore.GenTestIndexMeta(10, baseSchema), &querypb.LoadMetaInfo{
			LoadType:        querypb.LoadType_LoadCollection,
			SchemaBarrierTs: 50,
		})
		s.Require().NoError(err)
		defer cm.Unref(10, 1)

		updatedSchema := mock_segcore.GenTestCollectionSchema("collection_v0", schemapb.DataType_Int64, false)
		updatedSchema.Version = baseSchema.GetVersion()
		updatedSchema.Properties = []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLFieldKey, Value: "int64Field"},
		}

		err = cm.PutOrRef(10, updatedSchema, nil, &querypb.LoadMetaInfo{SchemaBarrierTs: 100})
		s.Require().NoError(err)
		defer cm.Unref(10, 1)

		schema, version := cm.Get(10).SchemaAndVersion()
		s.Equal(uint64(0), version)
		s.Same(updatedSchema, schema)
		s.Equal("int64Field", common.CloneKeyValuePairs(schema.GetProperties()).ToMap()[common.CollectionTTLFieldKey])
	})

	s.Run("higher_schema_version_after_high_barrier_refresh_uses_monotonic_segcore_schema_version", func() {
		cm := NewCollectionManager()
		baseSchema := mock_segcore.GenTestCollectionSchema("collection_v0", schemapb.DataType_Int64, false)
		err := cm.PutOrRef(10, baseSchema, mock_segcore.GenTestIndexMeta(10, baseSchema), &querypb.LoadMetaInfo{
			LoadType:        querypb.LoadType_LoadCollection,
			SchemaBarrierTs: 100,
		})
		s.Require().NoError(err)
		defer cm.Unref(10, 1)

		schemaV1 := mock_segcore.GenTestCollectionSchema("collection_v1", schemapb.DataType_Int64, false)
		schemaV1.Version = 1
		plan, shouldUpdate := prepareCollectionSchemaUpdate(cm.Get(10), uint64(schemaV1.GetVersion()), 80)
		s.True(shouldUpdate)
		s.Equal(uint64(1), plan.logicalSchemaVersion)
		s.Equal(uint64(100), plan.schemaBarrierTs)
		s.Equal(uint64(101), plan.segcoreSchemaVersion)

		cm.Get(10).setSchema(schemaV1, plan.logicalSchemaVersion, plan.schemaBarrierTs, plan.segcoreSchemaVersion)
		schemaV2 := mock_segcore.GenTestCollectionSchema("collection_v2", schemapb.DataType_Int64, false)
		schemaV2.Version = 2
		plan, shouldUpdate = prepareCollectionSchemaUpdate(cm.Get(10), uint64(schemaV2.GetVersion()), 80)
		s.True(shouldUpdate)
		s.Equal(uint64(2), plan.logicalSchemaVersion)
		s.Equal(uint64(100), plan.schemaBarrierTs)
		s.Equal(uint64(102), plan.segcoreSchemaVersion)
	})
}

func (s *CollectionManagerSuite) TestSchemaAndVersionSnapshot() {
	coll := s.cm.Get(1)
	schema := mock_segcore.GenTestCollectionSchema("collection_0", schemapb.DataType_Int64, false)
	coll.setSchema(schema, 0, 0, initialSegcoreSchemaVersion(0, 0))

	var wg sync.WaitGroup
	stop := make(chan struct{})
	errCh := make(chan string, 1)

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}

			schema, version := coll.SchemaAndVersion()
			if schema.GetName() != fmt.Sprintf("collection_%d", version) {
				select {
				case errCh <- fmt.Sprintf("schema %s does not match version %d", schema.GetName(), version):
				default:
				}
				return
			}
		}
	}()

	for i := 1; i <= 1000; i++ {
		schema := mock_segcore.GenTestCollectionSchema(fmt.Sprintf("collection_%d", i), schemapb.DataType_Int64, false)
		coll.setSchema(schema, uint64(i), uint64(i), initialSegcoreSchemaVersion(uint64(i), uint64(i)))
	}
	close(stop)
	wg.Wait()

	select {
	case msg := <-errCh:
		s.Fail(msg)
	default:
	}

	schema, version := coll.SchemaAndVersion()
	s.Equal(uint64(1000), version)
	s.Equal("collection_1000", schema.GetName())
}

func (s *CollectionManagerSuite) TestNewMilvusTableCollectionKeepsUserSchema() {
	schema := milvusTableCollectionSchema(false)
	collection, err := NewCollection(10, schema, nil, &querypb.LoadMetaInfo{
		LoadType: querypb.LoadType_LoadCollection,
	})
	s.Require().NoError(err)
	defer DeleteCollection(collection)

	s.Equal("id", collection.Schema().GetFields()[0].GetExternalField())
	s.Equal("embedding", collection.Schema().GetFields()[1].GetExternalField())
	s.Equal("id", collection.GetCCollection().Schema().GetFields()[0].GetExternalField())
	s.Equal("embedding", collection.GetCCollection().Schema().GetFields()[1].GetExternalField())
}

func (s *CollectionManagerSuite) TestPutOrRefUpdateIndexMeta() {
	// Verify initial collection has IndexMeta set from SetupTest.
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)
	s.Require().NotNil(coll.GetCCollection().IndexMeta())

	// Add a new vector field to simulate schema evolution.
	schema := mock_segcore.GenTestCollectionSchema("collection_1", schemapb.DataType_Int64, false)
	schema.Version = 2
	newVecFieldID := int64(200)
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		FieldID:  newVecFieldID,
		Name:     "new_float_vector",
		DataType: schemapb.DataType_FloatVector,
		Nullable: true,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: "dim", Value: "128"},
		},
	})

	// Build IndexMeta from the updated schema (should include the new field).
	newIndexMeta := mock_segcore.GenTestIndexMeta(1, schema)
	hasNewField := false
	for _, meta := range newIndexMeta.GetIndexMetas() {
		if meta.GetFieldID() == newVecFieldID {
			hasNewField = true
			break
		}
	}
	s.Require().True(hasNewField, "precondition: new IndexMeta should contain field %d", newVecFieldID)

	// PutOrRef on an existing collection should update its IndexMeta.
	err := s.cm.PutOrRef(1, schema, newIndexMeta, &querypb.LoadMetaInfo{
		LoadType:        querypb.LoadType_LoadCollection,
		SchemaBarrierTs: 100,
	})
	s.Require().NoError(err)
	defer s.cm.Unref(1, 1)

	updatedCollection := s.cm.Get(1)
	updatedSchema, updatedVersion := updatedCollection.SchemaAndVersion()
	s.Equal(uint64(2), updatedVersion)
	s.Len(updatedSchema.GetFields(), len(schema.GetFields()))

	// Verify IndexMeta now contains the new field.
	updatedIndexMeta := updatedCollection.GetCCollection().IndexMeta()
	found := false
	for _, meta := range updatedIndexMeta.GetIndexMetas() {
		if meta.GetFieldID() == newVecFieldID {
			found = true
			break
		}
	}
	s.True(found,
		"PutOrRef should update IndexMeta for existing collections; field %d is missing",
		newVecFieldID)
}

func (s *CollectionManagerSuite) TestCollectionUpdateIndexMeta() {
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)

	indexMeta := proto.Clone(coll.GetCCollection().IndexMeta()).(*segcorepb.CollectionIndexMeta)
	indexMeta.MaxIndexRowCount++

	s.Require().NoError(coll.UpdateIndexMeta(indexMeta))
	s.True(proto.Equal(indexMeta, coll.GetCCollection().IndexMeta()))
}

func (s *CollectionManagerSuite) TestCollectionUpdateIndexMetaUnchangedBypassesSchemaTransition() {
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)
	indexMeta := proto.Clone(coll.GetCCollection().IndexMeta()).(*segcorepb.CollectionIndexMeta)

	releaseReader := holdSchemaTransitionReader(s.T(), coll)
	defer releaseReader()

	done := make(chan error, 1)
	go func() {
		done <- coll.UpdateIndexMeta(indexMeta)
	}()

	select {
	case err := <-done:
		s.Require().NoError(err)
	case <-time.After(time.Second):
		s.T().Fatal("unchanged index meta waited for the schema transition lock")
	}
}

func (s *CollectionManagerSuite) TestCollectionUpdateIndexMetaChangeWaitsForSchemaTransition() {
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)
	indexMeta := proto.Clone(coll.GetCCollection().IndexMeta()).(*segcorepb.CollectionIndexMeta)
	indexMeta.MaxIndexRowCount++

	releaseReader := holdSchemaTransitionReader(s.T(), coll)
	defer releaseReader()

	done := make(chan error, 1)
	go func() {
		done <- coll.UpdateIndexMeta(indexMeta)
	}()
	waitForSchemaTransitionWriter(s.T(), coll)

	select {
	case err := <-done:
		s.Require().NoError(err)
		s.T().Fatal("changed index meta bypassed the schema transition lock")
	default:
	}

	releaseReader()
	s.Require().NoError(<-done)
}

func (s *CollectionManagerSuite) TestCollectionConcurrentIndexMetaChangeUpdatesNativeOnce() {
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)
	indexMeta := proto.Clone(coll.GetCCollection().IndexMeta()).(*segcorepb.CollectionIndexMeta)
	indexMeta.MaxIndexRowCount++

	var calls atomic.Int32
	var origin func(*segcore.CCollection, *segcorepb.CollectionIndexMeta) error
	patch := mockey.Mock((*segcore.CCollection).UpdateIndexMeta).
		To(func(collection *segcore.CCollection, meta *segcorepb.CollectionIndexMeta) error {
			calls.Add(1)
			return origin(collection, meta)
		}).
		Origin(&origin).
		Build()
	s.T().Cleanup(func() {
		patch.UnPatch()
	})

	const concurrency = 10
	start := make(chan struct{})
	errs := make(chan error, concurrency)
	var wg sync.WaitGroup
	wg.Add(concurrency)
	for range concurrency {
		go func() {
			defer wg.Done()
			<-start
			errs <- coll.UpdateIndexMeta(indexMeta)
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		s.Require().NoError(err)
	}
	s.Equal(int32(1), calls.Load())
}

func (s *CollectionManagerSuite) TestPutOrRefUpdateIndexMetaWaitsForCollectionNativeLock() {
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)

	schema := proto.Clone(coll.Schema()).(*schemapb.CollectionSchema)
	indexMeta := proto.Clone(coll.GetCCollection().IndexMeta()).(*segcorepb.CollectionIndexMeta)
	indexMeta.MaxIndexRowCount++

	coll.mu.Lock()
	done := make(chan error, 1)
	go func() {
		done <- s.cm.PutOrRef(1, schema, indexMeta, &querypb.LoadMetaInfo{
			LoadType: querypb.LoadType_LoadCollection,
		})
	}()

	select {
	case err := <-done:
		coll.mu.Unlock()
		s.Require().NoError(err)
		s.FailNow("PutOrRef updated index meta while collection native lock was held")
	case <-time.After(50 * time.Millisecond):
	}

	coll.mu.Unlock()
	s.Require().NoError(<-done)
	s.cm.Unref(1, 1)
}

func (s *CollectionManagerSuite) TestApplyLoadUpdate_NoOpFastPathBypassesWriteLocks() {
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)

	schema := proto.Clone(coll.Schema()).(*schemapb.CollectionSchema)
	indexMeta := proto.Clone(coll.GetCCollection().IndexMeta()).(*segcorepb.CollectionIndexMeta)
	loadMeta := &querypb.LoadMetaInfo{LoadType: querypb.LoadType_LoadCollection}

	for _, tc := range []struct {
		name string
		meta *segcorepb.CollectionIndexMeta
	}{
		{name: "unchanged_index_meta", meta: indexMeta},
		{name: "nil_index_meta", meta: nil},
	} {
		s.Run(tc.name, func() {
			// Arrange: hold both schemaTransitionMu.RLock and mu.RLock to simulate concurrent readers/CreateCSegment.
			releaseTransition := holdSchemaTransitionReader(s.T(), coll)
			defer releaseTransition()
			coll.mu.RLock()
			defer coll.mu.RUnlock()

			beforeRefs := coll.refCount.Load()

			// Act: no-op PutOrRef must complete without waiting on either write lock.
			done := make(chan error, 1)
			go func() {
				done <- s.cm.PutOrRef(1, schema, tc.meta, loadMeta)
			}()

			// Assert: completes promptly and does not block subsequent RLock callers.
			select {
			case err := <-done:
				s.Require().NoError(err)
			case <-time.After(time.Second):
				s.T().Fatal("no-op PutOrRef blocked on schemaTransitionMu or collection mu write lock")
			}
			s.True(coll.mu.TryRLock(), "no-op PutOrRef must not queue a writer on collection mu")
			coll.mu.RUnlock()
			s.Equal(beforeRefs+1, coll.refCount.Load())
			s.cm.Unref(1, 1)
		})
	}
}

func (s *CollectionManagerSuite) TestApplyLoadUpdate_ReleasedCollectionWithIndexMetaReturnsError() {
	// Arrange
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)
	schema := proto.Clone(coll.Schema()).(*schemapb.CollectionSchema)
	indexMeta := proto.Clone(coll.GetCCollection().IndexMeta()).(*segcorepb.CollectionIndexMeta)
	beforeRefs := coll.refCount.Load()
	DeleteCollection(coll)

	// Act
	_, updated, err := coll.applyLoadUpdate(schema, indexMeta, coll.SchemaVersion(), 0)

	// Assert
	s.Error(err)
	s.False(updated)
	s.Equal(beforeRefs, coll.refCount.Load())
}

func (s *CollectionManagerSuite) TestCreateCSegment_PreparesOutsideCollectionLock() {
	// Arrange
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)

	prepareStarted := make(chan struct{})
	releasePrepare := make(chan struct{})
	var (
		capturedLoadFields []int64
		capturedFieldHints []int64
		capturedScope      bool
		closeCalls         atomic.Int32
		createSawPrepared  atomic.Bool
	)

	var originPrepare func(context.Context, *segcore.CreateCSegmentRequest, *schemapb.CollectionSchema) (*segcore.PreparedSegmentCreate, error)
	preparePatch := mockey.Mock(segcore.PrepareSegmentCreate).
		Origin(&originPrepare).
		To(func(ctx context.Context, req *segcore.CreateCSegmentRequest, schema *schemapb.CollectionSchema) (*segcore.PreparedSegmentCreate, error) {
			capturedLoadFields = append([]int64(nil), req.LoadFields...)
			capturedFieldHints = append([]int64(nil), req.FieldHints...)
			capturedScope = req.ExplicitLoadScope
			close(prepareStarted)
			<-releasePrepare
			return originPrepare(ctx, req, schema)
		}).Build()
	defer preparePatch.UnPatch()

	var originClose func(*segcore.PreparedSegmentCreate)
	closePatch := mockey.Mock((*segcore.PreparedSegmentCreate).Close).
		Origin(&originClose).
		To(func(p *segcore.PreparedSegmentCreate) {
			closeCalls.Add(1)
			originClose(p)
		}).Build()
	defer closePatch.UnPatch()

	var originCreate func(context.Context, *segcore.CreateCSegmentRequest) (segcore.CSegment, error)
	createPatch := mockey.Mock(segcore.CreateCSegmentWithContext).
		Origin(&originCreate).
		To(func(ctx context.Context, req *segcore.CreateCSegmentRequest) (segcore.CSegment, error) {
			createSawPrepared.Store(req.Prepared != nil)
			return originCreate(ctx, req)
		}).Build()
	defer createPatch.UnPatch()

	req := &segcore.CreateCSegmentRequest{
		SegmentID:   42,
		SegmentType: SegmentTypeSealed,
		LoadInfo: &querypb.SegmentLoadInfo{
			SegmentID:    42,
			CollectionID: coll.ID(),
			PartitionID:  1,
			NumOfRows:    10,
		},
	}

	// Act
	type createResult struct {
		seg segcore.CSegment
		err error
	}
	done := make(chan createResult, 1)
	go func() {
		seg, err := coll.CreateCSegment(s.T().Context(), req)
		done <- createResult{seg: seg, err: err}
	}()

	select {
	case <-prepareStarted:
	case <-time.After(time.Second):
		s.T().Fatal("PrepareSegmentCreate was not called")
	}

	// Assert: collection write lock is acquirable while PrepareSegmentCreate is blocked.
	if s.True(coll.mu.TryLock(), "CreateCSegment held collection mu.RLock during PrepareSegmentCreate") {
		coll.mu.Unlock()
	}

	close(releasePrepare)
	res := <-done
	s.Require().NoError(res.err)
	s.Require().NotNil(res.seg)
	defer res.seg.Release()

	s.True(createSawPrepared.Load())
	s.Nil(req.Prepared, "caller request must not retain closed prepared state")
	s.Equal(int32(1), closeCalls.Load())
	s.ElementsMatch(coll.loadFields.Collect(), capturedLoadFields)
	s.Equal(coll.fieldHints, capturedFieldHints)
	s.False(capturedScope)
}

func (s *CollectionManagerSuite) TestCreateCSegment_BorrowedFieldHints() {
	// Arrange
	coll := s.cm.Get(1)
	fields := []int64{100, 101, 106}
	for _, tc := range []struct {
		name          string
		preparedHints []int64
		viewHints     []int64
		wantErr       error
	}{
		{name: "different_subset", preparedHints: []int64{100}, viewHints: []int64{101}, wantErr: merr.ErrServiceInternal},
		{name: "duplicate_masks_missing_field", preparedHints: []int64{100, 101}, viewHints: []int64{100, 100}, wantErr: merr.ErrServiceInternal},
		{name: "reordered_and_repeated", preparedHints: []int64{100, 101}, viewHints: []int64{101, 100, 101}},
		{name: "empty", preparedHints: []int64{}, viewHints: nil},
	} {
		s.Run(tc.name, func() {
			ctx := s.T().Context()
			view := coll.WithLoadScope(nil, fields, tc.viewHints)
			req := &segcore.CreateCSegmentRequest{
				SegmentID:   46,
				SegmentType: SegmentTypeSealed,
				LoadInfo:    &querypb.SegmentLoadInfo{SegmentID: 46, CollectionID: coll.ID(), NumOfRows: 10},
				FieldHints:  tc.preparedHints,
			}
			prepared, err := segcore.PrepareSegmentCreate(ctx, req, coll.GetCCollection().Schema())
			s.Require().NoError(err)
			defer prepared.Close()
			req.Prepared = prepared
			closePatch := mockey.Mock((*segcore.PreparedSegmentCreate).Close).Return().Build()
			defer closePatch.UnPatch()
			createPatch := mockey.Mock(segcore.CreateCSegmentWithContext).To(func(_ context.Context, got *segcore.CreateCSegmentRequest) (segcore.CSegment, error) {
				s.Same(prepared, got.Prepared)
				s.ElementsMatch(fields, got.LoadFields)
				s.Equal(tc.viewHints, got.FieldHints)
				return nil, nil
			}).Build()
			defer createPatch.UnPatch()

			// Act
			_, err = view.CreateCSegment(ctx, req)

			// Assert
			s.Zero(closePatch.Times(), "the caller owns the borrowed state")
			if tc.wantErr != nil {
				s.ErrorIs(err, tc.wantErr)
				s.Zero(createPatch.Times())
				return
			}
			s.NoError(err)
			s.Equal(1, createPatch.Times())
		})
	}
}

func (s *CollectionManagerSuite) TestCreateCSegment_PrepareErrorOutsideCollectionLock() {
	// Arrange
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)
	appliedSchema := coll.GetCCollection().Schema()
	wantErr := errors.New("manifest prepare failed")
	patch := mockey.Mock(segcore.PrepareSegmentCreate).To(func(_ context.Context, _ *segcore.CreateCSegmentRequest, schema *schemapb.CollectionSchema) (*segcore.PreparedSegmentCreate, error) {
		s.Same(appliedSchema, schema)
		s.Require().True(coll.mu.TryLock(), "preparation must run outside the collection lock")
		coll.mu.Unlock()
		return nil, wantErr
	}).Build()
	defer patch.UnPatch()

	// Act
	seg, err := coll.CreateCSegment(s.T().Context(), &segcore.CreateCSegmentRequest{
		SegmentID:   43,
		SegmentType: SegmentTypeSealed,
		LoadInfo:    &querypb.SegmentLoadInfo{SegmentID: 43},
	})

	// Assert
	s.ErrorIs(err, wantErr)
	s.Nil(seg)
}

func (s *CollectionManagerSuite) TestCreateCSegment_ReleasedCollectionSkipsPrepare() {
	// Arrange
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)
	DeleteCollection(coll)
	preparePatch := mockey.Mock(segcore.PrepareSegmentCreate).Return(nil, errors.New("unexpected manifest read")).Build()
	defer preparePatch.UnPatch()

	// Act
	seg, err := coll.CreateCSegment(s.T().Context(), &segcore.CreateCSegmentRequest{
		SegmentID:   45,
		SegmentType: SegmentTypeSealed,
		LoadInfo:    &querypb.SegmentLoadInfo{SegmentID: 45},
	})

	// Assert
	s.ErrorIs(err, merr.ErrServiceInternal)
	s.ErrorContains(err, "create segment on released collection")
	s.Nil(seg)
	s.Zero(preparePatch.Times())
}

func (s *CollectionManagerSuite) TestCreateCSegment_ReleaseDuringPrepareClosesPrepared() {
	// Arrange
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)
	preparePatch := mockey.Mock(segcore.PrepareSegmentCreate).To(func(context.Context, *segcore.CreateCSegmentRequest, *schemapb.CollectionSchema) (*segcore.PreparedSegmentCreate, error) {
		s.Require().True(coll.mu.TryLock(), "release must be able to acquire the collection lock")
		coll.mu.Unlock()
		DeleteCollection(coll)
		return &segcore.PreparedSegmentCreate{}, nil
	}).Build()
	defer preparePatch.UnPatch()
	closePatch := mockey.Mock((*segcore.PreparedSegmentCreate).Close).Return().Build()
	defer closePatch.UnPatch()
	createPatch := mockey.Mock(segcore.CreateCSegmentWithContext).Return(nil, nil).Build()
	defer createPatch.UnPatch()

	// Act
	seg, err := coll.CreateCSegment(s.T().Context(), &segcore.CreateCSegmentRequest{
		SegmentID:   44,
		SegmentType: SegmentTypeSealed,
		LoadInfo:    &querypb.SegmentLoadInfo{SegmentID: 44},
	})

	// Assert
	s.ErrorIs(err, merr.ErrServiceInternal)
	s.ErrorContains(err, "create segment on released collection")
	s.Nil(seg)
	s.Zero(createPatch.Times())
	s.Equal(1, closePatch.Times())
}

func holdSchemaTransitionReader(t *testing.T, collection *Collection) func() {
	t.Helper()
	collection.schemaTransitionMu.RLock()
	return sync.OnceFunc(collection.schemaTransitionMu.RUnlock)
}

func waitForSchemaTransitionWriter(t *testing.T, collection *Collection) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()

	for {
		if !collection.schemaTransitionMu.TryRLock() {
			return
		}
		collection.schemaTransitionMu.RUnlock()

		select {
		case <-deadline.C:
			t.Fatal("schema writer did not queue behind the insert transition reader")
		default:
			runtime.Gosched()
		}
	}
}

func mockNativeSchemaUpdate(t *testing.T) <-chan struct{} {
	t.Helper()
	entered := make(chan struct{})
	var once sync.Once
	var origin func(*segcore.CCollection, *schemapb.CollectionSchema, uint64) error
	mock := mockey.Mock((*segcore.CCollection).UpdateSchema).To(func(c *segcore.CCollection, schema *schemapb.CollectionSchema, version uint64) error {
		once.Do(func() {
			close(entered)
		})
		return origin(c, schema, version)
	}).Origin(&origin).Build()
	t.Cleanup(func() {
		mock.UnPatch()
	})
	return entered
}

func (s *CollectionManagerSuite) assertNativeSchemaUpdateWaitsForTransitionReader(collection *Collection, update func() error) {
	releaseReader := holdSchemaTransitionReader(s.T(), collection)
	defer releaseReader()

	nativeEntered := mockNativeSchemaUpdate(s.T())
	updateDone := make(chan error, 1)
	go func() {
		updateDone <- update()
	}()

	waitForSchemaTransitionWriter(s.T(), collection)

	select {
	case <-nativeEntered:
		s.T().Fatal("native schema update entered while an insert transition reader was held")
	default:
	}

	releaseReader()
	select {
	case <-nativeEntered:
	case <-time.After(5 * time.Second):
		s.T().Fatal("native schema update did not continue after the transition reader was released")
	}
	s.Require().NoError(<-updateDone)
}

func (s *CollectionManagerSuite) TestSchemaUpdateWaitsForTransitionReader() {
	s.Run("PutOrRef", func() {
		coll := s.cm.Get(1)
		s.Require().NotNil(coll)

		schema := proto.Clone(coll.Schema()).(*schemapb.CollectionSchema)
		schema.Version++
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			FieldID:  581,
			Name:     "schema_transition_put_or_ref",
			DataType: schemapb.DataType_Bool,
			Nullable: true,
		})

		s.assertNativeSchemaUpdateWaitsForTransitionReader(coll, func() error {
			return s.cm.PutOrRef(coll.ID(), schema, nil, &querypb.LoadMetaInfo{
				CollectionID:    coll.ID(),
				LoadType:        querypb.LoadType_LoadCollection,
				SchemaBarrierTs: 2,
			})
		})
		s.cm.Unref(coll.ID(), 1)
	})
}

func (s *CollectionManagerSuite) TestSchemaUpdateDoesNotBlockUnrelatedCollectionGet() {
	otherSchema := mock_segcore.GenTestCollectionSchema("other_collection", schemapb.DataType_Int64, false)
	s.Require().NoError(s.cm.PutOrRef(2, otherSchema, nil, &querypb.LoadMetaInfo{
		CollectionID: 2,
		LoadType:     querypb.LoadType_LoadCollection,
	}))
	defer s.cm.Unref(2, 1)

	coll := s.cm.Get(1)
	schema := proto.Clone(coll.Schema()).(*schemapb.CollectionSchema)
	schema.Version++

	releaseReader := holdSchemaTransitionReader(s.T(), coll)
	defer releaseReader()
	updateDone := make(chan error, 1)
	go func() {
		updateDone <- s.cm.PutOrRef(coll.ID(), schema, nil, &querypb.LoadMetaInfo{SchemaBarrierTs: 1})
	}()

	waitForSchemaTransitionWriter(s.T(), coll)

	getDone := make(chan *Collection, 1)
	go func() {
		getDone <- s.cm.Get(2)
	}()
	select {
	case other := <-getDone:
		s.Require().NotNil(other)
	case <-time.After(5 * time.Second):
		s.T().Fatal("schema update on one collection blocked Get on another collection")
	}

	releaseReader()
	s.Require().NoError(<-updateDone)
	s.cm.Unref(coll.ID(), 1)
}

func (s *CollectionManagerSuite) TestCollectionNativeWrapperMethods() {
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)

	searchReqPB, err := mock_segcore.GenQueryRequest(coll.GetCCollection(), nil, 1, 1, coll.ID())
	s.Require().NoError(err)
	searchReq, err := coll.NewSearchRequest(searchReqPB, searchReqPB.GetReq().GetPlaceholderGroup())
	s.Require().NoError(err)
	searchReq.Delete()

	retrievePlan, err := coll.NewRetrievePlan(s.newSimpleRetrieveRequest(coll))
	s.Require().NoError(err)
	retrievePlan.Delete()

	csegment, err := coll.CreateCSegment(s.T().Context(), &segcore.CreateCSegmentRequest{
		SegmentID:   1,
		SegmentType: SegmentTypeSealed,
	})
	s.Require().NoError(err)
	releaser, ok := csegment.(interface{ Release() })
	s.Require().True(ok)
	releaser.Release()

	s.NoError(coll.updateIndexMeta(nil))
}

func (s *CollectionManagerSuite) TestCollectionNativeWrapperMethodsReleased() {
	coll := s.cm.Get(1)
	s.Require().NotNil(coll)

	searchReqPB, err := mock_segcore.GenQueryRequest(coll.GetCCollection(), nil, 1, 1, coll.ID())
	s.Require().NoError(err)
	retrieveReq := s.newSimpleRetrieveRequest(coll)
	indexMeta := mock_segcore.GenTestIndexMeta(1, coll.Schema())

	DeleteCollection(coll)

	_, err = coll.NewSearchRequest(searchReqPB, searchReqPB.GetReq().GetPlaceholderGroup())
	s.Error(err)
	_, err = coll.NewRetrievePlan(retrieveReq)
	s.Error(err)
	_, err = coll.CreateCSegment(s.T().Context(), &segcore.CreateCSegmentRequest{
		SegmentID:   1,
		SegmentType: SegmentTypeSealed,
	})
	s.Error(err)
	s.Error(coll.updateIndexMeta(indexMeta))
	s.Error(coll.updateSchema(coll.Schema(), 1))
}

func (s *CollectionManagerSuite) TestPutOrRefKeepsFreshCollectionInSchemaVersionDomain() {
	cm := NewCollectionManager()
	initialSchema := mock_segcore.GenTestCollectionSchema("collection_v0", schemapb.DataType_Int64, false)
	err := cm.PutOrRef(10, initialSchema, mock_segcore.GenTestIndexMeta(10, initialSchema), &querypb.LoadMetaInfo{
		LoadType:        querypb.LoadType_LoadCollection,
		SchemaBarrierTs: 100,
	})
	s.Require().NoError(err)
	defer cm.Unref(10, 1)

	_, version := cm.Get(10).SchemaAndVersion()
	s.Equal(uint64(0), version)

	updatedSchema := mock_segcore.GenTestCollectionSchema("collection_v1", schemapb.DataType_Int64, false)
	updatedSchema.Version = 1
	err = cm.PutOrRef(10, updatedSchema, nil, &querypb.LoadMetaInfo{SchemaBarrierTs: 200})
	defer cm.Unref(10, 1)
	s.Require().NoError(err)

	schema, version := cm.Get(10).SchemaAndVersion()
	s.Equal(uint64(1), version)
	s.Same(updatedSchema, schema)
}

func (s *CollectionManagerSuite) TestLoadMetaSchemaVersionCompatibility() {
	s.Run("use_schema_version_when_schema_is_present", func() {
		schema := mock_segcore.GenTestCollectionSchema("collection_v7", schemapb.DataType_Int64, false)
		schema.Version = 7
		loadMeta := &querypb.LoadMetaInfo{
			SchemaBarrierTs: 100,
		}

		s.Equal(uint64(7), getLoadMetaSchemaVersion(schema, loadMeta))
	})

	s.Run("keep_zero_schema_version_for_new_collection", func() {
		schema := mock_segcore.GenTestCollectionSchema("collection_v0", schemapb.DataType_Int64, false)
		loadMeta := &querypb.LoadMetaInfo{
			SchemaBarrierTs: 100,
		}

		s.Equal(uint64(0), getLoadMetaSchemaVersion(schema, loadMeta))
	})

	s.Run("fallback_to_legacy_barrier_without_schema", func() {
		loadMeta := &querypb.LoadMetaInfo{
			SchemaBarrierTs: 100,
		}

		s.Equal(uint64(100), getLoadMetaSchemaVersion(nil, loadMeta))
	})
}

func (s *CollectionManagerSuite) TestGetIndexType() {
	collection := s.cm.Get(1)
	s.Require().NotNil(collection)
	s.Require().NotEmpty(collection.GetCCollection().IndexMeta().GetIndexMetas())

	indexMeta := collection.GetCCollection().IndexMeta().GetIndexMetas()[0]
	s.Equal(mock_segcore.IndexFaissIVFFlat, collection.GetIndexType(indexMeta.GetFieldID()))
	s.Empty(collection.GetIndexType(-1))
}

func (s *CollectionManagerSuite) TestGpuIndexFlagWithCagraAdaptForCPU() {
	schema := mock_segcore.GenTestCollectionSchema("collection_cagra", schemapb.DataType_Int64, false)
	vectorFieldID := int64(0)
	for _, field := range schema.GetFields() {
		if field.GetDataType() == schemapb.DataType_FloatVector {
			vectorFieldID = field.GetFieldID()
			break
		}
	}
	s.Require().NotZero(vectorFieldID)

	tests := []struct {
		name       string
		indexType  string
		adaptValue string
		expected   bool
	}{
		{
			name:       "GPU_CAGRA adapt for CPU",
			indexType:  "GPU_CAGRA",
			adaptValue: "true",
			expected:   false,
		},
		{
			name:       "GPU_CUVS_CAGRA adapt for CPU",
			indexType:  "GPU_CUVS_CAGRA",
			adaptValue: "1",
			expected:   false,
		},
		{
			name:      "GPU_CAGRA without adapt for CPU",
			indexType: "GPU_CAGRA",
			expected:  true,
		},
		{
			name:       "other GPU index",
			indexType:  "GPU_IVF_FLAT",
			adaptValue: "true",
			expected:   true,
		},
	}

	for _, test := range tests {
		s.Run(test.name, func() {
			indexParams := []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: test.indexType},
				{Key: common.MetricTypeKey, Value: "L2"},
			}
			if test.adaptValue != "" {
				indexParams = append(indexParams, &commonpb.KeyValuePair{Key: "adapt_for_cpu", Value: test.adaptValue})
			}
			indexMeta := &segcorepb.CollectionIndexMeta{
				MaxIndexRowCount: 1,
				IndexMetas: []*segcorepb.FieldIndexMeta{
					{
						FieldID:     vectorFieldID,
						IndexName:   test.indexType,
						IndexParams: indexParams,
					},
				},
			}

			collection, err := NewCollection(10, schema, indexMeta, &querypb.LoadMetaInfo{
				LoadType: querypb.LoadType_LoadCollection,
			})
			s.Require().NoError(err)
			defer DeleteCollection(collection)
			s.Equal(test.expected, collection.IsGpuIndex())
		})
	}

	s.Run("GPU_CAGRA adapt for CPU from load config", func() {
		params := paramtable.Get()
		oldEnable := params.KnowhereConfig.Enable.GetValue()
		adaptKey := params.KnowhereConfig.IndexParam.KeyPrefix + "GPU_CAGRA.load.adapt_for_cpu"
		oldAdaptValue := params.GetWithDefault(adaptKey, "")
		defer params.Save(params.KnowhereConfig.Enable.Key, oldEnable)
		defer func() {
			if oldAdaptValue == "" {
				params.Remove(adaptKey)
				return
			}
			params.Save(adaptKey, oldAdaptValue)
		}()

		params.Save(params.KnowhereConfig.Enable.Key, "true")
		params.Save(adaptKey, "true")

		indexMeta := &segcorepb.CollectionIndexMeta{
			MaxIndexRowCount: 1,
			IndexMetas: []*segcorepb.FieldIndexMeta{
				{
					FieldID:   vectorFieldID,
					IndexName: "GPU_CAGRA",
					IndexParams: []*commonpb.KeyValuePair{
						{Key: common.IndexTypeKey, Value: "GPU_CAGRA"},
						{Key: common.MetricTypeKey, Value: "L2"},
					},
				},
			},
		}

		collection, err := NewCollection(10, schema, indexMeta, &querypb.LoadMetaInfo{
			LoadType: querypb.LoadType_LoadCollection,
		})
		s.Require().NoError(err)
		defer DeleteCollection(collection)
		s.False(collection.IsGpuIndex())
	})
}

func milvusTableCollectionSchema(withVirtualPK bool) *schemapb.CollectionSchema {
	fields := []*schemapb.FieldSchema{
		{
			FieldID:       100,
			Name:          "target_id",
			DataType:      schemapb.DataType_Int64,
			IsPrimaryKey:  !withVirtualPK,
			ExternalField: "id",
		},
		{
			FieldID:       101,
			Name:          "target_vector",
			DataType:      schemapb.DataType_FloatVector,
			ExternalField: "embedding",
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "4"},
			},
		},
	}
	if withVirtualPK {
		fields = append(fields, &schemapb.FieldSchema{
			FieldID:      102,
			Name:         common.VirtualPKFieldName,
			DataType:     schemapb.DataType_Int64,
			IsPrimaryKey: true,
			AutoID:       true,
		})
	}
	return &schemapb.CollectionSchema{
		Name:         "milvus_table_collection",
		ExternalSpec: `{"format":"milvus-table"}`,
		Fields:       fields,
	}
}

func (s *CollectionManagerSuite) TestRef() {
	s.Run("ref_existing_collection", func() {
		ok := s.cm.Ref(1, 1)
		s.True(ok)
	})

	s.Run("ref_non_existing_collection", func() {
		ok := s.cm.Ref(9999, 1)
		s.False(ok)
	})
}

func TestCollectionRefRefreshesCipherContext(t *testing.T) {
	paramtable.Init()
	mockey.PatchConvey("a reused QueryView runtime keeps its reference even if refresh fails", t, func() {
		const id = int64(991908)
		schema := mock_segcore.GenTestCollectionSchema("encrypted", schemapb.DataType_Int64, false)
		schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "19"}}
		manager := NewQueryViewCollectionManager()
		lookup := mockey.Mock(hookutil.GetCollectionPluginContext).Return(nil, merr.ErrServiceUnavailable).Build()
		register := mockey.Mock(segcore.PutOrRefPluginContext).Return(nil).Build()
		unref := mockey.Mock(segcore.UnRefPluginContext).Return(nil).Build()

		require.ErrorIs(t, manager.PutOrRef(id, schema, nil, nil), merr.ErrServiceUnavailable)
		require.Nil(t, manager.Get(id))
		lookup.Return(&indexcgopb.StoragePluginContext{EncryptionKey: "K1"}, nil)
		require.NoError(t, manager.PutOrRef(id, schema, nil, nil))
		require.Equal(t, 1, register.Times(), "creation already supplied the keyset")
		require.True(t, manager.Ref(id, 1))
		require.Equal(t, 2, register.Times(), "reusing a runtime must refresh its keyset")

		lookup.Return(nil, merr.ErrServiceUnavailable)
		logged := mockey.Mock(mlog.Error).To(func(_ context.Context, _ string, fields ...mlog.Field) {
			require.Contains(t, fields, mlog.FieldCollectionID(id))
			require.Contains(t, fields, mlog.Err(merr.ErrServiceUnavailable))
		}).Build()
		require.Equal(t, uint32(4), manager.Get(id).Ref(2))
		require.Equal(t, 1, logged.Times())
		require.False(t, manager.Unref(id, 3))
		require.Zero(t, unref.Times())
		require.True(t, manager.Unref(id, 1))
		require.Equal(t, 1, unref.Times())
	})
}

func (s *CollectionManagerSuite) TestUnref() {
	s.Run("unref_non_existing_collection", func() {
		// Unref on non-existing collection should return true
		ok := s.cm.Unref(9999, 1)
		s.True(ok)
	})

	s.Run("unref_without_release", func() {
		// Add more refs first
		s.cm.Ref(1, 2)
		// Unref once, should not release (refCount > 0)
		ok := s.cm.Unref(1, 1)
		s.False(ok)
		// Collection should still exist
		coll := s.cm.Get(1)
		s.NotNil(coll)
	})

	s.Run("unref_with_release", func() {
		// Create a new collection manager for this test
		cm := NewCollectionManager()
		schema := mock_segcore.GenTestCollectionSchema("collection_2", schemapb.DataType_Int64, false)
		err := cm.PutOrRef(2, schema, mock_segcore.GenTestIndexMeta(2, schema), &querypb.LoadMetaInfo{
			LoadType: querypb.LoadType_LoadCollection,
		})
		s.Require().NoError(err)

		// Unref to release the collection (refCount goes to 0)
		ok := cm.Unref(2, 1)
		s.True(ok)

		// Collection should be removed
		coll := cm.Get(2)
		s.Nil(coll)
	})
}

func (s *CollectionManagerSuite) TestList() {
	ids := s.cm.List()
	s.Contains(ids, int64(1))
}

func (s *CollectionManagerSuite) TestListWithName() {
	names := s.cm.ListWithName()
	s.Contains(names, int64(1))
	s.Equal("collection_1", names[1])
}

func (s *CollectionManagerSuite) TestPutOrRef() {
	s.Run("put_new_collection", func() {
		cm := NewCollectionManager()
		schema := mock_segcore.GenTestCollectionSchema("collection_new", schemapb.DataType_Int64, false)
		err := cm.PutOrRef(100, schema, mock_segcore.GenTestIndexMeta(100, schema), &querypb.LoadMetaInfo{
			LoadType: querypb.LoadType_LoadCollection,
		})
		s.NoError(err)
		coll := cm.Get(100)
		s.NotNil(coll)
	})

	s.Run("ref_existing_collection", func() {
		// Ref existing collection (id=1)
		schema := mock_segcore.GenTestCollectionSchema("collection_1", schemapb.DataType_Int64, false)
		err := s.cm.PutOrRef(1, schema, mock_segcore.GenTestIndexMeta(1, schema), &querypb.LoadMetaInfo{
			LoadType: querypb.LoadType_LoadCollection,
		})
		s.NoError(err)
	})

	s.Run("refresh_when_another_caller_won_creation", func() {
		// Simulate a miss before the existing collection becomes visible under the write lock.
		defer mockey.Mock((*collectionManager).acquireCollectionLease).Return(nil, false).Build().UnPatch()
		refresh := mockey.Mock(segcore.RefreshCollectionCipherContext).Return(nil).Build()
		defer refresh.UnPatch()
		collection := s.cm.Get(1)
		refs := collection.refCount.Load()
		s.Require().NoError(s.cm.PutOrRef(1, collection.Schema(), nil, nil))
		s.Equal(1, refresh.Times())
		s.Equal(refs+1, collection.refCount.Load())
	})
}

func TestCollectionManager(t *testing.T) {
	suite.Run(t, new(CollectionManagerSuite))
}
