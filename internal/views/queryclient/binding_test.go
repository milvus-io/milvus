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

package queryclient

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestReadBindingConsistency(t *testing.T) {
	const (
		strong   = commonpb.ConsistencyLevel_Strong
		bounded  = commonpb.ConsistencyLevel_Bounded
		session  = commonpb.ConsistencyLevel_Session
		eventual = commonpb.ConsistencyLevel_Eventually
		custom   = commonpb.ConsistencyLevel_Customized
	)
	begin := tsoutil.ComposeTS(1700000000000, 7)
	grace := paramtable.Get().CommonCfg.GracefulTime.GetAsDuration(time.Millisecond)
	lagged := tsoutil.AddPhysicalDurationOnTs(begin, -grace)
	c := testViewClient(t, ViewQueryClientConfig{})
	for _, tc := range []struct {
		name                    string
		level                   commonpb.ConsistencyLevel
		useDefault              bool
		guarantee, update, want uint64
	}{
		{"strong", strong, false, 0, 0, begin},
		{"legacy eventual", strong, false, 1, 0, 1},
		{"legacy bounded", strong, false, 2, 0, lagged},
		{"legacy explicit", strong, false, 123, 0, 123},
		{"default strong", strong, true, 2, 0, begin},
		{"bounded", bounded, false, 123, 0, lagged},
		{"default bounded", bounded, true, 0, 0, lagged},
		{"session", session, false, begin - 1, 0, begin - 1},
		{"default session", session, true, 42, 43, 43},
		{"eventually", eventual, false, 999, 0, 1},
		{"schema update", eventual, true, 10, begin + 1, begin + 1},
		{"custom", custom, false, begin - 3, 0, begin - 3},
		{"custom floor", custom, false, 99, begin, begin},
	} {
		t.Run(tc.name, func(t *testing.T) {
			meta := testCollection(t, 0)
			meta.ConsistencyLevel, meta.UpdateTimestamp = tc.level, tc.update
			req := &ReadRequest{DBName: "db", CollectionName: "alias"}
			req.Time = TimeSpec{BeginTs: begin, ConsistencySpec: ConsistencySpec{Level: tc.level, UseDefaultConsistency: tc.useDefault, GuaranteeTimestamp: tc.guarantee}}
			if tc.useDefault {
				req.Time.Level = custom
			}
			got, err := c.resolveReadBinding(t.Context(), readSpec{ReadRequest: req}, meta)
			require.NoError(t, err)
			require.Equal(t, "books", got.ResolvedCollectionName)
			require.Same(t, meta.Schema.CollectionSchema, got.ReadSchema)
			require.Zero(t, got.ReadSchema.GetVersion())
			require.Equal(t, tc.level, got.ConsistencyLevel)
			require.Equal(t, begin, got.BeginTs)
			require.Equal(t, tc.want, got.GuaranteeTimestamp)
			ms, _ := tsoutil.ParseHybridTs(tc.want)
			require.EqualValues(t, ms*1000, got.EntityTTLPhysicalTime)
			if tc.level == custom {
				require.Equal(t, tc.want, got.BarrierMVCC)
			} else {
				require.Zero(t, got.BarrierMVCC)
			}
			require.Nil(t, got.MVCC)
			require.Nil(t, got.RetainedPlans)
			require.Zero(t, got.SessionTs)
			require.Equal(t, tc.guarantee, req.Time.GuaranteeTimestamp)
		})
	}
}

func TestReadBindingSkipTSO(t *testing.T) {
	const (
		strong  = commonpb.ConsistencyLevel_Strong
		bounded = commonpb.ConsistencyLevel_Bounded
	)
	stamp := tsoutil.ComposeTS(1700000000000, 13)
	c := testViewClient(t, ViewQueryClientConfig{TSOProvider: &testReadHost{}})
	for _, tc := range []struct {
		name                string
		level, defaultLevel commonpb.ConsistencyLevel
		useDefault          bool
		guarantee           uint64
		ttl                 time.Duration
		key, value          string
		allocate            bool
	}{
		{name: "strong"},
		{name: "strong TTL", ttl: time.Hour, allocate: true},
		{name: "schema TTL", key: common.CollectionTTLConfigKey, value: "3600", allocate: true},
		{name: "entity TTL", key: common.CollectionTTLFieldKey, value: "expires", allocate: true},
		{name: "empty entity field", key: common.CollectionTTLFieldKey},
		{name: "invalid schema TTL", key: common.CollectionTTLConfigKey, value: "invalid"},
		{name: "explicit strong", ttl: time.Hour, guarantee: stamp},
		{name: "bounded TTL", level: bounded, ttl: time.Hour},
		{name: "session TTL", level: commonpb.ConsistencyLevel_Session, ttl: time.Hour},
		{name: "eventual TTL", level: commonpb.ConsistencyLevel_Eventually, ttl: time.Hour},
		{name: "default strong TTL", level: bounded, defaultLevel: strong, useDefault: true, ttl: time.Hour, allocate: true},
		{name: "default strong ignores explicit", level: bounded, defaultLevel: strong, useDefault: true, ttl: time.Hour, guarantee: 2, allocate: true},
		{name: "default bounded", level: strong, defaultLevel: bounded, useDefault: true, ttl: time.Hour, guarantee: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := mockey.Mock((*testReadHost).AllocTimestamp).Return(stamp, nil).Build()
			defer clock.UnPatch()
			meta := testCollection(t, 18)
			meta.CollectionTTL, meta.ConsistencyLevel = tc.ttl, tc.defaultLevel
			if tc.key != "" {
				meta.Schema.Properties = []*commonpb.KeyValuePair{{Key: tc.key, Value: tc.value}}
			}
			req := &ReadRequest{}
			req.Time.ConsistencySpec = ConsistencySpec{Level: tc.level, UseDefaultConsistency: tc.useDefault, GuaranteeTimestamp: tc.guarantee}
			before := tsoutil.ComposeTSByTime(time.Now())
			got, err := c.resolveReadBinding(t.Context(), readSpec{ReadRequest: req}, meta)
			require.NoError(t, err)
			require.Equal(t, int32(18), got.ReadSchema.GetVersion())
			if tc.allocate {
				require.Equal(t, 1, clock.Times())
				require.Equal(t, stamp, got.GuaranteeTimestamp)
				require.EqualValues(t, 1700000000000000, got.EntityTTLPhysicalTime)
				if tc.key == common.CollectionTTLFieldKey {
					require.Zero(t, got.CollectionTTLTimestamps)
				} else {
					require.Equal(t, tsoutil.ComposeTS(1700000000000-3600000, 0), got.CollectionTTLTimestamps)
				}
			} else {
				require.Zero(t, clock.Times())
				if tc.level == strong && !tc.useDefault && tc.guarantee == 0 {
					require.GreaterOrEqual(t, got.GuaranteeTimestamp, before)
					require.LessOrEqual(t, got.GuaranteeTimestamp, tsoutil.ComposeTSByTime(time.Now()))
				}
			}
		})
	}
}

func TestReadBindingFixedTimes(t *testing.T) {
	stamp := tsoutil.ComposeTS(1700000000000, 13)
	meta := testCollection(t, 4)
	meta.CollectionTTL = time.Second
	meta.UpdateTimestamp = stamp + 100
	c := testViewClient(t, ViewQueryClientConfig{TSOProvider: &testReadHost{}})
	pair := &viewpb.QueryPlanMVCC{GrowingTimetick: stamp - 7, TransformingTimetick: stamp}
	for _, tc := range []struct {
		name                        string
		spec                        TimeSpec
		iterator, allocate, session bool
	}{
		{"first page", TimeSpec{}, true, true, true},
		{"first page assigned", TimeSpec{BeginTs: stamp}, true, false, true},
		{"next page", TimeSpec{BeginTs: stamp + 1000, ConsistencySpec: ConsistencySpec{GuaranteeTimestamp: stamp}}, true, false, false},
		{"barrier", TimeSpec{BarrierMVCC: stamp}, false, false, false},
		{"exact pair", TimeSpec{MVCC: pair}, false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := mockey.Mock((*testReadHost).AllocTimestamp).Return(stamp, nil).Build()
			defer clock.UnPatch()
			req := &ReadRequest{Time: tc.spec}
			if tc.iterator {
				req.Iterator = &IteratorSpec{}
				req.Time.Level = commonpb.ConsistencyLevel_Eventually
			}
			got, err := c.resolveReadBinding(t.Context(), readSpec{ReadRequest: req}, meta)
			require.NoError(t, err)
			if tc.allocate {
				require.Equal(t, 1, clock.Times())
			} else {
				require.Zero(t, clock.Times())
			}
			require.Equal(t, stamp, got.BeginTs)
			require.Equal(t, tc.iterator, got.IsIterator)
			require.Equal(t, stamp, got.GuaranteeTimestamp)
			require.EqualValues(t, 1700000000000000, got.EntityTTLPhysicalTime)
			require.Equal(t, tsoutil.ComposeTS(1700000000000-1000, 0), got.CollectionTTLTimestamps)
			if tc.session {
				require.Equal(t, stamp, got.SessionTs)
			} else {
				require.Zero(t, got.SessionTs)
			}
			if tc.spec.MVCC != nil {
				require.Same(t, pair, got.MVCC)
				require.Zero(t, got.BarrierMVCC)
			} else {
				require.Nil(t, got.MVCC)
				require.Equal(t, stamp, got.BarrierMVCC)
			}
		})
	}
	for _, req := range []*ReadRequest{
		{Time: TimeSpec{BarrierMVCC: stamp, MVCC: pair}},
		{Iterator: &IteratorSpec{}, Time: TimeSpec{MVCC: pair}},
		{Iterator: &IteratorSpec{}, Time: TimeSpec{BarrierMVCC: stamp}},
		{Time: TimeSpec{BarrierMVCC: 1}},
	} {
		_, err := c.resolveReadBinding(t.Context(), readSpec{ReadRequest: req}, meta)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
}

func TestReadBindingRetained(t *testing.T) {
	c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: &testReadHost{}, TSOProvider: &testReadHost{}})
	meta := testCollection(t, 7)
	parent := &frame.ReadBinding{
		CollectionID: 55, ReadSchema: meta.Schema.CollectionSchema, PartitionIDs: []int64{11},
		GuaranteeTimestamp: 97, BarrierMVCC: 97, SessionTs: 97, IsIterator: true,
		CollectionTTLTimestamps: 88, EntityTTLPhysicalTime: 12345,
	}
	for _, plans := range [][]frame.ShardPlan{{}, {{Mvcc: &viewpb.QueryPlanMVCC{GrowingTimetick: 33, TransformingTimetick: 42}}}} {
		req := &ReadRequest{Time: TimeSpec{Retained: &frame.ExecutionMeta{Binding: parent, Plans: plans}}}
		got, err := c.resolveReadBinding(t.Context(), readSpec{ReadRequest: req}, nil)
		require.NoError(t, err)
		require.NotNil(t, got.RetainedPlans)
		require.Same(t, parent.ReadSchema, got.ReadSchema)
		want := *parent
		want.BarrierMVCC, want.RetainedPlans = 0, plans
		require.Equal(t, &want, got.ReadBinding)
		require.EqualValues(t, 97, parent.BarrierMVCC)
		require.Nil(t, parent.RetainedPlans)
		if len(plans) > 0 {
			require.Same(t, plans[0].Mvcc, got.RetainedPlans[0].Mvcc)
		}
	}
	req := &ReadRequest{Time: TimeSpec{Retained: &frame.ExecutionMeta{Binding: parent}}}
	got, err := c.resolveReadBinding(t.Context(), readSpec{ReadRequest: req}, meta)
	require.NoError(t, err)
	require.Nil(t, got.RetainedPlans)
	require.False(t, got.IsIterator)
	req.Time.Retained.Plans = []frame.ShardPlan{}
	req.Time.BarrierMVCC = 3
	_, err = c.resolveReadBinding(t.Context(), readSpec{ReadRequest: req}, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	req.Time.BarrierMVCC = 0
	req.Time.Retained.Binding = nil
	_, err = c.resolveReadBinding(t.Context(), readSpec{ReadRequest: req}, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestReadBindingPartitions(t *testing.T) {
	meta := testCollection(t, 9)
	meta.CollectionName, meta.DBName = "", ""
	c := testViewClient(t, ViewQueryClientConfig{})
	req := readSpec{ReadRequest: &ReadRequest{DBName: "db", CollectionName: "alias", PartitionNames: []string{"p1", "p2", "p1"}}}
	cfg := &paramtable.Get().ProxyCfg
	defer cfg.PartitionNameRegexp.SwapTempValue(cfg.PartitionNameRegexp.SwapTempValue("false"))
	got, err := c.resolveReadBinding(t.Context(), req, meta)
	require.NoError(t, err)
	require.Equal(t, "db", got.DBName)
	require.Equal(t, "books", got.ResolvedCollectionName)
	require.ElementsMatch(t, []int64{11, 12}, got.PartitionIDs)
	for _, name := range []string{" ", "missing", "p[12]"} {
		req.PartitionNames = []string{name}
		_, err = c.resolveReadBinding(t.Context(), req, meta)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
	cfg.PartitionNameRegexp.SwapTempValue("true")
	req.PartitionNames = []string{"p[01]", "p1"}
	got, err = c.resolveReadBinding(t.Context(), req, meta)
	require.NoError(t, err)
	require.ElementsMatch(t, []int64{10, 11}, got.PartitionIDs)
	for _, name := range []string{"[", "p[89]"} {
		req.PartitionNames = []string{name}
		_, err = c.resolveReadBinding(t.Context(), req, meta)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
	req.PartitionNames = nil
	defer cfg.MustUsePartitionKey.SwapTempValue(cfg.MustUsePartitionKey.SwapTempValue("true"))
	_, err = c.resolveReadBinding(t.Context(), req, meta)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	req.kind = UpsertRead
	_, err = c.resolveReadBinding(t.Context(), req, meta)
	require.NoError(t, err)
	for _, kind := range []ReadPurpose{UpsertRead, DeleteRead} {
		req.kind = kind
		req.Time.BarrierMVCC = 99
		req.PartitionNames = []string{"p2"}
		got, err = c.resolveReadBinding(t.Context(), req, meta)
		require.NoError(t, err)
		require.Equal(t, []int64{12}, got.PartitionIDs)
		req.PartitionNames = []string{"p[01]"}
		_, err = c.resolveReadBinding(t.Context(), req, meta)
		require.ErrorIs(t, err, merr.ErrPartitionNotFound)
		require.Equal(t, merr.InputError, merr.GetErrorType(err))
		req.PartitionNames = []string{"p1", "p2"}
		_, err = c.resolveReadBinding(t.Context(), req, meta)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	}
}

func TestReadBindingPartitionKey(t *testing.T) {
	meta := testCollection(t, 8)
	raw := meta.Schema.CollectionSchema
	raw.Fields[1].IsPartitionKey = true
	var err error
	meta.Schema, err = schemautil.NewSchemaInfo(raw)
	require.NoError(t, err)
	meta.IndexedPartitionNames = []string{"p0", "p1", "p2"}
	compile := func(filters ...string) func(context.Context, *CollectionMetadata) ([]*planpb.Expr, error) {
		return func(_ context.Context, m *CollectionMetadata) ([]*planpb.Expr, error) {
			require.Same(t, meta, m)
			var out []*planpb.Expr
			for _, filter := range filters {
				p, err := planparserv2.ParseExpr(m.Schema.SchemaHelper, filter, nil)
				if err != nil {
					return nil, err
				}
				out = append(out, p)
			}
			return out, nil
		}
	}
	c := testViewClient(t, ViewQueryClientConfig{})
	req := readSpec{ReadRequest: &ReadRequest{}, kind: searchRead, predicates: compile("tenant == 11", "tenant == 42")}
	b, err := c.resolveReadBinding(t.Context(), req, meta)
	require.NoError(t, err)
	require.Len(t, b.subPartitions, 2)
	union := typeutil.NewUniqueSet()
	for i, key := range []int64{11, 42} {
		hash, err := typeutil.Hash32Int64(key)
		require.NoError(t, err)
		want := int64(10 + hash%3)
		require.Equal(t, []int64{want}, b.subPartitions[i])
		union.Insert(want)
	}
	require.ElementsMatch(t, union.Collect(), b.PartitionIDs)
	req.PartitionNames = []string{"p1"}
	_, err = c.resolveReadBinding(t.Context(), req, meta)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	req.PartitionNames = nil
	req.predicates = compile("id > 1")
	meta.PartitionKeyIsolation = true
	_, err = c.resolveReadBinding(t.Context(), req, meta)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	req.kind = QueryRead
	b, err = c.resolveReadBinding(t.Context(), req, meta)
	require.NoError(t, err)
	require.Empty(t, b.PartitionIDs)
	req.predicates = nil
	b, err = c.resolveReadBinding(t.Context(), req, meta)
	require.NoError(t, err)
	require.Empty(t, b.PartitionIDs)
	req.kind = searchRead
	_, err = c.resolveReadBinding(t.Context(), req, meta)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	req.kind = QueryRead
	req.predicates = compile("invalid_name == 123")
	_, err = c.resolveReadBinding(t.Context(), req, meta)
	require.Error(t, err)
	raw = testCollection(t, 9).Schema.CollectionSchema
	raw.Fields[1].IsPartitionKey = true
	raw.Fields[1].DataType = schemapb.DataType_VarChar
	meta.Schema, err = schemautil.NewSchemaInfo(raw)
	require.NoError(t, err)
	req.predicates = compile("tenant == 'blue'")
	b, err = c.resolveReadBinding(t.Context(), req, meta)
	require.NoError(t, err)
	require.Equal(t, []int64{int64(10 + typeutil.HashString2Uint32("blue")%3)}, b.PartitionIDs)
	meta.PartitionIDs = nil
	_, err = c.resolveReadBinding(t.Context(), req, meta)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	meta.IndexedPartitionNames = nil
	_, err = c.resolveReadBinding(t.Context(), req, meta)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorIs(t, err, common.ErrRoutingTableNoValues)
}

func TestReadBindingIdentityAndDelete(t *testing.T) {
	meta := testCollection(t, 1)
	c := testViewClient(t, ViewQueryClientConfig{TSOProvider: &testReadHost{}})
	req := readSpec{ReadRequest: &ReadRequest{CollectionID: 1000}}
	for _, kind := range []ReadPurpose{QueryRead, searchRead, UpsertRead, DeleteRead} {
		req.kind = kind
		_, err := c.resolveReadBinding(t.Context(), req, meta)
		if kind == UpsertRead || kind == DeleteRead {
			require.ErrorIs(t, err, merr.ErrCollectionNotFound)
		} else {
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
		}
	}
	req.kind = DeleteRead
	req.CollectionID = meta.CollectionID
	req.Time.Level = commonpb.ConsistencyLevel_Eventually
	req.Time.BarrierMVCC = 321
	b, err := c.resolveReadBinding(t.Context(), req, meta)
	require.NoError(t, err)
	require.EqualValues(t, 321, b.BarrierMVCC)
	require.EqualValues(t, 1, b.GuaranteeTimestamp)
	req.Time = TimeSpec{}
	clock := mockey.Mock((*testReadHost).AllocTimestamp).Return(mockey.Sequence(uint64(777), nil).Then(uint64(0), merr.ErrServiceUnavailable)).Build()
	defer clock.UnPatch()
	b, err = c.resolveReadBinding(t.Context(), req, meta)
	require.NoError(t, err)
	require.EqualValues(t, 777, b.BarrierMVCC)
	require.EqualValues(t, 777, b.GuaranteeTimestamp)
	_, err = c.resolveReadBinding(t.Context(), req, meta)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
}

func TestReadBindingFailures(t *testing.T) {
	c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: &testReadHost{}})
	meta := testCollection(t, 1)
	meta.CollectionTTL = time.Second
	req := readSpec{ReadRequest: &ReadRequest{}}
	for _, iterator := range []*IteratorSpec{nil, {}} {
		req.Iterator = iterator
		_, err := c.resolveReadBinding(t.Context(), req, meta)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(nil, merr.ErrCollectionNotFound).Build()
	defer lookup.UnPatch()
	_, err := c.resolveReadBinding(t.Context(), req, nil)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
	req.Iterator = nil
	c.cfg.TSOProvider = &testReadHost{}
	clock := mockey.Mock((*testReadHost).AllocTimestamp).Return(uint64(0), merr.ErrServiceUnavailable).Build()
	defer clock.UnPatch()
	_, err = c.resolveReadBinding(t.Context(), req, nil)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
}
