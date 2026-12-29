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

package proxy

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func neighborInts(name string, v ...int64) *schemapb.FieldData {
	return testutils.NewInt64FieldDataWithValue(name, v)
}

func neighborStrings(name string, v ...string) *schemapb.FieldData {
	return testutils.NewVarCharFieldDataWithValue(name, v)
}

func boundNeighborIDs(q *milvuspb.QueryRequest) []int64 {
	return q.ExprTemplateValues["neighborIDs"].GetArrayVal().GetLongData().GetData()
}

func neighborFixture() (neighborPlan, *milvuspb.QueryResults) {
	p := neighborPlan{
		collectionID: 101, db: "db", collection: "events", scope: "visible == true", partitions: []string{"part"}, output: []string{"text"},
		primary: "id", partitionBy: []string{"topic"}, order: []neighborOrder{{"ts", false}, {"priority", true}}, before: 1, after: 1, maxScan: 5,
		limits: neighbors.Limits{MaxAnchors: 4, MaxPerSide: 1, MaxOccurrences: 8, MaxCandidates: 4, MaxBytes: 1024},
	}
	res := &milvuspb.QueryResults{Status: &commonpb.Status{}, PrimaryFieldName: "id", SessionTs: 123, FieldsData: []*schemapb.FieldData{
		neighborInts("id", 1, 2, 3, 4, 5), neighborStrings("topic", "a", "b", "a", "a", "a"),
		neighborInts("priority", 2, 1, 1, 1, 3), neighborInts("ts", 2, 2, 1, 2, 2), neighborStrings("text", "one", "two", "three", "four", "five"),
	}}
	return p, res
}

// Serve distinct anchor, nearest-first range and projection results. Every
// read checks the same timestamp, scope and binding, including empty ranges.
func fixtureReader(t *testing.T, p neighborPlan, res *milvuspb.QueryResults) neighborReader {
	lookup := true
	rows := func(indices ...int) *milvuspb.QueryResults {
		out := proto.Clone(res).(*milvuspb.QueryResults)
		out.SessionTs = 0
		for i, f := range res.FieldsData {
			if f.Type == schemapb.DataType_Int64 {
				col := neighborInts(f.FieldName)
				for _, j := range indices {
					v := f.GetScalars().GetLongData().Data
					col.GetScalars().GetLongData().Data = append(col.GetScalars().GetLongData().Data, v[j])
				}
				out.FieldsData[i] = col
			} else {
				col := neighborStrings(f.FieldName)
				for _, j := range indices {
					v := f.GetScalars().GetStringData().Data
					col.GetScalars().GetStringData().Data = append(col.GetScalars().GetStringData().Data, v[j])
				}
				out.FieldsData[i] = col
			}
			for _, j := range indices {
				if len(f.ValidData) > 0 {
					out.FieldsData[i].ValidData = append(out.FieldsData[i].ValidData, f.ValidData[j])
				}
			}
		}
		return out
	}
	return neighborReader{
		parallelism: 1, snapshot: func(context.Context) (uint64, error) { lookup = true; return res.SessionTs, nil },
		authorize: func(ctx context.Context, _ any) (context.Context, error) { return ctx, nil },
		query: func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
			assert.Equal(t, p.db, q.DbName)
			assert.Equal(t, p.collection, q.CollectionName)
			assert.Contains(t, q.Expr, p.scope)
			assert.Equal(t, p.partitions, q.PartitionNames)
			assert.Equal(t, commonpb.ConsistencyLevel_Strong, q.ConsistencyLevel)
			assert.Equal(t, res.SessionTs, q.GuaranteeTimestamp)
			for _, param := range q.QueryParams {
				assert.NotEqual(t, "iterator", param.Key)
			}
			if len(res.FieldsData[0].GetScalars().GetLongData().GetData()) == 0 && res.FieldsData[0].Type == schemapb.DataType_Int64 {
				return rows(), nil
			}
			str := res.FieldsData[0].Type == schemapb.DataType_VarChar
			multi := slices.Contains(boundNeighborIDs(q), int64(2))
			if lookup {
				lookup = false
				if str {
					return rows(4), nil
				}
				if multi {
					return rows(0, 1), nil
				}
				return rows(0), nil
			}
			if q.QueryParams[0].Key == "limit" {
				if multi {
					return rows(0, 1, 3, 4), nil
				}
				return rows(0, 3, 4), nil
			}
			if strings.Contains(q.ExprTemplateValues["neighbor_topic"].GetStringVal(), "b") {
				return rows(), nil
			}
			before := strings.HasPrefix(q.QueryParams[0].Value, "ts:desc")
			if str {
				if before {
					return rows(3), nil
				}
				return rows(0), nil
			}
			if before {
				return rows(4), nil
			}
			return rows(3), nil
		},
	}
}

func TestContextNeighborsRead(t *testing.T) {
	p, res := neighborFixture()
	r := fixtureReader(t, p, res)
	// Within topic a, the order is 3,5,1,4.
	got, err := readNeighbors(t.Context(), r, p, []int64{1, 99, 1, 2})
	require.NoError(t, err)

	require.Equal(t, []int64{5, 4}, got.Rows)
	require.False(t, got.Slots[1].Found)
	require.Equal(t, got.Slots[0], got.Slots[2])
	require.True(t, got.Slots[3].Found)
	require.Empty(t, got.Slots[3].Before)
	require.Empty(t, got.Slots[3].After)
	require.Equal(t, res.SessionTs, got.projection.SessionTs)
	require.Len(t, got.projection.FieldsData, 1)
	require.Equal(t, []string{"five", "four"}, got.projection.FieldsData[0].GetScalars().GetStringData().Data)
}

func TestContextNeighborsFailures(t *testing.T) {
	denied := errors.New("denied")
	for _, tc := range []struct {
		name   string
		change func(*neighborPlan, *milvuspb.QueryResults)
		want   error
	}{
		{"denied", nil, denied},
		{"snapshot", func(_ *neighborPlan, r *milvuspb.QueryResults) { r.SessionTs = 0 }, nil},
		{"scan", func(p *neighborPlan, _ *milvuspb.QueryResults) { p.maxScan = 2 }, neighbors.ErrLimit},
		{"duplicate", func(_ *neighborPlan, r *milvuspb.QueryResults) { r.FieldsData[0] = neighborInts("id", 1, 2, 3, 4, 1) }, neighbors.ErrInvalid},
		{"null", func(_ *neighborPlan, r *milvuspb.QueryResults) {
			r.FieldsData[2].ValidData = []bool{true, true, true, false, true}
		}, neighbors.ErrInvalid},
		{"missing", func(_ *neighborPlan, r *milvuspb.QueryResults) { r.FieldsData = r.FieldsData[:4] }, neighbors.ErrInvalid},
		{"candidates", func(p *neighborPlan, _ *milvuspb.QueryResults) { p.limits.MaxCandidates = 1 }, neighbors.ErrLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, res := neighborFixture()
			if tc.change != nil {
				tc.change(&p, res)
			}
			r := fixtureReader(t, p, res)
			if tc.change == nil {
				r.authorize = func(context.Context, any) (context.Context, error) { return nil, denied }
			}
			got, err := readNeighbors(t.Context(), r, p, []int64{1})
			require.Nil(t, got)
			require.Error(t, err)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			}
		})
	}
}

func TestContextNeighborsStringTie(t *testing.T) {
	p, res := neighborFixture()
	res.FieldsData[0] = neighborStrings("id", "z", "q", "b", "a", "c")
	res.FieldsData[2] = neighborInts("priority", 1, 1, 1, 1, 1)
	r := fixtureReader(t, p, res)
	calls := 0
	query := r.query
	r.query = func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		calls++
		return query(ctx, q)
	}
	got, err := readNeighbors(t.Context(), r, p, []string{"c", "c"})
	require.Equal(t, 4, calls)
	require.NoError(t, err)
	require.Equal(t, []string{"a", "z"}, got.Rows)
}

func TestContextNeighborsRequiresCredentials(t *testing.T) {
	key := Params.CommonCfg.AuthorizationEnabled.Key
	old := Params.CommonCfg.AuthorizationEnabled.GetValue()
	require.NoError(t, Params.Save(key, "true"))
	t.Cleanup(func() { Params.Save(key, old) })
	p, _ := neighborFixture()
	reader := (&Proxy{}).neighborReader()
	reader.query = func(context.Context, *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		t.Fatal("unauthorized read")
		return nil, nil
	}
	got, err := readNeighbors(t.Context(), reader, p, []int64{1})
	require.Error(t, err)
	require.Nil(t, got)
}

func TestContextNeighborsEmptyScope(t *testing.T) {
	p, res := neighborFixture()
	schema, err := typeutil.CreateSchemaHelper(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
	}})
	require.NoError(t, err)
	p.schema = schema
	p.output = []string{"text", "id"}
	for i, f := range res.FieldsData {
		if f.Type == schemapb.DataType_Int64 {
			res.FieldsData[i] = neighborInts(f.FieldName)
		} else {
			res.FieldsData[i] = neighborStrings(f.FieldName)
		}
	}
	r := fixtureReader(t, p, res)
	query := r.query
	calls := 0
	r.query = func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		calls++
		require.NotContains(t, q.OutputFields, "text")
		return query(ctx, q)
	}
	ids := []int64{1, 99, 1}
	anchors := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}}
	got, err := contextResponse(t.Context(), r, p, anchors, ids)
	require.NoError(t, err)
	require.Equal(t, 1, calls)
	require.Equal(t, res.SessionTs, got.SessionTs)
	require.Equal(t, ids, got.AnchorIds.GetIntId().Data)
	require.Len(t, got.Windows, len(ids))
	for _, w := range got.Windows {
		require.False(t, w.Found)
		require.Empty(t, w.Before)
		require.Empty(t, w.After)
	}
	require.Len(t, got.FieldsData, 2)
	require.Equal(t, "text", got.FieldsData[0].FieldName)
	require.Empty(t, got.FieldsData[0].GetScalars().GetStringData().Data)
	require.Equal(t, "id", got.FieldsData[1].FieldName)
	require.Empty(t, got.FieldsData[1].GetScalars().GetLongData().Data)

	p.limits.MaxBytes = proto.Size(got) - 1
	_, err = contextResponse(t.Context(), r, p, anchors, ids)
	require.ErrorIs(t, err, neighbors.ErrLimit)
	require.Equal(t, 2, calls)
}

func TestContextNeighborsSeek(t *testing.T) {
	p, _ := neighborFixture()
	calls := 0
	r := neighborReader{
		snapshot: func(context.Context) (uint64, error) { return 567, nil }, parallelism: 1,

		authorize: func(ctx context.Context, _ any) (context.Context, error) { return ctx, nil },
		query: func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
			calls++
			require.Contains(t, q.Expr, "visible == true")
			require.Equal(t, p.partitions, q.PartitionNames)
			require.Equal(t, "101", q.QueryParams[len(q.QueryParams)-1].Value)
			res := &milvuspb.QueryResults{Status: &commonpb.Status{}, PrimaryFieldName: "id"}
			assert.Equal(t, uint64(567), q.GuaranteeTimestamp)
			switch calls {
			case 1:
				require.Contains(t, q.Expr, "id in {neighborIDs}")
				require.Equal(t, []int64{1, 99}, boundNeighborIDs(q))
				res.SessionTs = 567
				res.FieldsData = []*schemapb.FieldData{neighborInts("id", 1), neighborInts("topic", 2), neighborInts("ts", 3), neighborInts("priority", 4)}
			case 2, 3:
				require.Equal(t, []string{"id", "priority", "topic", "ts"}, q.OutputFields)
				require.Equal(t, "1", q.QueryParams[1].Value)
				require.Contains(t, q.Expr, "topic == 2")
				if calls == 2 {
					require.Equal(t, "ts:desc,priority:asc,id:desc", q.QueryParams[0].Value)
					res.FieldsData = []*schemapb.FieldData{neighborInts("id", 5), neighborInts("topic", 2), neighborInts("ts", 3), neighborInts("priority", 7)}
				} else {
					require.Equal(t, "ts:asc,priority:desc,id:asc", q.QueryParams[0].Value)
					res.FieldsData = []*schemapb.FieldData{neighborInts("id", 4), neighborInts("topic", 2), neighborInts("ts", 3), neighborInts("priority", 1)}
				}
			case 4:
				require.Contains(t, q.Expr, "id in {neighborIDs}")
				require.Equal(t, []int64{1, 4, 5}, boundNeighborIDs(q))
				res.FieldsData = []*schemapb.FieldData{neighborInts("id", 1, 4, 5), neighborInts("topic", 2, 2, 2), neighborInts("ts", 3, 3, 3), neighborInts("priority", 4, 1, 7), neighborStrings("text", "one", "four", "five")}
			default:
				t.Fatal("unexpected read")
			}
			return res, nil
		},
	}
	got, err := readNeighbors(t.Context(), r, p, []int64{1, 1, 99})
	require.NoError(t, err)
	require.Equal(t, 4, calls)
	require.Equal(t, []int64{5, 4}, got.Rows)
	require.Equal(t, got.Slots[0], got.Slots[1])
	require.False(t, got.Slots[2].Found)
	require.Equal(t, []string{"five", "four"}, got.projection.FieldsData[0].GetScalars().GetStringData().Data)
}

// Hold the first four requests open to exercise the concurrency cap and cancel
// a sibling on failure without depending on the order of goroutine scheduling.
func TestContextNeighborsRangeConcurrency(t *testing.T) {
	for _, failure := range []bool{false, true} {
		t.Run(map[bool]string{true: "cancel", false: "complete"}[failure], func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			p, _ := neighborFixture()
			p.output = []string{"id"}
			p.maxScan = 4
			p.limits.MaxCandidates = 8
			ids := []int64{1, 2, 3, 4}
			response := func(values ...int64) *milvuspb.QueryResults {
				groups := make([]int64, len(values))
				return &milvuspb.QueryResults{Status: &commonpb.Status{}, PrimaryFieldName: "id", FieldsData: []*schemapb.FieldData{
					neighborInts("id", values...), neighborInts("ts", values...), neighborInts("priority", values...), neighborInts("topic", groups...),
				}}
			}
			var active, peak, calls, fetch atomic.Int32
			ready := make(chan struct{})
			failed := errors.New("range failed")
			var lookup atomic.Bool
			r := neighborReader{
				snapshot:  func(context.Context) (uint64, error) { return 321, nil },
				authorize: func(ctx context.Context, _ any) (context.Context, error) { return ctx, nil },
				query: func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
					if q.GuaranteeTimestamp != 321 {
						return nil, errors.New("snapshot changed")
					}
					if q.QueryParams[0].Key == "limit" {
						if !lookup.Swap(true) {
							return response(ids...), nil
						}
						fetch.Add(1)
						return response(ids...), nil
					}
					n := active.Add(1)
					defer active.Add(-1)
					for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
					}
					call := calls.Add(1)
					if call == 4 {
						close(ready)
					}
					select {
					case <-ready:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
					if failure {
						if call == 4 {
							return nil, failed
						}
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return response(), nil
				},
			}
			got, err := readNeighbors(ctx, r, p, ids)
			require.Equal(t, int32(4), peak.Load())
			if failure {
				require.ErrorIs(t, err, failed)
				require.Nil(t, got)
				require.Zero(t, fetch.Load())
			} else {
				require.NoError(t, err)
				require.Equal(t, int32(8), calls.Load())
				require.Equal(t, int32(1), fetch.Load())
				// Every range returned empty. Other anchors cannot be inferred as neighbors.
				require.Empty(t, got.Rows)
				for _, slot := range got.Slots {
					require.True(t, slot.Found)
					require.Empty(t, slot.Before)
					require.Empty(t, slot.After)
				}
			}
		})
	}
}

func TestContextNeighborsIdentityMismatch(t *testing.T) {
	for _, key := range []string{"topic", "ts"} {
		t.Run(key, func(t *testing.T) {
			p, res := neighborFixture()
			r := fixtureReader(t, p, res)
			read := r.query
			r.query = func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
				out, err := read(ctx, q)
				if q.QueryParams[0].Key == "limit" && slices.Equal(boundNeighborIDs(q), []int64{1, 4, 5}) {
					if key == "topic" {
						out.FieldsData[1] = neighborStrings("topic", "a", "a", "other")
					} else {
						out.FieldsData[3] = neighborInts("ts", 2, 2, 8)
					}
				}
				return out, err
			}
			_, err := readNeighbors(t.Context(), r, p, []int64{1})
			require.ErrorIs(t, err, neighbors.ErrInvalid)
		})
	}
}

func TestContextTopKRouting(t *testing.T) {
	p, _ := neighborFixture()
	p.order = []neighborOrder{{"ts", false}}
	require.False(t, p.useContextTopK(0, 4, nil))
	require.False(t, p.useContextTopK(1, 4, nil))
	require.True(t, p.useContextTopK(2, 4, nil))
	require.True(t, p.useContextTopK(3, 4, nil))
	require.True(t, p.useContextTopK(2, 2, nil))
	for _, sides := range [][2]int{{0, 3}, {3, 0}} {
		p.before, p.after = sides[0], sides[1]
		require.False(t, p.useContextTopK(4, 4, nil))
		require.True(t, p.useContextTopK(5, 4, nil))
	}
	p.before, p.after = 0, 0
	require.False(t, p.useContextTopK(5, 4, nil))
	p.before = 1
	require.False(t, p.useContextTopK(5, 4, neighborAnchorFields{"id": {strings: []string{"a"}}}))
	p.order[0].desc = true
	require.False(t, p.useContextTopK(5, 4, nil))
}

func TestContextTopKSingleCandidateRead(t *testing.T) {
	p, _ := neighborFixture()
	p.order = []neighborOrder{{"ts", false}}
	p.output = []string{"id"}
	calls := 0
	rows := func(ids ...int64) *milvuspb.QueryResults {
		groups := make([]int64, len(ids))
		seq := make([]int64, len(ids))
		for i := range ids {
			groups[i] = 1
			seq[i] = 7
		}
		fields := []*schemapb.FieldData{neighborInts("id", ids...), neighborInts("topic", groups...), neighborInts("ts", seq...)}
		for i, f := range fields {
			f.FieldId = int64(100 + i)
		}
		return &milvuspb.QueryResults{Status: &commonpb.Status{}, PrimaryFieldName: "id", FieldsData: fields}
	}
	r := neighborReader{snapshot: func(context.Context) (uint64, error) { return 123, nil }, authorize: func(ctx context.Context, _ any) (context.Context, error) { return ctx, nil }, query: func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		calls++
		require.EqualValues(t, 123, q.GuaranteeTimestamp)
		switch calls {
		case 1:
			return rows(2, 3), nil
		case 2:
			require.Equal(t, p.scope, q.Expr)
			require.Equal(t, []string{"topic", "ts", "id"}, q.OutputFields)
			return rows(1, 2, 3, 4), nil
		default:
			return rows(4, 3, 2, 1), nil
		}
	}}
	ctx := t.Context()
	got, err := readNeighbors(ctx, r, p, []int64{2, 3, 2})
	require.NoError(t, err)
	require.Equal(t, 3, calls)
	require.Equal(t, []int64{1, 3, 2, 4}, got.Rows)
	require.Equal(t, got.Slots[0], got.Slots[2])
}

func TestContextTopKWorkerReplacement(t *testing.T) {
	for _, failure := range []error{merr.ErrServiceUnimplemented, merr.ErrServiceUnavailable, context.DeadlineExceeded, context.Canceled, merr.ErrServiceInternal} {
		t.Run(failure.Error(), func(t *testing.T) {
			p, _ := neighborFixture()
			p.order = []neighborOrder{{"ts", false}}
			p.output = []string{"id"}
			p.collectionID = 42
			var calls atomic.Int32
			var snapshots atomic.Int32
			r := neighborReader{
				snapshot: func(context.Context) (uint64, error) { snapshots.Add(1); return 123, nil },

				authorize: func(ctx context.Context, _ any) (context.Context, error) { return ctx, nil },
				query: func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
					assert.EqualValues(t, 123, q.GuaranteeTimestamp)
					assert.Equal(t, "42", q.QueryParams[len(q.QueryParams)-1].Value)
					n := calls.Add(1)
					if n == 2 {
						assert.Equal(t, p.scope, q.Expr)
						return &milvuspb.QueryResults{Status: merr.Status(failure)}, nil
					}
					ids := []int64{2, 3}
					if n > 2 && n < 7 {
						assert.Contains(t, q.Expr, "topic ==")
						ids = nil
					}
					return &milvuspb.QueryResults{Status: &commonpb.Status{}, PrimaryFieldName: "id", FieldsData: []*schemapb.FieldData{neighborInts("id", ids...), neighborInts("topic", ids...), neighborInts("ts", ids...)}}, nil
				},
			}
			got, err := readNeighbors(t.Context(), r, p, []int64{2, 3})
			assert.EqualValues(t, 1, snapshots.Load())
			if failure != merr.ErrServiceUnimplemented {
				require.Error(t, err)
				require.EqualValues(t, 2, calls.Load())
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 7, calls.Load())
			require.Empty(t, got.Rows)
		})
	}
}

func TestSetNeighborFilterAvoidsTemplateParamCollision(t *testing.T) {
	userVal := &schemapb.TemplateValue{Val: &schemapb.TemplateValue_Int64Val{Int64Val: 42}}
	q := &milvuspb.QueryRequest{
		ExprTemplateValues: map[string]*schemapb.TemplateValue{
			"neighborIDs": userVal,
		},
	}
	p := neighborPlan{primary: "id", scope: "tenant == {neighborIDs}"}
	setNeighborFilter(q, p, []int64{1, 2})

	require.Equal(t, userVal, q.ExprTemplateValues["neighborIDs"])
	require.Contains(t, q.ExprTemplateValues, "neighborIDs_0")
	require.Equal(t, []int64{1, 2}, q.ExprTemplateValues["neighborIDs_0"].GetArrayVal().GetLongData().GetData())
	require.Equal(t, "(tenant == {neighborIDs}) and id in {neighborIDs_0}", q.Expr)
}
