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
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
)

func neighborInts(name string, v ...int64) *schemapb.FieldData {
	return &schemapb.FieldData{FieldName: name, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: v}}}}}
}

func neighborStrings(name string, v ...string) *schemapb.FieldData {
	return &schemapb.FieldData{FieldName: name, Type: schemapb.DataType_VarChar, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: v}}}}}
}

func neighborFixture() (neighborPlan, *milvuspb.QueryResults) {
	p := neighborPlan{db: "db", collection: "events", scope: "visible == true", partitions: []string{"part"}, output: []string{"text"},
		primary: "id", group: "topic", order: []neighborOrder{{"ts", false}, {"priority", true}}, before: 1, after: 1, maxScan: 5,
		limits: neighbors.Limits{MaxAnchors: 4, MaxPerSide: 1, MaxOccurrences: 8, MaxCandidates: 4, MaxBytes: 1024}}
	res := &milvuspb.QueryResults{Status: &commonpb.Status{}, PrimaryFieldName: "id", SessionTs: 123, FieldsData: []*schemapb.FieldData{
		neighborInts("id", 1, 2, 3, 4, 5), neighborStrings("topic", "a", "b", "a", "a", "a"),
		neighborInts("priority", 2, 1, 1, 1, 3), neighborInts("ts", 2, 2, 1, 2, 2), neighborStrings("text", "one", "two", "three", "four", "five"),
	}}
	return p, res
}

func TestContextNeighborsRead(t *testing.T) {
	p, res := neighborFixture()
	type checked struct{}
	calls := 0
	r := neighborReader{authorize: func(ctx context.Context, v any) (context.Context, error) {
		q := v.(*milvuspb.QueryRequest)
		require.Equal(t, p.db, q.DbName)
		require.Equal(t, p.collection, q.CollectionName)
		return context.WithValue(ctx, checked{}, q), nil
	}, query: func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		calls++
		require.Same(t, q, ctx.Value(checked{}))
		require.Equal(t, p.scope, q.Expr)
		require.Equal(t, p.partitions, q.PartitionNames)
		require.ElementsMatch(t, []string{"id", "topic", "priority", "ts", "text"}, q.OutputFields)
		require.Equal(t, commonpb.ConsistencyLevel_Strong, q.ConsistencyLevel)
		require.False(t, q.UseDefaultConsistency)
		require.Zero(t, q.GuaranteeTimestamp)
		require.Len(t, q.QueryParams, 2)
		require.Equal(t, "iterator", q.QueryParams[0].Key)
		require.Equal(t, "true", q.QueryParams[0].Value)
		require.Equal(t, "6", q.QueryParams[1].Value)
		return res, nil
	}}
	// Within topic a, the order is 3,5,1,4.
	got, err := readNeighbors(t.Context(), r, p, []int64{1, 99, 1, 2}, func(b neighborBatch[int64]) (int, error) { return proto.Size(b.projection) + 64, nil })
	require.NoError(t, err)
	require.Equal(t, 1, calls)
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
		{"scan", func(p *neighborPlan, _ *milvuspb.QueryResults) { p.maxScan = 4 }, neighbors.ErrLimit},
		{"duplicate", func(_ *neighborPlan, r *milvuspb.QueryResults) { r.FieldsData[0] = neighborInts("id", 1, 2, 3, 4, 1) }, neighbors.ErrInvalid},
		{"null", func(_ *neighborPlan, r *milvuspb.QueryResults) {
			r.FieldsData[2].ValidData = []bool{true, true, true, false, true}
		}, neighbors.ErrInvalid},
		{"missing", func(_ *neighborPlan, r *milvuspb.QueryResults) { r.FieldsData = r.FieldsData[:4] }, neighbors.ErrInvalid},
		{"bytes", func(p *neighborPlan, _ *milvuspb.QueryResults) { p.limits.MaxBytes = 1 }, neighbors.ErrLimit},
		{"candidates", func(p *neighborPlan, _ *milvuspb.QueryResults) { p.limits.MaxCandidates = 1 }, neighbors.ErrLimit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, res := neighborFixture()
			if tc.change != nil {
				tc.change(&p, res)
			}
			r := neighborReader{authorize: func(ctx context.Context, _ any) (context.Context, error) {
				if tc.change == nil {
					return nil, denied
				}
				return ctx, nil
			}, query: func(context.Context, *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
				require.NotNil(t, tc.change)
				return res, nil
			}}
			got, err := readNeighbors(t.Context(), r, p, []int64{1}, func(neighborBatch[int64]) (int, error) { t.Fatal("unexpected measurement"); return 0, nil })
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
	r := neighborReader{authorize: func(ctx context.Context, _ any) (context.Context, error) { return ctx, nil }, query: func(context.Context, *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) { return res, nil }}
	got, err := readNeighbors(t.Context(), r, p, []string{"c"}, func(neighborBatch[string]) (int, error) { return 100, nil })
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
	got, err := readNeighbors(t.Context(), reader, p, []int64{1}, func(neighborBatch[int64]) (int, error) { return 0, nil })
	require.Error(t, err)
	require.Nil(t, got)
}

func TestContextNeighborsEmptyScope(t *testing.T) {
	p, res := neighborFixture()
	for i, f := range res.FieldsData {
		if f.Type == schemapb.DataType_Int64 {
			res.FieldsData[i] = neighborInts(f.FieldName)
		} else {
			res.FieldsData[i] = neighborStrings(f.FieldName)
		}
	}
	r := neighborReader{authorize: func(ctx context.Context, _ any) (context.Context, error) { return ctx, nil }, query: func(context.Context, *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) { return res, nil }}
	got, err := readNeighbors(t.Context(), r, p, []int64{1}, func(neighborBatch[int64]) (int, error) { return 100, nil })
	require.NoError(t, err)
	require.Empty(t, got.Rows)
	require.False(t, got.Slots[0].Found)
}

func TestContextNeighborsSeek(t *testing.T) {
	p, _ := neighborFixture()
	calls := 0
	r := neighborReader{
		parallelism: 1,
		resolve:     func(context.Context, neighborPlan) (int64, error) { return 101, nil },
		authorize:   func(ctx context.Context, _ any) (context.Context, error) { return ctx, nil },
		query: func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
			calls++
			require.Contains(t, q.Expr, "visible == true")
			require.Equal(t, p.partitions, q.PartitionNames)
			require.Equal(t, "101", q.QueryParams[2].Value)
			res := &milvuspb.QueryResults{Status: &commonpb.Status{}, PrimaryFieldName: "id"}
			if calls > 1 {
				require.Equal(t, uint64(567), q.GuaranteeTimestamp)
			}
			switch calls {
			case 1:
				require.Contains(t, q.Expr, "id in [1,99]")
				res.SessionTs = 567
				res.FieldsData = []*schemapb.FieldData{neighborInts("id", 1), neighborInts("topic", 2), neighborInts("ts", 3), neighborInts("priority", 4)}
			case 2, 3:
				require.Equal(t, []string{"id"}, q.OutputFields)
				require.Equal(t, "1", q.QueryParams[1].Value)
				require.Contains(t, q.Expr, "topic == 2")
				if calls == 2 {
					require.Equal(t, "ts:desc,priority:asc,id:desc", q.QueryParams[0].Value)
					res.FieldsData = []*schemapb.FieldData{neighborInts("id", 5)}
				} else {
					require.Equal(t, "ts:asc,priority:desc,id:asc", q.QueryParams[0].Value)
					res.FieldsData = []*schemapb.FieldData{neighborInts("id", 4)}
				}
			case 4:
				require.Contains(t, q.Expr, "id in [1,4,5]")
				res.FieldsData = []*schemapb.FieldData{neighborInts("id", 1, 4, 5), neighborInts("topic", 2, 2, 2), neighborInts("ts", 3, 3, 3), neighborInts("priority", 4, 1, 7), neighborStrings("text", "one", "four", "five")}
			default:
				t.Fatal("unexpected read")
			}
			return res, nil
		}}
	got, err := readNeighbors(t.Context(), r, p, []int64{1, 1, 99}, func(neighborBatch[int64]) (int, error) { return 120, nil })
	require.NoError(t, err)
	require.Equal(t, 4, calls)
	require.Equal(t, []int64{5, 4}, got.Rows)
	require.Equal(t, got.Slots[0], got.Slots[1])
	require.False(t, got.Slots[2].Found)
	require.Equal(t, []string{"five", "four"}, got.projection.FieldsData[0].GetScalars().GetStringData().Data)
}

// A speculative read that crosses maxScan must never become a partial window.
// Hold the first four requests open to exercise the concurrency cap and cancel
// a sibling on failure without depending on the order of goroutine scheduling.
func TestContextNeighborsRangeFallback(t *testing.T) {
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
					neighborInts("id", values...), neighborInts("ts", values...), neighborInts("priority", values...), neighborInts("topic", groups...)}}
			}
			var active, peak, calls, fetch atomic.Int32
			ready := make(chan struct{})
			failed := errors.New("range failed")
			r := neighborReader{resolve: func(context.Context, neighborPlan) (int64, error) { return 101, nil },
				authorize: func(ctx context.Context, _ any) (context.Context, error) { return ctx, nil },
				query: func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
					if q.GuaranteeTimestamp == 0 {
						result := response(ids...)
						result.SessionTs = 321
						return result, nil
					}
					if q.GuaranteeTimestamp != 321 {
						return nil, errors.New("snapshot changed")
					}
					if q.QueryParams[0].Key == "iterator" {
						if q.Expr == "(visible == true) and topic == 0" {
							return response(1, 2, 3, 4, 5), nil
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
				}}
			got, err := readNeighbors(ctx, r, p, ids, func(neighborBatch[int64]) (int, error) { return 128, nil })
			require.Equal(t, int32(4), peak.Load())
			if failure {
				require.ErrorIs(t, err, failed)
				require.Nil(t, got)
				require.Zero(t, fetch.Load())
			} else {
				require.NoError(t, err)
				require.Equal(t, int32(8), calls.Load())
				require.Equal(t, int32(1), fetch.Load())
				// Rows follow first use, starting with anchor 1's successor.
				require.Equal(t, []int64{2, 1, 3, 4}, got.Rows)
				require.Equal(t, []int{0}, got.Slots[0].After)
				require.Equal(t, []int{1}, got.Slots[1].Before)
			}
		})
	}
}
