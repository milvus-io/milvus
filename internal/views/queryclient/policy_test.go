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
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// Use a real graph so the tests exercise Build, scheduling, Decode and
// wrapper contexts in the same order as a compiled read.
func readAttempt(t *testing.T, n int, failure error) (dag.Attempt, error) {
	t.Helper()
	var b dag.Builder
	ref := dag.Add(&b, dag.NewFuncNode(dag.NodeSpec{ID: "read"}, func(context.Context, *dag.ExecContext, dag.Inputs) (dag.Result[int], error) {
		return dag.Continue(n), failure
	}))
	g, err := b.Build(ref.NodeID())
	require.NoError(t, err)
	return dag.Attempt{Graph: g}, nil
}

func TestReadPolicyRefresh(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name     string
		failures int
		wantErr  bool
	}{
		{"recovers on fourth attempt", 3, false},
		{"three invalidations maximum", 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				host := &testReadHost{}
				c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host, LoadInfoClient: &loadCheckTestClient{}})
				version := int32(0)
				lookup := mockey.Mock((*testReadHost).ResolveCollection).To(func(_ *testReadHost, _ context.Context, db, name string) (*CollectionMetadata, error) {
					require.Equal(t, "db", db)
					require.Equal(t, "alias", name)
					return testCollection(t, version), nil
				}).Build()
				defer lookup.UnPatch()
				invalidate := mockey.Mock((*testReadHost).InvalidateCollection).To(func(_ *testReadHost, _ context.Context, db, name string) {
					require.Equal(t, "db", db)
					require.Equal(t, "alias", name)
					version++
				}).Build()
				defer invalidate.UnPatch()
				var last error
				start := time.Now()
				result, err := c.runWithPolicy(t.Context(), readPolicy{
					readSpec: readSpec{ReadRequest: &ReadRequest{DBName: "db", CollectionName: "alias"}},
					build: func(_ context.Context, n int, read *boundRead) (dag.Attempt, error) {
						require.EqualValues(t, n-1, read.ReadSchema.GetVersion())
						if n <= tc.failures {
							last = merr.Wrapf(merr.ErrQueryViewNotReady, "retired %d", n)
							return readAttempt(t, n, last)
						}
						return readAttempt(t, n, nil)
					},
				})
				if tc.wantErr {
					require.Same(t, last, err)
					require.Nil(t, result)
				} else {
					require.NoError(t, err)
					require.Equal(t, []any{4}, result.Outputs)
				}
				require.Equal(t, 4, lookup.Times())
				require.Equal(t, 3, invalidate.Times())
				require.Equal(t, 1400*time.Millisecond, time.Since(start))
			})
		})
	}
}

func TestReadPolicyIteratorReload(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		host := &testReadHost{}
		meta := testCollection(t, 9)
		lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(meta, nil).Build()
		defer lookup.UnPatch()
		stamp := tsoutil.ComposeTS(1700000000000, 1)
		clock := mockey.Mock((*testReadHost).AllocTimestamp).Return(stamp, nil).Build()
		defer clock.UnPatch()
		available := mockey.Mock((*viewQueryClient).HasAvailableReplicas).Return(true, nil).Build()
		defer available.UnPatch()
		load := mockey.Mock((*testReadHost).EnsureCollectionReady).Return(nil).Build()
		defer load.UnPatch()
		checks := patchLoadCheck(t, func(_ context.Context, req *querypb.GetQueryViewLoadInfoRequest) (*querypb.GetQueryViewLoadInfoResponse, error) {
			require.Equal(t, meta.CollectionID, req.CollectionID)
			return &querypb.GetQueryViewLoadInfoResponse{Status: merr.Status(merr.ErrCollectionNotLoaded)}, nil
		})
		c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host, TSOProvider: host, AutoLoader: host, LoadInfoClient: checks.client})
		var first *boundRead
		result, err := c.runWithPolicy(t.Context(), readPolicy{
			readSpec: readSpec{ReadRequest: &ReadRequest{Iterator: &IteratorSpec{}}},
			build: func(ctx context.Context, n int, read *boundRead) (dag.Attempt, error) {
				require.Equal(t, stamp, read.BarrierMVCC)
				if n == 1 {
					first = read
					return readAttempt(t, n, c.scanner.classifyLoadError(ctx, read.ReadBinding, viewerror.NewViewNotFound("released")))
				}
				require.Same(t, first, read)
				return readAttempt(t, n, merr.ErrQueryViewNotReady)
			},
		})
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrQueryViewNotReady)
		require.Equal(t, 1, lookup.Times())
		require.Equal(t, 1, clock.Times())
		require.Equal(t, 1, available.Times(), "a confirmed release bypasses stale watches")
		require.Equal(t, 1, load.Times())
	})
}

type testAdmission struct {
	AdmissionFunc
	loop AdmissionFunc
}

func (a testAdmission) AcquireLoop(ctx context.Context, loop func(context.Context) error) error {
	return a.loop(ctx, loop)
}

func TestReadRunnerAdmission(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		host := &testReadHost{}
		defer mockey.Mock((*testReadHost).ResolveCollection).Return(testCollection(t, 1), nil).Build().UnPatch()
		invalidate := mockey.Mock((*testReadHost).InvalidateCollection).Return().Build()
		defer invalidate.UnPatch()
		var events []string
		record := func(event string) { events = append(events, event) }
		admission := testAdmission{
			loop: func(ctx context.Context, loop func(context.Context) error) error {
				record("begin")
				defer record("end")
				return loop(ctx)
			},
			AdmissionFunc: func(ctx context.Context, attempt func(context.Context) error) error {
				record("enter")
				defer record("leave")
				return attempt(ctx)
			},
		}
		c := testViewClient(t, ViewQueryClientConfig{
			MetadataProvider: host, Admission: admission,
			Observer: ObservabilityHooks{
				OnReadiness: func(context.Context) { record("ready") },
				OnRetry:     func(context.Context, error) { record("backoff") },
			},
		})
		failures := []error{merr.ErrQueryViewNotReady, merr.ErrInconsistentRequery, nil}
		var bindings []*frame.ReadBinding
		policy := readPolicy{
			readSpec: readSpec{ReadRequest: &ReadRequest{}, kind: searchRead},
			build: func(_ context.Context, n int, b *boundRead) (dag.Attempt, error) {
				bindings = append(bindings, b.ReadBinding)
				a, err := readAttempt(t, n, failures[n-1])
				a.Decode = func(*dag.RunResult) error { record("decode"); return nil }
				a.OnFinish = func() { record("finish") }
				return a, err
			},
		}
		start := time.Now()
		result, err := c.runWithPolicy(t.Context(), policy)
		require.NoError(t, err)
		require.Equal(t, []any{3}, result.Outputs)
		require.Equal(t, 600*time.Millisecond, time.Since(start))
		require.Equal(t, 1, invalidate.Times())
		require.Len(t, bindings, 3)
		require.NotSame(t, bindings[0], bindings[1])
		require.NotSame(t, bindings[1], bindings[2])
		require.Equal(t, []string{
			"begin", "ready", "enter", "finish", "leave", "backoff",
			"ready", "enter", "finish", "leave", "backoff",
			"ready", "enter", "decode", "finish", "leave", "end",
		}, events)

		// A request overrides the client default. A typed nil AdmissionFunc
		// explicitly chooses direct execution, as does an empty client config.
		failures = []error{nil}
		for _, override := range []Admission{AdmissionFunc(nil), nil} {
			if override == nil {
				c.cfg.Admission = nil
			}
			policy.Admission = override
			events = nil
			_, err := c.runWithPolicy(t.Context(), policy)
			require.NoError(t, err)
			require.Equal(t, []string{"ready", "decode", "finish"}, events)
		}
	})
}

func TestReadPolicyDMLSlot(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		host := &testReadHost{}
		meta := testCollection(t, 1)
		held := true
		var events []string
		outside := func(event string) {
			require.False(t, held, event)
			events = append(events, event)
		}
		afterLoad := testCollection(t, 2)
		current := meta
		lookup := mockey.Mock((*testReadHost).ResolveCollection).To(func(*testReadHost, context.Context, string, string) (*CollectionMetadata, error) {
			return current, nil
		}).Build()
		defer lookup.UnPatch()
		available := mockey.Mock((*viewQueryClient).HasAvailableReplicas).To(func(_ *viewQueryClient, _ context.Context, channels []string) (bool, error) {
			outside("watch")
			require.Equal(t, meta.VChannels, channels)
			return false, nil
		}).Build()
		defer available.UnPatch()
		load := mockey.Mock((*testReadHost).EnsureCollectionReady).To(func(_ *testReadHost, _ context.Context, db, name string) error {
			outside("load")
			require.Equal(t, "db", db)
			require.Equal(t, "alias", name)
			current = afterLoad
			return nil
		}).Build()
		defer load.UnPatch()
		c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host, AutoLoader: host, Observer: ObservabilityHooks{
			OnReadiness: func(context.Context) { outside("readiness") },
			OnLoad:      func(context.Context) { outside("cold") },
			OnReady:     func(context.Context) { outside("ready") },
			OnRetry: func(_ context.Context, err error) {
				require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
				outside("retry")
			},
		}})
		result, err := c.runWithPolicy(t.Context(), readPolicy{
			readSpec: readSpec{ReadRequest: &ReadRequest{
				DBName: "db", CollectionName: "alias", CollectionID: 55,
				Admission: testAdmission{
					loop: func(ctx context.Context, run func(context.Context) error) error {
						require.True(t, held)
						held = false
						outside("suspend")
						defer func() { outside("resume"); held = true }()
						return run(ctx)
					},
					AdmissionFunc: func(ctx context.Context, run func(context.Context) error) error {
						outside("acquire")
						held = true
						defer func() { held = false; outside("release") }()
						return run(ctx)
					},
				},
			}, kind: UpsertRead},
			build: func(_ context.Context, n int, read *boundRead) (dag.Attempt, error) {
				require.True(t, held)
				require.Same(t, afterLoad.Schema.CollectionSchema, read.ReadSchema)
				events = append(events, "build")
				if n == 1 {
					return readAttempt(t, n, merr.ErrCollectionNotLoaded)
				}
				a, err := readAttempt(t, n, nil)
				a.Decode = func(result *dag.RunResult) error {
					require.True(t, held)
					events = append(events, "decode")
					require.Equal(t, []any{2}, result.Outputs)
					return nil
				}
				return a, err
			},
		})
		require.NoError(t, err)
		require.NotNil(t, result)
		require.True(t, held)
		require.Equal(t, []string{
			"suspend", "readiness", "watch", "cold", "load", "ready", "acquire", "build", "release", "retry",
			"readiness", "cold", "load", "ready", "acquire", "build", "decode", "release", "resume",
		}, events)
	})
}

func TestReadPolicyRequery(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		host := &testReadHost{}
		lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(testCollection(t, 0), nil).Build()
		defer lookup.UnPatch()
		c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host})
		var bindings []*boundRead
		policy := readPolicy{
			readSpec: readSpec{ReadRequest: &ReadRequest{}, kind: searchRead},
			build: func(_ context.Context, n int, read *boundRead) (dag.Attempt, error) {
				bindings = append(bindings, read)
				if n == 1 {
					return readAttempt(t, n, merr.ErrInconsistentRequery)
				}
				return readAttempt(t, n, nil)
			},
		}
		result, err := c.runWithPolicy(t.Context(), policy)
		require.NoError(t, err)
		require.Equal(t, []any{2}, result.Outputs)
		require.NotSame(t, bindings[0], bindings[1])
		require.Len(t, bindings, 2)
		require.Equal(t, 2, lookup.Times())

		var last error
		policy.build = func(_ context.Context, n int, _ *boundRead) (dag.Attempt, error) {
			last = merr.Wrapf(merr.ErrInconsistentRequery, "attempt %d", n)
			return dag.Attempt{}, last
		}
		result, err = c.runWithPolicy(t.Context(), policy)
		require.Nil(t, result)
		require.Same(t, last, err)
		require.ErrorContains(t, err, "attempt 10")
		require.Equal(t, 12, lookup.Times())
	})
}

func TestReadPolicyRetained(t *testing.T) {
	host := &testReadHost{}
	c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host, AutoLoader: host})
	parent := frame.NewExecutionMeta(&frame.ReadBinding{CollectionID: 55, ReadSchema: testCollection(t, 1).Schema.CollectionSchema}, []frame.ShardPlan{})
	for _, failure := range []error{merr.ErrQueryViewNotReady, merr.ErrInconsistentRequery, merr.ErrCollectionNotLoaded} {
		_, err := c.runWithPolicy(t.Context(), readPolicy{
			readSpec: readSpec{ReadRequest: &ReadRequest{Time: TimeSpec{Retained: &parent}}},
			build: func(_ context.Context, n int, b *boundRead) (dag.Attempt, error) {
				require.Equal(t, 1, n)
				require.NotNil(t, b.RetainedPlans)
				return readAttempt(t, n, failure)
			},
		})
		require.ErrorIs(t, err, failure)
	}
}

func TestReadPolicyCancellation(t *testing.T) {
	paramtable.Init()
	host := &testReadHost{}
	lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(testCollection(t, 3), nil).Build()
	defer lookup.UnPatch()
	for _, tc := range []struct {
		name                   string
		cancelParent, deadline bool
		want                   error
	}{
		{"parent cause during backoff", true, false, merr.ErrServiceNotReady},
		{"child timeout after retry", false, false, context.DeadlineExceeded},
		{"insufficient time for backoff", false, true, merr.ErrInconsistentRequery},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				if tc.deadline {
					var done context.CancelFunc
					ctx, done = context.WithTimeout(ctx, 100*time.Millisecond)
					defer done()
				}
				c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host})
				calls := 0
				_, err := c.runWithPolicy(ctx, readPolicy{
					readSpec: readSpec{ReadRequest: &ReadRequest{Admission: AdmissionFunc(func(ctx context.Context, run func(context.Context) error) error {
						child, stop := context.WithTimeout(ctx, 10*time.Millisecond)
						defer stop()
						return run(child)
					})}},
					build: func(ctx context.Context, n int, _ *boundRead) (dag.Attempt, error) {
						calls++
						if n == 1 {
							if tc.cancelParent {
								time.AfterFunc(20*time.Millisecond, func() { cancel(merr.ErrServiceNotReady) })
							}
							return readAttempt(t, n, merr.ErrInconsistentRequery)
						}
						<-ctx.Done()
						return dag.Attempt{}, context.Cause(ctx)
					},
				})
				require.ErrorIs(t, err, tc.want)
				if tc.cancelParent || tc.deadline {
					require.Equal(t, 1, calls)
				} else {
					require.Equal(t, 2, calls)
					require.NoError(t, ctx.Err())
				}
			})
		})
	}
}

func TestReadPolicyReadinessFailures(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name                         string
		kind                         ReadPurpose
		lookupErr, watchErr, loadErr error
		loads                        int
		want                         error
	}{
		{name: "metadata unavailable", lookupErr: merr.ErrServiceUnavailable, want: merr.ErrServiceUnavailable},
		{name: "watch error", watchErr: merr.ErrQueryViewNotReady, want: merr.ErrQueryViewNotReady},
		{name: "DQL load error", loadErr: merr.ErrCollectionNotLoaded, loads: 1, want: merr.ErrCollectionNotLoaded},
		{name: "DML load view not ready", kind: DeleteRead, loadErr: merr.ErrQueryViewNotReady, loads: 2},
		{name: "DML load racing release", kind: UpsertRead, loadErr: merr.ErrCollectionNotLoaded, loads: 2},
		{name: "DML child timeout", kind: UpsertRead, loadErr: context.DeadlineExceeded, loads: 1, want: context.DeadlineExceeded},
		{name: "DML collection dropped", kind: DeleteRead, loadErr: merr.ErrCollectionNotFound, loads: 1, want: merr.ErrCollectionNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				host := &testReadHost{}
				lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(testCollection(t, 1), tc.lookupErr).Build()
				defer lookup.UnPatch()
				watch := mockey.Mock((*viewQueryClient).HasAvailableReplicas).Return(false, tc.watchErr).Build()
				defer watch.UnPatch()
				load := mockey.Mock((*testReadHost).EnsureCollectionReady).Return(mockey.Sequence(tc.loadErr).Then(nil)).Build()
				defer load.UnPatch()
				c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host, AutoLoader: host})
				req := &ReadRequest{}
				if tc.kind == DeleteRead {
					req.Time.BarrierMVCC = 5
				}
				reads := 0
				result, err := c.runWithPolicy(t.Context(), readPolicy{
					readSpec: readSpec{ReadRequest: req, kind: tc.kind},
					build: func(_ context.Context, n int, _ *boundRead) (dag.Attempt, error) {
						reads++
						return readAttempt(t, n, nil)
					},
				})
				require.Equal(t, tc.loads, load.Times())
				if tc.want != nil {
					require.ErrorIs(t, err, tc.want)
					require.Nil(t, result)
					require.Zero(t, reads)
				} else {
					require.NoError(t, err)
					require.Equal(t, []any{2}, result.Outputs)
					require.Equal(t, 1, reads)
				}
			})
		})
	}
}

func TestReadPolicyRejectsReplacedCollection(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		host := &testReadHost{}
		first, next := testCollection(t, 1), testCollection(t, 2)
		next.CollectionID = 56
		lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(mockey.Sequence(first, nil).Then(next, nil)).Build()
		defer lookup.UnPatch()
		refresh := mockey.Mock((*testReadHost).InvalidateCollection).Return().Build()
		defer refresh.UnPatch()
		c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host})
		result, err := c.runWithPolicy(t.Context(), readPolicy{
			readSpec: readSpec{ReadRequest: &ReadRequest{CollectionID: 55}, kind: UpsertRead},
			build: func(_ context.Context, n int, b *boundRead) (dag.Attempt, error) {
				require.Equal(t, 1, n)
				require.Equal(t, first.CollectionID, b.CollectionID)
				return readAttempt(t, n, merr.ErrQueryViewNotReady)
			},
		})
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
		require.Equal(t, 1, refresh.Times())
	})
}

func TestReadPolicyDeleteRebind(t *testing.T) {
	paramtable.Init()
	synctest.Test(t, func(t *testing.T) {
		host := &testReadHost{}
		first, next, replacement := testCollection(t, 1), testCollection(t, 2), testCollection(t, 3)
		next.PartitionIDs["p0"] = 20
		replacement.CollectionID++
		lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(mockey.Sequence(first, nil).Then(next, nil).Then(replacement, nil)).Build()
		defer lookup.UnPatch()
		clock := mockey.Mock((*testReadHost).AllocTimestamp).Return(mockey.Sequence(uint64(100), nil).Then(uint64(200), nil)).Build()
		defer clock.UnPatch()
		refresh := mockey.Mock((*testReadHost).InvalidateCollection).Return().Build()
		defer refresh.UnPatch()
		c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host, TSOProvider: host})
		req := &ReadRequest{CollectionName: "books", PartitionNames: []string{"p0"}}
		result, err := c.runWithPolicy(t.Context(), readPolicy{
			readSpec: readSpec{ReadRequest: req, kind: DeleteRead},
			build: func(_ context.Context, n int, read *boundRead) (dag.Attempt, error) {
				require.Equal(t, first.CollectionID, read.CollectionID)
				require.EqualValues(t, n, read.ReadSchema.GetVersion())
				require.Equal(t, []int64{int64(n * 10)}, read.PartitionIDs)
				require.EqualValues(t, n*100, read.BarrierMVCC)
				return readAttempt(t, n, merr.ErrQueryViewNotReady)
			},
		})
		require.Nil(t, result)
		require.ErrorIs(t, err, merr.ErrCollectionNotFound)
		require.Equal(t, 2, refresh.Times())
		require.Equal(t, 2, clock.Times())
		require.Zero(t, req.CollectionID)
	})
}

func TestReadPolicyDMLAutoLoadSwitch(t *testing.T) {
	host := &testReadHost{}
	lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(testCollection(t, 1), nil).Build()
	defer lookup.UnPatch()
	watch := mockey.Mock((*viewQueryClient).HasAvailableReplicas).Return(false, nil).Build()
	defer watch.UnPatch()
	enabled := mockey.Mock((*testReadHost).Enabled).Return(mockey.Sequence(true).Then(false)).Build()
	defer enabled.UnPatch()
	load := mockey.Mock((*testReadHost).EnsureCollectionReady).Return(merr.ErrCollectionNotLoaded).Build()
	defer load.UnPatch()
	c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host, AutoLoader: host})
	_, err := c.runWithPolicy(t.Context(), readPolicy{
		readSpec: readSpec{ReadRequest: &ReadRequest{}, kind: UpsertRead},
	})
	require.ErrorIs(t, err, merr.ErrCollectionNotLoaded)
	require.Equal(t, 1, load.Times())
	require.Equal(t, 2, enabled.Times())
}

func TestReadPolicyNonRetriable(t *testing.T) {
	host := &testReadHost{}
	lookup := mockey.Mock((*testReadHost).ResolveCollection).Return(testCollection(t, 1), nil).Build()
	defer lookup.UnPatch()
	disabled := mockey.Mock((*testReadHost).Enabled).Return(false).Build()
	defer disabled.UnPatch()
	c := testViewClient(t, ViewQueryClientConfig{MetadataProvider: host, AutoLoader: host})
	for _, failure := range []error{
		merr.WrapErrAsInputError(merr.ErrQueryViewNotReady),
		merr.Mark(merr.ErrQueryViewNotReady, context.DeadlineExceeded),
		merr.ErrCollectionNotLoaded,
		merr.ErrPartitionNotLoaded,
		merr.ErrServiceUnavailable,
	} {
		result, err := c.runWithPolicy(t.Context(), readPolicy{
			readSpec: readSpec{ReadRequest: &ReadRequest{}},
			build: func(_ context.Context, n int, _ *boundRead) (dag.Attempt, error) {
				require.Equal(t, 1, n)
				return readAttempt(t, n, failure)
			},
		})
		require.Nil(t, result)
		require.Equal(t, failure, err)
	}
}
