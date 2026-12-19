//go:build test && dynamic

package execution

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	mock_segcore "github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/execution/executiontest"
)

func newScanMembers(t testing.TB, ts *executiontest.Segments, count int) []SegmentSearchMember {
	t.Helper()
	members := make([]SegmentSearchMember, count)
	for i := range members {
		r, err := mock_segcore.GenQueryRequest(ts.Collection.GetCCollection(), ts.SegmentIDs, 1, 3, ts.Collection.ID())
		require.NoError(t, err)
		p, err := PrepareViewSearch(t.Context(), ts.Collection, r, ts.Segments, 1)
		require.NoError(t, err)
		t.Cleanup(p.Release)
		members[i] = SegmentSearchMember{Context: t.Context(), Input: p}
	}
	return members
}

func TestMergedScanConcurrentReaders(t *testing.T) {
	ts := executiontest.NewSegments(t, 4, 100, executiontest.Options{SkipSearchReq: true})
	t.Cleanup(ts.Cleanup)
	members := newScanMembers(t, ts, 4)
	for _, segment := range ts.Segments {
		t.Run("segment", func(t *testing.T) {
			t.Parallel()
			for range 8 {
				func() {
					group := append([]SegmentSearchMember(nil), members...)
					for i := range group {
						group[i].Part = &ViewSearchPart{}
						group[i].DeferExport = true
						defer group[i].Part.Release()
					}
					errs, err := ScanMergedViewSegment(t.Context(), segment, group)
					require.NoError(t, err)
					require.Empty(t, errs)
					for _, m := range group {
						require.NotNil(t, m.Part.result)
					}
				}()
			}
		})
	}
}

type pausedMergedSegment struct {
	segments.Segment
	entered chan struct{}
	resume  chan struct{}
}

func (s pausedMergedSegment) Search(ctx context.Context, req *segcore.SearchRequest) (*segcore.SearchResult, error) {
	close(s.entered)
	select {
	case <-s.resume:
		return s.Segment.Search(ctx, req)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestMergedScanCancellationDuringEviction(t *testing.T) {
	ts := executiontest.NewSegments(t, 2, 100, executiontest.Options{SkipSearchReq: true})
	t.Cleanup(ts.Cleanup)
	members := newScanMembers(t, ts, 4)
	owner, cancel := context.WithCancel(t.Context())
	defer cancel()
	members[0].Context = owner
	scan := func(s segments.Segment, second int) ([]error, error) {
		m := []SegmentSearchMember{members[0], members[second]}
		for i := range m {
			m[i].Part = &ViewSearchPart{}
			defer m[i].Part.Release()
		}
		return ScanMergedViewSegment(t.Context(), s, m)
	}
	gate := pausedMergedSegment{ts.Segments[0], make(chan struct{}), make(chan struct{})}
	done := make(chan struct{})
	var errs []error
	var failure error
	go func() { defer close(done); errs, failure = scan(gate, 1) }()
	select {
	case <-gate.entered:
	case <-done:
		t.Fatalf("scan returned before reaching segment: %v", failure)
	}
	cancel()
	// Hit the borrowed group, then evict it with two equal-NQ groups.
	for _, second := range []int{1, 2, 3} {
		es, err := scan(ts.Segments[1], second)
		if err != nil || len(es) != 2 || es[1] != nil {
			t.Errorf("second member %d: %v, %v", second, err, es)
		}
	}
	close(gate.resume)
	<-done
	require.NoError(t, failure)
	require.Len(t, errs, 2)
	require.ErrorIs(t, errs[0], context.Canceled)
	require.NoError(t, errs[1])
}

// Each iteration starts cold and scans eight sealed segments. Defer export
// to isolate input preparation, native search and result splitting.
func BenchmarkMergedViewSegment(b *testing.B) {
	ts := executiontest.NewSegments(b, 8, 100, executiontest.Options{SkipSearchReq: true})
	b.Cleanup(ts.Cleanup)
	members := newScanMembers(b, ts, 4)
	for _, tc := range []struct {
		name   string
		widths []int
	}{
		{"Full", []int{4}}, {"Partial", []int{4, 2}}, {"Churn", []int{2, 3, 4}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for j, s := range ts.Segments {
					group := members[:tc.widths[j%len(tc.widths)]]
					for i := range group {
						group[i].Part = &ViewSearchPart{}
						group[i].DeferExport = true
					}
					es, err := ScanMergedViewSegment(b.Context(), s, group)
					for _, m := range group {
						m.Part.Release()
					}
					if err != nil || len(es) != 0 {
						b.Fatalf("scan: %v, %v", err, es)
					}
				}
				members[0].Input.merged.clear()
			}
			b.ReportMetric(float64(len(ts.Segments)), "scans/op")
		})
	}
}
