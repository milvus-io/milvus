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

package observation

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	resource "go.opentelemetry.io/proto/otlp/resource/v1"
	trace "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
)

func TestReadCollector(t *testing.T) {
	var c Collector
	str := func(key, val string) *common.KeyValue {
		return &common.KeyValue{Key: key, Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: val}}}
	}
	num := func(key string, val int64) *common.KeyValue {
		return &common.KeyValue{Key: key, Value: &common.AnyValue{Value: &common.AnyValue_IntValue{IntValue: val}}}
	}
	sample := &trace.Span{TraceId: bytes.Repeat([]byte{0x42}, 16), Name: "Find Limit Pk", Attributes: []*common.KeyValue{
		num("segment_id", 7), num("manifest_version", 3), num("pk_lookup.index_id", -100), num("pk_lookup.returned", 2), str("pk_lookup.path", "system_reader"),
	}}
	packet := &collector.ExportTraceServiceRequest{ResourceSpans: []*trace.ResourceSpans{{
		Resource:   &resource.Resource{Attributes: []*common.KeyValue{str("service.name", "segcore"), num("NodeID", 4)}},
		ScopeSpans: []*trace.ScopeSpans{{Spans: []*trace.Span{sample}}},
	}}}
	send := func() {
		b, err := proto.Marshal(packet)
		require.NoError(t, err)
		w := httptest.NewRecorder()
		c.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader(b)))
		require.Equal(t, http.StatusOK, w.Code)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // inspect exactly the evidence received so far
	const id = "42424242424242424242424242424242"
	missing := func() {
		_, err := c.await(ctx, id, 7)
		require.ErrorIs(t, err, context.Canceled)
	}
	missing()
	sample.Name = "Retrieve"
	send()
	missing()
	sample.Name = "Find Limit Pk"
	packet.ResourceSpans[0].Resource.Attributes[0] = str("service.name", "proxy")
	send()
	missing()
	packet.ResourceSpans[0].Resource.Attributes[0] = str("service.name", "segcore")
	send()
	_, err := c.await(ctx, "different", 7)
	require.ErrorIs(t, err, context.Canceled)
	_, err = c.await(ctx, id, 8)
	require.ErrorIs(t, err, context.Canceled)
	got, err := c.await(ctx, id, 7)
	require.NoError(t, c.confirm(id, []int64{7}))
	require.NoError(t, err)
	require.Equal(t, Read{Node: 4, Segment: 7, Manifest: 3, IndexID: -100, Returned: 2, Path: "system_reader"}, got)
	// An explicit zero is harmless. An absent, mistyped or ambiguous
	// count must fail even if the extra span arrives after confirmation.
	for _, tc := range []struct {
		name  string
		attrs []*common.KeyValue
	}{
		{"missing", nil},
		{"wrong type", []*common.KeyValue{str("pk_lookup.returned", "0")}},
		{"negative", []*common.KeyValue{num("pk_lookup.returned", -1)}},
		{"duplicate", []*common.KeyValue{num("pk_lookup.returned", 0), num("pk_lookup.returned", 1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sample.Attributes = append([]*common.KeyValue{num("segment_id", 8), str("pk_lookup.path", "system_reader")}, tc.attrs...)
			send()
			require.Contains(t, c.ambiguousReads(), id)
			_, _, err := c.AwaitProbe(ctx, id, []Read{got}, false)
			require.ErrorContains(t, err, "unexpected reads")
			c.calls[id] = c.calls[id][:1]
		})
	}
	// A second span for the accepted segment must also fail the probe.
	sample.Attributes = []*common.KeyValue{num("segment_id", 8), str("pk_lookup.path", "system_reader"), num("pk_lookup.returned", 0)}
	send()
	require.Empty(t, c.ambiguousReads())
	sample.Attributes = []*common.KeyValue{num("segment_id", 7), num("manifest_version", 2), str("pk_lookup.path", "pk2offset")}
	send()
	require.Len(t, c.ambiguousReads()[id], 3)
	_, err = c.await(ctx, id, 7)
	require.ErrorContains(t, err, "ambiguous")
}

func TestReadCollectorRejectsInvalidBatch(t *testing.T) {
	var c Collector
	w := httptest.NewRecorder()
	c.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader([]byte{0xff})))
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Empty(t, c.calls)
}

func TestHandoffRequiresStreamingEvidence(t *testing.T) {
	sn := Read{Node: 5, Segment: 7, Returned: 3, Path: "growing_pk2offset"}
	c := Collector{calls: map[string][]Read{
		"sn":        {sn},
		"qn":        {{Node: 4, Segment: 8, Manifest: 2, Path: "pk2offset"}},
		"both":      {sn, {Node: 4, Segment: 8, Manifest: 2, Path: "pk2offset"}},
		"duplicate": {sn, sn},
	}}
	require.True(t, c.FromStreamingOnly("sn", 5, 7, 3))
	require.False(t, c.FromStreamingOnly("sn", 4, 7, 3))
	for _, id := range []string{"absent", "qn", "both", "duplicate"} {
		require.False(t, c.FromStreamingOnly(id, 5, 7, 3))
	}
	require.Empty(t, c.ambiguousReads())
	c.calls["sn"] = append(c.calls["sn"], Read{Node: 4, Segment: 7})
	require.Len(t, c.ambiguousReads()["sn"], 2)
}

func TestHandoffRequiresBothSegments(t *testing.T) {
	old := &milvuspb.QuerySegmentInfo{SegmentID: 7, State: commonpb.SegmentState_Sealed}
	next := &milvuspb.QuerySegmentInfo{SegmentID: 8, State: commonpb.SegmentState_Growing}
	ids := []int64{7, 8}
	require.False(t, AllSealed([]*milvuspb.QuerySegmentInfo{old, old}, ids))
	require.False(t, AllSealed([]*milvuspb.QuerySegmentInfo{old, next}, ids))
	next.State = commonpb.SegmentState_Flushed
	require.True(t, AllSealed([]*milvuspb.QuerySegmentInfo{next, old}, ids))
	next.IsSorted = true
	require.False(t, AllSealed([]*milvuspb.QuerySegmentInfo{old, next}, ids))
}

func TestReadCollectorDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c Collector
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		want := Read{Node: 4, Segment: 7, Manifest: 2, Returned: 1, Path: "system_reader"}
		go func() {
			// Deliver after the last 100ms tick but before the deadline.
			time.Sleep(14990 * time.Millisecond)
			c.mu.Lock()
			defer c.mu.Unlock()
			c.calls = map[string][]Read{"late": {want}}
		}()
		time.Sleep(time.Millisecond) // Keep the final tick just past the deadline.
		got, err := c.await(ctx, "late", 7)
		require.NoError(t, err)
		require.Equal(t, want, got)
	})
}

func TestReadCollectorTracksBothSegments(t *testing.T) {
	for _, duplicate := range []int64{7, 8} {
		c := Collector{calls: map[string][]Read{"q": {{Segment: 8}, {Segment: 7}}}}
		for _, segment := range []int64{7, 8} {
			_, err := c.await(t.Context(), "q", segment)
			require.NoError(t, err)
		}
		require.NoError(t, c.confirm("q", []int64{7, 8}))
		require.Empty(t, c.ambiguousReads())
		c.calls["q"] = append(c.calls["q"], Read{Segment: duplicate})
		require.Len(t, c.ambiguousReads()["q"], 3)
	}
}

func TestReadCollectorRequiresBothReadersOnOneTrace(t *testing.T) {
	old := Read{Node: 4, Segment: 7, Manifest: 3, Returned: 1, Path: "system_reader"}
	next := Read{Node: 4, Segment: 8, Manifest: 2, Returned: 1, Path: "system_reader"}
	want := []Read{old, next}
	badOld, badNext := old, next
	badOld.Path, badNext.Path = "pk2offset", "pk2offset"
	pending := badOld
	pending.Manifest--
	c := Collector{calls: map[string][]Read{
		"first":     {old, badNext},
		"second":    {badOld, next},
		"mixed":     {pending, badNext},
		"held":      {next, pending},
		"published": {next, old},
		"partial":   {old},
	}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // Only use observations already available for this trace.
	for _, trace := range []string{"first", "second", "mixed"} {
		_, _, err := c.AwaitProbe(ctx, trace, want, true)
		require.ErrorContains(t, err, trace)
	}
	_, _, err := c.AwaitProbe(ctx, "partial", want, true)
	require.ErrorIs(t, err, context.Canceled)

	_, ready, err := c.AwaitProbe(ctx, "held", []Read{pending, next}, true)
	require.NoError(t, err)
	require.True(t, ready)
	_, ready, err = c.AwaitProbe(ctx, "held", want, true)
	require.NoError(t, err)
	require.False(t, ready)
	_, _, err = c.AwaitProbe(ctx, "held", want, false)
	require.Error(t, err) // Reload requires both published readers immediately.
	got, ready, err := c.AwaitProbe(ctx, "published", want, false)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, want, got)
	for _, wrong := range []Read{
		{Node: 5, Segment: 8, Manifest: 2, Returned: 1, Path: "system_reader"},
		{Node: 4, Segment: 8, Manifest: 1, Returned: 1, Path: "system_reader"},
		{Node: 4, Segment: 8, Manifest: 2, Returned: 2, Path: "system_reader"},
	} {
		c.calls["wrong"] = []Read{old, wrong}
		_, _, err := c.AwaitProbe(ctx, "wrong", want, true)
		require.Error(t, err)
	}
}

func TestUnexpectedSegment(t *testing.T) {
	want := []Read{{Node: 4, Segment: 7, Returned: 1, Manifest: 1, Path: "pk2offset"}, {Node: 4, Segment: 8, Returned: 1, Manifest: 2, Path: "system_reader"}}
	for _, extra := range []Read{{Node: 4, Segment: 999, Manifest: 1, Returned: 1, Path: "pk2offset"}, {Node: 5, Segment: 999, Returned: 1, Path: "growing_pk2offset"}} {
		c := Collector{calls: map[string][]Read{"early": append([]Read{extra}, want...), "late": want}}
		_, _, err := c.AwaitProbe(t.Context(), "early", want, false)
		require.ErrorContains(t, err, "unexpected reads")
		_, ready, err := c.AwaitProbe(t.Context(), "late", want, false)
		require.NoError(t, err)
		require.True(t, ready)
		empty := extra
		empty.Returned = 0
		c.calls["late"] = append(c.calls["late"], empty)
		require.Empty(t, c.ambiguousReads())
		c.calls["late"] = append(c.calls["late"], extra)
		require.Contains(t, c.ambiguousReads(), "late")
	}
}

func TestGrowingIdentity(t *testing.T) {
	sn := Read{Node: 5, Segment: 7, Returned: 3, Path: "growing_pk2offset"}
	c := Collector{calls: map[string][]Read{"g": {sn}}}
	got, err := c.AwaitGrowing(t.Context(), "g", 5, 3)
	require.NoError(t, err)
	require.Equal(t, sn, got)
	require.False(t, c.FromStreamingOnly("g", 5, 8, 3))
	require.False(t, c.FromStreamingOnly("g", 5, 7, 2))
	for _, wrong := range []Read{{Node: 5}, {Node: 5, Segment: 7, Returned: 3, Path: "pk2offset"}, {Node: 4, Segment: 7, Returned: 3, Path: "growing_pk2offset"}} {
		c.calls["wrong"] = []Read{wrong}
		_, err = c.AwaitGrowing(t.Context(), "wrong", 5, 3)
		require.Error(t, err)
	}
}

func TestReaderProgressPerSegment(t *testing.T) {
	original := Read{Node: 4, Segment: 7, Returned: 1, Manifest: 2, Path: "system_reader"}
	replacement := Read{Node: 4, Segment: 8, Returned: 1, Manifest: 2, Path: "system_reader"}
	old, stalePeer := original, replacement
	old.Manifest, old.Path = 1, "pk2offset"
	stalePeer.Manifest, stalePeer.Path = 1, "pk2offset"
	want := []Read{original, replacement}
	c := Collector{calls: map[string][]Read{
		"F": {old, replacement}, "wait": {old, replacement}, "rollback": {original, stalePeer},
		"I": want, "limit": {old}, "sn": {{Node: 5, Segment: 7, Returned: 1, Path: "growing_pk2offset"}},
	}}
	_, ready, err := c.AwaitProbe(t.Context(), "F", []Read{old, replacement}, true)
	require.NoError(t, err)
	require.True(t, ready)
	_, ready, err = c.AwaitProbe(t.Context(), "wait", want, true)
	require.NoError(t, err)
	require.False(t, ready)
	_, _, err = c.AwaitProbe(t.Context(), "rollback", want, true)
	require.ErrorContains(t, err, "reader regressed")
	_, ready, err = c.AwaitProbe(t.Context(), "I", want, true)
	require.NoError(t, err)
	require.True(t, ready)
	_, _, err = c.AwaitProbe(t.Context(), "limit", want[:1], true)
	require.ErrorContains(t, err, "reader regressed")
	require.False(t, c.FromStreamingOnly("sn", 5, 7, 1))
	// An unfinished probe must pin the peer that already used its reader.
	partial := Collector{calls: c.calls}
	_, ready, err = partial.AwaitProbe(t.Context(), "wait", want, true)
	require.NoError(t, err)
	require.False(t, ready)
	_, _, err = partial.AwaitProbe(t.Context(), "rollback", want, true)
	require.ErrorContains(t, err, "reader regressed")
}

func TestPinnedReadCannotResetFreshReader(t *testing.T) {
	before := Read{Segment: 7, Node: 3, Manifest: 1, Returned: 3, Path: "pk2offset"}
	after := Read{Segment: 7, Node: 3, Manifest: 2, Returned: 3, Path: "system_reader"}
	c := Collector{calls: map[string][]Read{"fresh": {after}, "old": {before}, "late": {before}}}
	_, ok, err := c.AwaitProbe(t.Context(), "fresh", []Read{after}, false)
	require.NoError(t, err)
	require.True(t, ok)
	require.Error(t, c.AwaitPinned(t.Context(), "old", after))
	require.NoError(t, c.AwaitPinned(t.Context(), "old", before))
	_, _, err = c.AwaitProbe(t.Context(), "late", []Read{before}, false)
	require.ErrorContains(t, err, "regressed")
}

func TestWrongReaderIdentity(t *testing.T) {
	want := Read{Segment: 7, Node: 4, Returned: 1, Manifest: 5, Path: "system_reader", IndexID: -100}
	for _, field := range []string{"user", "missing", "version"} {
		bad := want
		switch field {
		case "user":
			bad.IndexID = 33
		case "missing":
			bad.IndexID = 0
		case "version":
			bad.Manifest++
		}
		c := Collector{calls: map[string][]Read{"bad": {bad}}}
		_, _, err := c.AwaitProbe(t.Context(), "bad", []Read{want}, true)
		require.Error(t, err, field)
	}
}

func TestPeerManifestCatchUp(t *testing.T) {
	for _, want := range []Read{
		{Node: 4, Segment: 7, Returned: 4096, Manifest: 3, Path: "pk2offset"},
		{Node: 4, Segment: 7, Returned: 4096, Manifest: 3, Path: "system_reader", IndexID: -100},
	} {
		old := want
		old.Manifest--
		bad := old
		bad.IndexID = 101
		c := Collector{calls: map[string][]Read{"old": {old}, "bad": {bad}, "now": {want}}}
		_, _, err := c.AwaitProbe(t.Context(), "bad", []Read{want}, true)
		require.Error(t, err)
		_, _, err = c.AwaitProbe(t.Context(), "old", []Read{want}, false)
		require.Error(t, err, "reload requires the exact revision")
		_, ready, err := c.AwaitProbe(t.Context(), "old", []Read{want}, true)
		require.NoError(t, err)
		require.False(t, ready)
		_, ready, err = c.AwaitProbe(t.Context(), "now", []Read{want}, true)
		require.NoError(t, err)
		require.True(t, ready)
		_, _, err = c.AwaitProbe(t.Context(), "old", []Read{want}, true)
		require.ErrorContains(t, err, "reader regressed")
	}
}

func TestCatalogHandoffWithoutManifestChange(t *testing.T) {
	before := Read{Node: 4, Segment: 7, Returned: 3, Manifest: 5, Path: "pk2offset"}
	after := before
	after.Path, after.IndexID = "system_reader", -100
	c := Collector{calls: map[string][]Read{"pending": {before}, "ready": {after}, "late": {before}}}
	for _, allowOlder := range []bool{true, false} {
		_, _, err := c.AwaitProbe(t.Context(), "pending", []Read{after}, allowOlder)
		require.Error(t, err)
	}
	for _, bad := range []Read{
		{Node: 4, Segment: 7, Returned: 2, Manifest: 5, Path: "pk2offset"},
		{Node: 4, Segment: 7, Returned: 3, Manifest: 4, Path: "pk2offset"},
		{Node: 4, Segment: 7, Returned: 3, Manifest: 5, Path: "system_reader", IndexID: 100},
	} {
		c.calls["bad"] = []Read{bad}
		_, err := c.AwaitCatalogRead(t.Context(), "bad", after)
		require.Error(t, err)
	}
	got, err := c.AwaitCatalogRead(t.Context(), "pending", after)
	require.NoError(t, err)
	require.Equal(t, before, got)
	got, err = c.AwaitCatalogRead(t.Context(), "ready", after)
	require.NoError(t, err)
	require.Equal(t, after, got)
	_, err = c.AwaitCatalogRead(t.Context(), "late", after)
	require.ErrorContains(t, err, "regressed")
}

func TestPinnedMixNeedsBothOriginalReaders(t *testing.T) {
	left := Read{Segment: 7, Node: 3, Manifest: 1, Returned: 2048, Path: "system_reader", IndexID: -100}
	right := left
	right.Segment = 8
	output := left
	output.Segment = 9
	output.Returned = 4096
	c := Collector{calls: map[string][]Read{"held": {right, left}, "mixed": {left, right, output}}}
	require.NoError(t, c.AwaitPinned(t.Context(), "held", left, right))
	require.Error(t, c.AwaitPinned(t.Context(), "held", left))
	require.Error(t, c.AwaitPinned(t.Context(), "held", left, right, right))
	require.Error(t, c.AwaitPinned(t.Context(), "mixed", left, right))
	right.Manifest++
	require.Error(t, c.AwaitPinned(t.Context(), "held", left, right))
}
