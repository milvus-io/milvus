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

package pklookup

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
	var c readCollector
	str := func(key, val string) *common.KeyValue {
		return &common.KeyValue{Key: key, Value: &common.AnyValue{Value: &common.AnyValue_StringValue{StringValue: val}}}
	}
	num := func(key string, val int64) *common.KeyValue {
		return &common.KeyValue{Key: key, Value: &common.AnyValue{Value: &common.AnyValue_IntValue{IntValue: val}}}
	}
	sample := &trace.Span{TraceId: bytes.Repeat([]byte{0x42}, 16), Name: "Find Limit Pk", Attributes: []*common.KeyValue{
		num("segment_id", 7), num("manifest_version", 3), num("readable_version", 90), num("pk_lookup.returned", 2), str("pk_lookup.path", "system_reader"),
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
	require.NoError(t, err)
	require.Equal(t, observation{Node: 4, Segment: 7, Manifest: 3, Readable: 90, Returned: 2, Path: "system_reader"}, got)
	// One request can read two sealed segments. A conflicting span for
	// the already accepted segment in a later batch must still fail it.
	sample.Attributes = []*common.KeyValue{num("segment_id", 8), str("pk_lookup.path", "system_reader")}
	send()
	require.Empty(t, c.ambiguousReads())
	sample.Attributes = []*common.KeyValue{num("segment_id", 7), num("manifest_version", 2), str("pk_lookup.path", "pk2offset")}
	send()
	require.Len(t, c.ambiguousReads()[id], 2)
	_, err = c.await(ctx, id, 7)
	require.ErrorContains(t, err, "ambiguous")
}

func TestReadCollectorRejectsInvalidBatch(t *testing.T) {
	var c readCollector
	w := httptest.NewRecorder()
	c.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", bytes.NewReader([]byte{0xff})))
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Empty(t, c.calls)
}

func TestHandoffRequiresStreamingEvidence(t *testing.T) {
	c := readCollector{calls: map[string][]observation{
		"sn":        {{Node: 5}},
		"qn":        {{Node: 4, Segment: 8, Manifest: 2, Path: "pk2offset"}},
		"both":      {{Node: 5}, {Node: 4, Segment: 8, Manifest: 2, Path: "pk2offset"}},
		"duplicate": {{Node: 5}, {Node: 5}},
	}}
	require.True(t, c.fromStreamingOnly("sn", 5))
	require.False(t, c.fromStreamingOnly("sn", 4))
	for _, id := range []string{"absent", "qn", "both", "duplicate"} {
		require.False(t, c.fromStreamingOnly(id, 5))
	}
	require.Empty(t, c.ambiguousReads())
	c.calls["sn"] = append(c.calls["sn"], observation{Node: 4, Segment: 7})
	require.Len(t, c.ambiguousReads()["sn"], 2)
}

func TestHandoffRequiresBothSegments(t *testing.T) {
	old := &milvuspb.QuerySegmentInfo{SegmentID: 7, State: commonpb.SegmentState_Sealed}
	next := &milvuspb.QuerySegmentInfo{SegmentID: 8, State: commonpb.SegmentState_Growing}
	ids := []int64{7, 8}
	require.False(t, allSealed([]*milvuspb.QuerySegmentInfo{old, old}, ids))
	require.False(t, allSealed([]*milvuspb.QuerySegmentInfo{old, next}, ids))
	next.State = commonpb.SegmentState_Flushed
	require.True(t, allSealed([]*milvuspb.QuerySegmentInfo{next, old}, ids))
	next.IsSorted = true
	require.False(t, allSealed([]*milvuspb.QuerySegmentInfo{old, next}, ids))
}

func TestReadCollectorDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c readCollector
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		want := observation{Node: 4, Segment: 7, Manifest: 2, Returned: 1, Path: "system_reader"}
		go func() {
			// Deliver after the last 100ms tick but before the deadline.
			time.Sleep(14990 * time.Millisecond)
			c.mu.Lock()
			defer c.mu.Unlock()
			c.calls = map[string][]observation{"late": {want}}
		}()
		time.Sleep(time.Millisecond) // Keep the final tick just past the deadline.
		got, err := c.await(ctx, "late", 7)
		require.NoError(t, err)
		require.Equal(t, want, got)
	})
}

func TestReadCollectorTracksBothSegments(t *testing.T) {
	for _, duplicate := range []int64{7, 8} {
		c := readCollector{calls: map[string][]observation{"q": {{Segment: 8}, {Segment: 7}}}}
		for _, segment := range []int64{7, 8} {
			_, err := c.await(t.Context(), "q", segment)
			require.NoError(t, err)
		}
		require.Empty(t, c.ambiguousReads())
		c.calls["q"] = append(c.calls["q"], observation{Segment: duplicate})
		require.Len(t, c.ambiguousReads()["q"], 2)
	}
}

func TestReadCollectorRequiresBothReadersOnOneTrace(t *testing.T) {
	old := observation{Node: 4, Segment: 7, Manifest: 3, Returned: 1, Path: "system_reader"}
	next := observation{Node: 4, Segment: 8, Manifest: 2, Returned: 1, Path: "system_reader"}
	want := []observation{old, next}
	badOld, badNext := old, next
	badOld.Path, badNext.Path = "pk2offset", "pk2offset"
	pending := badOld
	pending.Manifest--
	c := readCollector{calls: map[string][]observation{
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
		_, _, err := c.awaitProbe(ctx, trace, want, true)
		require.ErrorContains(t, err, trace)
	}
	_, _, err := c.awaitProbe(ctx, "partial", want, true)
	require.ErrorIs(t, err, context.Canceled)

	_, ready, err := c.awaitProbe(ctx, "held", []observation{pending, next}, true)
	require.NoError(t, err)
	require.True(t, ready)
	_, ready, err = c.awaitProbe(ctx, "held", want, true)
	require.NoError(t, err)
	require.False(t, ready)
	_, _, err = c.awaitProbe(ctx, "held", want, false)
	require.Error(t, err) // Reload requires both published readers immediately.
	got, ready, err := c.awaitProbe(ctx, "published", want, false)
	require.NoError(t, err)
	require.True(t, ready)
	require.Equal(t, want, got)
	for _, wrong := range []observation{
		{Node: 5, Segment: 8, Manifest: 2, Returned: 1, Path: "system_reader"},
		{Node: 4, Segment: 8, Manifest: 1, Returned: 1, Path: "system_reader"},
		{Node: 4, Segment: 8, Manifest: 2, Returned: 2, Path: "system_reader"},
	} {
		c.calls["wrong"] = []observation{old, wrong}
		_, _, err := c.awaitProbe(ctx, "wrong", want, true)
		require.Error(t, err)
	}
}
