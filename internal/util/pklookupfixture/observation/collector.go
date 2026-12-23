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
	"context"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Collect only completed Find Limit Pk calls. A trace ID belongs to one
// request and cannot be reused by later probes, even across Release/Load.
type Read struct {
	Node, Segment, Manifest, Readable, Returned, IndexID int64
	Path                                                 string
}

type Collector struct {
	mu      sync.Mutex
	calls   map[string][]Read
	checked map[string][]int64
	// Segment IDs are unique for the life of this single-node MiniCluster.
	// Remember each reader even while its peer is still converging.
	sealed         map[int64]Read
	batches, spans int
	lastError      error
}

func (c *Collector) Serve(t *testing.T) string {
	srv := httptest.NewServer(c)
	// Suite cleanup runs after MiniCluster teardown. Drain pending HTTP
	// handlers before checking for spans delivered in a later OTLP batch.
	t.Cleanup(func() {
		srv.Close()
		for trace, calls := range c.ambiguousReads() {
			t.Errorf("ambiguous reads for trace %s after export: %+v", trace, calls)
		}
	})
	return srv.Listener.Addr().String()
}

// Native OTLP/HTTP posts to the endpoint root and Go adds /v1/traces.
func (c *Collector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var data collector.ExportTraceServiceRequest
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 16<<20))
	if err == nil {
		err = proto.Unmarshal(body, &data)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		c.lastError = err
		http.Error(w, "invalid trace batch", http.StatusBadRequest)
		return
	}
	c.batches++
	for _, resource := range data.GetResourceSpans() {
		attrs := resource.GetResource().GetAttributes()
		if attr(attrs, "service.name").GetStringValue() != "segcore" {
			continue
		}
		node := attr(attrs, "NodeID").GetIntValue()
		for _, scope := range resource.GetScopeSpans() {
			for _, span := range scope.GetSpans() {
				c.spans++
				if span.GetName() != "Find Limit Pk" {
					continue
				}
				a := span.GetAttributes()
				key := hex.EncodeToString(span.GetTraceId())
				if c.calls == nil {
					c.calls = make(map[string][]Read)
				}
				c.calls[key] = append(c.calls[key], Read{
					Node: node, Segment: attr(a, "segment_id").GetIntValue(),
					Manifest: attr(a, "manifest_version").GetIntValue(),
					Readable: readableVersion(a),
					IndexID:  attr(a, "pk_lookup.index_id").GetIntValue(),
					Returned: returnedRows(a),
					Path:     attr(a, "pk_lookup.path").GetStringValue(),
				})
			}
		}
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK) // Empty ExportTraceServiceResponse.
}

func readableVersion(attrs []*common.KeyValue) int64 {
	if attr(attrs, "pk_lookup.path").GetStringValue() == "growing_pk2offset" {
		return 0
	}
	return nonNegative(attrs, "readable_version")
}

// Neither an absent version nor a malformed count is an explicit zero.
func returnedRows(attrs []*common.KeyValue) int64 { return nonNegative(attrs, "pk_lookup.returned") }

func nonNegative(attrs []*common.KeyValue, key string) int64 {
	var count int64 = -1
	for _, kv := range attrs {
		if kv.GetKey() != key {
			continue
		}
		value, ok := kv.GetValue().GetValue().(*common.AnyValue_IntValue)
		if !ok || value.IntValue < 0 || count >= 0 {
			return -1
		}
		count = value.IntValue
	}
	return count
}

func attr(values []*common.KeyValue, key string) *common.AnyValue {
	for _, kv := range values {
		if kv.GetKey() == key {
			return kv.GetValue()
		}
	}
	return nil
}

// Each probe uses a fresh trace ID. A two-segment probe can arrive in
// separate batches. A streaming-only retry permits no other calls.
func (c *Collector) matchesLocked(trace string, segment int64) []Read {
	var matches []Read
	for _, v := range c.calls[trace] {
		if segment == 0 || v.Segment == segment {
			matches = append(matches, v)
		}
	}
	return matches
}

// Only zero-row probes may come from outside the expected sealed view.
// A growing-only request (segment wildcard 0) must have exactly one call.
func (c *Collector) validLocked(trace string, segments []int64) bool {
	for _, id := range segments {
		if len(c.matchesLocked(trace, id)) != 1 {
			return false
		}
	}
	for _, call := range c.calls[trace] {
		if call.Returned < 0 || call.Readable < 0 {
			return false
		}
		if slices.Contains(segments, 0) || slices.Contains(segments, call.Segment) {
			continue
		}
		if call.Returned != 0 || call.Segment <= 0 || call.Node <= 0 || call.Path == "" {
			return false
		}
	}
	return len(segments) > 0
}

func (c *Collector) confirm(trace string, segments []int64, sealed ...Read) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.validLocked(trace, segments) {
		return merr.WrapErrServiceInternalMsg("unexpected reads for trace %s segments %v: %+v", trace, segments, c.calls[trace])
	}
	// A fresh query under immediate handoff may wait for the first
	// publication, but must not regress after observing a system reader.
	for _, obs := range sealed {
		if prev, ok := c.sealed[obs.Segment]; ok && (obs.Manifest < prev.Manifest || obs.Readable < prev.Readable || (prev.Path == "system_reader" && obs.Path != "system_reader")) {
			return merr.WrapErrServiceInternalMsg("reader regressed on trace %s: previous %+v, observed %+v", trace, prev, obs)
		}
	}
	if len(sealed) > 0 && c.sealed == nil {
		c.sealed = make(map[int64]Read)
	}
	for _, obs := range sealed {
		c.sealed[obs.Segment] = obs
	}
	if c.checked == nil {
		c.checked = make(map[string][]int64)
	}
	c.checked[trace] = segments
	return nil
}

func (c *Collector) ambiguousReads() map[string][]Read {
	c.mu.Lock()
	defer c.mu.Unlock()
	bad := make(map[string][]Read)
	for trace, segments := range c.checked {
		if !c.validLocked(trace, segments) {
			bad[trace] = c.calls[trace]
		}
	}
	return bad
}

func (c *Collector) await(ctx context.Context, trace string, segment int64) (Read, error) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		c.mu.Lock()
		matches := c.matchesLocked(trace, segment)
		switch len(matches) {
		case 0:
			if err := ctx.Err(); err != nil {
				defer c.mu.Unlock()
				return Read{}, merr.Wrapf(err, "missing Find Limit Pk for trace %s segment %d (batches=%d native spans=%d decode error=%v observed=%v)", trace, segment, c.batches, c.spans, c.lastError, c.calls[trace])
			}
			c.mu.Unlock()
		case 1:
			c.mu.Unlock()
			return matches[0], nil
		default:
			c.mu.Unlock()
			return Read{}, merr.WrapErrServiceInternalMsg("ambiguous reads for %s: %v", trace, matches)
		}
		select {
		case <-ctx.Done():
			// Inspect the last partial polling interval under the same lock.
		case <-ticker.C:
		}
	}
}

// AwaitCatalogRead checks a live V3 segment after a catalog-only completion.
// A binding to the same manifest may reuse its pre-index read. A refreshed
// binding must use the exact system reader. Neither may regress after refresh.
func (c *Collector) AwaitCatalogRead(ctx context.Context, trace string, system Read) (Read, error) {
	got, err := c.await(ctx, trace, system.Segment)
	if err != nil {
		return Read{}, err
	}
	fallback := system
	fallback.Path, fallback.IndexID = "pk2offset", 0
	if system.Manifest <= 0 || system.Path != "system_reader" || system.IndexID >= 0 || (got != fallback && got != system) {
		return Read{}, merr.WrapErrServiceInternalMsg("trace %s: expected %+v or %+v, observed %+v", trace, fallback, system, got)
	}
	return got, c.confirm(trace, []int64{system.Segment}, got)
}

// All segments must match on one request. An older fallback may require a
// fresh query, but it must never hide an invalid result on another segment.
func (c *Collector) AwaitProbe(ctx context.Context, trace string, want []Read, allowOlder bool) ([]Read, bool, error) {
	got := make([]Read, 0, len(want))
	ids := make([]int64, 0, len(want))
	ready := true
	for _, expected := range want {
		obs, err := c.await(ctx, trace, expected.Segment)
		if err != nil {
			return nil, false, err
		}
		ids = append(ids, expected.Segment)
		got = append(got, obs)
		if obs.Node == expected.Node && obs.Returned == expected.Returned {
			if obs.Path == expected.Path && obs.Manifest == expected.Manifest && obs.IndexID == expected.IndexID && obs.Readable == expected.Readable {
				continue
			}
			if allowOlder && obs.Manifest > 0 && obs.Manifest < expected.Manifest {
				// A peer index can advance the manifest before the QN applies
				// it. Retry only an identical reader or the pre-index fallback.
				// confirm still rejects a regression on any observed segment.
				same := obs.Path == expected.Path && obs.IndexID == expected.IndexID && obs.Readable == expected.Readable
				fallback := expected.Path == "system_reader" && obs.Path == "pk2offset" && obs.IndexID == 0 && obs.Readable <= expected.Readable
				if fallback || (len(want) == 1 && same) {
					ready = false
					continue
				}
			}
		}
		return nil, false, merr.WrapErrServiceInternalMsg("trace %s: expected %+v, observed %+v", trace, expected, obs)
	}
	if err := c.confirm(trace, ids, got...); err != nil {
		return nil, false, err
	}
	return got, ready, nil
}

// AwaitGrowing identifies the original segment before Flush assigns a sealed view.
func (c *Collector) AwaitGrowing(ctx context.Context, trace string, node, rows int64) (Read, error) {
	call, err := c.await(ctx, trace, 0)
	if err != nil {
		return Read{}, err
	}
	if !growing(call, node, call.Segment, rows) {
		return Read{}, merr.WrapErrServiceInternalMsg("expected growing read on SN %d rows %d for trace %s, got %+v", node, rows, trace, call)
	}
	return call, c.confirm(trace, []int64{0})
}

func growing(call Read, node, segment, rows int64) bool {
	return node > 0 && segment > 0 && rows > 0 && call == (Read{Node: node, Segment: segment, Returned: rows, Path: "growing_pk2offset"})
}

// FromStreamingOnly allows a retry only for the same segment and native row count.
func (c *Collector) FromStreamingOnly(trace string, node, segment, rows int64) bool {
	c.mu.Lock()
	calls := c.calls[trace]
	_, alreadySealed := c.sealed[segment]
	ok := !alreadySealed && len(calls) == 1 && growing(calls[0], node, segment, rows)
	c.mu.Unlock()
	return ok && c.confirm(trace, []int64{0}) == nil
}

// This is only a readiness check. The trace must still prove the actual reader.
func AllSealed(infos []*milvuspb.QuerySegmentInfo, expected []int64) bool {
	for _, id := range expected {
		ready := false
		for _, q := range infos {
			if q.GetSegmentID() == id && !q.GetIsSorted() && (q.GetState() == commonpb.SegmentState_Sealed || q.GetState() == commonpb.SegmentState_Flushed) {
				ready = true
				break
			}
		}
		if !ready {
			return false
		}
	}
	return len(expected) > 0
}

// AwaitPinned verifies a request known to have acquired its handles before
// publication. It cannot lower the watermark used by fresh requests.
func (c *Collector) AwaitPinned(ctx context.Context, trace string, want Read) error {
	got, err := c.await(ctx, trace, want.Segment)
	if err != nil {
		return err
	}
	if got != want {
		return merr.WrapErrServiceInternalMsg("pinned trace %s: expected %+v, observed %+v", trace, want, got)
	}
	return c.confirm(trace, []int64{want.Segment})
}
