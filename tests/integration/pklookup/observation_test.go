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
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	common "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
)

// Collect only completed Find Limit Pk calls. A trace ID belongs to one
// request and cannot be reused by later probes, even across Release/Load.
type observation struct {
	Node, Segment, Manifest, Readable, Returned int64
	Path                                        string
}

type readCollector struct {
	mu             sync.Mutex
	calls          map[string][]observation
	checked        map[string]int64 // trace -> probed segment, or zero for a streaming-only retry
	batches, spans int
	lastError      error
}

func (c *readCollector) serve(t *testing.T) string {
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
func (c *readCollector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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
					c.calls = make(map[string][]observation)
				}
				c.calls[key] = append(c.calls[key], observation{
					Node: node, Segment: attr(a, "segment_id").GetIntValue(),
					Manifest: attr(a, "manifest_version").GetIntValue(),
					Readable: attr(a, "readable_version").GetIntValue(),
					Returned: attr(a, "pk_lookup.returned").GetIntValue(),
					Path:     attr(a, "pk_lookup.path").GetStringValue(),
				})
			}
		}
	}
	w.Header().Set("Content-Type", "application/x-protobuf")
	w.WriteHeader(http.StatusOK) // Empty ExportTraceServiceResponse.
}

func attr(values []*common.KeyValue, key string) *common.AnyValue {
	for _, kv := range values {
		if kv.GetKey() == key {
			return kv.GetValue()
		}
	}
	return nil
}

// Each probe uses a fresh trace ID. Other sealed segments can legitimately
// contribute to the same query. A streaming-only retry permits no other calls.
func (c *readCollector) matchesLocked(trace string, segment int64) []observation {
	var matches []observation
	for _, v := range c.calls[trace] {
		if segment == 0 || v.Segment == segment {
			matches = append(matches, v)
		}
	}
	return matches
}

func (c *readCollector) rememberLocked(trace string, segment int64) {
	if c.checked == nil {
		c.checked = make(map[string]int64)
	}
	c.checked[trace] = segment
}

func (c *readCollector) ambiguousReads() map[string][]observation {
	c.mu.Lock()
	defer c.mu.Unlock()
	bad := make(map[string][]observation)
	for trace, segment := range c.checked {
		if matches := c.matchesLocked(trace, segment); len(matches) != 1 {
			bad[trace] = matches
		}
	}
	return bad
}

func (c *readCollector) await(ctx context.Context, trace string, segment int64) (observation, error) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		c.mu.Lock()
		matches := c.matchesLocked(trace, segment)
		if len(matches) == 1 {
			c.rememberLocked(trace, segment)
		}
		c.mu.Unlock()
		if len(matches) == 1 {
			return matches[0], nil
		}
		if len(matches) > 1 {
			return observation{}, fmt.Errorf("ambiguous reads for %s: %v", trace, matches)
		}
		select {
		case <-ctx.Done():
			c.mu.Lock()
			defer c.mu.Unlock()
			return observation{}, fmt.Errorf("missing Find Limit Pk for trace %s segment %d: %w (batches=%d native spans=%d decode error=%v observed=%v)", trace, segment, ctx.Err(), c.batches, c.spans, c.lastError, c.calls[trace])
		case <-ticker.C:
		}
	}
}

func (c *readCollector) fromStreamingOnly(trace string, node int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	calls := c.calls[trace]
	if node <= 0 || len(calls) != 1 || calls[0] != (observation{Node: node}) {
		return false
	}
	c.rememberLocked(trace, 0)
	return true
}

// This is only a readiness check. The trace must still prove the actual reader.
func allSealed(infos []*milvuspb.QuerySegmentInfo, expected []int64) bool {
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
