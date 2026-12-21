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

// Package rrcontrol provides test-image checkpoint coordination.
package rrcontrol

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/pingcap/failpoint"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var (
	epoch   = time.Now()
	writeMu sync.Mutex
)

const root = "/tmp/milvus-rr19"

type Config struct {
	CollectionID int64  `json:"collection_id"`
	Stage        string `json:"stage"`
	Expires      int64  `json:"expires"`
	NQ           int64  `json:"nq"`
}

func Enabled() bool {
	active := false
	failpoint.Inject("enabled", func(value failpoint.Value) {
		active = value == true
	})
	return active
}

func Read(name string) (Config, bool) {
	var c Config
	if !Enabled() {
		return c, false
	}
	b, e := os.ReadFile(root + "/" + name + ".json")
	if e != nil {
		return c, false
	}
	if json.Unmarshal(b, &c) != nil || c.Expires <= time.Now().Unix() {
		return c, false
	}
	return c, true
}

func Match(name string, collection int64) (Config, bool) {
	c, ok := Read(name)
	return c, ok && c.CollectionID == collection
}

func Stamp() float64 { return time.Since(epoch).Seconds() }

func Trace(ctx context.Context) string {
	return trace.SpanFromContext(ctx).SpanContext().TraceID().String()
}

func Event(name string, v any) {
	if !Enabled() {
		return
	}
	b, e := json.Marshal(v)
	if e != nil {
		return
	}
	writeMu.Lock()
	defer writeMu.Unlock()
	if e = os.MkdirAll(root, 0o700); e != nil {
		return
	}
	f, e := os.OpenFile(filepath.Join(root, name+".jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if e != nil {
		return
	}
	_, _ = f.Write(append(b, '\n'))
	f.Close()
}

func Exists(name string) bool { _, e := os.Stat(root + "/" + name); return e == nil }

func Clock() string { return fmt.Sprintf("process-%d-%d", os.Getpid(), epoch.UnixNano()) }

func Wait(ctx context.Context, name string) error {
	timer := time.NewTicker(10 * time.Millisecond)
	defer timer.Stop()
	limit := time.NewTimer(45 * time.Second)
	defer limit.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-limit.C:
			return merr.WrapErrServiceInternalMsg("checkpoint %s timed out", name)
		case <-timer.C:
			if Exists(name) {
				return nil
			}
		}
	}
}
