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

	"github.com/milvus-io/milvus/pkg/v3/mlog"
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

func Event(name string, v any) error {
	if !Enabled() {
		return nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "encode %s checkpoint", name)
	}
	writeMu.Lock()
	defer writeMu.Unlock()
	if err := os.MkdirAll(root, 0o700); err != nil {
		return merr.WrapErrServiceInternalErr(err, "create %s checkpoint directory", name)
	}
	f, err := os.OpenFile(filepath.Join(root, name+".jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "open %s checkpoint", name)
	}
	_, writeErr := f.Write(append(b, '\n'))
	closeErr := f.Close()
	if writeErr != nil {
		return merr.WrapErrServiceInternalErr(writeErr, "write %s checkpoint", name)
	}
	if closeErr != nil {
		return merr.WrapErrServiceInternalErr(closeErr, "close %s checkpoint", name)
	}
	return nil
}

// LogEvent records asynchronous or terminal evidence without replacing the task result.
func LogEvent(name string, event map[string]any) {
	if err := Event(name, event); err != nil {
		mlog.Warn(context.TODO(), "failed to publish checkpoint event",
			mlog.String("checkpoint", name), mlog.Any("event", event["event"]),
			mlog.Any("task_id", event["task_id"]), mlog.Any("group_id", event["group_id"]), mlog.Err(err))
	}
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
