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

package reqregistry

import (
	"context"
	"encoding/json"
	"os"
	"regexp"
	"time"

	"github.com/cockroachdb/errors"
)

var t12Collection = regexp.MustCompile(`^running_requests_l1_[0-9a-f]{32}$`)

var ErrT12Retry = errors.New("T12 test checkpoint: retry first search attempt")

type t12Event struct {
	RequestID string  `json:"request_id"`
	TaskID    int64   `json:"task_id"`
	TaskIDs   []int64 `json:"task_ids"`
	Canceled  bool    `json:"canceled"`
}

func writeT12Event(path string, event t12Event) bool {
	data, err := json.Marshal(event)
	if err != nil {
		return false
	}
	return publishCheckpoint(path, data)
}

// T12TestStage pauses a registered Proxy task at its execution boundary.
func T12TestStage(ctx context.Context, path string, taskID int64) error {
	entry := FromContext(ctx)
	if entry == nil {
		return nil
	}
	info := entry.Snapshot(time.Now())
	if info.Type != TypeSearch || (path == "retry" && info.NQ != 2) || !t12Collection.MatchString(info.CollectionName) {
		return nil
	}
	gate := "/tmp/milvus-rr-t12-" + path + "-" + info.CollectionName
	if _, err := os.Stat(gate + ".armed"); err != nil {
		return nil
	}
	event := t12Event{RequestID: info.RequestID, TaskID: taskID, TaskIDs: info.TaskIDs}

	if path == "retry" {
		if writeT12Event(gate+".retry", event) {
			return ErrT12Retry
		}
		data, err := os.ReadFile(gate + ".retry")
		var first t12Event
		if err != nil || json.Unmarshal(data, &first) != nil || first.RequestID != event.RequestID || first.TaskID == taskID {
			return nil
		}
	}
	if _, err := os.Stat(gate + ".during"); err == nil {
		writeT12Event(gate+".unexpected", event)
		return nil
	}
	if !writeT12Event(gate+".before", event) {
		return nil
	}
	deadline := time.NewTimer(45 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-deadline.C:
			return nil
		case <-ticker.C:
			if _, err := os.Stat(gate + ".armed"); err != nil {
				return nil
			}
			if _, err := os.Stat(gate + ".advance"); err == nil {
				if !writeT12Event(gate+".during", event) {
					return nil
				}
				for {
					select {
					case <-ctx.Done():
						event.Canceled = CancelCause(ctx) != nil
						writeT12Event(gate+".exit", event)
						return context.Cause(ctx)
					case <-deadline.C:
						return nil
					case <-ticker.C:
						if _, err := os.Stat(gate + ".armed"); err != nil {
							return nil
						}
					}
				}
			}
		}
	}
}
