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

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

var t12Collection = regexp.MustCompile(`^running_requests_l1_[0-9a-f]{32}$`)

var ErrT12Retry = errors.New("T12 test checkpoint: retry first search attempt")

type t12Event struct {
	RequestID string  `json:"request_id"`
	TaskID    int64   `json:"task_id"`
	TaskIDs   []int64 `json:"task_ids"`
	Canceled  bool    `json:"canceled"`
}

func readT12Event(path string) (t12Event, error) {
	var event t12Event
	data, err := readCheckpointFile(path)
	if err != nil {
		return event, merr.WrapErrServiceInternalErr(err, "read T12 checkpoint %s", path)
	}
	if err := json.Unmarshal(data, &event); err != nil {
		return event, merr.WrapErrServiceInternalErr(err, "decode T12 checkpoint %s", path)
	}
	// A partial JSON object otherwise decodes to a valid-looking zero-value
	// task or cancellation flag. A nil task list is valid before assignment.
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return event, merr.WrapErrServiceInternalErr(err, "inspect T12 checkpoint %s", path)
	}
	if !checkpointRequestID.MatchString(event.RequestID) || fields["task_ids"] == nil ||
		fields["task_id"] == nil || string(fields["task_id"]) == "null" ||
		fields["canceled"] == nil || string(fields["canceled"]) == "null" {
		return event, merr.WrapErrServiceInternalMsg("invalid T12 checkpoint %s", path)
	}
	return event, nil
}

// An existing receipt belongs to the first publisher. Only that publisher
// may enter the wait or trigger the retry.
func writeT12Event(path string, event t12Event) (bool, error) {
	data, err := json.Marshal(event)
	if err != nil {
		return false, merr.WrapErrServiceInternalErr(err, "encode T12 checkpoint")
	}
	if err := publishCheckpointFile(path, data); err != nil {
		if os.IsExist(err) {
			_, readErr := readT12Event(path)
			return false, readErr
		}
		return false, merr.WrapErrServiceInternalErr(err, "publish T12 checkpoint %s", path)
	}
	return true, nil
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
		if published, err := writeT12Event(gate+".retry", event); err != nil {
			return err
		} else if published {
			return ErrT12Retry
		}
		first, err := readT12Event(gate + ".retry")
		if err != nil {
			return err
		}
		if first.RequestID != event.RequestID || first.TaskID == taskID {
			return nil
		}
	}
	if _, err := os.Lstat(gate + ".during"); err == nil {
		if _, err := readT12Event(gate + ".during"); err != nil {
			return err
		}
		_, err := writeT12Event(gate+".unexpected", event)
		return err
	} else if !os.IsNotExist(err) {
		return merr.WrapErrServiceInternalErr(err, "inspect T12 during checkpoint")
	}
	if published, err := writeT12Event(gate+".before", event); err != nil || !published {
		return err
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
				if published, err := writeT12Event(gate+".during", event); err != nil || !published {
					return err
				}
				for {
					select {
					case <-ctx.Done():
						event.Canceled = CancelCause(ctx) != nil
						if _, err := writeT12Event(gate+".exit", event); err != nil {
							mlog.Warn(ctx, "failed to publish T12 exit", mlog.FieldTaskID(taskID), mlog.Err(err))
						}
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
