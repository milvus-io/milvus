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
	"time"

	"github.com/milvus-io/milvus/internal/util/rrcontrol"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func T12HybridBefore(ctx context.Context, taskID int64) error {
	if !rrcontrol.Enabled() {
		return nil
	}
	entry := FromContext(ctx)
	if entry == nil {
		return nil
	}
	info := entry.Snapshot(time.Now())
	if info.Type != TypeHybridSearch || !t12Collection.MatchString(info.CollectionName) {
		return nil
	}
	gate := "/tmp/milvus-rr-t12-hybrid-" + info.CollectionName
	if _, e := os.Stat(gate + ".armed"); e != nil {
		return nil
	}
	event := t12Event{RequestID: info.RequestID, TaskID: taskID, TaskIDs: info.TaskIDs}
	data, err := json.Marshal(event)
	if err != nil {
		return merr.WrapErrServiceInternalErr(err, "encode hybrid checkpoint receipt")
	}
	if err := publishCheckpointFile(gate+".before", data); err != nil {
		if os.IsExist(err) {
			return nil
		}
		return merr.WrapErrServiceInternalErr(err, "publish hybrid checkpoint receipt")
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	limit := time.NewTimer(45 * time.Second)
	defer limit.Stop()
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-limit.C:
			return context.DeadlineExceeded
		case <-ticker.C:
			if _, e := os.Stat(gate + ".advance"); e == nil {
				writeT12Event(gate+".during", event)
				return nil
			}
		}
	}
}
