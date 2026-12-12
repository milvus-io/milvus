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

package registry

import (
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

// Collection
var (
	RegisterDropPartitionV1AckOnceCallback      = registerMessageAckOnceCallback[*message.DropPartitionMessageHeader, *message.DropPartitionRequest]
	RegisterTruncateCollectionV2AckOnceCallback = registerMessageAckOnceCallback[*message.TruncateCollectionMessageHeader, *message.TruncateCollectionMessageBody]
)

// Import completion registers its replay fence before the SN checkpoint can pass it.
var RegisterCommitImportV2AckOnceCallback = registerMessageAckOnceCallback[*message.CommitImportMessageHeader, *message.CommitImportMessageBody]

var RegisterCreateSnapshotV2AckOnceCallback = registerMessageAckOnceCallback[*message.CreateSnapshotMessageHeader, *message.CreateSnapshotMessageBody]

var RegisterCreateSnapshotV2AckOnceMetaCallback = registerMessageAckOnceMetaCallback[*message.CreateSnapshotMessageHeader, *message.CreateSnapshotMessageBody]

func resetMessageAckOnceCallbacks() {
	messageAckOnceCallbacksMu.Lock()
	defer messageAckOnceCallbacksMu.Unlock()
	messageAckOnceCallbacks = map[message.MessageTypeWithVersion]*syncutil.Future[messageInnerAckOnceCallback]{
		message.MessageTypeDropPartitionV1:      syncutil.NewFuture[messageInnerAckOnceCallback](),
		message.MessageTypeTruncateCollectionV2: syncutil.NewFuture[messageInnerAckOnceCallback](),
		message.MessageTypeCommitImportV2:       syncutil.NewFuture[messageInnerAckOnceCallback](),
		message.MessageTypeCreateSnapshotV2:     syncutil.NewFuture[messageInnerAckOnceCallback](),
	}
}
