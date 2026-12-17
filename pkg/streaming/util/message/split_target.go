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

package message

import (
	"fmt"

	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
)

// SplitTargetHeader carries the target shard ordinal and cluster-local vchannel
// in the WAL envelope property `_st`, keeping DML and CreateSegment headers
// free of shard-split fields.
type SplitTargetHeader = messagespb.SplitTargetHeader

// SplitTargetOf returns the split target routing header carried in `_st`, or
// nil on ordinary non-split writes.
func SplitTargetOf(msg BasicMessage) *SplitTargetHeader {
	if msg == nil {
		return nil
	}
	value, ok := msg.Properties().Get(messageSplitTarget)
	if !ok {
		return nil
	}
	header := &messagespb.SplitTargetHeader{}
	if err := DecodeProto(value, header); err != nil {
		panic(fmt.Sprintf("corrupt split target header in message property %s: %v", messageSplitTarget, err))
	}
	return header
}

// OverwriteSplitTarget sets or clears `_st` on a mutable message in place.
// Used by CDC replay to remap the cluster-local vchannel name from ordinal.
func OverwriteSplitTarget(msg MutableMessage, target *SplitTargetHeader) MutableMessage {
	if msg == nil {
		return nil
	}
	impl := msg.(interface{ rawMessageImpl() *messageImpl }).rawMessageImpl()
	if target == nil {
		impl.properties.Delete(messageSplitTarget)
		return msg
	}
	encoded, err := EncodeProto(target)
	if err != nil {
		panic("should not happen on split target header proto")
	}
	impl.properties.Set(messageSplitTarget, encoded)
	return msg
}
