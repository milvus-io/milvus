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

package entity

import "github.com/milvus-io/milvus-proto/go-api/v3/commonpb"

// CompactionType is the type of a compaction plan/task.
type CompactionType commonpb.CompactionType

// CompactionTaskState is the state of a compaction plan/task.
type CompactionTaskState commonpb.CompactionTaskState

// CompactionPlan describes one compaction plan (or task) returned by the
// server for a compaction job or a collection.
type CompactionPlan struct {
	Sources       []int64
	Target        int64
	Targets       []int64
	PlanID        int64
	TriggerID     int64
	CollectionID  int64
	PartitionID   int64
	Channel       string
	Type          CompactionType
	State         CompactionTaskState
	FailureReason string
}

// CompactionPlans is the result of Client.GetCompactionPlans /
// Client.ListCompactionTasks, mirroring the pymilvus / C++ SDKs.
type CompactionPlans struct {
	CompactionID   int64
	CollectionName string
	State          CompactionState
	Plans          []*CompactionPlan
}
