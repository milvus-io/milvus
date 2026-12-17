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

package frame

import (
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

// WireSpec holds public request options. GuaranteeTimestamp is the original
// SDK value, not the normalized worker timestamp. OnReduced marks the host's
// existing latency boundary before time formatting and byte measurement.
type WireSpec struct {
	IsIterator           bool
	GuaranteeTimestamp   uint64
	SessionTs            uint64
	Timezone             string
	TimeFields           []string
	OnReduced            func()
	MeasureReturnedBytes bool
}

type SearchWireSpec struct {
	WireSpec
	Output            SearchOutputSpec
	QueryInfos        []*planpb.QueryInfo
	MetricType        string
	LegacyGroupByWire bool
	Raw               bool
}

type QueryWireSpec struct {
	WireSpec
	OutputFieldIDs         []int64
	OutputFields           []string
	CalcDistanceOutputName string
	MaxOutputSize          int64
	CollectionName         string
	PrimaryFieldName       string
	Requery                bool
}
