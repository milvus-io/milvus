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

// Package labels defines server label keys without importing session or storage code.
package labels

import "strings"

const (
	SupportedLabelPrefix                = "MILVUS_SERVER_LABEL_"
	LabelStreamingNodeEmbeddedQueryNode = "STREAMING-EMBEDDED"
)

// NewServerLabel creates a new server label with the given role and label.
func NewServerLabel(role string, label string) string {
	if role == "" {
		return SupportedLabelPrefix + strings.ToUpper(label)
	}
	return SupportedLabelPrefix + strings.ToUpper(role) + "_" + strings.ToUpper(label)
}
