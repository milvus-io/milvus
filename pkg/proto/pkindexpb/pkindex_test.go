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

package pkindexpb

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// The rename must keep stored manifests and outstanding binary requests readable.
func TestSortedRunIDWireCompatibility(t *testing.T) {
	for _, tc := range []struct {
		name    string
		message proto.Message
		field   protoreflect.FieldNumber
		wire    []byte
	}{
		{"SSTRef", &SSTRef{}, 7, []byte{0x38, 0x2a}},
		{"CompactionRequest", &CompactionRequest{}, 6, []byte{0x30, 0x2a}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, proto.Unmarshal(tc.wire, tc.message))
			reflected := tc.message.ProtoReflect()
			field := reflected.Descriptor().Fields().ByName("sorted_run_id")
			require.NotNil(t, field)
			require.Equal(t, tc.field, field.Number())
			require.EqualValues(t, 42, reflected.Get(field).Int())
			require.Equal(t, "sortedRunId", field.JSONName())
			require.Nil(t, reflected.Descriptor().Fields().ByName("run_id"))
			encoded, err := proto.Marshal(tc.message)
			require.NoError(t, err)
			require.Equal(t, tc.wire, encoded)
		})
	}
}
