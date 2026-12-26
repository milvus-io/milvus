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

package milvusclient

import (
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/client/v3/membership/valueset"
)

// ValueSetBlob is a client-built exact set of integers or strings for
// membership_match(field, {ids}, type=value_set). The server must support this
// type. The filter selects the same rows as `field in {ids}` with the plain list,
// and it may be negated and used in delete. An empty set matches nothing.
//
// It is meant for lists of more than about 1,000 values. For more than 100,000
// integers that lie close together, a RoaringBitmapBlob is smaller and faster.
//
// Keep the plain list for shorter ones, for deletes by primary key, which need no
// query then, and for a list of up to a few thousand values that is sent again and
// again for a field without an index, because the server caches its result.
type ValueSetBlob []byte

// NewValueSetBlob builds a ValueSetBlob from []string, for a VARCHAR field, or
// from []int, []int8, []int16, []int32 or []int64, for an integer field. The
// values may be unsorted and repeated. Strings must be valid UTF-8. JSON and array
// fields are not supported. For slices of other types, such as []DocID, build the
// bytes with package membership/valueset and convert them to ValueSetBlob.
//
// The blob can be reused for any number of requests, also at the same time, as long
// as it is not changed. By default the server accepts 64 MiB per blob
// (proxy.maxMembershipFilterSize), 128 MiB for all membership filters of a request,
// where every use counts (proxy.maxMembershipFilterPlanSize), and 128 MiB per
// request (proxy.grpc.serverMaxRecvSize).
func NewValueSetBlob(members any) (ValueSetBlob, error) {
	switch typed := members.(type) {
	case []string:
		return valueset.BuildString(typed)
	case []int:
		return valueset.BuildSigned(typed)
	case []int8:
		return valueset.BuildSigned(typed)
	case []int16:
		return valueset.BuildSigned(typed)
	case []int32:
		return valueset.BuildSigned(typed)
	case []int64:
		return valueset.BuildSigned(typed)
	default:
		return nil, errors.Errorf(
			"value set members must be []string, []int, []int8, []int16, []int32 or []int64, got %T", members)
	}
}
